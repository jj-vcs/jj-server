// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Validate a server certificate chain and its private key before configuring tonic.
//!
//! # Invariants
//! Only bounded regular files are accepted. The key must match the leaf certificate.
//! Re-encode the validated DER for tonic instead of forwarding the raw input.

use std::fmt;
use std::net::IpAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::SystemTime;

use rustls::crypto::CryptoProvider;
use rustls::pki_types::pem::{PemObject as _, SectionKind};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::sign::CertifiedKey;
use x509_cert::Certificate;
use x509_cert::der::Decode as _;
use x509_cert::der::asn1::ObjectIdentifier;
use x509_cert::ext::pkix::name::GeneralName;
use x509_cert::ext::pkix::{BasicConstraints, ExtendedKeyUsage, SubjectAltName};

/// Largest accepted `--tls-cert` or `--tls-key` file (1 MiB); a certificate chain is a few KiB.
pub const MAX_TLS_FILE_BYTES: u64 = 1024 * 1024;

/// Fewer days than this to expiry at start-up logs a warning.
const EXPIRY_WARNING_DAYS: u64 = 14;

const ID_CE_BASIC_CONSTRAINTS: ObjectIdentifier = ObjectIdentifier::new_unwrap("2.5.29.19");
const ID_CE_EXT_KEY_USAGE: ObjectIdentifier = ObjectIdentifier::new_unwrap("2.5.29.37");
const ID_CE_SUBJECT_ALT_NAME: ObjectIdentifier = ObjectIdentifier::new_unwrap("2.5.29.17");
const ID_KP_SERVER_AUTH: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.3.6.1.5.5.7.3.1");
/// Extensions besides the three above that webpki processes, so may be critical: keyUsage,
/// nameConstraints, cRLDistributionPoints.
const WEBPKI_UNDERSTOOD_EXTENSIONS: [ObjectIdentifier; 3] = [
    ObjectIdentifier::new_unwrap("2.5.29.15"),
    ObjectIdentifier::new_unwrap("2.5.29.30"),
    ObjectIdentifier::new_unwrap("2.5.29.31"),
];

/// The crypto provider used for TLS throughout jj-server (see `ensure_rustls_crypto_provider`
/// in the Postgres store): validation and the self-check use it explicitly, and installing it as
/// the process default makes tonic's acceptor use it too.
fn provider() -> Arc<CryptoProvider> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    Arc::new(rustls::crypto::ring::default_provider())
}

/// A validated server certificate chain and private key for the main gRPC listener.
pub struct ServerTlsIdentity {
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
    not_before: SystemTime,
    not_after: SystemTime,
    names: Vec<String>,
    unusable_names: Vec<String>,
}

impl fmt::Debug for ServerTlsIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerTlsIdentity")
            .field("chain_len", &self.chain.len())
            .field("not_after", &format_time(self.not_after))
            .field("names", &self.names)
            .finish_non_exhaustive()
    }
}

impl ServerTlsIdentity {
    /// Reads and validates `--tls-cert` and `--tls-key` at `now`.
    pub fn load(cert_path: &Path, key_path: &Path, now: SystemTime) -> Result<Self, String> {
        let cert_pem = read_bounded(cert_path, "--tls-cert")?;
        let key_pem = read_bounded(key_path, "--tls-key")?;
        Self::from_pem(&cert_pem, &key_pem, now).map_err(|e| {
            format!(
                "TLS certificate '{}' and key '{}': {e}",
                cert_path.display(),
                key_path.display()
            )
        })
    }

    /// Validates a PEM certificate chain (end-entity first) and a PEM private key at `now`.
    ///
    /// Every certificate in the file must be inside its validity window, and each one must be
    /// issued by the next: its issuer is the next one's subject, the next one is a CA allowed to
    /// sign certificates, and its signature verifies with the next one's key. The chain is then
    /// verified as webpki-based clients will, with the last certificate as the trust anchor, which
    /// also applies its and every intermediate's name constraints. The last certificate's own
    /// signature is left to clients, which hold its issuer; the file need not contain the root.
    /// [`Self::not_before`] and [`Self::not_after`] are the window in which the whole chain is
    /// valid.
    pub fn from_pem(cert_pem: &[u8], key_pem: &[u8], now: SystemTime) -> Result<Self, String> {
        let (cert_pem, key_pem) = (without_bom(cert_pem), without_bom(key_pem));
        let chain = CertificateDer::pem_slice_iter(cert_pem)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| pem_error("the certificate file", &e))?;
        if chain.is_empty() {
            return Err("the certificate file contains no CERTIFICATE block".to_string());
        }
        let key = single_private_key(key_pem)?;

        let leaf = Certificate::from_der(chain[0].as_ref())
            .map_err(|e| format!("the end-entity certificate does not parse: {e}"))?;
        let tbs = &leaf.tbs_certificate;
        let leaf_not_before = tbs.validity.not_before.to_system_time();
        let leaf_not_after = tbs.validity.not_after.to_system_time();
        if now >= leaf_not_after {
            return Err(format!(
                "the certificate expired at {}",
                format_time(leaf_not_after)
            ));
        }
        if now < leaf_not_before {
            return Err(format!(
                "the certificate is not valid before {}",
                format_time(leaf_not_before)
            ));
        }
        let names = check_leaf_extensions(tbs.extensions.as_deref().unwrap_or_default())?;
        let (names, unusable_names) = split_usable_names(&chain[0], names)?;

        let provider = provider();
        let (not_before, not_after) = check_chain(&chain, &leaf, now, &provider)?;

        // `CertifiedKey::from_der` (what tonic's acceptor uses) tolerates a key whose public half
        // it cannot compute; here that is an error too.
        let signing_key = provider
            .key_provider
            .load_private_key(key.clone_key())
            .map_err(|e| format!("the private key is not usable: {e}"))?;
        CertifiedKey::new(chain.clone(), signing_key)
            .keys_match()
            .map_err(|e| match e {
                rustls::Error::InconsistentKeys(rustls::InconsistentKeys::KeyMismatch) => {
                    "the private key does not match the certificate".to_string()
                }
                other => {
                    format!("cannot check that the private key matches the certificate: {other}")
                }
            })?;

        Ok(Self {
            chain,
            key,
            not_before,
            not_after,
            names,
            unusable_names,
        })
    }

    /// The tonic server configuration, built from the validated DER.
    pub fn tonic_config(&self) -> Result<tonic::transport::ServerTlsConfig, String> {
        let _ = provider();
        let mut cert_pem = String::new();
        for cert in &self.chain {
            cert_pem.push_str(&pem_encode("CERTIFICATE", cert.as_ref()));
        }
        let (label, der) = match &self.key {
            PrivateKeyDer::Pkcs8(k) => ("PRIVATE KEY", k.secret_pkcs8_der()),
            PrivateKeyDer::Pkcs1(k) => ("RSA PRIVATE KEY", k.secret_pkcs1_der()),
            PrivateKeyDer::Sec1(k) => ("EC PRIVATE KEY", k.secret_sec1_der()),
            _ => return Err("unsupported private key encoding".to_string()),
        };
        let identity = tonic::transport::Identity::from_pem(cert_pem, pem_encode(label, der));
        Ok(tonic::transport::ServerTlsConfig::new().identity(identity))
    }

    /// The latest `notBefore` of the certificates in the chain.
    pub fn not_before(&self) -> SystemTime {
        self.not_before
    }

    /// The earliest `notAfter` of the certificates in the chain: an intermediate that expires
    /// before the server certificate breaks every handshake just the same.
    pub fn not_after(&self) -> SystemTime {
        self.not_after
    }

    /// The DNS names and IP addresses in the certificate's `subjectAltName` that clients accept
    /// it for.
    pub fn names(&self) -> &[String] {
        &self.names
    }

    /// The names in `subjectAltName` that no client accepts, for a start-up warning.
    pub fn unusable_names(&self) -> &[String] {
        &self.unusable_names
    }

    /// The start-up log line, and whether it should be a warning because expiry is near.
    pub fn startup_summary(&self, now: SystemTime) -> (String, bool) {
        let remaining = self.not_after.duration_since(now).unwrap_or_default();
        let days = remaining.as_secs() / 86_400;
        let msg = format!(
            "TLS enabled on the gRPC listener: certificate for [{}], its chain valid until {} \
             ({days} days); rotate it with a rolling restart",
            self.names.join(", "),
            format_time(self.not_after)
        );
        (msg, days < EXPIRY_WARNING_DAYS)
    }
}

/// Reads a TLS file; a FIFO or device at the path fails start-up instead of blocking it.
fn read_bounded(path: &Path, flag: &str) -> Result<Vec<u8>, String> {
    crate::bounded_read::read_regular_file(path, flag, MAX_TLS_FILE_BYTES)
}

/// `pem` without a leading UTF-8 byte order mark, which some editors write. The PEM parser would
/// skip the first BEGIN line, and so the first certificate, without a word.
fn without_bom(pem: &[u8]) -> &[u8] {
    pem.strip_prefix(b"\xef\xbb\xbf").unwrap_or(pem)
}

/// Fixed text for a PEM parse error. The parser's own message quotes the input: a whole BEGIN
/// line, or, for a key whose line breaks were lost (passed through an environment variable,
/// JSON or a template), the entire key as its "section label". None of it may reach the log.
fn pem_error(file: &str, e: &rustls::pki_types::pem::Error) -> String {
    use rustls::pki_types::pem::Error;
    let reason = match e {
        Error::MissingSectionEnd { .. } => {
            "a BEGIN line has no matching END line (were the file's line breaks lost?)"
        }
        Error::IllegalSectionStart { .. } => "a BEGIN line is malformed",
        Error::Base64Decode(_) => "the base64 body of a block does not decode",
        Error::NoItemsFound => "it contains no PEM block",
        _ => "it does not parse",
    };
    format!("{file} is not valid PEM: {reason}")
}

/// Whether a line of `key_pem` marks an encrypted key: PKCS#8's own block type, or the header
/// OpenSSL writes inside the older block types.
fn is_encrypted_key(key_pem: &[u8]) -> bool {
    key_pem.split(|b| *b == b'\n').any(|line| {
        let line = line.trim_ascii();
        line == b"-----BEGIN ENCRYPTED PRIVATE KEY-----"
            || (line.starts_with(b"Proc-Type:") && line.ends_with(b"ENCRYPTED"))
    })
}

fn single_private_key(key_pem: &[u8]) -> Result<PrivateKeyDer<'static>, String> {
    if is_encrypted_key(key_pem) {
        return Err(
            "the private key is encrypted; the server cannot ask for a passphrase, so store the \
             key without one (`openssl pkey` removes it)"
                .to_string(),
        );
    }
    let mut keys = Vec::new();
    for section in <(SectionKind, Vec<u8>)>::pem_slice_iter(key_pem) {
        let (kind, der) = section.map_err(|e| pem_error("the key file", &e))?;
        let key = match kind {
            SectionKind::PrivateKey => PrivateKeyDer::Pkcs8(der.into()),
            SectionKind::RsaPrivateKey => PrivateKeyDer::Pkcs1(der.into()),
            SectionKind::EcPrivateKey => PrivateKeyDer::Sec1(der.into()),
            _ => continue,
        };
        keys.push(key);
    }
    match keys.len() {
        1 => Ok(keys.pop().expect("one key")),
        0 => Err(
            "the key file contains no PRIVATE KEY, RSA PRIVATE KEY or EC PRIVATE KEY block"
                .to_string(),
        ),
        n => Err(format!(
            "the key file contains {n} private keys; it must contain exactly one"
        )),
    }
}

/// Checks, of what webpki-based clients check on the end-entity certificate: DNS-name syntax and
/// presence of a name in subjectAltName, basicConstraints cA, serverAuth in extendedKeyUsage when
/// present, and no unrecognised critical extension. A certificate failing these would fail every
/// handshake, so it fails start-up instead. [`check_chain`] checks the rest of the chain;
/// matching the name a client dialled stays with clients.
fn check_leaf_extensions(extensions: &[x509_cert::ext::Extension]) -> Result<Vec<String>, String> {
    let mut names = Vec::new();
    for ext in extensions {
        let value = ext.extn_value.as_bytes();
        if ext.extn_id == ID_CE_SUBJECT_ALT_NAME {
            let san = SubjectAltName::from_der(value)
                .map_err(|e| format!("the subjectAltName extension does not parse: {e}"))?;
            for name in san.0 {
                match name {
                    GeneralName::DnsName(dns) => {
                        names.push(dns.to_string());
                    }
                    GeneralName::IpAddress(ip) => names.push(format_ip(ip.as_bytes())?),
                    _ => {}
                }
            }
        } else if ext.extn_id == ID_CE_BASIC_CONSTRAINTS {
            let bc = BasicConstraints::from_der(value)
                .map_err(|e| format!("the basicConstraints extension does not parse: {e}"))?;
            if bc.ca {
                return Err(
                    "the end-entity certificate is a CA certificate (basicConstraints cA=true)"
                        .to_string(),
                );
            }
        } else if ext.extn_id == ID_CE_EXT_KEY_USAGE {
            let eku = ExtendedKeyUsage::from_der(value)
                .map_err(|e| format!("the extendedKeyUsage extension does not parse: {e}"))?;
            if !eku.0.contains(&ID_KP_SERVER_AUTH) {
                return Err(
                    "the certificate's extendedKeyUsage does not include serverAuth".to_string(),
                );
            }
        } else if ext.critical && !WEBPKI_UNDERSTOOD_EXTENSIONS.contains(&ext.extn_id) {
            return Err(format!(
                "the certificate has a critical extension {} that clients do not understand",
                ext.extn_id
            ));
        }
    }
    if names.is_empty() {
        return Err(
            "the certificate has no DNS name or IP address in subjectAltName, which clients \
             require"
                .to_string(),
        );
    }
    Ok(names)
}

/// Splits the certificate's names into those a webpki client accepts it for and the rest, by
/// matching the name a client would dial against the certificate as rustls's
/// `WebPkiServerVerifier` does: for `*.rest`, a name one label below `rest`; for any DNS name,
/// the form without a trailing dot. webpki refuses a wildcard with a single label after `*.` and
/// never matches a name written with a trailing dot.
///
/// Fails when no name is left, so that a certificate no client can use stops start-up instead of
/// failing every handshake. One bad name among good ones doesn't matter to clients.
fn split_usable_names(
    leaf: &CertificateDer<'_>,
    names: Vec<String>,
) -> Result<(Vec<String>, Vec<String>), String> {
    let parsed = rustls::server::ParsedCertificate::try_from(leaf)
        .map_err(|e| format!("the end-entity certificate is not usable: {e}"))?;
    let accepted = |name: &String| {
        let dialled = match name.strip_prefix("*.") {
            // The shortest label, so that a long `rest` still makes a valid name.
            Some(rest) => format!("a.{rest}"),
            None => name.clone(),
        };
        let dialled = dialled.strip_suffix('.').unwrap_or(&dialled).to_owned();
        rustls::pki_types::ServerName::try_from(dialled)
            .is_ok_and(|name| rustls::client::verify_server_name(&parsed, &name).is_ok())
    };
    let (usable, unusable): (Vec<_>, Vec<_>) = names.into_iter().partition(accepted);
    if usable.is_empty() {
        return Err(format!(
            "no client accepts any name in the certificate's subjectAltName ({unusable:?}): a \
             wildcard needs two or more labels after `*.`, and a name must be a valid DNS name \
             that does not end in a dot"
        ));
    }
    Ok((usable, unusable))
}

/// Checks every certificate after the end-entity one and the links between them (see
/// [`ServerTlsIdentity::from_pem`]); returns the window in which every certificate in `chain` is
/// valid. `leaf` is `chain[0]`, parsed and already checked by the caller.
fn check_chain(
    chain: &[CertificateDer<'static>],
    leaf: &Certificate,
    now: SystemTime,
    provider: &CryptoProvider,
) -> Result<(SystemTime, SystemTime), String> {
    let mut certs = vec![leaf.clone()];
    for (index, der) in chain.iter().enumerate().skip(1) {
        let cert = Certificate::from_der(der.as_ref())
            .map_err(|e| format!("certificate {} in the chain does not parse: {e}", index + 1))?;
        certs.push(cert);
    }
    let mut not_before = leaf.tbs_certificate.validity.not_before.to_system_time();
    let mut not_after = leaf.tbs_certificate.validity.not_after.to_system_time();
    for (index, cert) in certs.iter().enumerate().skip(1) {
        let what = describe_chain_cert(index, cert);
        let validity = &cert.tbs_certificate.validity;
        let (from, until) = (
            validity.not_before.to_system_time(),
            validity.not_after.to_system_time(),
        );
        if now >= until {
            return Err(format!("{what} expired at {}", format_time(until)));
        }
        if now < from {
            return Err(format!("{what} is not valid before {}", format_time(from)));
        }
        not_before = not_before.max(from);
        not_after = not_after.min(until);
        // `index - 1` CA certificates sit between this one and the end-entity certificate.
        check_issuer_extensions(cert, index - 1).map_err(|e| format!("{what} {e}"))?;
    }
    for (index, pair) in certs.windows(2).enumerate() {
        let (child, issuer) = (&pair[0], &pair[1]);
        if child.tbs_certificate.issuer != issuer.tbs_certificate.subject {
            return Err(format!(
                "{} is issued by \"{}\", but the next certificate in the file is \"{}\": list \
                 each certificate's issuer right after it",
                describe_chain_cert(index, child),
                child.tbs_certificate.issuer,
                issuer.tbs_certificate.subject
            ));
        }
        verify_issued_by(
            chain[index].as_ref(),
            issuer,
            provider.signature_verification_algorithms.all,
        )
        .map_err(|e| {
            format!(
                "the signature on {} does not verify with the key of {}: {e}",
                describe_chain_cert(index, child),
                describe_chain_cert(index + 1, issuer)
            )
        })?;
    }
    if let Some((anchor, intermediates)) = chain[1..].split_last() {
        // What a client running webpki does with this chain if it trusts the last certificate:
        // besides the checks above, this applies name constraints.
        let mut roots = rustls::RootCertStore::empty();
        roots
            .add(anchor.clone())
            .map_err(|e| format!("the last certificate in the chain is not usable: {e}"))?;
        let end_entity = rustls::server::ParsedCertificate::try_from(&chain[0])
            .map_err(|e| format!("the end-entity certificate is not usable: {e}"))?;
        let unix_now = now
            .duration_since(SystemTime::UNIX_EPOCH)
            .map_err(|_| "the system clock is before 1970".to_string())?;
        rustls::client::verify_server_cert_signed_by_trust_anchor(
            &end_entity,
            &roots,
            intermediates,
            rustls::pki_types::UnixTime::since_unix_epoch(unix_now),
            provider.signature_verification_algorithms.all,
        )
        .map_err(|e| format!("the certificate chain does not verify: {e}"))?;
    }
    Ok((not_before, not_after))
}

/// "certificate 2 in the chain (CN=...)", or "the end-entity certificate" for index 0.
fn describe_chain_cert(index: usize, cert: &Certificate) -> String {
    if index == 0 {
        "the end-entity certificate".to_string()
    } else {
        format!(
            "certificate {} in the chain ({})",
            index + 1,
            cert.tbs_certificate.subject
        )
    }
}

/// Checks a certificate that issues the one before it in the chain, as webpki checks an
/// intermediate: a CA (basicConstraints cA) whose path length allows `cas_below` CA certificates
/// under it, with keyCertSign when keyUsage is present, serverAuth when extendedKeyUsage is
/// present, and no critical extension webpki does not process. webpki does not check the
/// certificate it treats as the trust anchor, so the last one in the file is checked only here.
fn check_issuer_extensions(cert: &Certificate, cas_below: usize) -> Result<(), String> {
    const ID_CE_KEY_USAGE: ObjectIdentifier = ObjectIdentifier::new_unwrap("2.5.29.15");
    let mut is_ca = false;
    for ext in cert
        .tbs_certificate
        .extensions
        .as_deref()
        .unwrap_or_default()
    {
        let value = ext.extn_value.as_bytes();
        if ext.extn_id == ID_CE_BASIC_CONSTRAINTS {
            let bc = BasicConstraints::from_der(value).map_err(|e| {
                format!("has a basicConstraints extension that does not parse: {e}")
            })?;
            is_ca = bc.ca;
            if let Some(limit) = bc.path_len_constraint
                && cas_below > usize::from(limit)
            {
                return Err(format!(
                    "allows {limit} CA certificate(s) below it (pathLenConstraint), but the \
                     chain has {cas_below}"
                ));
            }
        } else if ext.extn_id == ID_CE_KEY_USAGE {
            let ku = x509_cert::ext::pkix::KeyUsage::from_der(value)
                .map_err(|e| format!("has a keyUsage extension that does not parse: {e}"))?;
            if !ku.key_cert_sign() {
                return Err("has a keyUsage extension without keyCertSign".to_string());
            }
        } else if ext.extn_id == ID_CE_EXT_KEY_USAGE {
            let eku = ExtendedKeyUsage::from_der(value).map_err(|e| {
                format!("has an extendedKeyUsage extension that does not parse: {e}")
            })?;
            if !eku.0.contains(&ID_KP_SERVER_AUTH) {
                return Err("has an extendedKeyUsage that does not include serverAuth".to_string());
            }
        } else if ext.critical
            && ext.extn_id != ID_CE_SUBJECT_ALT_NAME
            && !WEBPKI_UNDERSTOOD_EXTENSIONS.contains(&ext.extn_id)
        {
            return Err(format!(
                "has a critical extension {} that clients do not understand",
                ext.extn_id
            ));
        }
    }
    if !is_ca {
        return Err(
            "is not a CA certificate (basicConstraints cA), so it cannot issue the \
                    certificate before it"
                .to_string(),
        );
    }
    Ok(())
}

/// Verifies the signature of the DER certificate `child_der` with the public key of `issuer`,
/// over the exact `tbsCertificate` bytes of the file, as clients do.
fn verify_issued_by(
    child_der: &[u8],
    issuer: &Certificate,
    algorithms: &[&dyn rustls::pki_types::SignatureVerificationAlgorithm],
) -> Result<(), String> {
    use x509_cert::der::asn1::{AnyRef, BitStringRef};
    use x509_cert::der::{Decode as _, Encode as _, Reader as _, SliceReader};

    let malformed = |e: x509_cert::der::Error| format!("the certificate does not parse: {e}");
    let outer = AnyRef::from_der(child_der).map_err(malformed)?;
    let mut reader = SliceReader::new(outer.value()).map_err(malformed)?;
    let tbs = AnyRef::decode(&mut reader).map_err(malformed)?;
    let signature_algorithm = AnyRef::decode(&mut reader).map_err(malformed)?;
    let signature = BitStringRef::decode(&mut reader).map_err(malformed)?;
    reader.finish(()).map_err(malformed)?;
    let message = tbs.to_der().map_err(malformed)?;
    let signature = signature
        .as_bytes()
        .ok_or_else(|| "the signature is not a whole number of bytes".to_string())?;

    let spki = &issuer.tbs_certificate.subject_public_key_info;
    let key_algorithm = spki.algorithm.to_der().map_err(malformed)?;
    let key_algorithm = AnyRef::from_der(&key_algorithm).map_err(malformed)?;
    let public_key = spki
        .subject_public_key
        .as_bytes()
        .ok_or_else(|| "the issuer's public key is not a whole number of bytes".to_string())?;

    let mut supported = algorithms.iter().filter(|alg| {
        alg.public_key_alg_id().as_ref() == key_algorithm.value()
            && alg.signature_alg_id().as_ref() == signature_algorithm.value()
    });
    let mut any_supported = false;
    for alg in supported.by_ref() {
        any_supported = true;
        if alg
            .verify_signature(public_key, &message, signature)
            .is_ok()
        {
            return Ok(());
        }
    }
    if any_supported {
        Err("the signature is invalid".to_string())
    } else {
        Err("the signature algorithm or the issuer's key type is not supported".to_string())
    }
}

fn format_ip(bytes: &[u8]) -> Result<String, String> {
    match bytes.len() {
        4 => Ok(IpAddr::from(<[u8; 4]>::try_from(bytes).expect("4 bytes")).to_string()),
        16 => Ok(IpAddr::from(<[u8; 16]>::try_from(bytes).expect("16 bytes")).to_string()),
        n => Err(format!(
            "subjectAltName has an IP address of {n} bytes; it must be 4 or 16"
        )),
    }
}

/// RFC 5280's `notAfter` for a certificate without an expiry date, 9999-12-31T23:59:59Z, in
/// seconds since 1970. It is past the latest time [`jiff::Timestamp`] holds.
const NO_EXPIRY_UNIX_SECONDS: u64 = 253_402_300_799;

fn format_time(t: SystemTime) -> String {
    if t.duration_since(SystemTime::UNIX_EPOCH)
        .is_ok_and(|since| since.as_secs() == NO_EXPIRY_UNIX_SECONDS)
    {
        return "9999-12-31T23:59:59Z (no expiry date)".to_string();
    }
    jiff::Timestamp::try_from(t)
        .map(|ts| ts.to_string())
        .unwrap_or_else(|_| format!("{t:?}"))
}

/// One PEM block with LF line endings and 64-character lines. The line ending is set here, not
/// left to the `pem` crate's default (CRLF), so what tonic parses does not change with that
/// crate.
fn pem_encode(label: &str, der: &[u8]) -> String {
    pem::encode_config(
        &pem::Pem::new(label, der),
        pem::EncodeConfig::new().set_line_ending(pem::LineEnding::LF),
    )
}

#[cfg(test)]
mod tests;
