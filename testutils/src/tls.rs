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

//! Test-only X.509 issuance: a private ECDSA P-256 CA that signs server certificates.
//!
//! Built from `x509-cert` structures and `ring` signatures, both already in `Cargo.lock`, so
//! tests need no certificate tool and no new dependency. Certificates carry what rustls/webpki
//! clients check (v3, subjectAltName, basicConstraints, keyUsage, serverAuth extended key usage)
//! and nothing else. Never use these helpers outside tests: keys are generated per call and
//! written to plain files.

use std::net::IpAddr;
use std::str::FromStr as _;
use std::time::{Duration, SystemTime};

use base64::Engine as _;
use ring::rand::{SecureRandom as _, SystemRandom};
use ring::signature::{ECDSA_P256_SHA256_ASN1_SIGNING, EcdsaKeyPair, KeyPair as _};
use x509_cert::der::asn1::{BitString, Ia5String, ObjectIdentifier, OctetString, UtcTime};
use x509_cert::der::{Any, Encode as _};
use x509_cert::ext::Extension;
use x509_cert::ext::pkix::constraints::name::{GeneralSubtree, NameConstraints};
use x509_cert::ext::pkix::name::GeneralName;
use x509_cert::ext::pkix::{
    BasicConstraints, ExtendedKeyUsage, KeyUsage, KeyUsages, SubjectAltName,
};
use x509_cert::name::Name;
use x509_cert::serial_number::SerialNumber;
use x509_cert::spki::{AlgorithmIdentifierOwned, SubjectPublicKeyInfoOwned};
use x509_cert::time::{Time, Validity};
use x509_cert::{Certificate, TbsCertificate, Version};

const ID_EC_PUBLIC_KEY: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.10045.2.1");
const SECP256R1: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.10045.3.1.7");
const ECDSA_WITH_SHA256: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.10045.4.3.2");
const ID_KP_SERVER_AUTH: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.3.6.1.5.5.7.3.1");

/// A freshly generated ECDSA P-256 key pair.
pub struct TestKey {
    pkcs8: Vec<u8>,
    pair: EcdsaKeyPair,
}

impl TestKey {
    pub fn generate() -> Self {
        let rng = SystemRandom::new();
        let pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &rng)
            .expect("ECDSA P-256 key generation should succeed")
            .as_ref()
            .to_vec();
        let pair = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &pkcs8, &rng)
            .expect("a freshly generated PKCS#8 key should load");
        Self { pkcs8, pair }
    }

    /// The private key as a PKCS#8 `PRIVATE KEY` PEM block.
    pub fn pem(&self) -> String {
        pem_encode("PRIVATE KEY", &self.pkcs8)
    }

    fn spki(&self) -> SubjectPublicKeyInfoOwned {
        SubjectPublicKeyInfoOwned {
            algorithm: AlgorithmIdentifierOwned {
                oid: ID_EC_PUBLIC_KEY,
                parameters: Some(Any::encode_from(&SECP256R1).expect("curve OID should encode")),
            },
            subject_public_key: BitString::new(0, self.pair.public_key().as_ref().to_vec())
                .expect("public key bit string should encode"),
        }
    }

    fn sign(&self, tbs: TbsCertificate) -> Vec<u8> {
        let tbs_der = tbs.to_der().expect("TBSCertificate should encode");
        let signature = self
            .pair
            .sign(&SystemRandom::new(), &tbs_der)
            .expect("ECDSA signing should succeed");
        Certificate {
            tbs_certificate: tbs,
            signature_algorithm: ecdsa_sha256(),
            signature: BitString::new(0, signature.as_ref().to_vec())
                .expect("signature bit string should encode"),
        }
        .to_der()
        .expect("certificate should encode")
    }
}

/// What a server certificate issued by [`TestCa::issue`] contains.
#[derive(Clone, Debug)]
pub struct LeafSpec {
    pub dns_names: Vec<String>,
    pub ip_addresses: Vec<IpAddr>,
    pub not_before: SystemTime,
    pub not_after: SystemTime,
    /// Extended key usage OIDs; empty leaves the extension out. Defaults to serverAuth.
    pub extended_key_usage: Vec<ObjectIdentifier>,
}

impl LeafSpec {
    /// A certificate for `dns_names` and `ip_addresses`, valid from an hour ago for 30 days.
    pub fn new(dns_names: &[&str], ip_addresses: &[IpAddr]) -> Self {
        let now = SystemTime::now();
        Self {
            dns_names: dns_names.iter().map(|s| (*s).to_string()).collect(),
            ip_addresses: ip_addresses.to_vec(),
            not_before: now - Duration::from_secs(3600),
            not_after: now + Duration::from_secs(30 * 24 * 3600),
            extended_key_usage: vec![ID_KP_SERVER_AUTH],
        }
    }

    /// The same names with a different validity window.
    pub fn valid_between(mut self, not_before: SystemTime, not_after: SystemTime) -> Self {
        self.not_before = not_before;
        self.not_after = not_after;
        self
    }
}

/// A server certificate and its key.
pub struct TestLeaf {
    pub cert_der: Vec<u8>,
    pub key: TestKey,
}

impl TestLeaf {
    pub fn cert_pem(&self) -> String {
        pem_encode("CERTIFICATE", &self.cert_der)
    }

    pub fn key_pem(&self) -> String {
        self.key.pem()
    }
}

/// A private test certificate authority.
pub struct TestCa {
    key: TestKey,
    name: Name,
    cert_der: Vec<u8>,
}

impl TestCa {
    /// A self-signed CA named `CN=<common_name>`, valid from a day ago for ten years.
    pub fn new(common_name: &str) -> Self {
        let key = TestKey::generate();
        let name = Name::from_str(&format!("CN={common_name}")).expect("CA name should parse");
        let now = SystemTime::now();
        let extensions = vec![
            extension(
                &name,
                &BasicConstraints {
                    ca: true,
                    path_len_constraint: Some(0),
                },
            ),
            extension(
                &name,
                &KeyUsage(KeyUsages::KeyCertSign | KeyUsages::CRLSign),
            ),
        ];
        let tbs = tbs(
            &name,
            &name,
            key.spki(),
            now - Duration::from_secs(24 * 3600),
            now + Duration::from_secs(10 * 365 * 24 * 3600),
            extensions,
        );
        let cert_der = key.sign(tbs);
        Self {
            key,
            name,
            cert_der,
        }
    }

    pub fn cert_der(&self) -> &[u8] {
        &self.cert_der
    }

    pub fn cert_pem(&self) -> String {
        pem_encode("CERTIFICATE", &self.cert_der)
    }

    /// The CA's own private key, for tests that misuse the CA certificate as a server's.
    pub fn key_pem(&self) -> String {
        self.key.pem()
    }

    /// Issues a server certificate to a new key.
    pub fn issue(&self, spec: &LeafSpec) -> TestLeaf {
        let key = TestKey::generate();
        let subject = Name::from_str("CN=jj-server test").expect("leaf name should parse");
        let mut names = Vec::new();
        for dns in &spec.dns_names {
            names.push(GeneralName::DnsName(
                Ia5String::new(dns).expect("DNS name should be IA5"),
            ));
        }
        for ip in &spec.ip_addresses {
            let bytes = match ip {
                IpAddr::V4(v4) => v4.octets().to_vec(),
                IpAddr::V6(v6) => v6.octets().to_vec(),
            };
            names.push(GeneralName::IpAddress(
                OctetString::new(bytes).expect("IP octets should encode"),
            ));
        }
        let mut extensions = vec![
            extension(
                &subject,
                &BasicConstraints {
                    ca: false,
                    path_len_constraint: None,
                },
            ),
            extension(&subject, &KeyUsage(KeyUsages::DigitalSignature.into())),
        ];
        if !spec.extended_key_usage.is_empty() {
            extensions.push(extension(
                &subject,
                &ExtendedKeyUsage(spec.extended_key_usage.clone()),
            ));
        }
        if !names.is_empty() {
            extensions.push(extension(&subject, &SubjectAltName(names)));
        }
        let tbs = tbs(
            &self.name,
            &subject,
            key.spki(),
            spec.not_before,
            spec.not_after,
            extensions,
        );
        let cert_der = self.key.sign(tbs);
        TestLeaf { cert_der, key }
    }
}

/// What a CA certificate made by [`TestCa::self_signed`] or [`TestCa::issue_ca`] contains. The
/// fields can describe certificates that clients reject, for tests of chain validation.
#[derive(Clone, Debug)]
pub struct CaSpec {
    pub common_name: String,
    pub not_before: SystemTime,
    pub not_after: SystemTime,
    /// basicConstraints cA.
    pub ca: bool,
    /// basicConstraints pathLenConstraint.
    pub path_len: Option<u8>,
    /// Whether keyUsage includes keyCertSign (it always has cRLSign).
    pub key_cert_sign: bool,
    /// Extended key usage OIDs; empty leaves the extension out.
    pub extended_key_usage: Vec<ObjectIdentifier>,
    /// DNS names for a nameConstraints permittedSubtrees extension; empty leaves it out.
    pub permitted_dns_names: Vec<String>,
    /// Adds a critical extension with an OID nobody processes.
    pub unknown_critical_extension: bool,
}

impl CaSpec {
    /// A CA named `CN=<common_name>` with no path length limit, valid from a day ago for five
    /// years.
    pub fn new(common_name: &str) -> Self {
        let now = SystemTime::now();
        Self {
            common_name: common_name.to_string(),
            not_before: now - Duration::from_secs(24 * 3600),
            not_after: now + Duration::from_secs(5 * 365 * 24 * 3600),
            ca: true,
            path_len: None,
            key_cert_sign: true,
            extended_key_usage: Vec::new(),
            permitted_dns_names: Vec::new(),
            unknown_critical_extension: false,
        }
    }

    /// The same CA with a different validity window.
    pub fn valid_between(mut self, not_before: SystemTime, not_after: SystemTime) -> Self {
        self.not_before = not_before;
        self.not_after = not_after;
        self
    }
}

impl TestCa {
    /// A self-signed CA described by `spec`.
    pub fn self_signed(spec: &CaSpec) -> Self {
        let key = TestKey::generate();
        let name = ca_name(spec);
        let tbs = ca_tbs(spec, &name, &name, &key);
        let cert_der = key.sign(tbs);
        Self {
            key,
            name,
            cert_der,
        }
    }

    /// A CA described by `spec`, issued by this one: an intermediate.
    pub fn issue_ca(&self, spec: &CaSpec) -> Self {
        let key = TestKey::generate();
        let name = ca_name(spec);
        let tbs = ca_tbs(spec, &self.name, &name, &key);
        let cert_der = self.key.sign(tbs);
        Self {
            key,
            name,
            cert_der,
        }
    }
}

fn ca_name(spec: &CaSpec) -> Name {
    Name::from_str(&format!("CN={}", spec.common_name)).expect("CA name should parse")
}

fn ca_tbs(spec: &CaSpec, issuer: &Name, subject: &Name, key: &TestKey) -> TbsCertificate {
    let mut usages = KeyUsages::CRLSign.into();
    if spec.key_cert_sign {
        usages |= KeyUsages::KeyCertSign;
    }
    let mut extensions = vec![
        extension(
            subject,
            &BasicConstraints {
                ca: spec.ca,
                path_len_constraint: spec.path_len,
            },
        ),
        extension(subject, &KeyUsage(usages)),
    ];
    if !spec.extended_key_usage.is_empty() {
        extensions.push(extension(
            subject,
            &ExtendedKeyUsage(spec.extended_key_usage.clone()),
        ));
    }
    if !spec.permitted_dns_names.is_empty() {
        let subtrees = spec
            .permitted_dns_names
            .iter()
            .map(|dns| GeneralSubtree {
                base: GeneralName::DnsName(Ia5String::new(dns).expect("DNS name should be IA5")),
                minimum: 0,
                maximum: None,
            })
            .collect();
        extensions.push(extension(
            subject,
            &NameConstraints {
                permitted_subtrees: Some(subtrees),
                excluded_subtrees: None,
            },
        ));
    }
    if spec.unknown_critical_extension {
        extensions.push(Extension {
            // A private-enterprise arc no client processes.
            extn_id: ObjectIdentifier::new_unwrap("1.3.6.1.4.1.11129.999.1"),
            critical: true,
            extn_value: OctetString::new(vec![0x05, 0x00]).expect("NULL should encode"),
        });
    }
    tbs(
        issuer,
        subject,
        key.spki(),
        spec.not_before,
        spec.not_after,
        extensions,
    )
}

/// Encodes `der` as one PEM block with 64-character lines.
pub fn pem_encode(label: &str, der: &[u8]) -> String {
    let b64 = base64::engine::general_purpose::STANDARD.encode(der);
    let mut out = format!("-----BEGIN {label}-----\n");
    for chunk in b64.as_bytes().chunks(64) {
        out.push_str(std::str::from_utf8(chunk).expect("base64 is ASCII"));
        out.push('\n');
    }
    out.push_str(&format!("-----END {label}-----\n"));
    out
}

fn ecdsa_sha256() -> AlgorithmIdentifierOwned {
    AlgorithmIdentifierOwned {
        oid: ECDSA_WITH_SHA256,
        parameters: None,
    }
}

fn extension<T: x509_cert::ext::AsExtension>(subject: &Name, value: &T) -> Extension {
    value
        .to_extension(subject, &[])
        .expect("extension should encode")
}

fn time(t: SystemTime) -> Time {
    UtcTime::from_system_time(t)
        .map(Time::UtcTime)
        .or_else(|_| Time::try_from(t))
        .expect("certificate time should encode")
}

fn tbs(
    issuer: &Name,
    subject: &Name,
    spki: SubjectPublicKeyInfoOwned,
    not_before: SystemTime,
    not_after: SystemTime,
    extensions: Vec<Extension>,
) -> TbsCertificate {
    let mut serial = [0u8; 16];
    SystemRandom::new()
        .fill(&mut serial)
        .expect("random serial should generate");
    serial[0] = (serial[0] & 0x7f) | 0x01;
    TbsCertificate {
        version: Version::V3,
        serial_number: SerialNumber::new(&serial).expect("serial should encode"),
        signature: ecdsa_sha256(),
        issuer: issuer.clone(),
        validity: Validity {
            not_before: time(not_before),
            not_after: time(not_after),
        },
        subject: subject.clone(),
        subject_public_key_info: spki,
        issuer_unique_id: None,
        subject_unique_id: None,
        extensions: Some(extensions),
    }
}
