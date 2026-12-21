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

use std::net::{IpAddr, Ipv4Addr};
use std::time::{Duration, SystemTime};

use testutils::tls::{LeafSpec, TestCa, TestKey};

use super::*;

const LOCALHOST: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);
const DAY: Duration = Duration::from_secs(86_400);

fn localhost_leaf(ca: &TestCa) -> testutils::tls::TestLeaf {
    ca.issue(&LeafSpec::new(&["localhost"], &[LOCALHOST]))
}

fn load(cert_pem: &str, key_pem: &str) -> Result<ServerTlsIdentity, String> {
    ServerTlsIdentity::from_pem(cert_pem.as_bytes(), key_pem.as_bytes(), SystemTime::now())
}

#[test]
fn valid_pair_loads_with_names_and_validity() {
    let ca = TestCa::new("unit CA");
    let leaf = localhost_leaf(&ca);
    // The chain may carry the CA after the leaf.
    let chain = format!("{}{}", leaf.cert_pem(), ca.cert_pem());
    let identity = load(&chain, &leaf.key_pem()).expect("a matching, current pair should load");
    assert_eq!(identity.names(), ["localhost", "127.0.0.1"]);
    let now = SystemTime::now();
    assert!(identity.not_before() < now && now < identity.not_after());
    let (summary, warn) = identity.startup_summary(now);
    assert!(summary.contains("localhost, 127.0.0.1"), "{summary}");
    assert!(!warn, "30 days left should not warn");
    let (_, warn_soon) = identity.startup_summary(identity.not_after() - DAY);
    assert!(warn_soon, "one day left should warn");
    identity
        .tonic_config()
        .expect("tonic config should build from validated DER");
}

#[test]
fn expired_certificate_is_refused() {
    let ca = TestCa::new("unit CA");
    let now = SystemTime::now();
    let leaf = ca.issue(
        &LeafSpec::new(&["localhost"], &[LOCALHOST]).valid_between(now - 30 * DAY, now - DAY),
    );
    let err = load(&leaf.cert_pem(), &leaf.key_pem()).expect_err("expired must fail");
    assert!(err.contains("expired at"), "{err}");
}

#[test]
fn not_yet_valid_certificate_is_refused() {
    let ca = TestCa::new("unit CA");
    let now = SystemTime::now();
    let leaf = ca.issue(
        &LeafSpec::new(&["localhost"], &[LOCALHOST]).valid_between(now + DAY, now + 30 * DAY),
    );
    let err = load(&leaf.cert_pem(), &leaf.key_pem()).expect_err("future cert must fail");
    assert!(err.contains("not valid before"), "{err}");
}

#[test]
fn mismatched_key_is_refused() {
    let ca = TestCa::new("unit CA");
    let leaf = localhost_leaf(&ca);
    let other = TestKey::generate();
    let err = load(&leaf.cert_pem(), &other.pem()).expect_err("mismatched key must fail");
    assert!(
        err.contains("private key does not match the certificate"),
        "{err}"
    );
}

#[test]
fn key_file_must_hold_exactly_one_key() {
    let ca = TestCa::new("unit CA");
    let leaf = localhost_leaf(&ca);
    let two = format!("{}{}", leaf.key_pem(), TestKey::generate().pem());
    let err = load(&leaf.cert_pem(), &two).expect_err("two keys must fail");
    assert!(err.contains("exactly one"), "{err}");

    let err = load(&leaf.cert_pem(), &leaf.cert_pem()).expect_err("no key must fail");
    assert!(err.contains("contains no PRIVATE KEY"), "{err}");

    let err = load(&leaf.cert_pem(), "not pem at all").expect_err("garbage must fail");
    assert!(err.contains("contains no PRIVATE KEY"), "{err}");
}

#[test]
fn certificate_file_must_hold_a_certificate() {
    let ca = TestCa::new("unit CA");
    let leaf = localhost_leaf(&ca);
    let err = load(&leaf.key_pem(), &leaf.key_pem()).expect_err("no certificate must fail");
    assert!(err.contains("no CERTIFICATE block"), "{err}");

    let truncated = leaf.cert_pem().replace("-----END CERTIFICATE-----\n", "");
    assert!(load(&truncated, &leaf.key_pem()).is_err());
}

#[test]
fn certificate_without_subject_alt_name_is_refused() {
    let ca = TestCa::new("unit CA");
    let leaf = ca.issue(&LeafSpec::new(&[], &[]));
    let err = load(&leaf.cert_pem(), &leaf.key_pem()).expect_err("no SAN must fail");
    assert!(err.contains("subjectAltName"), "{err}");
}

#[test]
fn extended_key_usage_must_allow_server_auth_when_present() {
    let ca = TestCa::new("unit CA");
    let mut spec = LeafSpec::new(&["localhost"], &[LOCALHOST]);
    spec.extended_key_usage = vec![x509_cert::der::asn1::ObjectIdentifier::new_unwrap(
        "1.3.6.1.5.5.7.3.2",
    )];
    let client_only = ca.issue(&spec);
    let err = load(&client_only.cert_pem(), &client_only.key_pem())
        .expect_err("a clientAuth-only certificate must fail");
    assert!(err.contains("does not include serverAuth"), "{err}");

    spec.extended_key_usage.clear();
    let no_eku = ca.issue(&spec);
    load(&no_eku.cert_pem(), &no_eku.key_pem())
        .expect("a certificate without extendedKeyUsage is accepted, as webpki does");
}

#[test]
fn wildcard_names_follow_webpki_rules() {
    let ca = TestCa::new("unit CA");
    let wildcard = ca.issue(&LeafSpec::new(&["*.svc.example.com"], &[]));
    let identity =
        load(&wildcard.cert_pem(), &wildcard.key_pem()).expect("a leading wildcard label is valid");
    assert_eq!(identity.names(), ["*.svc.example.com"]);
}

/// A wildcard whose suffix nearly fills a DNS name, which clients accept, passes start-up too.
#[test]
fn a_long_wildcard_that_clients_accept_loads() {
    let ca = TestCa::new("unit CA");
    let suffix = ["a".repeat(61).as_str(); 4].join(".");
    let wildcard = format!("*.{suffix}");
    let leaf = ca.issue(&LeafSpec::new(&[&wildcard], &[]));
    let der = CertificateDer::from(leaf.cert_der.clone());
    let parsed = rustls::server::ParsedCertificate::try_from(&der).unwrap();
    let dialled = rustls::pki_types::ServerName::try_from(format!("a.{suffix}")).unwrap();
    rustls::client::verify_server_name(&parsed, &dialled).expect("a client accepts it");
    let identity = load(&leaf.cert_pem(), &leaf.key_pem()).expect("start-up should accept it");
    assert_eq!(identity.names(), [wildcard]);
}

#[test]
fn an_encrypted_key_is_named_as_such() {
    let ca = TestCa::new("unit CA");
    let leaf = localhost_leaf(&ca);
    let key = leaf.key_pem();
    let pkcs8 = key.replace("PRIVATE KEY", "ENCRYPTED PRIVATE KEY");
    let legacy = key.replace("PRIVATE KEY", "EC PRIVATE KEY").replace(
        "-----BEGIN EC PRIVATE KEY-----\n",
        "-----BEGIN EC PRIVATE KEY-----\nProc-Type: 4,ENCRYPTED\n\
         DEK-Info: AES-256-CBC,00112233445566778899AABBCCDDEEFF\n\n",
    );
    for encrypted in [&pkcs8, &legacy] {
        for pem in [encrypted.clone(), encrypted.replace('\n', "\r\n")] {
            let err = load(&leaf.cert_pem(), &pem).expect_err("encrypted");
            assert!(err.contains("the private key is encrypted"), "{err}");
        }
    }
}

#[test]
fn a_byte_order_mark_does_not_hide_the_first_block() {
    let ca = TestCa::new("unit CA");
    let leaf = localhost_leaf(&ca);
    let chain = format!("\u{feff}{}{}", leaf.cert_pem(), ca.cert_pem());
    let identity = load(&chain, &format!("\u{feff}{}", leaf.key_pem()))
        .expect("files that start with a byte order mark should load");
    assert_eq!(identity.chain.len(), 2);
    assert_eq!(identity.chain[0].as_ref(), leaf.cert_der.as_slice());
}

#[test]
fn a_certificate_without_an_expiry_date_is_reported_readably() {
    let ca = TestCa::new("unit CA");
    let now = SystemTime::now();
    let never = SystemTime::UNIX_EPOCH + Duration::from_secs(NO_EXPIRY_UNIX_SECONDS);
    let spec = LeafSpec::new(&["localhost"], &[LOCALHOST]).valid_between(now - DAY, never);
    let leaf = ca.issue(&spec);
    let identity = load(&leaf.cert_pem(), &leaf.key_pem()).expect("no expiry date is valid");
    let (summary, warn) = identity.startup_summary(now);
    assert!(
        summary.contains("valid until 9999-12-31T23:59:59Z (no expiry date)"),
        "{summary}"
    );
    assert!(!warn);
}

/// webpki matches a wildcard only with two or more labels after `*.`, and never matches a name
/// written with a trailing dot. A certificate with only such names fails start-up; next to a
/// usable name they are reported and change nothing.
#[test]
fn a_certificate_needs_one_name_that_clients_accept() {
    let ca = TestCa::new("unit CA");
    for name in [
        "*.internal",
        "jj.example.com.",
        "bad name!.example",
        "foo.*.example.com",
    ] {
        let leaf = ca.issue(&LeafSpec::new(&[name], &[]));
        let err = load(&leaf.cert_pem(), &leaf.key_pem()).expect_err(name);
        assert!(err.contains("no client accepts any name"), "{name}: {err}");

        // The bad name first, so that one that stopped the search would hide the others.
        let mixed = ca.issue(&LeafSpec::new(&[name, "localhost"], &[LOCALHOST]));
        let identity = load(&mixed.cert_pem(), &mixed.key_pem()).expect(name);
        assert_eq!(identity.names(), ["localhost", "127.0.0.1"], "{name}");
        assert_eq!(identity.unusable_names(), [name]);
    }
    // The control: two labels after the wildcard, and a single-label name, are accepted.
    for name in ["*.example.com", "localhost"] {
        let leaf = ca.issue(&LeafSpec::new(&[name], &[]));
        let identity = load(&leaf.cert_pem(), &leaf.key_pem()).expect(name);
        assert!(identity.unusable_names().is_empty(), "{name}");
    }
}

/// The PEM parser's own messages quote its input: for a key whose line breaks were lost, the
/// whole key. Neither file's content may appear in the error.
#[test]
fn pem_errors_do_not_quote_the_files() {
    let ca = TestCa::new("unit CA");
    let leaf = localhost_leaf(&ca);
    let (cert, key) = (leaf.cert_pem(), leaf.key_pem());
    let base64_lines = |pem: &str| -> Vec<String> {
        pem.lines()
            .filter(|l| !l.starts_with("-----"))
            .map(str::to_owned)
            .collect()
    };

    for (cert_pem, key_pem, file, secret) in [
        (
            cert.clone(),
            key.replace('\n', " "),
            "the key file",
            key.clone(),
        ),
        (
            cert.replace('\n', " "),
            key.clone(),
            "the certificate file",
            cert.clone(),
        ),
        (
            cert.clone(),
            key.replace("-----END", "-----FIN"),
            "the key file",
            key.clone(),
        ),
    ] {
        let err = load(&cert_pem, &key_pem).expect_err(file);
        assert!(err.contains(&format!("{file} is not valid PEM")), "{err}");
        assert!(!err.contains('['), "a byte list in {err}");
        for line in base64_lines(&secret) {
            for chunk in line.as_bytes().as_chunks::<12>().0 {
                let chunk = std::str::from_utf8(chunk).expect("base64 is ASCII");
                assert!(!err.contains(chunk), "{file} content in {err}");
            }
        }
    }
}

#[test]
fn ca_certificate_as_server_certificate_is_refused() {
    let ca = TestCa::new("unit CA");
    let err = load(&ca.cert_pem(), &ca.key_pem()).expect_err("a CA leaf must fail");
    assert!(err.contains("CA certificate"), "{err}");
}

/// A root, an intermediate under it, and a localhost certificate the intermediate issued.
struct Chain {
    root: TestCa,
    intermediate: TestCa,
    leaf: testutils::tls::TestLeaf,
}

impl Chain {
    fn new(root: testutils::tls::CaSpec, intermediate: testutils::tls::CaSpec) -> Self {
        let root = TestCa::self_signed(&root);
        let intermediate = root.issue_ca(&intermediate);
        let leaf = localhost_leaf(&intermediate);
        Self {
            root,
            intermediate,
            leaf,
        }
    }

    fn default() -> Self {
        Self::new(ca_spec("unit root"), ca_spec("unit intermediate"))
    }

    fn load(&self, certs: &[&[u8]]) -> Result<ServerTlsIdentity, String> {
        let pem: String = certs
            .iter()
            .map(|der| testutils::tls::pem_encode("CERTIFICATE", der))
            .collect();
        load(&pem, &self.leaf.key_pem())
    }
}

fn ca_spec(common_name: &str) -> testutils::tls::CaSpec {
    testutils::tls::CaSpec::new(common_name)
}

#[test]
fn chain_with_intermediate_loads_and_reports_its_earliest_expiry() {
    let now = SystemTime::now();
    let chain = Chain::new(
        ca_spec("unit root"),
        ca_spec("unit intermediate").valid_between(now - DAY / 144, now + 10 * DAY),
    );
    let (leaf, intermediate, root) = (
        chain.leaf.cert_der.as_slice(),
        chain.intermediate.cert_der(),
        chain.root.cert_der(),
    );
    for certs in [&[leaf, intermediate][..], &[leaf, intermediate, root][..]] {
        let identity = chain
            .load(certs)
            .expect("an ordered, current chain should load");
        // The intermediate expires in 10 days, before the 30-day server certificate.
        let left = identity.not_after().duration_since(now).unwrap();
        assert!(9 * DAY < left && left <= 10 * DAY, "{left:?}");
        // It is also the last to become valid: the server certificate did so an hour ago, the
        // root a day ago.
        let since = now.duration_since(identity.not_before()).unwrap();
        assert!(since < Duration::from_secs(1800), "{since:?}");
        let (_, warn) = identity.startup_summary(now);
        assert!(warn, "10 days left in the chain should warn");
        identity.tonic_config().expect("tonic config should build");
    }
}

#[test]
fn chain_out_of_order_is_refused() {
    let chain = Chain::default();
    let err = chain
        .load(&[
            &chain.leaf.cert_der,
            chain.root.cert_der(),
            chain.intermediate.cert_der(),
        ])
        .expect_err("the root before the intermediate must fail");
    assert!(
        err.contains("is issued by \"CN=unit intermediate\"")
            && err.contains("next certificate in the file is \"CN=unit root\""),
        "{err}"
    );
}

#[test]
fn expired_or_not_yet_valid_chain_certificates_are_refused() {
    let now = SystemTime::now();
    let expired = Chain::new(
        ca_spec("unit root"),
        ca_spec("unit intermediate").valid_between(now - 30 * DAY, now - DAY),
    );
    let err = expired
        .load(&[&expired.leaf.cert_der, expired.intermediate.cert_der()])
        .expect_err("an expired intermediate must fail");
    assert!(
        err.contains("certificate 2 in the chain (CN=unit intermediate) expired at"),
        "{err}"
    );

    let future = Chain::new(
        ca_spec("unit root"),
        ca_spec("unit intermediate").valid_between(now + DAY, now + 30 * DAY),
    );
    let err = future
        .load(&[&future.leaf.cert_der, future.intermediate.cert_der()])
        .expect_err("a not yet valid intermediate must fail");
    assert!(
        err.contains("certificate 2 in the chain (CN=unit intermediate) is not valid before"),
        "{err}"
    );

    // The last certificate is checked too, though clients treat it as a trust anchor.
    let old_root = Chain::new(
        ca_spec("unit root").valid_between(now - 30 * DAY, now - DAY),
        ca_spec("unit intermediate"),
    );
    let err = old_root
        .load(&[
            &old_root.leaf.cert_der,
            old_root.intermediate.cert_der(),
            old_root.root.cert_der(),
        ])
        .expect_err("an expired root in the file must fail");
    assert!(
        err.contains("certificate 3 in the chain (CN=unit root) expired at"),
        "{err}"
    );
}

#[test]
fn unrelated_intermediate_is_refused() {
    let chain = Chain::default();
    let unrelated = TestCa::self_signed(&ca_spec("unrelated CA"));
    let err = chain
        .load(&[&chain.leaf.cert_der, unrelated.cert_der()])
        .expect_err("an intermediate that did not issue the leaf must fail");
    assert!(
        err.contains("list each certificate's issuer right after it"),
        "{err}"
    );

    // Same name, other key: only the signature tells them apart.
    let impostor = chain.root.issue_ca(&ca_spec("unit intermediate"));
    let err = chain
        .load(&[&chain.leaf.cert_der, impostor.cert_der()])
        .expect_err("an intermediate with the right name and another key must fail");
    assert!(
        err.contains("the signature on the end-entity certificate does not verify"),
        "{err}"
    );

    let garbage = chain.load(&[&chain.leaf.cert_der, b"not a certificate"]);
    let err = garbage.expect_err("an unparsable chain certificate must fail");
    assert!(
        err.contains("certificate 2 in the chain does not parse"),
        "{err}"
    );
}

#[test]
fn chain_certificates_must_be_able_to_issue() {
    // Each case is the last certificate in the file, which only this check covers: webpki takes
    // the last certificate as the trust anchor and checks none of its extensions.
    let cases: [(fn(&mut testutils::tls::CaSpec), &str); 4] = [
        (|s| s.ca = false, "is not a CA certificate"),
        (
            |s| s.key_cert_sign = false,
            "keyUsage extension without keyCertSign",
        ),
        (
            |s| s.extended_key_usage = vec![ObjectIdentifier::new_unwrap("1.3.6.1.5.5.7.3.2")],
            "extendedKeyUsage that does not include serverAuth",
        ),
        (
            |s| s.unknown_critical_extension = true,
            "critical extension 1.3.6.1.4.1.11129.999.1",
        ),
    ];
    for (mutate, expected) in cases {
        let mut spec = ca_spec("unit intermediate");
        mutate(&mut spec);
        let chain = Chain::new(ca_spec("unit root"), spec);
        let err = chain
            .load(&[&chain.leaf.cert_der, chain.intermediate.cert_der()])
            .expect_err(expected);
        assert!(
            err.contains("certificate 2 in the chain (CN=unit intermediate)")
                && err.contains(expected),
            "{err}"
        );
    }

    let mut server_auth = ca_spec("unit intermediate");
    server_auth.extended_key_usage = vec![ID_KP_SERVER_AUTH];
    let chain = Chain::new(ca_spec("unit root"), server_auth);
    chain
        .load(&[&chain.leaf.cert_der, chain.intermediate.cert_der()])
        .expect("an intermediate limited to serverAuth may issue server certificates");
}

#[test]
fn chain_path_length_and_name_constraints_are_enforced() {
    let mut root = ca_spec("unit root");
    root.path_len = Some(0);
    let chain = Chain::new(root, ca_spec("unit intermediate"));
    let err = chain
        .load(&[
            &chain.leaf.cert_der,
            chain.intermediate.cert_der(),
            chain.root.cert_der(),
        ])
        .expect_err("a root with pathLenConstraint 0 cannot have an intermediate");
    assert!(
        err.contains("certificate 3 in the chain (CN=unit root) allows 0 CA certificate(s)"),
        "{err}"
    );

    let mut constrained = ca_spec("unit intermediate");
    constrained.permitted_dns_names = vec!["svc.example.com".to_string()];
    let chain = Chain::new(ca_spec("unit root"), constrained);
    let err = chain
        .load(&[
            &chain.leaf.cert_der,
            chain.intermediate.cert_der(),
            chain.root.cert_der(),
        ])
        .expect_err("a localhost certificate under a CA constrained to svc.example.com must fail");
    assert!(
        err.contains("the certificate chain does not verify"),
        "{err}"
    );
}

#[test]
fn pem_encoding_round_trips_with_lf_line_endings() {
    let ca = TestCa::new("unit CA");
    let leaf = localhost_leaf(&ca);
    let pem = pem_encode("CERTIFICATE", &leaf.cert_der);
    // Pinned byte for byte: what `tonic_config` hands to tonic.
    assert_eq!(
        pem,
        testutils::tls::pem_encode("CERTIFICATE", &leaf.cert_der)
    );
    assert!(!pem.contains('\r'), "{pem:?}");
    assert!(pem.lines().all(|line| line.len() <= 64), "{pem}");
    // tonic parses PEM with rustls-pki-types, as here.
    let parsed = CertificateDer::pem_slice_iter(pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .expect("the encoding should parse");
    assert_eq!(parsed.len(), 1);
    assert_eq!(parsed[0].as_ref(), leaf.cert_der.as_slice());
    let key = single_private_key(leaf.key_pem().as_bytes()).expect("one key");
    let PrivateKeyDer::Pkcs8(pkcs8) = &key else {
        panic!("test keys are PKCS#8");
    };
    let key_pem = pem_encode("PRIVATE KEY", pkcs8.secret_pkcs8_der());
    assert_eq!(
        single_private_key(key_pem.as_bytes())
            .expect("the key encoding should parse")
            .secret_der(),
        key.secret_der()
    );

    // Files written with CRLF line endings load the same.
    let crlf = |pem: &str| pem.replace('\n', "\r\n");
    let identity =
        load(&crlf(&leaf.cert_pem()), &crlf(&leaf.key_pem())).expect("CRLF PEM files should load");
    assert_eq!(identity.chain[0].as_ref(), leaf.cert_der.as_slice());
}

#[test]
fn files_are_bounded_regular_files() {
    let dir = tempfile::tempdir().expect("tempdir");
    let ca = TestCa::new("unit CA");
    let leaf = localhost_leaf(&ca);
    let cert = dir.path().join("cert.pem");
    let key = dir.path().join("key.pem");
    std::fs::write(&cert, leaf.cert_pem()).expect("write cert");
    std::fs::write(&key, leaf.key_pem()).expect("write key");
    ServerTlsIdentity::load(&cert, &key, SystemTime::now()).expect("files should load");

    let missing = dir.path().join("missing.pem");
    let err = ServerTlsIdentity::load(&missing, &key, SystemTime::now()).expect_err("missing");
    assert!(err.contains("cannot read --tls-cert"), "{err}");

    let err = ServerTlsIdentity::load(&cert, dir.path(), SystemTime::now()).expect_err("dir");
    assert!(
        err.contains("--tls-key") && err.contains("not a regular file"),
        "{err}"
    );

    let big = dir.path().join("big.pem");
    let mut content = leaf.cert_pem().into_bytes();
    content.resize(MAX_TLS_FILE_BYTES as usize + 1, b'\n');
    std::fs::write(&big, content).expect("write big");
    let err = ServerTlsIdentity::load(&big, &key, SystemTime::now()).expect_err("big");
    assert!(err.contains("larger than"), "{err}");

    // A FIFO with no writer would block `open` forever; it must be refused before opening.
    #[cfg(unix)]
    {
        let fifo = dir.path().join("fifo");
        let status = std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .expect("run mkfifo");
        assert!(status.success(), "mkfifo failed: {status}");
        let err = ServerTlsIdentity::load(&cert, &fifo, SystemTime::now()).expect_err("fifo");
        assert!(err.contains("not a regular file"), "{err}");
    }
}
