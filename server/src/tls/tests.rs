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

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::{Duration, SystemTime};

use futures::StreamExt as _;
use testutils::tls::{LeafSpec, TestCa, TestKey};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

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

#[test]
fn plaintext_listener_rule() {
    let public: Vec<SocketAddr> = vec!["0.0.0.0:8080".parse().unwrap()];
    let loopback: Vec<SocketAddr> = vec![
        "127.0.0.1:8080".parse().unwrap(),
        "[::1]:8080".parse().unwrap(),
    ];
    let mixed: Vec<SocketAddr> = vec![
        "127.0.0.1:8080".parse().unwrap(),
        "10.0.0.1:8080".parse().unwrap(),
    ];
    use PlaintextListenerRule::{Refuse, Warn};

    for rule in [Warn, Refuse] {
        // TLS, no auth, or loopback only: nothing to say.
        assert_eq!(
            check_listener_transport(&public, true, true, false, rule),
            Ok(None)
        );
        assert_eq!(
            check_listener_transport(&public, false, false, false, rule),
            Ok(None)
        );
        assert_eq!(
            check_listener_transport(&loopback, true, false, false, rule),
            Ok(None)
        );
        // The explicit flag always starts, with a warning.
        let warning = check_listener_transport(&public, true, false, true, rule)
            .expect("the flag must allow plaintext")
            .expect("the flag must still warn");
        assert!(
            warning.contains("--insecure-plaintext-listener"),
            "{warning}"
        );
    }
    // Legacy flags: warn and start.
    for addrs in [&public, &mixed] {
        let warning = check_listener_transport(addrs, true, false, false, Warn)
            .expect("legacy mode must start")
            .expect("legacy mode must warn");
        assert!(warning.contains("--tls-cert"), "{warning}");
    }
    // Config mode: refuse.
    for addrs in [&public, &mixed] {
        let err = check_listener_transport(addrs, true, false, false, Refuse)
            .expect_err("config mode must refuse plaintext");
        assert!(err.contains("refusing to serve plaintext"), "{err}");
    }
}

#[tokio::test(start_paused = true)]
async fn handshake_deadline_fails_stalled_io_while_armed() {
    let (server_side, _client_side) = tokio::io::duplex(64);
    let mut guarded = HandshakeDeadline::new(server_side, Duration::from_secs(10));
    let mut buf = [0u8; 8];
    let started = tokio::time::Instant::now();
    // The outer timeout turns a missing deadline into a failure instead of a hang.
    let err = tokio::time::timeout(Duration::from_secs(60), guarded.read(&mut buf))
        .await
        .expect("the handshake deadline must fire before 60 s")
        .expect_err("a stalled handshake must fail");
    assert_eq!(err.kind(), io::ErrorKind::ConnectionAborted);
    assert_eq!(started.elapsed(), Duration::from_secs(10));
}

/// A stream whose peer takes nothing: no write or flush on it ever finishes.
struct StalledWrites;

impl AsyncWrite for StalledWrites {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Poll::Pending
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Poll::Pending
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Pending
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Pending
    }
}

#[tokio::test(start_paused = true)]
async fn handshake_deadline_fails_stalled_writes_and_flushes() {
    let guarded = || HandshakeDeadline::new(StalledWrites, Duration::from_secs(10));
    let limit = Duration::from_secs(60);
    let (mut write, mut vectored, mut flush) = (guarded(), guarded(), guarded());
    let bufs = [io::IoSlice::new(b"x")];
    for (what, result) in [
        (
            "write",
            tokio::time::timeout(limit, write.write(b"x"))
                .await
                .map(|r| r.map(drop)),
        ),
        (
            "vectored write",
            tokio::time::timeout(limit, vectored.write_vectored(&bufs))
                .await
                .map(|r| r.map(drop)),
        ),
        ("flush", tokio::time::timeout(limit, flush.flush()).await),
    ] {
        let err = result
            .unwrap_or_else(|_| panic!("the deadline did not end a stalled {what}"))
            .expect_err(what);
        assert_eq!(err.kind(), io::ErrorKind::ConnectionAborted, "{what}");
    }
}

/// Alerts watch the failure counter, so it must not move for a timeout, which has a counter of
/// its own, or for a connection that closes after its handshake.
#[tokio::test(start_paused = true)]
async fn only_failed_handshakes_count_as_failed() {
    let counters = HandshakeCounters::default();
    let limiter = HandshakeLimiter::new(2, Duration::from_secs(5), counters.clone());
    let mut buf = [0u8; 1];
    // The peer sends a byte, then stalls.
    let (io, mut peer) = tokio::io::duplex(8);
    let mut stalled = limiter.admit(io, false).unwrap();
    peer.write_all(b"x").await.unwrap();
    stalled.read_exact(&mut buf).await.unwrap();
    stalled.read(&mut buf).await.expect_err("the deadline");
    drop(stalled);
    assert_eq!(counters.timed_out.load(Ordering::Relaxed), 1);
    assert_eq!(counters.failed.load(Ordering::Relaxed), 0);

    let (io, mut peer) = tokio::io::duplex(8);
    let mut finished = limiter.admit(io, false).unwrap();
    peer.write_all(b"x").await.unwrap();
    finished.read_exact(&mut buf).await.unwrap();
    finished.connect_info();
    drop(finished);
    assert_eq!(counters.failed.load(Ordering::Relaxed), 0);
}

#[tokio::test(start_paused = true)]
async fn handshake_deadline_is_disarmed_by_connect_info() {
    let (server_side, mut client_side) = tokio::io::duplex(64);
    let mut guarded = HandshakeDeadline::new(server_side, Duration::from_secs(10));
    guarded.connect_info();
    let mut buf = [0u8; 8];
    assert!(
        tokio::time::timeout(Duration::from_secs(60), guarded.read(&mut buf))
            .await
            .is_err(),
        "an established connection must not hit the handshake deadline"
    );
    client_side.write_all(b"ok").await.unwrap();
    assert_eq!(guarded.read(&mut buf).await.unwrap(), 2);
}

/// I/O that fails every call with one error kind.
struct FailingIo(io::ErrorKind);

impl Connected for FailingIo {
    type ConnectInfo = ();
    fn connect_info(&self) {}
}

impl AsyncRead for FailingIo {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Poll::Ready(Err(io::Error::from(self.0)))
    }
}

impl AsyncWrite for FailingIo {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Poll::Ready(Err(io::Error::from(self.0)))
    }
    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Err(io::Error::from(self.0)))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Err(io::Error::from(self.0)))
    }
}

#[tokio::test]
async fn handshake_errors_are_aborts_until_connected() {
    let mut buf = [0u8; 8];
    for kind in [
        io::ErrorKind::TimedOut,
        io::ErrorKind::HostUnreachable,
        io::ErrorKind::NotConnected,
        io::ErrorKind::Other,
    ] {
        let mut guarded = HandshakeDeadline::new(FailingIo(kind), Duration::from_secs(10));
        let err = guarded.read(&mut buf).await.expect_err("read fails");
        assert_eq!(err.kind(), io::ErrorKind::ConnectionAborted, "{kind:?}");
        let err = guarded.write(b"x").await.expect_err("write fails");
        assert_eq!(err.kind(), io::ErrorKind::ConnectionAborted, "{kind:?}");

        guarded.connect_info();
        let err = guarded.read(&mut buf).await.expect_err("read fails");
        assert_eq!(err.kind(), kind, "after the handshake errors pass through");
    }
}

/// One accepted connection: either a real socket or one whose I/O fails with `TimedOut`.
enum TestIo {
    Tcp(tokio::net::TcpStream),
    TimesOut(FailingIo),
}

impl Connected for TestIo {
    type ConnectInfo = ();
    fn connect_info(&self) {}
}

impl AsyncRead for TestIo {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            TestIo::Tcp(s) => Pin::new(s).poll_read(cx, buf),
            TestIo::TimesOut(f) => Pin::new(f).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for TestIo {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            TestIo::Tcp(s) => Pin::new(s).poll_write(cx, buf),
            TestIo::TimesOut(f) => Pin::new(f).poll_write(cx, buf),
        }
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            TestIo::Tcp(s) => Pin::new(s).poll_flush(cx),
            TestIo::TimesOut(f) => Pin::new(f).poll_flush(cx),
        }
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            TestIo::Tcp(s) => Pin::new(s).poll_shutdown(cx),
            TestIo::TimesOut(f) => Pin::new(f).poll_shutdown(cx),
        }
    }
}

fn limiter(max_pending: usize, timeout: Duration) -> HandshakeLimiter {
    HandshakeLimiter::new(max_pending, timeout, HandshakeCounters::default())
}

/// A finished TLS handshake with `addr`, trusting `ca`, offering `h2`.
async fn tls_client(
    addr: SocketAddr,
    ca: &TestCa,
) -> tokio_rustls::client::TlsStream<tokio::net::TcpStream> {
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(CertificateDer::from(ca.cert_der().to_vec()))
        .unwrap();
    let mut config = rustls::ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"h2".to_vec()];
    let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    tokio_rustls::TlsConnector::from(Arc::new(config))
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .expect("handshake with the CA-issued certificate")
}

/// Sends the HTTP/2 preface and an empty SETTINGS frame; the server must answer SETTINGS.
async fn assert_h2_answers(tls: &mut tokio_rustls::client::TlsStream<tokio::net::TcpStream>) {
    tls.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\x00\x00\x00\x04\x00\x00\x00\x00\x00")
        .await
        .expect("the connection must accept writes");
    let mut frame = [0u8; 9];
    tokio::time::timeout(Duration::from_secs(5), tls.read_exact(&mut frame))
        .await
        .expect("the server should answer")
        .expect("the connection must be open");
    assert_eq!(frame[3], 0x4, "the server's first HTTP/2 frame is SETTINGS");
    // Consume the payload so later reads start at a frame boundary.
    let len = u32::from_be_bytes([0, frame[0], frame[1], frame[2]]) as usize;
    let mut payload = vec![0u8; len];
    tls.read_exact(&mut payload)
        .await
        .expect("SETTINGS payload");
}

/// Sends an HTTP/2 PING and reads frames until its ACK; the connection must be served.
async fn assert_h2_pings(tls: &mut tokio_rustls::client::TlsStream<tokio::net::TcpStream>) {
    tls.write_all(b"\x00\x00\x08\x06\x00\x00\x00\x00\x00pingpong")
        .await
        .expect("the connection must accept writes");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let mut header = [0u8; 9];
            tls.read_exact(&mut header)
                .await
                .expect("the connection must be open");
            let len = u32::from_be_bytes([0, header[0], header[1], header[2]]) as usize;
            let mut payload = vec![0u8; len];
            tls.read_exact(&mut payload).await.expect("frame payload");
            if header[3] == 0x6 && header[4] & 0x1 == 0x1 {
                assert_eq!(payload, b"pingpong");
                return;
            }
        }
    })
    .await
    .expect("the server should answer the PING");
}

/// `true` when the peer closed `stream` within `within`; `false` when it is still open.
async fn closed_within(stream: &mut tokio::net::TcpStream, within: Duration) -> bool {
    let mut buf = [0u8; 16];
    match tokio::time::timeout(within, stream.read(&mut buf)).await {
        Ok(Ok(0)) | Ok(Err(_)) => true,
        Ok(Ok(_)) => panic!("the server must send nothing before a ClientHello"),
        Err(_) => false,
    }
}

#[test]
fn limiter_admits_up_to_the_cap_and_frees_slots() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let _guard = runtime.enter();
    let counters = HandshakeCounters::default();
    let limiter = HandshakeLimiter::new(2, Duration::from_secs(10), counters.clone());
    let first = limiter
        .admit(tokio::io::duplex(8).0, false)
        .expect("slot 1");
    let second = limiter
        .admit(tokio::io::duplex(8).0, false)
        .expect("slot 2");
    assert!(
        limiter.admit(tokio::io::duplex(8).0, false).is_none(),
        "the third outside handshake is over the cap"
    );
    assert_eq!(counters.dropped.load(Ordering::Relaxed), 1);
    // A loopback peer gets the one reserved slot, and only one.
    let reserved = limiter
        .admit(tokio::io::duplex(8).0, true)
        .expect("the reserved loopback slot");
    assert!(
        limiter.admit(tokio::io::duplex(8).0, true).is_none(),
        "the reserve holds one slot"
    );
    assert_eq!(counters.dropped.load(Ordering::Relaxed), 2);
    // Every slot in use is pending, the reserved one included; refused connections are not.
    assert_eq!(counters.pending.load(Ordering::Relaxed), 3);
    // The reserved slot is counted apart, so regular slots in use read `pending - reserved`.
    assert_eq!(counters.reserved.load(Ordering::Relaxed), 1);
    // A finished handshake frees its slot.
    first.connect_info();
    assert_eq!(limiter.available(), 1);
    assert_eq!(counters.pending.load(Ordering::Relaxed), 2);
    // So does a dropped connection.
    drop(second);
    assert_eq!(limiter.available(), 2);
    assert_eq!(counters.pending.load(Ordering::Relaxed), 1);
    assert_eq!(counters.reserved.load(Ordering::Relaxed), 1);
    drop(reserved);
    assert_eq!(counters.pending.load(Ordering::Relaxed), 0);
    assert_eq!(counters.reserved.load(Ordering::Relaxed), 0);
    // Dropping a connection whose handshake finished does not count it out twice.
    drop(first);
    assert_eq!(counters.pending.load(Ordering::Relaxed), 0);
    assert!(limiter.admit(tokio::io::duplex(8).0, true).is_some());
}

/// Appends everything written to a shared buffer, for capturing log output.
#[derive(Clone, Default)]
struct LogBuffer(Arc<std::sync::Mutex<Vec<u8>>>);

impl io::Write for LogBuffer {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn refused_connections_log_one_warning_per_interval() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let _guard = runtime.enter();
    let log = LogBuffer::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    let limiter = limiter(1, Duration::from_secs(10));
    tracing::subscriber::with_default(subscriber, || {
        let _held = limiter.admit(tokio::io::duplex(8).0, false).expect("slot");
        for _ in 0..3 {
            assert!(limiter.admit(tokio::io::duplex(8).0, false).is_none());
        }
    });
    let text = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
    assert_eq!(
        text.matches("every TLS handshake slot").count(),
        1,
        "three refusals inside one interval log one warning: {text}"
    );
    assert!(
        text.contains("WARN") && text.contains("refused=1"),
        "{text}"
    );
}

#[test]
fn refusal_warnings_are_rate_limited() {
    let start = std::time::Instant::now();
    let warnings = DropWarnings::new(start);
    // The first refusal warns at once.
    assert_eq!(warnings.record(start), Some(1));
    // Refusals inside the interval are counted, not logged.
    for i in 1..=5 {
        assert_eq!(
            warnings.record(start + Duration::from_millis(i * 1000)),
            None
        );
    }
    // The next warning after the interval reports every refusal since the last one.
    assert_eq!(warnings.record(start + DROP_WARNING_INTERVAL), Some(6));
    assert_eq!(
        warnings.record(start + DROP_WARNING_INTERVAL + Duration::from_secs(1)),
        None
    );
    assert_eq!(
        warnings.record(start + 2 * DROP_WARNING_INTERVAL + Duration::from_secs(1)),
        Some(2)
    );
}

#[test]
fn loopback_peers_are_recognised() {
    for ip in ["127.0.0.1", "127.1.2.3", "::1", "::ffff:127.0.0.1"] {
        assert!(is_loopback_peer(ip.parse().unwrap()), "{ip}");
    }
    for ip in ["10.0.0.1", "0.0.0.0", "::", "::ffff:10.0.0.1", "fe80::1"] {
        assert!(!is_loopback_peer(ip.parse().unwrap()), "{ip}");
    }
    // A listener bound to a specific address sees the self-check come from that address.
    let pod: IpAddr = "10.0.0.7".parse().unwrap();
    assert!(is_local_peer(pod, pod));
    assert!(is_local_peer("127.0.0.1".parse().unwrap(), pod));
    assert!(!is_local_peer("10.0.0.8".parse().unwrap(), pod));
}

#[tokio::test(start_paused = true)]
async fn handshake_timeouts_are_counted_once() {
    let counters = HandshakeCounters::default();
    let limiter = HandshakeLimiter::new(2, Duration::from_secs(5), counters.clone());
    let (client, _server_end) = tokio::io::duplex(8);
    let mut guarded = limiter.admit(client, false).unwrap();
    let mut buf = [0u8; 1];
    let err = tokio::time::timeout(Duration::from_secs(60), guarded.read(&mut buf))
        .await
        .expect("the deadline must end the read")
        .expect_err("the deadline must fail the read");
    assert_eq!(err.kind(), io::ErrorKind::ConnectionAborted);
    let _ = guarded.read(&mut buf).await;
    assert_eq!(counters.timed_out.load(Ordering::Relaxed), 1);
    // A finished handshake is never counted.
    let (client, _server_end) = tokio::io::duplex(8);
    let finished = limiter.admit(client, false).unwrap();
    finished.connect_info();
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(counters.timed_out.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn failed_handshakes_are_counted_and_silent_closes_are_not() {
    let ca = TestCa::new("unit CA");
    let leaf = localhost_leaf(&ca);
    let identity = load(&leaf.cert_pem(), &leaf.key_pem()).unwrap();
    let counters = HandshakeCounters::default();
    let limiter = HandshakeLimiter::new(8, Duration::from_secs(30), counters.clone());
    let (addr, _server) = serve_tls(&identity, None, limiter).await;
    let failed = || counters.failed.load(Ordering::Relaxed);
    let settled = || async {
        // Every handshake has ended, so every one that failed is counted.
        let ended = async {
            while counters.pending.load(Ordering::Relaxed) > 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(5), ended)
            .await
            .expect("every handshake should give its slot back");
    };

    // A finished handshake, and a TCP probe that closes without a byte.
    let mut established = tls_client(addr, &ca).await;
    assert_h2_answers(&mut established).await;
    drop(tokio::net::TcpStream::connect(addr).await.unwrap());
    tokio::time::sleep(Duration::from_millis(100)).await;
    settled().await;
    assert_eq!(failed(), 0);

    // Plaintext on the TLS port.
    let mut plain = tokio::net::TcpStream::connect(addr).await.unwrap();
    plain.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
    assert!(closed_after_reply(&mut plain).await);
    settled().await;
    assert_eq!(failed(), 1);

    // A client that does not trust the certificate.
    let other = TestCa::new("other CA");
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(CertificateDer::from(other.cert_der().to_vec()))
        .unwrap();
    let config = rustls::ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    tokio_rustls::TlsConnector::from(Arc::new(config))
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .expect_err("the client must refuse the certificate");
    let started = std::time::Instant::now();
    while failed() < 2 {
        assert!(started.elapsed() < Duration::from_secs(5), "not counted");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    drop(established);
}

/// Reads until the peer closes.
async fn closed_after_reply(stream: &mut tokio::net::TcpStream) -> bool {
    let mut sink = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut sink))
        .await
        .is_ok()
}

#[tokio::test]
async fn only_local_peers_get_the_reserved_slot() {
    let limiter = limiter(1, Duration::from_secs(30));
    let addr = |s: &str| Some(s.parse::<SocketAddr>().unwrap());
    let bound = addr("10.0.0.5:8080");
    let io = || tokio::io::duplex(8).0;
    let _regular = limiter
        .admit_accepted(io(), addr("10.0.0.9:1"), bound)
        .expect("a free regular slot");
    // The regular slot is taken: outside and unknown peers are refused, a local one is not.
    assert!(
        limiter
            .admit_accepted(io(), addr("10.0.0.9:2"), bound)
            .is_none()
    );
    assert!(limiter.admit_accepted(io(), None, bound).is_none());
    assert!(
        limiter
            .admit_accepted(io(), addr("10.0.0.5:3"), None)
            .is_none()
    );
    assert!(
        limiter
            .admit_accepted(io(), addr("10.0.0.5:3"), bound)
            .is_some()
    );
    assert!(
        limiter
            .admit_accepted(io(), addr("127.0.0.1:4"), bound)
            .is_some()
    );
}

#[tokio::test]
async fn handshake_cap_drops_new_connections_and_keeps_established_ones() {
    let ca = TestCa::new("unit CA");
    let leaf = localhost_leaf(&ca);
    let identity = load(&leaf.cert_pem(), &leaf.key_pem()).unwrap();
    let counters = HandshakeCounters::default();
    let dropped = &counters.dropped;
    let limiter = HandshakeLimiter::new(2, Duration::from_secs(30), counters.clone());
    let (addr, server) = serve_tls(&identity, None, limiter.clone()).await;

    // A finished handshake holds no slot. Speaking HTTP/2 first makes sure the server has
    // taken the connection over from the handshake.
    let mut established = tls_client(addr, &ca).await;
    assert_h2_answers(&mut established).await;

    // Two silent outside clients take both slots.
    let mut silent_a = connect_from_outside(addr).await;
    let mut silent_b = connect_from_outside(addr).await;
    let started = std::time::Instant::now();
    while limiter.available() > 0 {
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "the silent clients should take both slots (the established one holds none)"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // The next connection is closed at once, long before the 30 s handshake deadline.
    let mut over_cap = connect_from_outside(addr).await;
    assert!(
        closed_within(&mut over_cap, Duration::from_secs(2)).await,
        "a connection over the cap must be closed at once"
    );
    assert_eq!(dropped.load(Ordering::Relaxed), 1);
    assert!(!closed_within(&mut silent_a, Duration::from_millis(100)).await);
    assert!(!closed_within(&mut silent_b, Duration::from_millis(100)).await);
    // Outside peers holding every slot do not starve the readiness self-check: it comes from
    // loopback and takes the reserved slot.
    identity
        .self_check(addr)
        .check()
        .await
        .expect("the self-check must pass while outside peers hold every slot");
    assert_eq!(dropped.load(Ordering::Relaxed), 1);

    // Established connections keep working, and the listener survives.
    assert_h2_pings(&mut established).await;
    assert!(!server.is_finished());
    drop(silent_a);
    drop(silent_b);
    let started = std::time::Instant::now();
    while limiter.available() < 2 {
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "closed silent clients must free their slots"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    identity
        .self_check(addr)
        .check()
        .await
        .expect("the listener must accept handshakes again");
}

/// The (client, server) addresses of connections that `serve_tls` treats as outside peers. Every
/// test connects over 127.0.0.1, the only loopback address macOS has by default.
static OUTSIDE_PEERS: std::sync::Mutex<Vec<(SocketAddr, SocketAddr)>> =
    std::sync::Mutex::new(Vec::new());

/// Connects to `addr` as a peer that `serve_tls` treats as an outside one.
async fn connect_from_outside(addr: SocketAddr) -> tokio::net::TcpStream {
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket
        .bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
        .unwrap();
    // Listed before the connection exists, so the server cannot accept it unlisted.
    let client = socket.local_addr().unwrap();
    OUTSIDE_PEERS.lock().unwrap().push((client, addr));
    socket.connect(addr).await.unwrap()
}

/// Serves gRPC health over tonic's TLS on loopback, accepting `first` before real sockets.
/// Peers connected by `connect_from_outside` count as outside ones, all others as loopback.
async fn serve_tls(
    identity: &ServerTlsIdentity,
    first: Option<TestIo>,
    limiter: HandshakeLimiter,
) -> (
    SocketAddr,
    tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let real =
        tokio_stream::wrappers::TcpListenerStream::new(listener).map(|res| res.map(TestIo::Tcp));
    let incoming = futures::stream::iter(first.map(Ok::<_, io::Error>))
        .chain(real)
        .filter_map(move |res| {
            futures::future::ready(match res {
                Ok(io) => {
                    let inside = |peer| !OUTSIDE_PEERS.lock().unwrap().contains(&(peer, addr));
                    let loopback = matches!(&io, TestIo::Tcp(s) if s.peer_addr().is_ok_and(inside));
                    limiter.admit(io, loopback).map(Ok)
                }
                Err(err) => Some(Err(err)),
            })
        });
    let (_reporter, health) = tonic_health::server::health_reporter();
    let server = tonic::transport::Server::builder()
        .tls_config(identity.tonic_config().unwrap())
        .expect("tls config")
        .add_service(health);
    let handle = tokio::spawn(server.serve_with_incoming(incoming));
    (addr, handle)
}

#[tokio::test]
async fn self_check_succeeds_against_the_tls_listener() {
    let ca = TestCa::new("unit CA");
    let leaf = localhost_leaf(&ca);
    let identity = load(&leaf.cert_pem(), &leaf.key_pem()).unwrap();
    let (addr, _server) = serve_tls(&identity, None, limiter(256, Duration::from_secs(10))).await;
    identity
        .self_check(addr)
        .check()
        .await
        .expect("the self-check should complete a handshake");
    // An unspecified bind address is checked over loopback.
    let unspecified = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), addr.port());
    identity
        .self_check(unspecified)
        .check()
        .await
        .expect("0.0.0.0 should be checked through 127.0.0.1");
}

#[tokio::test]
async fn self_check_fails_when_the_port_is_wedged() {
    // The kernel completes the TCP handshake (backlog) but nothing ever answers TLS: what a
    // stalled accept loop or a starved runtime looks like from outside.
    let wedged = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = wedged.local_addr().unwrap();
    let ca = TestCa::new("unit CA");
    let leaf = localhost_leaf(&ca);
    let identity = load(&leaf.cert_pem(), &leaf.key_pem()).unwrap();
    let check = TlsSelfCheck::new(identity.chain[0].clone(), addr, Duration::from_millis(300));
    let started = std::time::Instant::now();
    let err = check
        .check()
        .await
        .expect_err("a wedged port must not be ready");
    assert!(err.contains("did not finish within"), "{err}");
    assert!(started.elapsed() < Duration::from_secs(2));
    drop(wedged);

    let err = check
        .check()
        .await
        .expect_err("a closed port must not be ready");
    assert!(err.contains("cannot connect"), "{err}");
}

#[tokio::test]
async fn self_check_requires_h2() {
    // The configured certificate, but a listener that negotiates no protocol: gRPC clients could
    // not use it.
    let ca = TestCa::new("unit CA");
    let leaf = localhost_leaf(&ca);
    let identity = load(&leaf.cert_pem(), &leaf.key_pem()).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let config = rustls::ServerConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            identity.chain.clone(),
            rustls::pki_types::pem::PemObject::from_pem_slice(leaf.key_pem().as_bytes()).unwrap(),
        )
        .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        acceptor.accept(tcp).await
    });
    let err = identity
        .self_check(addr)
        .check()
        .await
        .expect_err("a listener without h2 must not be ready");
    assert!(err.contains("did not negotiate h2"), "{err}");
    server.abort();
}

#[tokio::test]
async fn self_check_accepts_only_the_configured_certificate() {
    let ca = TestCa::new("unit CA");
    let served = localhost_leaf(&ca);
    let served_identity = load(&served.cert_pem(), &served.key_pem()).unwrap();
    let (addr, _server) = serve_tls(
        &served_identity,
        None,
        limiter(256, Duration::from_secs(10)),
    )
    .await;
    // Same CA, same names, different certificate: not this process's listener.
    let other = localhost_leaf(&ca);
    let other_identity = load(&other.cert_pem(), &other.key_pem()).unwrap();
    let err = other_identity
        .self_check(addr)
        .check()
        .await
        .expect_err("another certificate must fail the self-check");
    assert!(err.contains("handshake"), "{err}");
}

#[tokio::test]
async fn listener_survives_handshake_io_errors_and_silent_clients() {
    let ca = TestCa::new("unit CA");
    let leaf = localhost_leaf(&ca);
    let identity = load(&leaf.cert_pem(), &leaf.key_pem()).unwrap();
    // The first accepted connection fails its handshake with `TimedOut`, which tonic 0.12's
    // accept stream would treat as fatal without `HandshakeDeadline`.
    let (addr, server) = serve_tls(
        &identity,
        Some(TestIo::TimesOut(FailingIo(io::ErrorKind::TimedOut))),
        limiter(256, Duration::from_millis(500)),
    )
    .await;

    // A client that connects and never speaks is dropped at the deadline.
    let mut silent = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mut buf = [0u8; 16];
    let n = tokio::time::timeout(Duration::from_secs(5), silent.read(&mut buf))
        .await
        .expect("the server must close a silent connection after the handshake deadline")
        .unwrap_or(0);
    assert_eq!(n, 0, "the server must send nothing to a silent client");

    // A client that sends garbage instead of a ClientHello.
    let mut garbage = tokio::net::TcpStream::connect(addr).await.unwrap();
    garbage.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();

    assert!(!server.is_finished(), "the TLS listener must keep serving");
    identity
        .self_check(addr)
        .check()
        .await
        .expect("the listener must still complete handshakes");

    // gRPC works through the guarded TLS stream.
    let channel =
        tonic::transport::Endpoint::from_shared(format!("https://localhost:{}", addr.port()))
            .unwrap()
            .tls_config(
                tonic::transport::ClientTlsConfig::new()
                    .ca_certificate(tonic::transport::Certificate::from_pem(ca.cert_pem())),
            )
            .unwrap()
            .connect()
            .await
            .expect("a client trusting the CA should connect");
    tonic_health::pb::health_client::HealthClient::new(channel)
        .check(tonic_health::pb::HealthCheckRequest {
            service: String::new(),
        })
        .await
        .expect("health check over TLS");

    // An established connection outlives the handshake deadline: finish the handshake, stay
    // silent past the deadline, then speak HTTP/2 and get the server's SETTINGS back.
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(CertificateDer::from(ca.cert_der().to_vec()))
        .unwrap();
    let mut config = rustls::ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"h2".to_vec()];
    let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mut tls = tokio_rustls::TlsConnector::from(Arc::new(config))
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .expect("handshake with the CA-issued certificate");
    tokio::time::sleep(Duration::from_millis(1200)).await;
    tls.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\x00\x00\x00\x04\x00\x00\x00\x00\x00")
        .await
        .expect("the connection must still accept writes after the deadline");
    let mut frame = [0u8; 9];
    tokio::time::timeout(Duration::from_secs(5), tls.read_exact(&mut frame))
        .await
        .expect("the server should answer")
        .expect("the connection must still be open after the handshake deadline");
    assert_eq!(frame[3], 0x4, "the server's first HTTP/2 frame is SETTINGS");
}
