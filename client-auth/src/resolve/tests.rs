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

use std::path::Path;

use super::*;

fn file(content: &str) -> Result<Option<CredentialsFile>, AuthError> {
    CredentialsFile::parse(Path::new("/cfg/credentials.toml"), content).map(Some)
}

fn token_file_entry(url: &str, path: &Path, extra: &str) -> String {
    format!(
        "[[origin]]\nurl = \"{url}\"\nsource = \"token_file\"\ntoken_file = \"{}\"\n{extra}\n",
        path.display()
    )
}

fn env(vars: &[(&str, &str)]) -> LegacyEnv {
    let map: HashMap<String, OsString> = vars
        .iter()
        .map(|(k, v)| (k.to_string(), OsString::from(v)))
        .collect();
    LegacyEnv::from_lookup(|k| map.get(k).cloned())
}

fn origin(raw: &str) -> Origin {
    Origin::parse(raw).unwrap()
}

fn auth_value(cred: &OriginCredential) -> Option<String> {
    cred.authorization()
        .unwrap()
        .map(|v| v.to_str().unwrap().to_string())
}

fn token_dir() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let tok = dir.path().join("tok");
    std::fs::write(&tok, "file-token\n").unwrap();
    (dir, tok)
}

/// A credential goes only to an origin bound at user level; loopback is not exempt, and
/// decisions are per origin within one process. With a credentials file in place, an origin
/// it does not bind is a local failure naming the origin and the file, so nothing is sent.
#[test]
fn file_entries_bind_credentials_per_origin_and_loopback_is_not_exempt() {
    let (_dir, tok) = token_dir();
    let auth = ClientAuth::new(
        file(&token_file_entry("https://jj.example", &tok, "")),
        LegacyEnv::default(),
    );
    let bound = auth.for_url("https://JJ.example:443/").unwrap();
    assert_eq!(auth_value(&bound).as_deref(), Some("Bearer file-token"));
    for unbound in [
        "http://127.0.0.1:50051",
        "http://localhost:50051",
        "http://[::1]:50051",
        "https://evil.example",
        "https://jj.example:8443",
        "http://jj.example",
    ] {
        let err = auth.for_url(unbound).unwrap_err();
        assert_eq!(err.kind(), LocalFailure::Unbound, "{unbound}");
        let canonical = origin(unbound).to_string();
        assert!(err.message().contains(&canonical), "{err}");
        assert!(err.message().contains("/cfg/credentials.toml"), "{err}");
        assert!(!err.message().contains("file-token"), "{err}");
    }
    // Memoised: the same decision object for the same origin.
    assert!(Arc::ptr_eq(
        &bound,
        &auth.decide(&origin("https://jj.example")).unwrap()
    ));
}

/// No credential in clear to a non-loopback host without the per-origin override.
#[test]
fn file_entries_refuse_plaintext_to_non_loopback_without_override() {
    let (_dir, tok) = token_dir();
    let content = [
        token_file_entry("http://jj.internal:8080", &tok, ""),
        token_file_entry("http://10.0.0.7:8080", &tok, "allow_plaintext = true"),
        token_file_entry("http://127.0.0.1:50051", &tok, ""),
    ]
    .concat();
    let auth = ClientAuth::new(file(&content), LegacyEnv::default());
    let err = auth.for_url("http://jj.internal:8080").unwrap_err();
    assert_eq!(err.kind(), LocalFailure::Plaintext);
    assert!(err.message().contains("http://jj.internal:8080"), "{err}");
    assert!(err.message().contains("allow_plaintext"), "{err}");

    let allowed = auth.for_url("http://10.0.0.7:8080").unwrap();
    assert!(allowed.sends_plaintext());
    let loopback = auth.for_url("http://127.0.0.1:50051").unwrap();
    assert!(loopback.has_credential() && !loopback.sends_plaintext());
}

/// A credentials file with entries lists the user's servers, so with
/// `JJ_SERVER_CLIENT_AUTH_ORIGINS` unset a legacy credential goes to none of them, nor to any
/// server a repository names.
#[test]
fn an_unset_origin_list_binds_nothing_next_to_file_entries() {
    let (_dir, tok) = token_dir();
    let entries = token_file_entry("https://jj.example", &tok, "");
    let auth = ClientAuth::new(file(&entries), env(&[(AUTH_TOKEN_VAR, "legacy")]));
    assert_eq!(
        auth_value(&auth.for_url("https://jj.example").unwrap()).as_deref(),
        Some("Bearer file-token")
    );
    for other in ["https://other.example", "http://127.0.0.1:9901"] {
        let err = auth.for_url(other).unwrap_err();
        assert_eq!(err.kind(), LocalFailure::Unbound, "{other}");
        assert!(err.message().contains("is unset"), "{err}");
        assert!(!err.message().contains("legacy"), "{err}");
        assert!(
            !auth
                .legacy_credential_allowed(&origin(other), COMMIT_TOKEN_VAR)
                .unwrap(),
            "{other}"
        );
    }
    // An empty file lists nothing, so the variables keep working as without one.
    let empty = ClientAuth::new(file(""), env(&[(AUTH_TOKEN_VAR, "legacy")]));
    assert_eq!(
        auth_value(&empty.for_url("https://other.example").unwrap()).as_deref(),
        Some("Bearer legacy")
    );
}

/// `source = "none"` names a server without authentication: requests go there, over plain HTTP
/// too, and carry nothing.
#[test]
fn a_none_entry_sends_requests_without_a_credential() {
    let (_dir, tok) = token_dir();
    let content = [
        token_file_entry("https://jj.example", &tok, ""),
        "[[origin]]\nurl = \"http://jj.internal:8081\"\nsource = \"none\"\n".to_string(),
    ]
    .concat();
    let auth = ClientAuth::new(file(&content), env(&[(AUTH_TOKEN_VAR, "legacy")]));
    let open = auth.for_url("http://jj.internal:8081").unwrap();
    assert!(!open.has_credential() && !open.sends_plaintext());
    assert_eq!(auth_value(&open), None);
    let err = auth.for_url("http://127.0.0.1:8081").unwrap_err();
    assert_eq!(err.kind(), LocalFailure::Unbound);
    let no_legacy = ClientAuth::new(file(&content), LegacyEnv::default());
    let err = no_legacy.for_url("http://127.0.0.1:8081").unwrap_err();
    assert!(err.message().contains("source = \"none\""), "{err}");

    for (extra, expected) in [
        ("allow_plaintext = true", "allow_plaintext"),
        ("audience = \"a\"", "audience"),
    ] {
        let err = file(&format!(
            "[[origin]]\nurl = \"http://jj.internal:8081\"\nsource = \"none\"\n{extra}\n"
        ))
        .unwrap_err();
        assert!(err.message().contains(expected), "{err}");
    }
}

/// The file is loaded once, so every refusal that a change to it fixes says what a long-lived
/// program needs.
#[test]
fn a_refusal_that_the_file_can_fix_says_that_a_restart_is_needed() {
    let (_dir, tok) = token_dir();
    let entries = [
        token_file_entry("https://jj.example", &tok, ""),
        token_file_entry("http://jj.internal:8080", &tok, ""),
    ]
    .concat();
    let listed = |origins| env(&[(AUTH_TOKEN_VAR, "legacy"), (AUTH_ORIGINS_VAR, origins)]);
    for (content, legacy, url, kind) in [
        (
            "nonsense = 1",
            LegacyEnv::default(),
            "https://jj.example",
            LocalFailure::CredentialsFile,
        ),
        (
            &entries,
            LegacyEnv::default(),
            "https://new.example",
            LocalFailure::Unbound,
        ),
        (
            &entries,
            LegacyEnv::default(),
            "http://jj.internal:8080",
            LocalFailure::Plaintext,
        ),
        (
            &entries,
            listed("https://jj.example"),
            "https://jj.example",
            LocalFailure::Conflict,
        ),
        (
            &entries,
            listed("https://other.example"),
            "https://new.example",
            LocalFailure::Unbound,
        ),
    ] {
        let auth = ClientAuth::new(file(content), legacy);
        let err = auth.for_url(url).unwrap_err();
        assert_eq!(err.kind(), kind, "{url}");
        assert!(err.message().ends_with("after a restart"), "{err}");
    }
}

#[test]
fn legacy_variable_and_file_entry_for_one_origin_conflict() {
    let (_dir, tok) = token_dir();
    let entries = token_file_entry("https://jj.example", &tok, "");
    let auth = ClientAuth::new(
        file(&entries),
        env(&[
            (AUTH_TOKEN_VAR, "legacy"),
            (AUTH_ORIGINS_VAR, "https://jj.example"),
        ]),
    );
    let err = auth.for_url("https://jj.example").unwrap_err();
    assert_eq!(err.kind(), LocalFailure::Conflict);
    assert!(err.message().contains(AUTH_TOKEN_VAR), "{err}");

    let listed_elsewhere = ClientAuth::new(
        file(&entries),
        env(&[
            (AUTH_TOKEN_VAR, "legacy"),
            (AUTH_ORIGINS_VAR, "https://other.example"),
        ]),
    );
    assert_eq!(
        auth_value(&listed_elsewhere.for_url("https://jj.example").unwrap()).as_deref(),
        Some("Bearer file-token")
    );
    // Bound by neither: a local failure that names both settings.
    let err = listed_elsewhere
        .for_url("https://third.example")
        .unwrap_err();
    assert_eq!(err.kind(), LocalFailure::Unbound);
    assert!(err.message().contains(AUTH_ORIGINS_VAR), "{err}");
    assert!(err.message().contains("/cfg/credentials.toml"), "{err}");
}

/// With the list unset, `--token-file` next to an entry for the same server is refused: the flag
/// was given for this command, so ignoring it would send another credential without a word. The
/// environment variable is not for one command and gives way to the entry.
#[test]
fn a_token_file_flag_next_to_a_file_entry_is_refused_not_ignored() {
    let (dir, tok) = token_dir();
    let flag_path = dir.path().join("flag");
    std::fs::write(&flag_path, "flag-token").unwrap();
    let entries = token_file_entry("https://jj.example", &tok, "");
    let flag = ClientAuth::new(
        file(&entries),
        LegacyEnv::default().with_token_file(flag_path.clone()),
    );
    let err = flag.for_url("https://jj.example").unwrap_err();
    assert_eq!(err.kind(), LocalFailure::Conflict);
    assert!(err.message().contains("--token-file"), "{err}");

    let variable = ClientAuth::new(
        file(&entries),
        env(&[(AUTH_TOKEN_FILE_VAR, flag_path.to_str().unwrap())]),
    );
    assert_eq!(
        auth_value(&variable.for_url("https://jj.example").unwrap()).as_deref(),
        Some("Bearer file-token")
    );
}

#[test]
fn legacy_variables_keep_working_and_honour_the_origin_list() {
    let unbound = ClientAuth::new(Ok(None), env(&[(AUTH_TOKEN_VAR, " legacy ")]));
    for url in [
        "https://a.example",
        "http://127.0.0.1:2",
        "http://localhost:3",
        "http://[::1]:4",
    ] {
        let cred = unbound.for_url(url).unwrap();
        assert_eq!(auth_value(&cred).as_deref(), Some("Bearer legacy"), "{url}");
        assert!(!cred.sends_plaintext(), "{url}");
    }

    let listed = ClientAuth::new(
        Ok(None),
        env(&[
            (AUTH_TOKEN_VAR, "legacy"),
            (
                AUTH_ORIGINS_VAR,
                " https://A.example:443 , http://127.0.0.1:2",
            ),
        ]),
    );
    assert!(
        listed
            .for_url("https://a.example")
            .unwrap()
            .has_credential()
    );
    assert!(
        listed
            .for_url("http://127.0.0.1:2")
            .unwrap()
            .has_credential()
    );
    for unlisted in ["https://b.example", "http://127.0.0.1:3"] {
        let err = listed.for_url(unlisted).unwrap_err();
        assert_eq!(err.kind(), LocalFailure::Unbound, "{unlisted}");
        let msg = err.message();
        assert!(
            msg.contains(unlisted) && msg.contains(AUTH_ORIGINS_VAR),
            "{err}"
        );
        assert!(!msg.contains("legacy"), "{err}");
    }

    assert!(
        listed
            .legacy_credential_allowed(&origin("https://a.example"), COMMIT_TOKEN_VAR)
            .unwrap()
    );
    assert!(
        !listed
            .legacy_credential_allowed(&origin("https://b.example"), COMMIT_TOKEN_VAR)
            .unwrap()
    );
}

/// With `JJ_SERVER_CLIENT_AUTH_ORIGINS` unset, nothing the user configured names a
/// non-loopback `http://` origin, so a legacy credential is refused there rather than sent in
/// clear to whatever a repository points at. Binding the origin explicitly still sends it,
/// with a warning. `--token-file` follows the same rules.
#[test]
fn unbound_legacy_credentials_are_refused_in_clear_to_non_loopback() {
    let (_dir, tok) = token_dir();
    let tok = tok.to_str().unwrap();
    for (var, value) in [(AUTH_TOKEN_VAR, "legacy"), (AUTH_TOKEN_FILE_VAR, tok)] {
        let unbound = ClientAuth::new(Ok(None), env(&[(var, value)]));
        for url in ["http://10.1.1.1:1", "http://jj.internal:8080"] {
            let err = unbound.for_url(url).unwrap_err();
            assert_eq!(err.kind(), LocalFailure::Plaintext, "{var} {url}");
            let msg = err.message();
            assert!(msg.contains(var) && msg.contains(url), "{err}");
            assert!(msg.contains("https://"), "{err}");
            assert!(msg.contains(&format!("{AUTH_ORIGINS_VAR}={url}")), "{err}");
            assert!(
                !msg.contains("legacy") && !msg.contains("file-token"),
                "{err}"
            );
        }
        // https:// keeps working during the deprecation window.
        assert!(
            unbound
                .for_url("https://a.example")
                .unwrap()
                .has_credential()
        );

        let err = unbound
            .legacy_credential_allowed(&origin("http://10.1.1.1:1"), COMMIT_TOKEN_VAR)
            .unwrap_err();
        assert_eq!(err.kind(), LocalFailure::Plaintext);
        assert!(err.message().contains(COMMIT_TOKEN_VAR), "{err}");
        for ok in ["https://a.example", "http://127.0.0.1:1"] {
            assert!(
                unbound
                    .legacy_credential_allowed(&origin(ok), COMMIT_TOKEN_VAR)
                    .unwrap(),
                "{ok}"
            );
        }

        let bound = ClientAuth::new(
            Ok(None),
            env(&[(var, value), (AUTH_ORIGINS_VAR, "http://10.1.1.1:1")]),
        );
        let cred = bound.for_url("http://10.1.1.1:1").unwrap();
        assert!(cred.has_credential() && cred.sends_plaintext(), "{var}");
        assert!(
            bound
                .legacy_credential_allowed(&origin("http://10.1.1.1:1"), COMMIT_TOKEN_VAR)
                .unwrap()
        );
    }

    let flag = ClientAuth::new(Ok(None), LegacyEnv::default().with_token_file(tok.into()));
    let err = flag.for_url("http://jj.internal:8080").unwrap_err();
    assert_eq!(err.kind(), LocalFailure::Plaintext);
    assert!(err.message().contains("--token-file"), "{err}");
}

/// `--token-file` is bound like `JJ_SERVER_CLIENT_AUTH_TOKEN_FILE`: jj-server-thin takes its
/// server from the working directory, so the flag goes only to the origins listed in
/// `JJ_SERVER_CLIENT_AUTH_ORIGINS`, and with that unset only to `https://` and loopback
/// origins, with a warning.
#[test]
fn the_token_file_flag_is_bound_through_the_origin_list() {
    let (_dir, tok) = token_dir();
    let listed = ClientAuth::new(
        Ok(None),
        env(&[(AUTH_ORIGINS_VAR, "https://jj.example,http://10.1.1.1:1")])
            .with_token_file(tok.clone()),
    );
    assert_eq!(
        auth_value(&listed.for_url("https://jj.example").unwrap()).as_deref(),
        Some("Bearer file-token")
    );
    let plaintext = listed.for_url("http://10.1.1.1:1").unwrap();
    assert!(plaintext.has_credential() && plaintext.sends_plaintext());
    for other in ["https://other.example", "http://127.0.0.1:1"] {
        let err = listed.for_url(other).unwrap_err();
        assert_eq!(err.kind(), LocalFailure::Unbound, "{other}");
        assert!(err.message().contains("--token-file"), "{err}");
        assert!(err.message().contains(AUTH_ORIGINS_VAR), "{err}");
        assert!(!err.message().contains("file-token"), "{err}");
    }

    let unbound = ClientAuth::new(Ok(None), LegacyEnv::default().with_token_file(tok));
    for url in ["https://other.example", "http://127.0.0.1:1"] {
        assert_eq!(
            auth_value(&unbound.for_url(url).unwrap()).as_deref(),
            Some("Bearer file-token"),
            "{url}"
        );
    }
    assert_eq!(
        unbound.for_url("http://10.1.1.1:1").unwrap_err().kind(),
        LocalFailure::Plaintext
    );
}

#[test]
fn legacy_token_file_takes_precedence_and_fails_closed() {
    let (_dir, tok) = token_dir();
    let auth = ClientAuth::new(
        Ok(None),
        env(&[
            (AUTH_TOKEN_VAR, "env-token"),
            (AUTH_TOKEN_FILE_VAR, tok.to_str().unwrap()),
        ]),
    );
    assert_eq!(
        auth_value(&auth.for_url("https://a.example").unwrap()).as_deref(),
        Some("Bearer file-token")
    );
    std::fs::remove_file(&tok).unwrap();
    let missing = ClientAuth::new(
        Ok(None),
        env(&[
            (AUTH_TOKEN_VAR, "env-token"),
            (AUTH_TOKEN_FILE_VAR, tok.to_str().unwrap()),
        ]),
    );
    let err = missing
        .for_url("https://a.example")
        .unwrap()
        .authorization()
        .unwrap_err();
    assert_eq!(err.kind(), LocalFailure::TokenUnavailable);
    assert!(err.message().contains(AUTH_TOKEN_FILE_VAR), "{err}");

    for (k, v) in [
        (AUTH_TOKEN_FILE_VAR, "  "),
        (AUTH_ORIGINS_VAR, "https://u@x.example"),
    ] {
        let auth = ClientAuth::new(Ok(None), env(&[(AUTH_TOKEN_VAR, "t"), (k, v)]));
        let err = auth.for_url("https://a.example").unwrap_err();
        assert_eq!(err.kind(), LocalFailure::LegacyVariable, "{k}");
        assert!(!err.message().contains("u@x"), "{err}");
    }
    let bad = ClientAuth::new(Ok(None), env(&[(AUTH_TOKEN_VAR, "two words")]));
    assert!(
        !bad.for_url("https://a.example")
            .unwrap_err()
            .message()
            .contains("words")
    );
}

#[test]
fn an_invalid_credentials_file_fails_every_decision_closed() {
    let auth = ClientAuth::new(
        Err(AuthError::new(LocalFailure::CredentialsFile, "bad file")),
        env(&[(AUTH_TOKEN_VAR, "legacy")]),
    );
    for url in ["https://a.example", "http://127.0.0.1:1"] {
        assert_eq!(
            auth.for_url(url).unwrap_err().kind(),
            LocalFailure::CredentialsFile
        );
    }
    assert_eq!(
        auth.for_url("https://u:p@a.example").unwrap_err().kind(),
        LocalFailure::InvalidOrigin
    );
}

/// With no credentials configured there is nothing to bind: requests go out without one, so
/// servers that need no credential keep working. A commit-token-only setup (an origin list
/// and no bearer) also decides "no bearer" rather than failing; jj-server-thin checks its
/// commit token itself.
#[test]
fn no_configuration_attaches_nothing() {
    let auth = ClientAuth::new(Ok(None), LegacyEnv::default());
    let cred = auth.for_url("http://10.0.0.1:1").unwrap();
    assert!(!cred.has_credential() && !cred.sends_plaintext());
    assert_eq!(cred.source_description(), None);

    // A credentials file without entries binds nothing and configures nothing.
    let empty = ClientAuth::new(file(""), LegacyEnv::default());
    assert!(!empty.for_url("https://a.example").unwrap().has_credential());

    let origins_only = ClientAuth::new(Ok(None), env(&[(AUTH_ORIGINS_VAR, "https://a.example")]));
    assert!(
        !origins_only
            .for_url("https://b.example")
            .unwrap()
            .has_credential()
    );
}

#[test]
fn daemon_plaintext_check_needs_the_marker_only_for_credentialed_plaintext() {
    let remote = origin("http://jj.internal:8080");
    let err = check_plaintext_upstream(&remote, true, false).unwrap_err();
    assert_eq!(err.kind(), LocalFailure::Plaintext);
    assert!(check_plaintext_upstream(&remote, true, true).is_ok());
    assert!(check_plaintext_upstream(&remote, false, false).is_ok());
    for ok in [
        "https://jj.internal",
        "http://127.0.0.1:1",
        "http://[::1]:1",
    ] {
        assert!(
            check_plaintext_upstream(&origin(ok), true, false).is_ok(),
            "{ok}"
        );
    }
}

#[test]
fn credential_env_var_names() {
    for name in [
        AUTH_TOKEN_VAR,
        AUTH_TOKEN_FILE_VAR,
        AUTH_ORIGINS_VAR,
        "JJ_SERVER_CLIENT_AUTH_ANYTHING",
        COMMIT_TOKEN_VAR,
    ] {
        assert!(is_credential_env_var(std::ffi::OsStr::new(name)), "{name}");
    }
    assert!(!is_credential_env_var(std::ffi::OsStr::new(
        "JJ_SERVER_DAEMON_DIR"
    )));
}

#[test]
fn legacy_env_debug_never_shows_the_token() {
    let legacy = env(&[
        (AUTH_TOKEN_VAR, "secret-token-value"),
        (AUTH_ORIGINS_VAR, "https://jj.example.com"),
    ]);
    let shown = format!("{legacy:?}");
    assert!(!shown.contains("secret-token-value"), "{shown}");
    assert!(shown.contains("<redacted>"), "{shown}");
}
