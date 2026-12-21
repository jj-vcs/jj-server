// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Credential selection for `jj-server-thin`, per server origin.
//!
//! # Authority and Crash-Safety Ordering
//! Credentials come from the user-level credentials file (through `jj-server-client-auth`),
//! `--token-file`, or the legacy environment variables, and live in process memory; `gcloud`
//! tokens may also be shared through the per-user, memory-backed token cache. They are never
//! written to `.jj-server-thin/state.json` or included in error messages.
//!
//! # Cross-Process and RPC Boundaries
//! The server URL comes from `state.json` in the working directory, so a credential is
//! attached only under the per-origin decision for that URL: a bound origin, no plaintext to a
//! non-loopback host from a credentials-file entry, and the same rules for the commit-scoped
//! `x-jj-server-commit-token` header. When a commit token is sent, the bearer is not. When
//! credentials are configured and none is bound to the URL's origin, the command fails before
//! anything is sent, so a prepared `state.json` cannot direct traffic to a server of its choice.
//! Explicit `--token-file` / `*_TOKEN_FILE` settings fail closed on read errors.

use std::ffi::OsString;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Result, bail};
use jj_server_client_auth::{
    AUTH_ORIGINS_VAR, COMMIT_TOKEN_VAR, ClientAuth, CredentialsFile, LegacyEnv, LocalFailure,
    Origin, OriginCredential, default_credentials_path,
};
use tonic::metadata::{Ascii, MetadataValue};
use tonic::service::Interceptor;
use tonic::{Request, Status};

/// Header carrying an optional commit-scoped read token (`jjscs1.*`).
pub const COMMIT_TOKEN_HEADER: &str = "x-jj-server-commit-token";

/// The credential configuration of one `jj-server-thin` run, before any origin is known.
#[derive(Clone, Debug)]
pub struct ThinAuth {
    client_auth: Arc<ClientAuth>,
    commit_token: Option<MetadataValue<Ascii>>,
}

impl ThinAuth {
    /// Reads the credentials file and the environment. `explicit_token_file`
    /// (`--token-file`) replaces `JJ_SERVER_CLIENT_AUTH_TOKEN_FILE`.
    pub fn resolve(explicit_token_file: Option<&Path>) -> Result<Self> {
        let file = match default_credentials_path() {
            Some(path) => CredentialsFile::load(&path),
            None => Ok(None),
        };
        Self::resolve_with(file, explicit_token_file, true, |name| {
            std::env::var_os(name)
        })
    }

    /// No credentials at all.
    pub fn none() -> Self {
        Self {
            client_auth: Arc::new(ClientAuth::new(Ok(None), LegacyEnv::default())),
            commit_token: None,
        }
    }

    pub(crate) fn resolve_with<F>(
        file: Result<Option<CredentialsFile>, jj_server_client_auth::AuthError>,
        explicit_token_file: Option<&Path>,
        per_user_token_cache: bool,
        get_env: F,
    ) -> Result<Self>
    where
        F: Fn(&str) -> Option<OsString>,
    {
        let mut legacy = LegacyEnv::from_lookup(&get_env);
        if let Some(path) = explicit_token_file {
            legacy = legacy.with_token_file(path.to_path_buf());
        }
        let commit_token = match get_env(COMMIT_TOKEN_VAR) {
            None => None,
            Some(raw) => {
                let text = raw.into_string().map_err(|_| {
                    anyhow::anyhow!("environment variable {COMMIT_TOKEN_VAR} is not valid UTF-8")
                })?;
                let trimmed = text.trim();
                if trimmed.is_empty() {
                    bail!("environment variable {COMMIT_TOKEN_VAR} is set but empty");
                }
                let mut val = MetadataValue::try_from(trimmed).map_err(|_| {
                    anyhow::anyhow!("commit token contains invalid ASCII metadata bytes")
                })?;
                val.set_sensitive(true);
                Some(val)
            }
        };
        let mut client_auth = ClientAuth::new(file, legacy);
        if per_user_token_cache {
            client_auth = client_auth.with_per_user_token_cache();
        }
        Ok(Self {
            client_auth: Arc::new(client_auth),
            commit_token,
        })
    }

    /// The interceptor for requests to `origin`, or the local refusal. When credentials are
    /// configured and none is bound to `origin`, that is a refusal too, so nothing is sent.
    ///
    /// A configured commit token replaces the bearer everywhere: where it is not bound, the
    /// call is refused. Falling back to the bearer would send a credential with more rights than
    /// the one the user chose for this process.
    pub fn interceptor_for(&self, origin: &Origin) -> Result<AuthInterceptor> {
        if self.commit_token.is_some()
            && !self
                .client_auth
                .legacy_credential_allowed(origin, COMMIT_TOKEN_VAR)?
        {
            bail!(
                "{COMMIT_TOKEN_VAR} is not bound to {origin}: {AUTH_ORIGINS_VAR} does not name it, \
                 so nothing was sent. Add {origin} to {AUTH_ORIGINS_VAR} to use this server"
            );
        }
        let credential = match self.client_auth.decide(origin) {
            Ok(credential) => credential,
            // The commit token replaces the bearer, so a bearer that is unbound, or that two
            // settings bind at once, is never sent and blocks nothing.
            Err(e)
                if self.commit_token.is_some()
                    && matches!(e.kind(), LocalFailure::Unbound | LocalFailure::Conflict) =>
            {
                OriginCredential::unauthenticated(origin.clone())
            }
            // Kept as the error's source, so a caller can match its kind.
            Err(e) => return Err(e.into()),
        };
        Ok(AuthInterceptor {
            credential,
            commit_token: self.commit_token.clone(),
        })
    }
}

/// Outbound gRPC interceptor for one origin's credential decision.
#[derive(Clone, Debug)]
pub struct AuthInterceptor {
    credential: Arc<OriginCredential>,
    commit_token: Option<MetadataValue<Ascii>>,
}

impl AuthInterceptor {
    /// Wraps `channel` in the client's reaction to the server refusing the bearer: on
    /// `UNAUTHENTICATED` the token is marked rejected (its cached copy deleted while the cache
    /// still holds it), a refreshing source fetches a fresh one and the call is retried once;
    /// on `not-admitted` the token is replaced without a retry. A commit token is not the
    /// bearer, so its calls pass through unchanged.
    pub fn status_layer<S>(&self, channel: S) -> jj_server_client_auth::AuthStatus<S> {
        use jj_server_client_auth::AuthStatus;
        if self.commit_token.is_some() {
            AuthStatus::pass_through(channel)
        } else {
            AuthStatus::new(channel, Arc::clone(&self.credential))
        }
    }

    pub fn has_bearer(&self) -> bool {
        self.commit_token.is_none() && self.credential.has_credential()
    }

    pub fn has_commit_token(&self) -> bool {
        self.commit_token.is_some()
    }

    /// Makes the bearer ready: a `gcloud` or `gce_metadata` source fetches its token here,
    /// off the request path, and its refresh task starts on the current Tokio runtime. A
    /// failure is reported before any request is sent.
    pub async fn prepare(&self) -> Result<()> {
        if self.commit_token.is_some() {
            return Ok(());
        }
        self.credential
            .prepare()
            .await
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        if let Ok(handle) = tokio::runtime::Handle::try_current()
            && let Some(task) = self.credential.refresh_task()
        {
            handle.spawn(task);
        }
        Ok(())
    }
}

impl Interceptor for AuthInterceptor {
    fn call(&mut self, mut req: Request<()>) -> Result<Request<()>, Status> {
        if let Some(val) = &self.commit_token {
            req.metadata_mut().insert(COMMIT_TOKEN_HEADER, val.clone());
            return Ok(req);
        }
        if let Some(val) = self.credential.authorization().map_err(|e| e.to_status())? {
            req.metadata_mut().insert("authorization", val);
        }
        Ok(req)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::fs;

    use super::*;

    fn resolve(
        file: &str,
        token_file: Option<&Path>,
        vars: &[(&str, OsString)],
    ) -> Result<ThinAuth> {
        let vars: HashMap<String, OsString> = vars
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect();
        let file = CredentialsFile::parse(Path::new("/cfg/credentials.toml"), file).map(Some);
        ThinAuth::resolve_with(file, token_file, false, move |k| vars.get(k).cloned())
    }

    fn origin(raw: &str) -> Origin {
        Origin::parse(raw).unwrap()
    }

    fn headers(auth: &ThinAuth, url: &str) -> (Option<String>, Option<String>) {
        let mut ic = auth.interceptor_for(&origin(url)).unwrap();
        let req = ic.call(Request::new(())).unwrap();
        let get = |name: &str| {
            req.metadata().get(name).map(|v| {
                assert!(v.is_sensitive());
                v.to_str().unwrap().to_string()
            })
        };
        (get("authorization"), get(COMMIT_TOKEN_HEADER))
    }

    #[test]
    fn commit_token_replaces_the_bearer() {
        let auth = resolve(
            "",
            None,
            &[
                ("JJ_SERVER_CLIENT_AUTH_TOKEN", "secret-token".into()),
                (COMMIT_TOKEN_VAR, "jjscs1.payload.sig".into()),
            ],
        )
        .unwrap();
        assert_eq!(
            headers(&auth, "http://127.0.0.1:1"),
            (None, Some("jjscs1.payload.sig".to_string()))
        );
        let bearer_only = resolve(
            "",
            None,
            &[("JJ_SERVER_CLIENT_AUTH_TOKEN", "secret-token".into())],
        )
        .unwrap();
        assert_eq!(
            headers(&bearer_only, "http://127.0.0.1:1"),
            (Some("Bearer secret-token".to_string()), None)
        );
    }

    /// A bearer the commit token replaces is never sent, so a conflict between two bindings of
    /// that bearer does not block a commit-token read; without the commit token it still does.
    #[test]
    fn a_bearer_conflict_does_not_block_a_commit_token_read() {
        let dir = tempfile::tempdir().unwrap();
        let tok = dir.path().join("tok");
        fs::write(&tok, "file-token\n").unwrap();
        let file = format!(
            "[[origin]]\nurl = \"https://jj.example\"\nsource = \"token_file\"\n\
             token_file = \"{}\"\n",
            tok.display()
        );
        let vars = |commit: bool| {
            let mut vars = vec![
                ("JJ_SERVER_CLIENT_AUTH_TOKEN", OsString::from("shell-token")),
                (AUTH_ORIGINS_VAR, OsString::from("https://jj.example")),
            ];
            if commit {
                vars.push((COMMIT_TOKEN_VAR, OsString::from("jjscs1.payload.sig")));
            }
            vars
        };
        let with_commit = resolve(&file, None, &vars(true)).unwrap();
        assert_eq!(
            headers(&with_commit, "https://jj.example"),
            (None, Some("jjscs1.payload.sig".to_string()))
        );
        let bearer_only = resolve(&file, None, &vars(false)).unwrap();
        let err = bearer_only
            .interceptor_for(&origin("https://jj.example"))
            .unwrap_err();
        // The typed error stays reachable for callers that match on its kind.
        let kind = err
            .downcast_ref::<jj_server_client_auth::AuthError>()
            .expect("the AuthError is the source")
            .kind();
        assert_eq!(kind, LocalFailure::Conflict);
    }

    /// For the thin client: per-origin binding for both credential headers, and
    /// no plaintext from a credentials-file entry.
    #[test]
    fn credentials_follow_the_origin_binding_rules() {
        let dir = tempfile::tempdir().unwrap();
        let tok = dir.path().join("tok");
        fs::write(&tok, "file-token\n").unwrap();
        let entry = |url: &str| {
            format!(
                "[[origin]]\nurl = \"{url}\"\nsource = \"token_file\"\ntoken_file = \"{}\"\n",
                tok.display()
            )
        };
        let auth = resolve(
            &[
                entry("https://jj.example"),
                entry("http://jj.internal:8080"),
            ]
            .concat(),
            None,
            &[],
        )
        .unwrap();
        assert_eq!(
            headers(&auth, "https://jj.example"),
            (Some("Bearer file-token".to_string()), None)
        );
        // Origins the file does not bind: refused before anything is sent.
        for unbound in ["http://127.0.0.1:50051", "https://evil.example"] {
            let err = auth.interceptor_for(&origin(unbound)).unwrap_err();
            assert!(err.to_string().contains("no credential is bound"), "{err}");
            assert!(err.to_string().contains(unbound), "{err}");
        }
        let err = auth
            .interceptor_for(&origin("http://jj.internal:8080"))
            .unwrap_err();
        assert!(err.to_string().contains("allow_plaintext"), "{err}");

        let listed = resolve(
            "",
            None,
            &[
                ("JJ_SERVER_CLIENT_AUTH_ORIGINS", "https://jj.example".into()),
                (COMMIT_TOKEN_VAR, "jjscs1.x.y".into()),
            ],
        )
        .unwrap();
        assert_eq!(
            headers(&listed, "https://jj.example"),
            (None, Some("jjscs1.x.y".to_string()))
        );
        let err = listed
            .interceptor_for(&origin("http://127.0.0.1:1"))
            .unwrap_err()
            .to_string();
        assert!(err.contains(COMMIT_TOKEN_VAR), "{err}");
        assert!(err.contains("JJ_SERVER_CLIENT_AUTH_ORIGINS"), "{err}");
        assert!(!err.contains("jjscs1"), "{err}");

        // With entries in the credentials file, an unset list binds the commit token nowhere, so
        // a prepared `state.json` gets it no more than it gets the bearer.
        let unset = resolve(
            &entry("https://jj.example"),
            None,
            &[(COMMIT_TOKEN_VAR, "jjscs1.x.y".into())],
        )
        .unwrap();
        for other in ["http://127.0.0.1:9901", "https://jj.example"] {
            let err = unset
                .interceptor_for(&origin(other))
                .unwrap_err()
                .to_string();
            assert!(err.contains(COMMIT_TOKEN_VAR), "{err}");
            assert!(!err.contains("jjscs1"), "{err}");
        }

        // A commit token bound to the origin is sent even where the credentials file has no
        // entry for it; anywhere else the command fails.
        let both = resolve(
            &entry("https://jj.example"),
            None,
            &[
                ("JJ_SERVER_CLIENT_AUTH_ORIGINS", "https://ci.example".into()),
                (COMMIT_TOKEN_VAR, "jjscs1.x.y".into()),
            ],
        )
        .unwrap();
        assert_eq!(
            headers(&both, "https://ci.example"),
            (None, Some("jjscs1.x.y".to_string()))
        );
        // The bearer bound there is never a fallback for the commit token.
        let err = both
            .interceptor_for(&origin("https://jj.example"))
            .unwrap_err()
            .to_string();
        assert!(err.contains(COMMIT_TOKEN_VAR), "{err}");
        assert!(
            both.interceptor_for(&origin("https://evil.example"))
                .is_err()
        );
    }

    #[test]
    fn explicit_token_file_wins_and_fails_closed() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("oidc.tok");
        fs::write(&file, "  my-oidc-jwt \n").unwrap();
        let auth = resolve(
            "",
            Some(&file),
            &[("JJ_SERVER_CLIENT_AUTH_TOKEN", "env-token".into())],
        )
        .unwrap();
        assert_eq!(
            headers(&auth, "http://127.0.0.1:1").0.as_deref(),
            Some("Bearer my-oidc-jwt")
        );
        fs::write(&file, "   \n").unwrap();
        let empty = resolve("", Some(&file), &[]).unwrap();
        let mut ic = empty
            .interceptor_for(&origin("http://127.0.0.1:1"))
            .unwrap();
        let err = ic.call(Request::new(())).unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
        assert!(err.message().contains("empty"), "{}", err.message());
    }

    /// `--token-file` is bound through `JJ_SERVER_CLIENT_AUTH_ORIGINS` like the variable it
    /// replaces: the server comes from `state.json` in the working directory, so a directory
    /// naming another server must not receive the token. Messages name the flag.
    #[test]
    fn explicit_token_file_is_bound_through_the_origin_list_and_named_in_messages() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("oidc.tok");
        fs::write(&file, "flag-token\n").unwrap();
        let vars = [(
            "JJ_SERVER_CLIENT_AUTH_ORIGINS",
            OsString::from("https://other.example"),
        )];
        let auth = resolve("", Some(&file), &vars).unwrap();
        assert_eq!(
            headers(&auth, "https://other.example").0.as_deref(),
            Some("Bearer flag-token")
        );
        let err = auth
            .interceptor_for(&origin("https://jj.example"))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("--token-file") && err.contains("https://jj.example"),
            "{err}"
        );
        assert!(!err.contains("flag-token"), "{err}");
        // Unbound and in clear to a non-loopback host: refused, naming the fix.
        let err = resolve("", Some(&file), &[])
            .unwrap()
            .interceptor_for(&origin("http://jj.internal:8080"))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("--token-file") && err.contains("https://"),
            "{err}"
        );
        let entry = format!(
            "[[origin]]\nurl = \"https://jj.example\"\nsource = \"token_file\"\ntoken_file = \"{}\"\n",
            file.display()
        );
        let conflict = resolve(&entry, Some(&file), &[]).unwrap();
        let err = conflict
            .interceptor_for(&origin("https://jj.example"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("--token-file"), "{err}");
        assert!(!err.contains("JJ_SERVER_CLIENT_AUTH_TOKEN_FILE"), "{err}");
    }

    /// A `gcloud` entry: `prepare` fetches the token before any request (the interceptor
    /// never runs gcloud), and the commit-token path never runs gcloud at all.
    #[cfg(unix)]
    #[tokio::test(flavor = "current_thread")]
    async fn prepare_fetches_a_gcloud_token_and_the_commit_token_skips_it() {
        use std::os::unix::fs::PermissionsExt as _;

        const TOKEN: &str = "eyJhbGciOiJSUzI1NiJ9.\
            eyJleHAiOiA0MTAyNDQ0ODAwLCAiZW1haWwiOiAiYWxpY2VAZXhhbXBsZS5jb20ifQ.c2ln";
        let dir = tempfile::tempdir().unwrap();
        let gcloud = dir.path().join("gcloud");
        let runs = dir.path().join("runs");
        fs::write(
            &gcloud,
            format!(
                "#!/bin/sh\necho run >> '{}'\necho {TOKEN}\n",
                runs.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&gcloud, fs::Permissions::from_mode(0o755)).unwrap();
        let entry = format!(
            "[[origin]]\nurl = \"https://jj.example\"\nsource = \"gcloud\"\n\
             account = \"alice@example.com\"\ngcloud_path = \"{}\"\n",
            gcloud.display()
        );
        let vars = [
            (COMMIT_TOKEN_VAR, "jjscs1.p.s".into()),
            (AUTH_ORIGINS_VAR, "https://jj.example".into()),
        ];
        let with_commit_token = resolve(&entry, None, &vars)
            .unwrap()
            .interceptor_for(&origin("https://jj.example"))
            .unwrap();
        with_commit_token.prepare().await.unwrap();
        assert!(!runs.exists(), "the commit-token path ran gcloud");

        let mut ic = resolve(&entry, None, &[])
            .unwrap()
            .interceptor_for(&origin("https://jj.example"))
            .unwrap();
        let err = ic.call(Request::new(())).unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
        ic.prepare().await.unwrap();
        let req = ic.call(Request::new(())).unwrap();
        assert_eq!(
            req.metadata()
                .get("authorization")
                .unwrap()
                .to_str()
                .unwrap(),
            format!("Bearer {TOKEN}")
        );
        assert_eq!(fs::read_to_string(&runs).unwrap().lines().count(), 1);
    }

    #[test]
    fn rejects_explicitly_empty_variables_without_leaking_values() {
        for var in ["JJ_SERVER_CLIENT_AUTH_TOKEN_FILE", COMMIT_TOKEN_VAR] {
            for val in ["", "   "] {
                let result = resolve("", None, &[(var, val.into())])
                    .and_then(|auth| auth.interceptor_for(&origin("http://127.0.0.1:1")));
                let err = result.unwrap_err();
                assert!(
                    err.to_string().contains(var) && err.to_string().contains("empty"),
                    "{var}={val:?}: {err}"
                );
            }
        }
        let err = resolve("", None, &[(COMMIT_TOKEN_VAR, "secret\nnl".into())]).unwrap_err();
        assert!(!err.to_string().contains("secret"));
    }

    #[test]
    fn no_configuration_sends_nothing() {
        assert_eq!(
            headers(&ThinAuth::none(), "https://jj.example"),
            (None, None)
        );
    }
}
