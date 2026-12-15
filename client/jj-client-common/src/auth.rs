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

//! Shared actor and commit-scoped credential resolution for `jj` and `jj-sync`.

use std::env;
use std::fs;
use std::path::Path;

use tonic::metadata::MetadataValue;
use tonic::{Request, Status};

pub const DEFAULT_ATE_TRUST_BUNDLE_PATH: &str = "/run/ate/egress-trust-bundle/trust-bundle.pem";
pub const COMMIT_TOKEN_HEADER: &str = "x-jj-server-commit-token";

fn format_bearer_header(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed
        .split_once(char::is_whitespace)
        .is_some_and(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
    {
        trimmed.to_string()
    } else {
        format!("Bearer {trimmed}")
    }
}

/// Resolves an explicit commit-scoped token from `JJ_SERVER_COMMIT_TOKEN`.
pub fn resolve_commit_token() -> Option<String> {
    resolve_commit_token_with(|key| env::var(key).ok())
}

/// Testable resolver for `JJ_SERVER_COMMIT_TOKEN`.
pub fn resolve_commit_token_with<FEnv>(get_env: FEnv) -> Option<String>
where
    FEnv: Fn(&str) -> Option<String>,
{
    get_env("JJ_SERVER_COMMIT_TOKEN")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// Resolves the `Authorization` header value from `JJ_SERVER_TOKEN_FILE`, `JJ_SERVER_ACTOR_TOKEN`,
/// `JJ_SERVER_TOKEN`, or a non-empty ATE egress trust bundle file (`ATE_TRUST_BUNDLE` or
/// `/run/ate/egress-trust-bundle/trust-bundle.pem`). Never falls back to `Bearer placeholder`.
/// Callers needing fail-closed diagnostics for a broken `JJ_SERVER_TOKEN_FILE` should use
/// `try_resolve_actor_bearer_header`.
pub fn resolve_actor_bearer_header() -> Option<String> {
    try_resolve_actor_bearer_header().ok().flatten()
}

/// Fail-closed variant of `resolve_actor_bearer_header` that returns `Err` when
/// `JJ_SERVER_TOKEN_FILE` is set but unreadable or empty.
pub fn try_resolve_actor_bearer_header() -> Result<Option<String>, String> {
    resolve_actor_bearer_header_with_reader(
        |key| env::var(key).ok(),
        |path| fs::read_to_string(path).map_err(|e| e.to_string()),
        |path| {
            fs::metadata(path)
                .map(|m| m.is_file() && m.len() > 0)
                .unwrap_or(false)
        },
    )
}

/// Testable resolver parameterized by environment lookup and non-empty file predicate.
pub fn resolve_actor_bearer_header_with<FEnv, FFile>(
    get_env: FEnv,
    file_non_empty: FFile,
) -> Option<String>
where
    FEnv: Fn(&str) -> Option<String>,
    FFile: Fn(&Path) -> bool,
{
    resolve_actor_bearer_header_with_reader(
        get_env,
        |path| fs::read_to_string(path).map_err(|e| e.to_string()),
        file_non_empty,
    )
    .ok()
    .flatten()
}

/// Testable resolver parameterized by environment lookup, token-file reader, and bundle predicate.
/// Returns `Err` when `JJ_SERVER_TOKEN_FILE` is set but unreadable or empty so callers fail closed.
pub fn resolve_actor_bearer_header_with_reader<FEnv, FRead, FFile>(
    get_env: FEnv,
    read_file: FRead,
    file_non_empty: FFile,
) -> Result<Option<String>, String>
where
    FEnv: Fn(&str) -> Option<String>,
    FRead: Fn(&Path) -> Result<String, String>,
    FFile: Fn(&Path) -> bool,
{
    if let Some(path) = get_env("JJ_SERVER_TOKEN_FILE") {
        let trimmed_path = path.trim();
        if !trimmed_path.is_empty() {
            let raw = read_file(Path::new(trimmed_path))
                .map_err(|e| format!("failed to read JJ_SERVER_TOKEN_FILE {trimmed_path}: {e}"))?;
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Err(format!("JJ_SERVER_TOKEN_FILE {trimmed_path} is empty"));
            }
            return Ok(Some(format_bearer_header(trimmed)));
        }
    }
    for key in ["JJ_SERVER_ACTOR_TOKEN", "JJ_SERVER_TOKEN"] {
        if let Some(tok) = get_env(key) {
            let trimmed = tok.trim();
            if !trimmed.is_empty() {
                return Ok(Some(format_bearer_header(trimmed)));
            }
        }
    }
    let env_bundle = get_env("ATE_TRUST_BUNDLE").and_then(|v| {
        let trimmed = v.trim().to_string();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed)
        }
    });
    for candidate in env_bundle
        .into_iter()
        .chain(std::iter::once(DEFAULT_ATE_TRUST_BUNDLE_PATH.to_string()))
    {
        if file_non_empty(Path::new(&candidate)) {
            return Ok(Some("Bearer ate-egress-replace".to_string()));
        }
    }
    Ok(None)
}

/// Injects resolved commit-scoped (`x-jj-server-commit-token`) and/or actor bearer
/// (`authorization`) headers on outbound gRPC requests, or fails closed.
#[allow(clippy::result_large_err)]
pub fn auth_interceptor(req: Request<()>) -> Result<Request<()>, Status> {
    auth_interceptor_with_reader(
        req,
        |key| env::var(key).ok(),
        |path| fs::read_to_string(path).map_err(|e| e.to_string()),
        |path| {
            fs::metadata(path)
                .map(|m| m.is_file() && m.len() > 0)
                .unwrap_or(false)
        },
    )
}

/// Testable interceptor parameterized by environment lookup and non-empty file predicate.
#[allow(clippy::result_large_err)]
pub fn auth_interceptor_with<FEnv, FFile>(
    req: Request<()>,
    get_env: FEnv,
    file_non_empty: FFile,
) -> Result<Request<()>, Status>
where
    FEnv: Fn(&str) -> Option<String>,
    FFile: Fn(&Path) -> bool,
{
    auth_interceptor_with_reader(
        req,
        get_env,
        |path| fs::read_to_string(path).map_err(|e| e.to_string()),
        file_non_empty,
    )
}

/// Testable interceptor parameterized by environment lookup, token-file reader, and bundle predicate.
#[allow(clippy::result_large_err)]
pub fn auth_interceptor_with_reader<FEnv, FRead, FFile>(
    mut req: Request<()>,
    get_env: FEnv,
    read_file: FRead,
    file_non_empty: FFile,
) -> Result<Request<()>, Status>
where
    FEnv: Fn(&str) -> Option<String>,
    FRead: Fn(&Path) -> Result<String, String>,
    FFile: Fn(&Path) -> bool,
{
    if !req.metadata().contains_key(COMMIT_TOKEN_HEADER) {
        if let Some(commit_tok) = resolve_commit_token_with(&get_env) {
            let val = MetadataValue::try_from(commit_tok).map_err(|_| {
                Status::invalid_argument("JJ_SERVER_COMMIT_TOKEN contains invalid metadata bytes")
            })?;
            req.metadata_mut().insert(COMMIT_TOKEN_HEADER, val);
        }
    }

    if !req.metadata().contains_key("authorization") {
        let header = resolve_actor_bearer_header_with_reader(&get_env, read_file, file_non_empty)
            .map_err(Status::unauthenticated)?;
        if let Some(header) = header {
            let val = MetadataValue::try_from(header).map_err(|_| {
                Status::invalid_argument(
                    "resolved Authorization header contains invalid metadata bytes",
                )
            })?;
            req.metadata_mut().insert("authorization", val);
        } else if !req.metadata().contains_key(COMMIT_TOKEN_HEADER) {
            return Err(Status::unauthenticated(
                "JJ_SERVER_ACTOR_TOKEN (or JJ_SERVER_TOKEN / JJ_SERVER_TOKEN_FILE / JJ_SERVER_COMMIT_TOKEN) is required outside an ATE actor sandbox",
            ));
        }
    }
    Ok(req)
}

#[cfg(test)]
mod tests {
    use std::fs;

    use tempfile::Builder;

    use super::*;
    use crate::test_support::isolated_temp_root;

    #[test]
    fn prefers_explicit_actor_token_then_jj_server_token() {
        let hdr = resolve_actor_bearer_header_with(
            |k| match k {
                "JJ_SERVER_ACTOR_TOKEN" => Some("  tok-123  ".into()),
                "JJ_SERVER_TOKEN" => Some("tok-fallback".into()),
                _ => None,
            },
            |_| false,
        );
        assert_eq!(hdr.as_deref(), Some("Bearer tok-123"));

        let fallback = resolve_actor_bearer_header_with(
            |k| match k {
                "JJ_SERVER_TOKEN" => Some("tok-456".into()),
                _ => None,
            },
            |_| false,
        );
        assert_eq!(fallback.as_deref(), Some("Bearer tok-456"));

        let already_prefixed = resolve_actor_bearer_header_with(
            |k| match k {
                "JJ_SERVER_TOKEN" => Some("Bearer pre-789".into()),
                _ => None,
            },
            |_| false,
        );
        assert_eq!(already_prefixed.as_deref(), Some("Bearer pre-789"));
    }

    #[test]
    fn forwards_commit_token_header_with_or_without_bearer() {
        let only_commit = auth_interceptor_with(
            Request::new(()),
            |k| match k {
                "JJ_SERVER_COMMIT_TOKEN" => Some("jjscs1.abc.def".into()),
                _ => None,
            },
            |_| false,
        )
        .expect("commit token alone authenticates");
        assert_eq!(
            only_commit
                .metadata()
                .get(COMMIT_TOKEN_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("jjscs1.abc.def")
        );
        assert!(only_commit.metadata().get("authorization").is_none());

        let both = auth_interceptor_with(
            Request::new(()),
            |k| match k {
                "JJ_SERVER_COMMIT_TOKEN" => Some("jjscs1.abc.def".into()),
                "JJ_SERVER_TOKEN" => Some("jjscs1.abc.def".into()),
                _ => None,
            },
            |_| false,
        )
        .expect("commit token + bearer token");
        assert_eq!(
            both.metadata()
                .get(COMMIT_TOKEN_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("jjscs1.abc.def")
        );
        assert_eq!(
            both.metadata()
                .get("authorization")
                .and_then(|v| v.to_str().ok()),
            Some("Bearer jjscs1.abc.def")
        );
    }

    #[test]
    fn allows_ate_replace_only_when_trust_bundle_is_non_empty_file() {
        let tmp = Builder::new()
            .prefix("ate-bundle-")
            .tempdir_in(isolated_temp_root())
            .unwrap();
        let empty = tmp.path().join("empty.pem");
        fs::write(&empty, b"").unwrap();
        let valid = tmp.path().join("valid.pem");
        fs::write(&valid, b"-----BEGIN CERTIFICATE-----\n").unwrap();

        let is_non_empty = |p: &Path| {
            fs::metadata(p)
                .map(|m| m.is_file() && m.len() > 0)
                .unwrap_or(false)
        };

        assert_eq!(
            resolve_actor_bearer_header_with(
                |k| (k == "ATE_TRUST_BUNDLE").then(|| empty.display().to_string()),
                is_non_empty,
            ),
            None
        );
        assert_eq!(
            resolve_actor_bearer_header_with(
                |k| (k == "ATE_TRUST_BUNDLE").then(|| valid.display().to_string()),
                is_non_empty,
            )
            .as_deref(),
            Some("Bearer ate-egress-replace")
        );
    }

    #[test]
    fn resolves_token_file_and_fails_closed_when_token_file_broken() {
        // JJ_SERVER_TOKEN_FILE takes precedence over env tokens (matching jj-vfs and jj-lite).
        let hdr = resolve_actor_bearer_header_with_reader(
            |k| match k {
                "JJ_SERVER_TOKEN_FILE" => Some("/tmp/sa.jwt".into()),
                "JJ_SERVER_ACTOR_TOKEN" => Some("env-actor-tok".into()),
                "JJ_SERVER_TOKEN" => Some("env-tok".into()),
                _ => None,
            },
            |p| {
                assert_eq!(p, Path::new("/tmp/sa.jwt"));
                Ok("  file-jwt-123\n".into())
            },
            |_| false,
        )
        .expect("token file succeeds");
        assert_eq!(hdr.as_deref(), Some("Bearer file-jwt-123"));

        let prefixed = resolve_actor_bearer_header_with_reader(
            |k| (k == "JJ_SERVER_TOKEN_FILE").then(|| "/tmp/sa.jwt".into()),
            |_| Ok("Bearer already-prefixed\n".into()),
            |_| false,
        )
        .expect("prefixed token file succeeds");
        assert_eq!(prefixed.as_deref(), Some("Bearer already-prefixed"));

        // An empty or unreadable JJ_SERVER_TOKEN_FILE must fail closed even when env tokens or ATE bundle exist.
        let empty_err = auth_interceptor_with_reader(
            Request::new(()),
            |k| match k {
                "JJ_SERVER_TOKEN_FILE" => Some("/tmp/empty.jwt".into()),
                "JJ_SERVER_TOKEN" => Some("fallback-env-tok".into()),
                "ATE_TRUST_BUNDLE" => Some("/run/ate/bundle.pem".into()),
                _ => None,
            },
            |_| Ok("   \n".into()),
            |_| true,
        )
        .unwrap_err();
        assert_eq!(empty_err.code(), tonic::Code::Unauthenticated);
        assert!(empty_err.message().contains("JJ_SERVER_TOKEN_FILE"));

        let missing_err = auth_interceptor_with_reader(
            Request::new(()),
            |k| match k {
                "JJ_SERVER_TOKEN_FILE" => Some("/tmp/missing.jwt".into()),
                "ATE_TRUST_BUNDLE" => Some("/run/ate/bundle.pem".into()),
                _ => None,
            },
            |_| Err("no such file".into()),
            |_| true,
        )
        .unwrap_err();
        assert_eq!(missing_err.code(), tonic::Code::Unauthenticated);
        assert!(missing_err.message().contains("JJ_SERVER_TOKEN_FILE"));
    }

    #[test]
    fn fails_closed_without_token_or_bundle() {
        let err = auth_interceptor_with(Request::new(()), |_| None, |_| false).unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
        assert!(err.message().contains("JJ_SERVER_ACTOR_TOKEN"));
        assert!(!err.message().contains("placeholder"));
    }
}
