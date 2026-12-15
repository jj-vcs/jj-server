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

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;

use crate::config::ServerConfig;
use crate::error_util::{StoreError, StoreResult};
use crate::traits::CallerIdentity;

type HmacSha256 = Hmac<Sha256>;

pub const COMMIT_TOKEN_PREFIX: &str = "jjscs1.";
pub const COMMIT_TOKEN_VERSION: u8 = 1;
pub const MIN_COMMIT_TOKEN_SECRET_BYTES: usize = 16;
pub const MAX_COMMIT_TOKEN_TTL_SECONDS: i64 = 24 * 3600;
const CLOCK_SKEW_LEEWAY_SECONDS: i64 = 60;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitTokenClaims {
    pub v: u8,
    pub project_id: String,
    pub commit_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_tree_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_commit_id: Option<String>,
    pub iat: i64,
    pub exp: i64,
    #[serde(default)]
    pub iss: String,
    #[serde(default)]
    pub sub: String,
}

/// Returns whether a raw bearer token carries the commit-scoped token prefix (`jjscs1.`).
pub fn is_commit_scoped_token(token: &str) -> bool {
    token.starts_with(COMMIT_TOKEN_PREFIX)
}

/// Mints and verifies HMAC-SHA256 read-only bearer tokens scoped to a single immutable
/// `(project_id, commit_id)` pair (`jjscs1.<base64url(claims_json)>.<base64url(hmac_sha256)>`).
///
/// Format is intentionally simple and byte-for-byte shared with Go `build/bazel-build/pkg/auth`.
#[derive(Clone)]
pub struct CommitTokenAuthority {
    secret: Option<Vec<u8>>,
    default_ttl_secs: u64,
}

impl CommitTokenAuthority {
    pub fn disabled() -> Self {
        Self {
            secret: None,
            default_ttl_secs: 1800,
        }
    }

    pub fn from_secret(secret: impl Into<Vec<u8>>, default_ttl_secs: u64) -> StoreResult<Self> {
        let bytes = secret.into();
        if bytes.len() < MIN_COMMIT_TOKEN_SECRET_BYTES {
            return Err(StoreError::InvalidArgument(format!(
                "commit token secret must be at least {MIN_COMMIT_TOKEN_SECRET_BYTES} bytes, got {}",
                bytes.len()
            )));
        }
        Ok(Self {
            secret: Some(bytes),
            default_ttl_secs: default_ttl_secs.clamp(1, MAX_COMMIT_TOKEN_TTL_SECONDS as u64),
        })
    }

    pub fn from_config(config: &ServerConfig) -> StoreResult<Self> {
        let raw_secret = if let Some(ref inline) = config.commit_token_secret {
            let trimmed = inline.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.as_bytes().to_vec())
            }
        } else if let Some(ref path) = config.commit_token_secret_file {
            let text = std::fs::read_to_string(path).map_err(|e| {
                StoreError::InvalidArgument(format!("read commit_token_secret_file {path:?}: {e}"))
            })?;
            let trimmed = text.trim();
            if trimmed.is_empty() {
                return Err(StoreError::InvalidArgument(format!(
                    "commit_token_secret_file {path:?} is empty"
                )));
            }
            Some(trimmed.as_bytes().to_vec())
        } else {
            None
        };

        match raw_secret {
            Some(bytes) => Self::from_secret(bytes, config.commit_token_ttl_seconds),
            None => Ok(Self::disabled()),
        }
    }

    pub fn is_configured(&self) -> bool {
        self.secret.is_some()
    }

    pub fn default_ttl_secs(&self) -> u64 {
        self.default_ttl_secs
    }

    pub fn mint(
        &self,
        project_id: &str,
        commit_id_hex: &str,
        base_tree_id_hex: Option<&str>,
        ttl_secs: Option<u64>,
        subject: &str,
    ) -> Result<(String, i64), tonic::Status> {
        let now = chrono::Utc::now().timestamp();
        self.mint_with_base_commit_at(
            project_id,
            commit_id_hex,
            base_tree_id_hex,
            None,
            ttl_secs,
            subject,
            now,
        )
    }

    pub fn mint_with_base_commit(
        &self,
        project_id: &str,
        commit_id_hex: &str,
        base_tree_id_hex: Option<&str>,
        base_commit_id_hex: Option<&str>,
        ttl_secs: Option<u64>,
        subject: &str,
    ) -> Result<(String, i64), tonic::Status> {
        let now = chrono::Utc::now().timestamp();
        self.mint_with_base_commit_at(
            project_id,
            commit_id_hex,
            base_tree_id_hex,
            base_commit_id_hex,
            ttl_secs,
            subject,
            now,
        )
    }

    pub fn mint_at(
        &self,
        project_id: &str,
        commit_id_hex: &str,
        base_tree_id_hex: Option<&str>,
        ttl_secs: Option<u64>,
        subject: &str,
        now_unix: i64,
    ) -> Result<(String, i64), tonic::Status> {
        self.mint_with_base_commit_at(
            project_id,
            commit_id_hex,
            base_tree_id_hex,
            None,
            ttl_secs,
            subject,
            now_unix,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn mint_with_base_commit_at(
        &self,
        project_id: &str,
        commit_id_hex: &str,
        base_tree_id_hex: Option<&str>,
        base_commit_id_hex: Option<&str>,
        ttl_secs: Option<u64>,
        subject: &str,
        now_unix: i64,
    ) -> Result<(String, i64), tonic::Status> {
        let secret = self.secret.as_deref().ok_or_else(|| {
            tonic::Status::failed_precondition(
                "commit-scoped token minting is not configured (set JJ_SERVER_COMMIT_TOKEN_SECRET)",
            )
        })?;
        let project_id = project_id.trim();
        if project_id.is_empty()
            || project_id.contains('/')
            || project_id.chars().any(char::is_control)
        {
            return Err(tonic::Status::invalid_argument(format!(
                "invalid project_id {project_id:?}"
            )));
        }
        let commit_norm = validate_hex_oid("commit_id", commit_id_hex)?;
        let base_tree_norm = match base_tree_id_hex.map(str::trim).filter(|s| !s.is_empty()) {
            Some(raw) => {
                let norm = validate_hex_oid("base_tree_id", raw)?;
                if norm.len() != commit_norm.len() {
                    return Err(tonic::Status::invalid_argument(
                        "base_tree_id hash length must match commit_id",
                    ));
                }
                Some(norm)
            }
            None => None,
        };
        let base_commit_norm = match base_commit_id_hex.map(str::trim).filter(|s| !s.is_empty()) {
            Some(raw) => {
                let norm = validate_hex_oid("base_commit_id", raw)?;
                if norm.len() != commit_norm.len() {
                    return Err(tonic::Status::invalid_argument(
                        "base_commit_id hash length must match commit_id",
                    ));
                }
                Some(norm)
            }
            None => None,
        };

        let ttl = ttl_secs.unwrap_or(self.default_ttl_secs) as i64;
        if ttl <= 0 || ttl > MAX_COMMIT_TOKEN_TTL_SECONDS {
            return Err(tonic::Status::invalid_argument(format!(
                "commit token ttl_seconds {ttl} must be between 1 and {MAX_COMMIT_TOKEN_TTL_SECONDS}"
            )));
        }
        let exp = now_unix.saturating_add(ttl);
        let sub = if subject.trim().is_empty() {
            format!("commit-scope/{project_id}/{commit_norm}")
        } else {
            subject.trim().to_string()
        };

        let claims = CommitTokenClaims {
            v: COMMIT_TOKEN_VERSION,
            project_id: project_id.to_string(),
            commit_id: commit_norm,
            base_tree_id: base_tree_norm,
            base_commit_id: base_commit_norm,
            iat: now_unix,
            exp,
            iss: "jj-server".to_string(),
            sub,
        };
        let payload_json = serde_json::to_vec(&claims)
            .map_err(|e| tonic::Status::internal(format!("serialize commit token claims: {e}")))?;
        let payload_b64 = URL_SAFE_NO_PAD.encode(payload_json);
        let signing_input = format!("{COMMIT_TOKEN_PREFIX}{payload_b64}");

        let mut mac = HmacSha256::new_from_slice(secret)
            .map_err(|e| tonic::Status::internal(format!("init HMAC-SHA256: {e}")))?;
        mac.update(signing_input.as_bytes());
        let sig_b64 = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());

        Ok((format!("{signing_input}.{sig_b64}"), exp))
    }

    pub fn verify(&self, token: &str) -> Result<CallerIdentity, tonic::Status> {
        let now = chrono::Utc::now().timestamp();
        self.verify_at(token, now)
    }

    pub fn verify_at(&self, token: &str, now_unix: i64) -> Result<CallerIdentity, tonic::Status> {
        let secret = self.secret.as_deref().ok_or_else(|| {
            tonic::Status::unauthenticated(
                "commit-scoped token verification is not configured on jj-server",
            )
        })?;
        let rest = token.strip_prefix(COMMIT_TOKEN_PREFIX).ok_or_else(|| {
            tonic::Status::unauthenticated("malformed commit-scoped token prefix")
        })?;
        let (payload_b64, sig_b64) = rest.split_once('.').ok_or_else(|| {
            tonic::Status::unauthenticated("malformed commit-scoped token structure")
        })?;
        if payload_b64.is_empty() || sig_b64.is_empty() || sig_b64.contains('.') {
            return Err(tonic::Status::unauthenticated(
                "malformed commit-scoped token segments",
            ));
        }

        let sig_bytes = URL_SAFE_NO_PAD.decode(sig_b64).map_err(|_| {
            tonic::Status::unauthenticated("invalid base64url signature in commit-scoped token")
        })?;
        let signing_input = format!("{COMMIT_TOKEN_PREFIX}{payload_b64}");
        let mut mac = HmacSha256::new_from_slice(secret)
            .map_err(|e| tonic::Status::internal(format!("init HMAC-SHA256: {e}")))?;
        mac.update(signing_input.as_bytes());
        mac.verify_slice(&sig_bytes).map_err(|_| {
            tonic::Status::unauthenticated("commit-scoped token signature verification failed")
        })?;

        let payload_bytes = URL_SAFE_NO_PAD.decode(payload_b64).map_err(|_| {
            tonic::Status::unauthenticated("invalid base64url payload in commit-scoped token")
        })?;
        let claims: CommitTokenClaims = serde_json::from_slice(&payload_bytes).map_err(|e| {
            tonic::Status::unauthenticated(format!("invalid commit-scoped token claims JSON: {e}"))
        })?;

        if claims.v != COMMIT_TOKEN_VERSION {
            return Err(tonic::Status::unauthenticated(format!(
                "unsupported commit-scoped token version {}",
                claims.v
            )));
        }
        if claims.project_id.trim().is_empty()
            || claims.project_id.contains('/')
            || claims.project_id.chars().any(char::is_control)
        {
            return Err(tonic::Status::unauthenticated(
                "commit-scoped token has invalid project_id",
            ));
        }
        if claims.exp <= now_unix {
            return Err(tonic::Status::unauthenticated(
                "commit-scoped token has expired",
            ));
        }
        if claims.iat > now_unix + CLOCK_SKEW_LEEWAY_SECONDS {
            return Err(tonic::Status::unauthenticated(
                "commit-scoped token iat is in the future",
            ));
        }
        if claims.exp - claims.iat > MAX_COMMIT_TOKEN_TTL_SECONDS {
            return Err(tonic::Status::unauthenticated(
                "commit-scoped token lifetime exceeds maximum allowed TTL",
            ));
        }

        let commit_bytes = hex::decode(&claims.commit_id).map_err(|_| {
            tonic::Status::unauthenticated("commit-scoped token commit_id is not valid hex")
        })?;
        if commit_bytes.len() != 20 && commit_bytes.len() != 32 {
            return Err(tonic::Status::unauthenticated(
                "commit-scoped token commit_id must be 20 or 32 bytes",
            ));
        }
        let base_tree_id = match claims.base_tree_id {
            Some(ref raw) if !raw.is_empty() => {
                let bytes = hex::decode(raw).map_err(|_| {
                    tonic::Status::unauthenticated(
                        "commit-scoped token base_tree_id is not valid hex",
                    )
                })?;
                if bytes.len() != commit_bytes.len() {
                    return Err(tonic::Status::unauthenticated(
                        "commit-scoped token base_tree_id length does not match commit_id",
                    ));
                }
                Some(bytes)
            }
            _ => None,
        };

        let base_commit_id = match claims.base_commit_id {
            Some(ref raw) if !raw.is_empty() => {
                let bytes = hex::decode(raw).map_err(|_| {
                    tonic::Status::unauthenticated(
                        "commit-scoped token base_commit_id is not valid hex",
                    )
                })?;
                if bytes.len() != commit_bytes.len() {
                    return Err(tonic::Status::unauthenticated(
                        "commit-scoped token base_commit_id length does not match commit_id",
                    ));
                }
                Some(bytes)
            }
            _ => None,
        };

        let sub = if claims.sub.trim().is_empty() {
            format!("commit-scope/{}/{}", claims.project_id, claims.commit_id)
        } else {
            claims.sub
        };

        Ok(CallerIdentity::CommitScoped {
            sub,
            project_id: claims.project_id,
            commit_id: commit_bytes,
            base_tree_id,
            base_commit_id,
        })
    }
}

fn validate_hex_oid(field: &str, raw: &str) -> Result<String, tonic::Status> {
    let trimmed = raw.trim();
    let decoded = hex::decode(trimmed).map_err(|_| {
        tonic::Status::invalid_argument(format!("{field} {trimmed:?} must be valid hex"))
    })?;
    if decoded.len() != 20 && decoded.len() != 32 {
        return Err(tonic::Status::invalid_argument(format!(
            "{field} decoded length {} must be 20 (SHA-1) or 32 (SHA-256) bytes",
            decoded.len()
        )));
    }
    Ok(hex::encode(decoded))
}
