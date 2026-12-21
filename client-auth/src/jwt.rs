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

//! Reading, never verifying, the claims of an ID token a source returned.
//!
//! # Invariants
//! jj-server is the only verifier. The client reads `exp` only to schedule a refresh (capped
//! at one hour after the fetch, so a forged `exp` cannot keep a token in use longer), and
//! `email` only to check the pinned account and to choose hints. Nothing here grants access.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use serde::Deserialize;

/// The largest token accepted from a source.
pub(crate) const MAX_TOKEN_BYTES: usize = 16 * 1024;
/// A Google ID token lives one hour; a client never schedules use beyond that.
pub(crate) const MAX_TOKEN_LIFETIME: Duration = Duration::from_secs(3600);

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UnverifiedClaims {
    pub(crate) exp: SystemTime,
    pub(crate) email: Option<String>,
}

#[derive(Deserialize)]
struct RawClaims {
    exp: Option<serde_json::Value>,
    email: Option<serde_json::Value>,
}

/// Parses a compact JWT's payload. Returns `None` for anything that is not a well-formed
/// three-part token with a numeric `exp`.
pub(crate) fn peek_claims(token: &str) -> Option<UnverifiedClaims> {
    if token.len() > MAX_TOKEN_BYTES {
        return None;
    }
    let mut parts = token.split('.');
    let (Some(header), Some(payload), Some(signature), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return None;
    };
    let b64url = |s: &str| {
        !s.is_empty()
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    };
    if !(b64url(header) && b64url(payload) && b64url(signature)) {
        return None;
    }
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .ok()?;
    let raw: RawClaims = serde_json::from_slice(&bytes).ok()?;
    let exp_secs = raw.exp?.as_u64()?;
    let email = match raw.email {
        Some(serde_json::Value::String(s)) => Some(s),
        _ => None,
    };
    Some(UnverifiedClaims {
        exp: UNIX_EPOCH.checked_add(Duration::from_secs(exp_secs))?,
        email,
    })
}

/// When to stop using a token fetched at `fetched_at`: its `exp`, but never more than
/// [`MAX_TOKEN_LIFETIME`] after the fetch.
pub(crate) fn usable_until(claims: &UnverifiedClaims, fetched_at: SystemTime) -> SystemTime {
    claims.exp.min(fetched_at + MAX_TOKEN_LIFETIME)
}

#[cfg(test)]
pub(crate) fn make_test_jwt(claims: &serde_json::Value) -> String {
    let enc = |v: &[u8]| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(v);
    format!(
        "{}.{}.{}",
        enc(br#"{"alg":"RS256","typ":"JWT"}"#),
        enc(claims.to_string().as_bytes()),
        enc(b"not-a-real-signature")
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_exp_and_email_and_rejects_malformed_tokens() {
        let tok =
            make_test_jwt(&serde_json::json!({"exp": 2_000_000_000u64, "email": "a@b.example"}));
        let claims = peek_claims(&tok).unwrap();
        assert_eq!(claims.exp, UNIX_EPOCH + Duration::from_secs(2_000_000_000));
        assert_eq!(claims.email.as_deref(), Some("a@b.example"));
        let no_email = make_test_jwt(&serde_json::json!({"exp": 5, "email": 7}));
        assert_eq!(peek_claims(&no_email).unwrap().email, None);
        for bad in [
            "",
            "a.b",
            "a.b.c.d",
            "a..c",
            "a.b+c.d",
            &make_test_jwt(&serde_json::json!({"email": "a@b"})),
            &make_test_jwt(&serde_json::json!({"exp": "soon"})),
            &make_test_jwt(&serde_json::json!({"exp": -1})),
        ] {
            assert!(peek_claims(bad).is_none(), "{bad}");
        }
        assert!(peek_claims(&"a".repeat(MAX_TOKEN_BYTES + 1)).is_none());
    }

    /// A forged far-future `exp` cannot keep a token in use beyond one hour after the
    /// fetch; the client never treats claims as verified.
    #[test]
    fn a_forged_exp_cannot_extend_client_side_use() {
        let now = SystemTime::now();
        let forged = UnverifiedClaims {
            exp: now + Duration::from_secs(10 * 86_400),
            email: None,
        };
        assert_eq!(usable_until(&forged, now), now + MAX_TOKEN_LIFETIME);
        let short = UnverifiedClaims {
            exp: now + Duration::from_secs(60),
            email: None,
        };
        assert_eq!(usable_until(&short, now), short.exp);
    }
}
