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

//! Token sources: the fixed set of programs and endpoints that can mint a credential.
//!
//! # Invariants
//! The set is closed: `gcloud` (an absolute path, configured or resolved once from `PATH`)
//! and the GCE metadata server. Only the user's own, ownership-checked credentials file can
//! name a program (`gcloud_path`), and it always runs with the fixed gcloud argv.
//! A fetch is blocking and runs on its own thread, so the async callers work on any executor,
//! including a current-thread Tokio runtime, without `block_in_place`. A token is accepted
//! only if it is a well-formed JWT that is not expired by its own claims and, when the source
//! is pinned to an account, whose `email` equals that account.

use std::fmt;
use std::time::SystemTime;

use tonic::metadata::{Ascii, MetadataValue};

use crate::error::{AuthError, LocalFailure};
use crate::jwt::{peek_claims, usable_until};
use crate::token_file::{bearer_header, scrub};

/// Longest email shown from a token's unverified claim (the longest valid address).
const MAX_SHOWN_EMAIL_CHARS: usize = 254;

pub(crate) mod gce_metadata;
pub(crate) mod gcloud;

/// A token a source returned, after the checks in [`FetchedToken::accept`].
#[derive(Clone)]
pub(crate) struct FetchedToken {
    raw: String,
    pub(crate) header: MetadataValue<Ascii>,
    pub(crate) usable_until: SystemTime,
    pub(crate) email: Option<String>,
}

impl fmt::Debug for FetchedToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FetchedToken")
            .field("usable_until", &self.usable_until)
            .field("email", &self.email)
            .finish_non_exhaustive()
    }
}

impl Drop for FetchedToken {
    fn drop(&mut self) {
        scrub(std::mem::take(&mut self.raw).into_bytes());
    }
}

impl FetchedToken {
    /// Validates `raw` from `what` (for messages). `pinned` is the account the token's
    /// `email` must equal, ignoring ASCII case.
    pub(crate) fn accept(
        raw: String,
        fetched_at: SystemTime,
        pinned: Option<&str>,
        what: &str,
    ) -> Result<Self, AuthError> {
        let fail = |msg: String| AuthError::new(LocalFailure::TokenUnavailable, msg);
        let trimmed = raw.trim();
        let Some(claims) = peek_claims(trimmed) else {
            scrub(raw.into_bytes());
            return Err(fail(format!("{what} did not return an ID token")));
        };
        let Some(header) = bearer_header(trimmed) else {
            scrub(raw.into_bytes());
            return Err(fail(format!("{what} returned an invalid token")));
        };
        if let Some(pinned) = pinned {
            match &claims.email {
                Some(email) if email.eq_ignore_ascii_case(pinned) => {}
                Some(email) => {
                    scrub(raw.into_bytes());
                    // The claim is unverified text: no control characters reach the terminal.
                    let email: String = email
                        .chars()
                        .filter(|c| !c.is_control())
                        .take(MAX_SHOWN_EMAIL_CHARS)
                        .collect();
                    return Err(fail(format!(
                        "{what} returned a token for {email}, but this server is pinned to \
                         {pinned}; run `gcloud auth login {pinned}`"
                    )));
                }
                None => {
                    scrub(raw.into_bytes());
                    return Err(fail(format!(
                        "{what} returned a token without an email (probably a VM service \
                         account), but this server is pinned to {pinned}; run `gcloud auth \
                         login {pinned}`"
                    )));
                }
            }
        }
        let until = usable_until(&claims, fetched_at);
        if until <= SystemTime::now() {
            scrub(raw.into_bytes());
            return Err(fail(format!("{what} returned an expired token")));
        }
        let raw_trimmed = trimmed.to_string();
        scrub(raw.into_bytes());
        Ok(Self {
            raw: raw_trimmed,
            header,
            usable_until: until,
            email: claims.email,
        })
    }

    /// The raw token, for the per-user cache.
    pub(crate) fn raw(&self) -> &str {
        &self.raw
    }
}

/// A source of tokens for one origin.
pub(crate) trait TokenSource: Send + Sync + fmt::Debug {
    /// Fetches a token. Blocking; called on a dedicated thread.
    fn fetch(&self) -> Result<FetchedToken, AuthError>;
    /// Drops any stored copy of the token, so the next fetch gets a fresh one.
    fn forget(&self) {}
    /// Makes sure no later [`TokenSource::fetch`] returns a stored copy of `token`, which is no
    /// longer good for anyone. In memory only, so it can run under a state lock; `purge`
    /// deletes the copy. A source that stores nothing has nothing to do.
    fn discard(&self, token: &FetchedToken) {
        let _ = token;
    }
    /// Deletes the stored copy of a discarded `token` now, without dropping a newer token that
    /// another process stored meanwhile. Blocking file I/O: called on a dedicated thread.
    fn purge(&self, token: &FetchedToken) {
        let _ = token;
    }
    /// [`TokenSource::discard`] for this process only: the stored copy stays, because `token`
    /// is still good for others. In memory only.
    fn set_aside(&self, token: &FetchedToken) {
        let _ = token;
    }
    /// The source for messages, such as `gcloud (account alice@example.com)`.
    fn describe(&self) -> String;
    /// What the user can do when the server rejects this source's token.
    fn rejection_hint(&self) -> String {
        format!("Check the credential from {}.", self.describe())
    }
}

/// Runs `f` on a new thread and awaits its result without needing any particular executor.
pub(crate) async fn run_blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, AuthError> + Send + 'static,
) -> Result<T, AuthError> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .name("jj-server-token".into())
        .spawn(move || {
            let _ = tx.send(f());
        })
        .map_err(|e| {
            AuthError::new(
                LocalFailure::TokenUnavailable,
                format!("cannot start a thread to fetch a token: {e}"),
            )
        })?;
    rx.await.map_err(|_| {
        AuthError::new(
            LocalFailure::TokenUnavailable,
            "the token fetch thread ended without a result",
        )
    })?
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::jwt::make_test_jwt;

    fn jwt(email: Option<&str>, exp_in: i64) -> String {
        let exp = (SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64
            + exp_in) as u64;
        match email {
            Some(e) => make_test_jwt(&serde_json::json!({"exp": exp, "email": e})),
            None => make_test_jwt(&serde_json::json!({"exp": exp})),
        }
    }

    /// A token for another account, or with no account, is discarded.
    #[test]
    fn accept_enforces_the_pinned_account_and_expiry() {
        let now = SystemTime::now();
        let ok = FetchedToken::accept(
            jwt(Some("Alice@Example.com"), 3600),
            now,
            Some("alice@example.com"),
            "gcloud",
        )
        .unwrap();
        assert!(ok.header.to_str().unwrap().starts_with("Bearer ey"));
        assert!(ok.usable_until <= now + Duration::from_secs(3600));
        let other = FetchedToken::accept(
            jwt(Some("bob@example.com"), 3600),
            now,
            Some("alice@example.com"),
            "gcloud",
        )
        .unwrap_err();
        assert!(
            other.message().contains("bob@example.com")
                && other.message().contains("alice@example.com"),
            "{other}"
        );
        let none = FetchedToken::accept(jwt(None, 3600), now, Some("alice@example.com"), "gcloud")
            .unwrap_err();
        assert!(none.message().contains("without an email"), "{none}");
        assert!(FetchedToken::accept(jwt(None, 3600), now, None, "metadata").is_ok());
        let expired = FetchedToken::accept(
            jwt(Some("alice@example.com"), -10),
            now,
            Some("alice@example.com"),
            "gcloud",
        )
        .unwrap_err();
        assert!(expired.message().contains("expired"), "{expired}");
        let garbage = FetchedToken::accept("not a token".into(), now, None, "gcloud").unwrap_err();
        assert!(!garbage.message().contains("not a token"));
    }

    #[test]
    fn run_blocking_works_on_a_current_thread_runtime() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let v = rt.block_on(run_blocking(|| {
            std::thread::sleep(Duration::from_millis(20));
            Ok(7)
        }));
        assert_eq!(v.unwrap(), 7);
    }
}
