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

//! Local credential failures and the marker that tells them apart from server statuses.
//!
//! # Invariants
//! A failure detected on the client becomes a `tonic::Status` carrying
//! [`LOCAL_FAILURE_HEADER`], so callers classify it by that marker, never by message text.
//! The marker carries an HMAC tag under a key made fresh in each process (see `seal`), and
//! [`LocalFailure::from_metadata`] accepts only this process's tags, so a server (or another
//! process, such as jj-server-daemon) cannot make its status look like a local failure.

use std::fmt;

use tonic::metadata::{MetadataMap, MetadataValue};

/// Metadata key on a locally generated `Status` naming the [`LocalFailure`].
pub const LOCAL_FAILURE_HEADER: &str = "x-jj-server-client-auth-failure";

/// The [`crate::seal`] label of the local-failure marker.
const MARKER_LABEL: &str = "local-failure";

/// What went wrong on the client before any credential left the process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum LocalFailure {
    /// The user-level credentials file is unreadable, untrusted or invalid.
    CredentialsFile,
    /// A legacy `JJ_SERVER_CLIENT_AUTH*` variable is invalid.
    LegacyVariable,
    /// The server URL is not a valid origin.
    InvalidOrigin,
    /// A credential would cross the network in clear without a per-origin override.
    Plaintext,
    /// A legacy variable and a credentials-file entry both apply to one origin.
    Conflict,
    /// The user configured credentials, but none is bound to this origin, so the request is
    /// not sent.
    Unbound,
    /// The configured source could not produce a token.
    TokenUnavailable,
}

impl LocalFailure {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CredentialsFile => "credentials-file",
            Self::LegacyVariable => "legacy-variable",
            Self::InvalidOrigin => "invalid-origin",
            Self::Plaintext => "plaintext",
            Self::Conflict => "conflict",
            Self::Unbound => "unbound",
            Self::TokenUnavailable => "token-unavailable",
        }
    }

    pub fn from_marker(raw: &str) -> Option<Self> {
        [
            Self::CredentialsFile,
            Self::LegacyVariable,
            Self::InvalidOrigin,
            Self::Plaintext,
            Self::Conflict,
            Self::Unbound,
            Self::TokenUnavailable,
        ]
        .into_iter()
        .find(|f| f.as_str() == raw)
    }

    /// Reads the marker from a status's metadata. Only a marker made by this process (its
    /// HMAC tag verifies under this process's key) counts.
    pub fn from_metadata(meta: &MetadataMap) -> Option<Self> {
        let value = meta.get(LOCAL_FAILURE_HEADER)?.to_str().ok()?;
        let (kind, tag) = value.split_once(';')?;
        if !crate::seal::verify(MARKER_LABEL, kind, tag) {
            return None;
        }
        Self::from_marker(kind)
    }
}

/// A local credential failure: a kind plus a message for the user. The message names the
/// origin and the setting involved, and never contains a token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthError {
    kind: LocalFailure,
    message: String,
}

impl AuthError {
    pub fn new(kind: LocalFailure, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }

    pub fn kind(&self) -> LocalFailure {
        self.kind
    }

    pub fn message(&self) -> &str {
        &self.message
    }

    /// The `UNAUTHENTICATED` status carrying [`LOCAL_FAILURE_HEADER`].
    pub fn to_status(&self) -> tonic::Status {
        let mut meta = MetadataMap::new();
        let kind = self.kind.as_str();
        if let Some(tag) = crate::seal::sign(MARKER_LABEL, kind)
            && let Ok(value) = MetadataValue::try_from(format!("{kind};{tag}"))
        {
            meta.insert(LOCAL_FAILURE_HEADER, value);
        }
        tonic::Status::with_metadata(tonic::Code::Unauthenticated, self.message.clone(), meta)
    }
}

impl fmt::Display for AuthError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for AuthError {}

impl From<AuthError> for tonic::Status {
    fn from(err: AuthError) -> Self {
        err.to_status()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_carries_a_marker_that_round_trips() {
        for kind in [
            LocalFailure::CredentialsFile,
            LocalFailure::LegacyVariable,
            LocalFailure::InvalidOrigin,
            LocalFailure::Plaintext,
            LocalFailure::Conflict,
            LocalFailure::Unbound,
            LocalFailure::TokenUnavailable,
        ] {
            let status = AuthError::new(kind, "msg").to_status();
            assert_eq!(status.code(), tonic::Code::Unauthenticated);
            assert_eq!(LocalFailure::from_metadata(status.metadata()), Some(kind));
        }
        assert_eq!(LocalFailure::from_marker("other"), None);
    }

    #[test]
    fn a_marker_without_this_processs_secret_is_ignored() {
        for forged in ["plaintext", "plaintext;0000", "plaintext;", ";"] {
            let mut meta = MetadataMap::new();
            meta.insert(LOCAL_FAILURE_HEADER, forged.parse().unwrap());
            assert_eq!(LocalFailure::from_metadata(&meta), None, "{forged}");
        }
        let mut meta = MetadataMap::new();
        let tag = crate::seal::sign(MARKER_LABEL, "conflict").unwrap();
        // A valid tag for one kind does not vouch for another.
        meta.insert(
            LOCAL_FAILURE_HEADER,
            format!("plaintext;{tag}").parse().unwrap(),
        );
        assert_eq!(LocalFailure::from_metadata(&meta), None);
    }
}
