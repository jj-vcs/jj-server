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

//! Client-side credentials for jj-server: which credential may go to which server origin.
//!
//! # Invariants
//! * Every origin decision and every dial use one [`Origin`] from one normaliser.
//! * A credential of any kind is attached only for an origin the user bound at user level, in
//!   the credentials file or (for now, with warnings) through the legacy variables. Nothing in
//!   a repository can bind an origin or name a program to run.
//! * A credentials-file entry never sends a credential in clear to a non-loopback host unless
//!   the entry sets `allow_plaintext`. Through jj-server-daemon the lib marks each request
//!   with its per-origin decision and the daemon refuses unmarked plaintext.
//! * Sources are a fixed set (`gcloud` with a pinned account, `gce_metadata`, `token_file`).
//!   Tokens are fetched off the request path and kept in memory; `gcloud` tokens may also be
//!   shared through the per-user, memory-backed cache (`cache`), never on persistent storage.
//!   Client reads of unverified claims only schedule refreshes, check the pinned account and
//!   choose messages.
//! * `status` classifies authentication statuses by code, reason and marker, and
//!   `AuthStatus` replaces a rejected token and retries once with the fresh one.
//! * Local failures carry [`LOCAL_FAILURE_HEADER`] so callers classify them without reading
//!   message text.
//!
//! # Process boundaries
//! The crate reads the user's environment and home directory. jj-server-lib, jj-server-thin
//! and jj-server-daemon use it. The jj-server binary links it only through jj-server-lib and
//! never calls it.

#[cfg(unix)]
mod cache;
pub mod credentials;
pub mod dial;
pub mod error;
mod jwt;
mod managed;
pub mod origin;
pub mod resolve;
mod seal;
mod source;
pub mod status;
mod token_file;

pub use credentials::{CredentialEntry, CredentialsFile, SourceSpec, default_credentials_path};
pub use error::{AuthError, LOCAL_FAILURE_HEADER, LocalFailure};
pub use origin::{Origin, OriginError};
pub use resolve::{
    AUTH_ORIGINS_VAR, AUTH_TOKEN_FILE_VAR, AUTH_TOKEN_VAR, AUTH_VAR_PREFIX, COMMIT_TOKEN_VAR,
    ClientAuth, LegacyEnv, OriginCredential, PLAINTEXT_MARKER_HEADER, check_plaintext_upstream,
    is_credential_env_var,
};
pub use status::{
    AuthDiagnosis, AuthProblem, AuthStatus, CLIENT_HINT_HEADER, LOCAL_DAEMON_REASON,
    daemon_refusal, diagnose_status, find_auth_diagnosis,
};
