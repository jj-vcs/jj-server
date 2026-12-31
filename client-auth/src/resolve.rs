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

//! Per-origin credential decisions.
//!
//! # Invariants
//! A credential, of any kind, is attached only for an origin the user bound at user level:
//! an entry in the credentials file, or a legacy `JJ_SERVER_CLIENT_AUTH_TOKEN[_FILE]`
//! variable. Loopback is not exempt. Decisions are per [`Origin`] and memoised per process,
//! so two repositories in one process get independent decisions.
//!
//! * A credentials-file entry is strict: a non-loopback `http://` origin is refused unless the
//!   entry sets `allow_plaintext`.
//! * Legacy variables keep working: with `JJ_SERVER_CLIENT_AUTH_ORIGINS` unset and no entries in
//!   the credentials file they apply to every `https://` and loopback origin, with a warning, and
//!   are refused for a non-loopback `http://` origin: nobody bound them to it, and a repository
//!   naming such an origin would otherwise get the token in clear. Once the credentials file has
//!   entries, unset means that they apply to no origin. When `JJ_SERVER_CLIENT_AUTH_ORIGINS` is set they apply
//!   only to the listed origins, and a listed plaintext non-loopback origin gets a warning.
//!   A later release makes the remaining warnings errors.
//! * A legacy variable and a file entry that both apply to one origin is an error, not a
//!   precedence rule.
//! * An invalid or untrusted credentials file, or an invalid legacy variable, fails every
//!   decision closed.
//! * An origin with no binding gets no credential. When the user configured credentials (a
//!   credentials file with entries, or a legacy bearer variable) and none applies to the
//!   origin, the decision is a local failure, so nothing is sent to a server the user never
//!   bound; with nothing configured, requests go out without a credential.
//! * An explicit `--token-file` (jj-server-thin) follows the rules of
//!   `JJ_SERVER_CLIENT_AUTH_TOKEN_FILE`, which it replaces: jj-server-thin takes its server from
//!   the working directory, so the flag alone does not show which server the user meant.
//! * Warnings go to `tracing` and to stderr, because the `jj` CLI hides tracing warnings by
//!   default. Only client entry points (jj, jj-server-thin, jj-server-daemon) reach this code.

use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};

use tonic::metadata::{Ascii, MetadataValue};

use crate::credentials::{CredentialsFile, SourceSpec, default_credentials_path};
use crate::error::{AuthError, LocalFailure};
use crate::managed::ManagedToken;
use crate::origin::Origin;
use crate::source::gce_metadata::GceMetadataSource;
use crate::source::gcloud::GcloudSource;
use crate::token_file::{TokenFileReader, bearer_header};

/// Legacy bearer token variable.
pub const AUTH_TOKEN_VAR: &str = "JJ_SERVER_CLIENT_AUTH_TOKEN";
/// Legacy bearer token file variable; it takes precedence over [`AUTH_TOKEN_VAR`].
pub const AUTH_TOKEN_FILE_VAR: &str = "JJ_SERVER_CLIENT_AUTH_TOKEN_FILE";
/// Comma-separated origins the legacy variables are bound to.
pub const AUTH_ORIGINS_VAR: &str = "JJ_SERVER_CLIENT_AUTH_ORIGINS";
/// Prefix of every client credential variable; stripped from spawned helper processes.
pub const AUTH_VAR_PREFIX: &str = "JJ_SERVER_CLIENT_AUTH";
/// Commit-scoped read token variable (jj-server-thin).
pub const COMMIT_TOKEN_VAR: &str = "JJ_SERVER_COMMIT_TOKEN";
/// Request marker from the lib to jj-server-daemon: the user allowed this request's credential
/// to reach its non-loopback `http://` upstream in clear.
pub const PLAINTEXT_MARKER_HEADER: &str = "x-jj-server-plaintext-credential";

/// Ends every refusal that a change to the user's settings fixes: they are read once, so a
/// program that keeps running (a daemon) must be told how to recover.
const RESTART_NOTE: &str =
    "A program that was already running sees the change only after a restart";

/// Whether an environment variable name holds a client credential and must not be passed to
/// helper processes.
pub fn is_credential_env_var(name: &std::ffi::OsStr) -> bool {
    name.to_str()
        .is_some_and(|n| n.starts_with(AUTH_VAR_PREFIX) || n == COMMIT_TOKEN_VAR)
}

/// The legacy credential variables, read once. `Debug` shows whether each is set, never the
/// token.
#[derive(Clone, Default)]
pub struct LegacyEnv {
    token: Option<Result<String, String>>,
    token_file: Option<Result<PathBuf, String>>,
    origins: Option<Result<HashSet<Origin>, String>>,
    /// The token file came from an explicit command-line flag, not the environment.
    token_file_flag: bool,
}

impl std::fmt::Debug for LegacyEnv {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LegacyEnv")
            .field(
                "token",
                &self
                    .token
                    .as_ref()
                    .map(|t| t.as_ref().map(|_| "<redacted>")),
            )
            .field("token_file", &self.token_file)
            .field("origins", &self.origins)
            .field("token_file_flag", &self.token_file_flag)
            .finish()
    }
}

impl LegacyEnv {
    pub fn from_env() -> Self {
        Self::from_lookup(|name| std::env::var_os(name))
    }

    pub fn from_lookup(lookup: impl Fn(&str) -> Option<OsString>) -> Self {
        let token = lookup(AUTH_TOKEN_VAR).and_then(|raw| match raw.into_string() {
            Ok(s) if s.trim().is_empty() => None,
            Ok(s) => Some(Ok(s.trim().to_string())),
            Err(_) => Some(Err(format!("{AUTH_TOKEN_VAR} is not valid UTF-8"))),
        });
        let token_file = lookup(AUTH_TOKEN_FILE_VAR).map(|raw| {
            if raw.is_empty() || raw.to_str().is_some_and(|s| s.trim().is_empty()) {
                Err(format!("{AUTH_TOKEN_FILE_VAR} is set but empty"))
            } else {
                Ok(PathBuf::from(raw))
            }
        });
        let origins = lookup(AUTH_ORIGINS_VAR).map(|raw| {
            let text = raw
                .into_string()
                .map_err(|_| format!("{AUTH_ORIGINS_VAR} is not valid UTF-8"))?;
            let mut set = HashSet::new();
            for part in text.split(',').map(str::trim).filter(|p| !p.is_empty()) {
                set.insert(Origin::parse(part).map_err(|e| format!("{AUTH_ORIGINS_VAR}: {e}"))?);
            }
            Ok(set)
        });
        Self {
            token,
            token_file,
            origins,
            token_file_flag: false,
        }
    }

    /// Replaces the token-file setting with an explicit `--token-file` flag. The flag is bound
    /// like `JJ_SERVER_CLIENT_AUTH_TOKEN_FILE`: to the origins listed in
    /// `JJ_SERVER_CLIENT_AUTH_ORIGINS`, or, with that unset, to `https://` and loopback origins
    /// with a warning, unless the credentials file has entries: then to none. jj-server-thin reads its server from the working directory's state, so
    /// binding the flag to whatever origin an invocation connects to would let a prepared
    /// directory choose where the token goes. A credentials-file entry for the same origin is
    /// still a conflict.
    pub fn with_token_file(mut self, path: PathBuf) -> Self {
        self.token_file = Some(Ok(path));
        self.token_file_flag = true;
        self
    }

    fn has_bearer(&self) -> bool {
        self.token.is_some() || self.token_file.is_some()
    }

    fn bearer_name(&self) -> &'static str {
        if self.token_file_flag {
            "--token-file"
        } else if self.token_file.is_some() {
            AUTH_TOKEN_FILE_VAR
        } else {
            AUTH_TOKEN_VAR
        }
    }
}

enum LegacyBinding {
    /// Listed in `JJ_SERVER_CLIENT_AUTH_ORIGINS`.
    Bound,
    /// `JJ_SERVER_CLIENT_AUTH_ORIGINS` is unset: sent, with a warning.
    Unbound,
    /// `JJ_SERVER_CLIENT_AUTH_ORIGINS` is set and does not list the origin: not sent.
    NotListed,
}

#[derive(Debug)]
enum CredentialKind {
    None,
    Static {
        header: MetadataValue<Ascii>,
        label: &'static str,
    },
    File {
        reader: TokenFileReader,
        from_credentials_file: bool,
    },
    Managed(Arc<ManagedToken>),
}

/// The credential decision for one origin. A `gcloud` or `gce_metadata` source keeps one
/// refreshing token per origin for the life of the process.
#[derive(Debug)]
pub struct OriginCredential {
    origin: Origin,
    kind: CredentialKind,
}

impl OriginCredential {
    /// A decision that attaches nothing.
    pub fn unauthenticated(origin: Origin) -> Arc<Self> {
        Arc::new(Self {
            origin,
            kind: CredentialKind::None,
        })
    }

    pub fn origin(&self) -> &Origin {
        &self.origin
    }

    /// A refreshing credential over `source`, for tests of the layers above it.
    #[cfg(test)]
    pub(crate) fn managed_for_test(
        origin: Origin,
        source: Arc<dyn crate::source::TokenSource>,
    ) -> Arc<Self> {
        Arc::new(Self {
            origin,
            kind: CredentialKind::Managed(Arc::new(ManagedToken::new(source))),
        })
    }

    pub fn has_credential(&self) -> bool {
        !matches!(self.kind, CredentialKind::None)
    }

    /// True when the credential crosses the network in clear; the lib then marks requests
    /// routed through jj-server-daemon with [`PLAINTEXT_MARKER_HEADER`].
    pub fn sends_plaintext(&self) -> bool {
        self.has_credential() && self.origin.is_plaintext_non_loopback()
    }

    /// Records that the server rejected the token whose `authorization` value is `sent`, if
    /// it is still the current one: a fresh token is fetched, and the per-user cache entry is
    /// deleted if it still holds the rejected token, while the rejected one keeps being sent
    /// until it is replaced.
    pub async fn reject_token_if_current(&self, sent: Option<&[u8]>) {
        if let CredentialKind::Managed(token) = &self.kind {
            token.reject_if_current(sent).await;
        }
    }

    /// [`OriginCredential::reject_token_if_current`] for a server that verified the token but
    /// does not admit its user: the per-user cache entry stays, for the user's other servers.
    pub fn set_token_aside_if_current(&self, sent: Option<&[u8]>) {
        if let CredentialKind::Managed(token) = &self.kind {
            token.set_aside_if_current(sent);
        }
    }

    /// Whether a call refused with `sent` can be sent again with another token without starting
    /// a fetch that [`OriginCredential::refetch_blocked`] rules out.
    pub fn replacement_expected(&self, sent: Option<&[u8]>) -> bool {
        match &self.kind {
            CredentialKind::Managed(token) => token.replacement_expected(sent),
            _ => false,
        }
    }

    /// Records that the server rejected a token fetched for the retry; see
    /// [`OriginCredential::refetch_blocked`].
    pub fn block_refetch(&self) {
        if let CredentialKind::Managed(token) = &self.kind {
            token.block_refetch();
        }
    }

    /// Whether a `not-admitted` refusal of `sent` may fetch a token now; if so, the caller has to follow
    /// with [`OriginCredential::set_token_aside_if_current`]. Repeated refusals wait longer each
    /// time, until [`OriginCredential::admitted`].
    pub fn start_not_admitted_fetch(&self, sent: Option<&[u8]>) -> bool {
        match &self.kind {
            CredentialKind::Managed(token) => token.start_not_admitted_fetch(sent),
            _ => false,
        }
    }

    #[cfg(test)]
    pub(crate) fn waits_after_not_admitted(&self) -> bool {
        matches!(&self.kind, CredentialKind::Managed(token) if token.waits_after_not_admitted())
    }

    /// Records that the server admitted a call with this credential.
    pub fn admitted(&self) {
        if let CredentialKind::Managed(token) = &self.kind {
            token.admitted();
        }
    }

    /// Whether a fresh token was rejected recently (30 s), so a rejection should neither drop
    /// the token nor fetch another one.
    pub fn refetch_blocked(&self) -> bool {
        match &self.kind {
            CredentialKind::Managed(token) => token.refetch_blocked(),
            _ => false,
        }
    }

    /// Whether a fresh token can be fetched (a `gcloud` or `gce_metadata` source).
    pub fn is_refreshable(&self) -> bool {
        matches!(self.kind, CredentialKind::Managed(_))
    }

    /// What the user can do when the server rejects this credential.
    pub fn rejection_hint(&self) -> String {
        match &self.kind {
            CredentialKind::None => {
                let file = default_credentials_path()
                    .map(|p| format!(" ({})", p.display()))
                    .unwrap_or_default();
                format!(
                    "This server needs a credential: add an entry for {} to the credentials \
                     file{file}.",
                    self.origin
                )
            }
            CredentialKind::Static { label, .. } => format!("Check the token in {label}."),
            CredentialKind::File { reader, .. } => {
                format!("Check the token in {}.", reader.path().display())
            }
            CredentialKind::Managed(token) => token.rejection_hint(),
        }
    }

    /// A description of the source for messages, such as `JJ_SERVER_CLIENT_AUTH_TOKEN`.
    pub fn source_description(&self) -> Option<String> {
        match &self.kind {
            CredentialKind::None => None,
            CredentialKind::Static { label, .. } => Some((*label).to_string()),
            CredentialKind::File {
                reader,
                from_credentials_file: true,
            } => Some(format!(
                "the token_file source ({})",
                reader.path().display()
            )),
            CredentialKind::File { reader, .. } => Some(reader.label().to_string()),
            CredentialKind::Managed(token) => Some(token.describe()),
        }
    }

    /// Makes the credential ready for synchronous use: for a `gcloud` or `gce_metadata`
    /// source, awaits a token (running the source off the request path, on its own thread).
    /// Works on any executor, including a current-thread Tokio runtime.
    pub async fn prepare(&self) -> Result<(), AuthError> {
        match &self.kind {
            CredentialKind::Managed(token) => token.ensure().await,
            _ => Ok(()),
        }
    }

    /// [`OriginCredential::prepare`] for a retry after the server rejected the token: fails,
    /// with the source's message, unless a fetch replaced the rejected token.
    pub async fn prepare_replacement(&self) -> Result<(), AuthError> {
        match &self.kind {
            CredentialKind::Managed(token) => token.ensure_replaced().await,
            _ => Ok(()),
        }
    }

    /// Drops the current token of a refreshing source, in memory and in the per-user cache,
    /// so the next [`OriginCredential::prepare`] fetches a fresh one. A no-op for other kinds.
    pub fn forget_token(&self) {
        if let CredentialKind::Managed(token) = &self.kind {
            token.forget();
        }
    }

    /// At most one live refresh task per origin. Dropping it allows a replacement. The
    /// caller spawns it on a long-lived Tokio runtime with timers enabled.
    pub fn refresh_task(&self) -> Option<impl std::future::Future<Output = ()> + Send + 'static> {
        match &self.kind {
            CredentialKind::Managed(token) => token.refresh_task(),
            _ => None,
        }
    }

    /// The `authorization` value for one request. Synchronous: it reads only warm state or a
    /// token file with its 5 s cache.
    pub fn authorization(&self) -> Result<Option<MetadataValue<Ascii>>, AuthError> {
        match &self.kind {
            CredentialKind::None => Ok(None),
            CredentialKind::Static { header, .. } => Ok(Some(header.clone())),
            CredentialKind::File { reader, .. } => reader
                .header()
                .map(Some)
                .map_err(|msg| AuthError::new(LocalFailure::TokenUnavailable, msg)),
            CredentialKind::Managed(token) => token.current().map(Some),
        }
    }
}

/// The process's credential configuration and its memoised per-origin decisions.
pub struct ClientAuth {
    file: Result<Option<CredentialsFile>, AuthError>,
    legacy: LegacyEnv,
    decisions: Mutex<HashMap<Origin, Arc<OriginCredential>>>,
    warned: Mutex<HashSet<String>>,
    /// Whether `gcloud` tokens go through the per-user cache in `$XDG_RUNTIME_DIR`.
    #[cfg_attr(not(unix), allow(dead_code))]
    token_cache: bool,
}

impl std::fmt::Debug for ClientAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientAuth").finish_non_exhaustive()
    }
}

impl ClientAuth {
    /// The configuration from the user's environment and default credentials file, loaded on
    /// first use. Changes take effect in the next process.
    pub fn global() -> &'static Self {
        static GLOBAL: OnceLock<ClientAuth> = OnceLock::new();
        GLOBAL.get_or_init(Self::from_user_environment)
    }

    /// Loads the default credentials file and the legacy variables.
    pub fn from_user_environment() -> Self {
        let file = match default_credentials_path() {
            Some(path) => CredentialsFile::load(&path),
            None => Ok(None),
        };
        Self::new(file, LegacyEnv::from_env()).with_per_user_token_cache()
    }

    pub fn new(file: Result<Option<CredentialsFile>, AuthError>, legacy: LegacyEnv) -> Self {
        Self {
            file,
            legacy,
            decisions: Mutex::new(HashMap::new()),
            warned: Mutex::new(HashSet::new()),
            token_cache: false,
        }
    }

    /// Shares `gcloud` tokens with the user's other processes through the per-user cache
    /// (see the `cache` module). Without it, as from [`ClientAuth::new`], tokens stay in this
    /// process's memory.
    pub fn with_per_user_token_cache(mut self) -> Self {
        self.token_cache = true;
        self
    }

    /// Parses `raw` as an origin and decides for it.
    pub fn for_url(&self, raw: &str) -> Result<Arc<OriginCredential>, AuthError> {
        let origin = Origin::parse(raw)
            .map_err(|e| AuthError::new(LocalFailure::InvalidOrigin, e.to_string()))?;
        self.decide(&origin)
    }

    /// The credential decision for `origin`, memoised for the life of `self`.
    pub fn decide(&self, origin: &Origin) -> Result<Arc<OriginCredential>, AuthError> {
        if let Some(existing) = self
            .decisions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(origin)
        {
            return Ok(Arc::clone(existing));
        }
        let decided = Arc::new(self.decide_uncached(origin)?);
        let mut map = self.decisions.lock().unwrap_or_else(|e| e.into_inner());
        Ok(Arc::clone(map.entry(origin.clone()).or_insert(decided)))
    }

    fn decide_uncached(&self, origin: &Origin) -> Result<OriginCredential, AuthError> {
        let file = self
            .file
            .as_ref()
            .map_err(|e| AuthError::new(e.kind(), format!("{}. {RESTART_NOTE}", e.message())))?;
        let entry = file.as_ref().and_then(|f| f.get(origin));
        let legacy = if self.legacy.has_bearer() {
            Some(self.legacy_binding(origin)?)
        } else {
            None
        };
        // An unset list binds nothing next to a file with entries, but a `--token-file` given for
        // this command is refused here rather than ignored without a word.
        let conflict = match &legacy {
            Some(LegacyBinding::Bound | LegacyBinding::Unbound) => true,
            Some(LegacyBinding::NotListed) => {
                self.legacy.token_file_flag && self.legacy.origins.is_none()
            }
            None => false,
        };
        if entry.is_some() && conflict {
            let path = file.as_ref().map(|f| f.path().display().to_string());
            return Err(AuthError::new(
                LocalFailure::Conflict,
                format!(
                    "{origin} has an entry in {} and {} also applies to it; remove one of them. \
                     {RESTART_NOTE}",
                    path.unwrap_or_default(),
                    self.legacy.bearer_name(),
                ),
            ));
        }
        if let Some(entry) = entry {
            if entry.source == SourceSpec::None {
                return Ok(OriginCredential {
                    origin: origin.clone(),
                    kind: CredentialKind::None,
                });
            }
            if origin.is_plaintext_non_loopback() && !entry.allow_plaintext {
                return Err(AuthError::new(
                    LocalFailure::Plaintext,
                    format!(
                        "refusing to send a credential to {origin} in clear; use https://, or \
                         set `allow_plaintext = true` on its entry in {}. {RESTART_NOTE}",
                        file.as_ref()
                            .map(|f| f.path().display().to_string())
                            .unwrap_or_default()
                    ),
                ));
            }
            let kind = match &entry.source {
                SourceSpec::None => CredentialKind::None,
                SourceSpec::TokenFile { path } => CredentialKind::File {
                    reader: TokenFileReader::new(path.clone(), "token file"),
                    from_credentials_file: true,
                },
                SourceSpec::Gcloud {
                    account,
                    gcloud_path,
                } => {
                    let gcloud = GcloudSource::new(gcloud_path.clone(), account.clone());
                    #[cfg(unix)]
                    let source = crate::cache::CachedSource::new(
                        gcloud,
                        self.token_cache
                            .then(crate::cache::TokenCache::per_user)
                            .flatten(),
                        "gcloud",
                        account.clone(),
                    );
                    #[cfg(not(unix))]
                    let source = gcloud;
                    CredentialKind::Managed(Arc::new(ManagedToken::new(Arc::new(source))))
                }
                SourceSpec::GceMetadata { audience } => CredentialKind::Managed(Arc::new(
                    ManagedToken::new(Arc::new(GceMetadataSource::new(audience.clone()))),
                )),
            };
            return Ok(OriginCredential {
                origin: origin.clone(),
                kind,
            });
        }
        // A file with entries is the user's list of servers that get a credential; an empty
        // one binds nothing and configures nothing.
        let file_path = file
            .as_ref()
            .filter(|f| !f.is_empty())
            .map(|f| f.path().display().to_string());
        let Some(binding) = legacy else {
            if let Some(path) = file_path {
                return Err(AuthError::new(
                    LocalFailure::Unbound,
                    format!(
                        "no credential is bound to {origin}: {path} has no entry for it, so \
                         nothing was sent. Add an [[origin]] entry for {origin} to that file to \
                         use this server, with `source = \"none\"` if it has no authentication. \
                         {RESTART_NOTE}"
                    ),
                ));
            }
            return Ok(OriginCredential {
                origin: origin.clone(),
                kind: CredentialKind::None,
            });
        };
        let name = self.legacy.bearer_name();
        match binding {
            LegacyBinding::NotListed => {
                let not_listed = self.why_not_listed();
                let or_file = file_path
                    .map(|path| format!(", or add an [[origin]] entry for it to {path}"))
                    .unwrap_or_default();
                return Err(AuthError::new(
                    LocalFailure::Unbound,
                    format!(
                        "{name} is not bound to {origin}: {AUTH_ORIGINS_VAR} {not_listed}, \
                         so nothing was sent. Add {origin} to {AUTH_ORIGINS_VAR}{or_file} to use \
                         this server. {RESTART_NOTE}"
                    ),
                ));
            }
            LegacyBinding::Unbound => {
                refuse_unbound_plaintext(origin, name)?;
                self.warn_once(
                origin,
                name,
                format!(
                    "{name} is sent to {origin} because {AUTH_ORIGINS_VAR} is unset; bind it by \
                     setting {AUTH_ORIGINS_VAR}={origin}, or move to the credentials file. A \
                     later release will stop sending it"
                ),
            );
            }
            LegacyBinding::Bound => {}
        }
        self.warn_plaintext(origin, name);
        let kind = match (&self.legacy.token_file, &self.legacy.token) {
            (Some(Ok(path)), _) => CredentialKind::File {
                reader: TokenFileReader::new(path.clone(), self.legacy.bearer_name()),
                from_credentials_file: false,
            },
            (Some(Err(msg)), _) | (None, Some(Err(msg))) => {
                return Err(AuthError::new(LocalFailure::LegacyVariable, msg.clone()));
            }
            (None, Some(Ok(token))) => CredentialKind::Static {
                header: bearer_header(token).ok_or_else(|| {
                    AuthError::new(
                        LocalFailure::LegacyVariable,
                        format!("{AUTH_TOKEN_VAR} contains invalid Bearer token characters"),
                    )
                })?,
                label: AUTH_TOKEN_VAR,
            },
            (None, None) => CredentialKind::None,
        };
        Ok(OriginCredential {
            origin: origin.clone(),
            kind,
        })
    }

    /// Decides whether a legacy credential from `var` (such as [`COMMIT_TOKEN_VAR`]) may be
    /// sent to `origin`, with the same rules and warnings as the legacy bearer variables.
    pub fn legacy_credential_allowed(
        &self,
        origin: &Origin,
        var: &'static str,
    ) -> Result<bool, AuthError> {
        match self.legacy_binding(origin)? {
            LegacyBinding::NotListed => {
                self.warn_once(
                    origin,
                    var,
                    format!(
                        "{var} is not sent to {origin}: {AUTH_ORIGINS_VAR} {}",
                        self.why_not_listed()
                    ),
                );
                Ok(false)
            }
            LegacyBinding::Unbound => {
                refuse_unbound_plaintext(origin, var)?;
                self.warn_once(
                    origin,
                    var,
                    format!(
                        "{var} is sent to {origin} because {AUTH_ORIGINS_VAR} is unset; bind it \
                         by setting {AUTH_ORIGINS_VAR}={origin}. A later release will stop \
                         sending it"
                    ),
                );
                self.warn_plaintext(origin, var);
                Ok(true)
            }
            LegacyBinding::Bound => {
                self.warn_plaintext(origin, var);
                Ok(true)
            }
        }
    }

    fn file_has_entries(&self) -> bool {
        matches!(&self.file, Ok(Some(file)) if !file.is_empty())
    }

    /// Why an origin counts as [`LegacyBinding::NotListed`], after the variable's name.
    fn why_not_listed(&self) -> &'static str {
        match self.legacy.origins {
            None => "is unset, which binds nothing once the credentials file has entries",
            Some(_) => "does not list it",
        }
    }

    fn legacy_binding(&self, origin: &Origin) -> Result<LegacyBinding, AuthError> {
        match &self.legacy.origins {
            // A credentials file with entries already lists the user's servers, so only a user
            // who has none keeps the compatibility of an unset list.
            None if self.file_has_entries() => Ok(LegacyBinding::NotListed),
            None => Ok(LegacyBinding::Unbound),
            Some(Err(msg)) => Err(AuthError::new(LocalFailure::LegacyVariable, msg.clone())),
            Some(Ok(set)) if set.contains(origin) => Ok(LegacyBinding::Bound),
            Some(Ok(_)) => Ok(LegacyBinding::NotListed),
        }
    }

    fn warn_plaintext(&self, origin: &Origin, var: &str) {
        if origin.is_plaintext_non_loopback() {
            self.warn_once(
                origin,
                "plaintext",
                format!(
                    "{var} is sent to {origin} in clear; use https://. A later release will \
                     refuse this"
                ),
            );
        }
    }

    fn warn_once(&self, origin: &Origin, what: &str, message: String) {
        let key = format!("{origin} {what}");
        if self
            .warned
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key)
        {
            tracing::warn!("{message}");
            eprintln!("Warning: {message}");
        }
    }
}

/// Refuses a legacy credential from `var` for a non-loopback `http://` origin when
/// `JJ_SERVER_CLIENT_AUTH_ORIGINS` is unset. Nothing the user configured names that origin,
/// so it can only come from a repository's configuration, and sending the token there would
/// hand it in clear to whoever the repository points at. Binding the origin explicitly, or a
/// credentials-file entry with `allow_plaintext`, is the user's informed choice.
fn refuse_unbound_plaintext(origin: &Origin, var: &str) -> Result<(), AuthError> {
    if origin.is_plaintext_non_loopback() {
        return Err(AuthError::new(
            LocalFailure::Plaintext,
            format!(
                "refusing to send {var} to {origin} in clear: {AUTH_ORIGINS_VAR} is unset, so \
                 nothing binds the variable to this origin. Use https://, or set \
                 {AUTH_ORIGINS_VAR}={origin} to bind it there knowingly"
            ),
        ));
    }
    Ok(())
}

/// The check jj-server-daemon applies to every upstream request: a credential header for a
/// non-loopback `http://` upstream needs the lib's [`PLAINTEXT_MARKER_HEADER`].
pub fn check_plaintext_upstream(
    origin: &Origin,
    carries_credential: bool,
    marker_present: bool,
) -> Result<(), AuthError> {
    if carries_credential && origin.is_plaintext_non_loopback() && !marker_present {
        return Err(AuthError::new(
            LocalFailure::Plaintext,
            format!(
                "jj-server-daemon refuses to forward a credential to {origin} in clear: the \
                 client did not allow plaintext for this origin"
            ),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
