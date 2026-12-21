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

//! Caller identity, server roles, and admission: the only code that builds a [`CallerIdentity`].
//!
//! # Authority and Crash-Safety Ordering
//! Authenticators return [`Authenticated`]: a verified credential and what it asserts, which
//! grants nothing. Admission turns it into a [`CallerIdentity`] with a [`ServerRole`]. The fields
//! of [`CallerIdentity`] are private to this module and it has no public constructor, so no
//! handler, authenticator or store can build an identity or change its role. Commit-scoped
//! tokens are capabilities, not principals: [`commit_scoped_identity`] builds their identity here
//! with the member role and no admission. Legacy flags admit everyone as an admin; config mode
//! ([`Admission::Rules`]) admits only listed subjects, or every subject under an explicit `any`,
//! and grants the admin role and the project-creation capability only by explicit rule. Google
//! ([`Admission::Google`]) admits Workspace users only by hosted domain (`hd`) or verified email,
//! with no `any`, and grants admin only from `admin_emails`.
//!
//! # Cross-Process and RPC Boundaries
//! The derived `Hash` covers every field, email included, so caches partitioned by identity never
//! serve one principal's state to another. [`compute_stable_caller_key`] (`v2`) hashes the kind,
//! issuer, audience, subject, actor fields, worker flag, role and a reserved delegation slot, but
//! not email or hosted domain. It is emitted to jj-server-daemon as `x-jj-server-caller-key` and scopes its cache.

use std::collections::{BTreeSet, HashMap};
use std::hash::BuildHasher as _;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use sha2::{Digest as _, Sha256};

/// Distinguishes how a gRPC caller was authenticated.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CallerKind {
    StaticToken,
    OidcActor,
    OidcUser,
    /// A Google service account, verified from a Google ID token with its email.
    OidcServiceAccount,
    K8sServiceAccount,
    CommitScoped,
}

impl CallerKind {
    /// Returns a stable lowercase label for structured audit logs and diagnostics.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::StaticToken => "static_token",
            Self::OidcActor => "oidc_actor",
            Self::OidcUser => "oidc_user",
            Self::OidcServiceAccount => "oidc_service_account",
            Self::K8sServiceAccount => "k8s_service_account",
            Self::CommitScoped => "commit_scoped",
        }
    }
}

/// What a caller may do on this server beyond its repository permissions.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum ServerRole {
    /// Reads and writes repositories.
    Member,
    /// A member that may also delete repositories and create projects. Legacy `--auth-*` flags
    /// admit everyone as an admin; config mode only by explicit rule.
    Admin,
}

impl ServerRole {
    /// Returns a stable lowercase label for structured audit logs and diagnostics.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Member => "member",
            Self::Admin => "admin",
        }
    }
}

/// Who the server is talking to, as an issuer-qualified subject: the stable name future access
/// control entries, audit records and logs use for a principal.
///
/// Built only from an admitted identity whose issuer is a real token issuer (see
/// [`CallerIdentity::principal`]). The issuer is admission's canonical issuer string; the subject
/// is the token's `sub`, verbatim, and never an email.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Principal {
    issuer: Arc<str>,
    subject: String,
}

impl Principal {
    const ENCODING_VERSION: &'static str = "p1";

    pub fn issuer(&self) -> &str {
        &self.issuer
    }

    pub fn subject(&self) -> &str {
        &self.subject
    }

    /// The one canonical text form: `p1:<n>:<issuer><subject>`, where `<n>` is the issuer's
    /// length in bytes in decimal without leading zeros. The length prefix makes the form
    /// unambiguous whatever bytes the issuer or subject contain; [`Principal::decode`] inverts
    /// it, and the version tag lets a later form coexist.
    pub fn encode(&self) -> String {
        format!(
            "{}:{}:{}{}",
            Self::ENCODING_VERSION,
            self.issuer.len(),
            self.issuer,
            self.subject
        )
    }

    /// Parses [`Principal::encode`] output. Returns `None` for anything it would not produce.
    pub fn decode(encoded: &str) -> Option<Self> {
        let rest = encoded
            .strip_prefix(Self::ENCODING_VERSION)?
            .strip_prefix(':')?;
        let (len, rest) = rest.split_once(':')?;
        if len.is_empty()
            || !len.bytes().all(|b| b.is_ascii_digit())
            || (len.len() > 1 && len.starts_with('0'))
        {
            return None;
        }
        let len: usize = len.parse().ok()?;
        if len == 0 || len > rest.len() || !rest.is_char_boundary(len) {
            return None;
        }
        let (issuer, subject) = rest.split_at(len);
        if subject.is_empty() {
            return None;
        }
        Some(Self {
            issuer: Arc::from(issuer),
            subject: subject.to_string(),
        })
    }
}

impl std::fmt::Display for Principal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.encode())
    }
}

/// What an authenticator returns for a genuine credential. Not an identity; grants nothing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::auth) struct Authenticated {
    pub(in crate::auth) kind: CallerKind,
    /// The authority that verified the credential: the exact configured OIDC issuer, or the
    /// Kubernetes `TokenReview` endpoint. `None` for static tokens.
    pub(in crate::auth) issuer: Option<Arc<str>>,
    pub(in crate::auth) subject: String,
    /// The audience the credential was verified for.
    pub(in crate::auth) audience: Option<Arc<str>>,
    pub(in crate::auth) email: Option<String>,
    pub(in crate::auth) hosted_domain: Option<String>,
    pub(in crate::auth) actor_uid: Option<String>,
    pub(in crate::auth) actor_name: Option<String>,
    pub(in crate::auth) atespace: Option<String>,
    pub(in crate::auth) is_worker_for_actor: bool,
}

impl Authenticated {
    /// A credential that asserts only a subject, with no issuer, audience or attributes.
    pub(in crate::auth) fn bare(kind: CallerKind, subject: impl Into<String>) -> Self {
        Self {
            kind,
            issuer: None,
            subject: subject.into(),
            audience: None,
            email: None,
            hosted_domain: None,
            actor_uid: None,
            actor_name: None,
            atespace: None,
            is_worker_for_actor: false,
        }
    }
}

/// Verified identity attached to gRPC request extensions by [`super::ServerAuthLayer`].
///
/// Only admission builds one, so its role cannot be set anywhere else. Every field is private
/// to this module and the only constructor, `from_authenticated`, is private too; any constructor
/// added later must stay private to this module and go through admission. The doctests below
/// pin, outside the crate, that no identity can be built or copied with a changed field (the
/// first fails while any field is private, whatever fields are added later), and that the role
/// can be neither read nor written; each fails only for privacy (`E0451`, `E0616`).
/// `tests::only_admission_builds_or_changes_a_caller_identity` pins inside the crate that every
/// field stays private.
///
/// ```compile_fail,E0451
/// use jj_server::auth::{CallerIdentity, ServerRole};
/// fn promote(identity: &CallerIdentity) -> CallerIdentity {
///     CallerIdentity {
///         role: ServerRole::Admin,
///         ..identity.clone()
///     }
/// }
/// ```
///
/// ```compile_fail,E0616
/// use jj_server::auth::{CallerIdentity, ServerRole};
/// fn role_of(identity: &CallerIdentity) -> ServerRole {
///     identity.role
/// }
/// ```
///
/// ```compile_fail,E0616
/// use jj_server::auth::{CallerIdentity, ServerRole};
/// fn promote(mut identity: CallerIdentity) -> CallerIdentity {
///     identity.role = ServerRole::Admin;
///     identity
/// }
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct CallerIdentity {
    kind: CallerKind,
    issuer: Option<Arc<str>>,
    subject: String,
    audience: Option<Arc<str>>,
    email: Option<String>,
    hosted_domain: Option<String>,
    role: ServerRole,
    /// Server capability to create projects; admins always hold it.
    create_projects: bool,
    /// Config mode stamps `actor-iss` on commits; legacy mode does not.
    stamp_issuer: bool,
    actor_uid: Option<String>,
    actor_name: Option<String>,
    atespace: Option<String>,
    is_worker_for_actor: bool,
}

impl CallerIdentity {
    pub fn kind(&self) -> CallerKind {
        self.kind
    }

    /// The role, for audit records only. [`AuditRole`] only prints (`member` or `admin`), so
    /// code outside `auth` can record the role but has nothing to branch on.
    pub(crate) fn audit_role(&self) -> AuditRole {
        AuditRole(self.role)
    }

    /// The issuer-qualified principal, for callers whose credential came from a real token
    /// issuer. `None` for static tokens, commit-scoped tokens and Kubernetes service accounts,
    /// whose `TokenReview` endpoint names no cluster identity.
    pub fn principal(&self) -> Option<Principal> {
        match self.kind {
            CallerKind::OidcActor | CallerKind::OidcUser | CallerKind::OidcServiceAccount => {
                Some(Principal {
                    issuer: Arc::clone(self.issuer.as_ref()?),
                    subject: self.subject.clone(),
                })
            }
            CallerKind::StaticToken | CallerKind::CommitScoped | CallerKind::K8sServiceAccount => {
                None
            }
        }
    }

    /// The authority that verified the credential (see [`Authenticated`]).
    pub fn issuer(&self) -> Option<&str> {
        self.issuer.as_deref()
    }

    /// Stable subject from the verified credential; never an email unless the issuer uses one.
    pub fn subject(&self) -> &str {
        &self.subject
    }

    pub fn audience(&self) -> Option<&str> {
        self.audience.as_deref()
    }

    /// Verified email, when the authenticator verified one.
    pub fn email(&self) -> Option<&str> {
        self.email.as_deref()
    }

    pub fn hosted_domain(&self) -> Option<&str> {
        self.hosted_domain.as_deref()
    }

    pub fn actor_uid(&self) -> Option<&str> {
        self.actor_uid.as_deref()
    }

    pub fn actor_name(&self) -> Option<&str> {
        self.actor_name.as_deref()
    }

    pub fn atespace(&self) -> Option<&str> {
        self.atespace.as_deref()
    }

    pub fn is_worker_for_actor(&self) -> bool {
        self.is_worker_for_actor
    }

    /// The server role. Only [`super::authorize`] reads it.
    pub(in crate::auth) fn role(&self) -> ServerRole {
        self.role
    }

    /// Whether the caller holds the server capability to create projects.
    pub(in crate::auth) fn may_create_projects(&self) -> bool {
        self.create_projects
    }

    /// The issuer to stamp as `actor-iss` on commits this caller writes: config mode only, and
    /// only for a real token issuer (see [`Self::principal`]).
    pub(in crate::auth) fn issuer_to_stamp(&self) -> Option<Arc<str>> {
        if !self.stamp_issuer {
            return None;
        }
        self.principal().map(|p| p.issuer)
    }

    fn from_authenticated(authenticated: Authenticated, role: ServerRole) -> Self {
        let Authenticated {
            kind,
            issuer,
            subject,
            audience,
            email,
            hosted_domain,
            actor_uid,
            actor_name,
            atespace,
            is_worker_for_actor,
        } = authenticated;
        Self {
            kind,
            issuer,
            subject,
            audience,
            email,
            hosted_domain,
            role,
            create_projects: role == ServerRole::Admin,
            stamp_issuer: false,
            actor_uid,
            actor_name,
            atespace,
            is_worker_for_actor,
        }
    }
}

/// A caller's role as audit records print it: `member` or `admin`. It has no accessor and no
/// comparison, so only the authorization code inside `auth` ever decides on a role.
#[derive(Clone, Copy)]
pub(crate) struct AuditRole(ServerRole);

impl std::fmt::Display for AuditRole {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0.as_str())
    }
}

impl std::fmt::Debug for AuditRole {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}

/// What a validator's public `verify` returns: the claims a credential asserts once verified.
///
/// Not an identity: it carries no role, grants nothing, and cannot become a [`CallerIdentity`].
/// Only admission, on the server's request path, builds identities; this type lets tests and
/// tools check what a validator verified without minting one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedCredential(Authenticated);

impl VerifiedCredential {
    pub(in crate::auth) fn new(authenticated: Authenticated) -> Self {
        Self(authenticated)
    }

    pub fn kind(&self) -> CallerKind {
        self.0.kind
    }

    /// The issuer-qualified principal the credential names, as admission would record it.
    pub fn principal(&self) -> Option<Principal> {
        admit_legacy(self.0.clone()).principal()
    }

    /// The authority that verified the credential (see [`Authenticated`]).
    pub fn issuer(&self) -> Option<&str> {
        self.0.issuer.as_deref()
    }

    pub fn subject(&self) -> &str {
        &self.0.subject
    }

    pub fn audience(&self) -> Option<&str> {
        self.0.audience.as_deref()
    }

    pub fn email(&self) -> Option<&str> {
        self.0.email.as_deref()
    }

    pub fn hosted_domain(&self) -> Option<&str> {
        self.0.hosted_domain.as_deref()
    }

    pub fn actor_uid(&self) -> Option<&str> {
        self.0.actor_uid.as_deref()
    }

    pub fn actor_name(&self) -> Option<&str> {
        self.0.actor_name.as_deref()
    }

    pub fn atespace(&self) -> Option<&str> {
        self.0.atespace.as_deref()
    }

    pub fn is_worker_for_actor(&self) -> bool {
        self.0.is_worker_for_actor
    }
}

/// Legacy-flag admission: every authenticated caller is admitted with the admin role, as before
/// roles existed.
pub(in crate::auth) fn admit_legacy(authenticated: Authenticated) -> CallerIdentity {
    CallerIdentity::from_authenticated(authenticated, ServerRole::Admin)
}

/// What an authenticator's admission rule admits, in config mode.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Admit {
    /// Every principal this authenticator verifies. Refused for public-issuer types.
    Any,
    /// Exactly these subjects, compared verbatim.
    Subjects(BTreeSet<String>),
}

/// How an authenticator's verified credentials become identities.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Admission {
    /// Legacy `--auth-*` flags: everyone is admitted as an admin, as before roles existed.
    Legacy,
    /// Config mode: explicit rules, and no implicit role.
    Rules {
        admit: Admit,
        /// Admitted as admins; listed subjects need not repeat in `admit`.
        admin_subjects: BTreeSet<String>,
        project_creator_subjects: BTreeSet<String>,
        /// Members may create projects; admins always may.
        create_projects: bool,
    },
    /// Config-mode Google rules, per token class.
    Google {
        users: Option<super::google::GoogleUserRules>,
        service_accounts: Option<super::google::GoogleServiceAccountRules>,
    },
    /// Config-mode static tokens: an explicit role for the one shared subject.
    /// A member never creates projects: a shared token does not say who did.
    Static { role: ServerRole },
}

/// A verified credential that no rule admits. Never cached, and no caller key is emitted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct NotAdmitted {
    pub(crate) message: String,
}

impl Admission {
    /// Admits `authenticated`, or says why not.
    pub(in crate::auth) fn admit(
        &self,
        authenticated: Authenticated,
    ) -> Result<CallerIdentity, NotAdmitted> {
        match self {
            Self::Legacy => Ok(admit_legacy(authenticated)),
            Self::Static { role } => {
                let mut identity = CallerIdentity::from_authenticated(authenticated, *role);
                identity.stamp_issuer = true;
                Ok(identity)
            }
            Self::Google {
                users,
                service_accounts,
            } => {
                let (authenticated, role, create_projects) =
                    match (authenticated.kind, users, service_accounts) {
                        (CallerKind::OidcUser, Some(rules), _) => rules.admit(authenticated)?,
                        (CallerKind::OidcServiceAccount, _, Some(rules)) => {
                            rules.admit(authenticated)?
                        }
                        _ => {
                            return Err(NotAdmitted {
                                message: super::google::NOT_A_WORKSPACE_USER.to_string(),
                            });
                        }
                    };
                let mut identity = CallerIdentity::from_authenticated(authenticated, role);
                identity.create_projects = create_projects;
                identity.stamp_issuer = true;
                Ok(identity)
            }
            Self::Rules {
                admit,
                admin_subjects,
                project_creator_subjects,
                create_projects,
            } => {
                let subject = authenticated.subject.as_str();
                let is_admin = admin_subjects.contains(subject);
                let admitted = is_admin
                    || match admit {
                        Admit::Any => true,
                        Admit::Subjects(subjects) => subjects.contains(subject),
                    };
                if !admitted {
                    return Err(NotAdmitted {
                        message: format!(
                            "{subject} is signed in but is not allowed on this server; ask the \
                             operator."
                        ),
                    });
                }
                let role = if is_admin {
                    ServerRole::Admin
                } else {
                    ServerRole::Member
                };
                let may_create =
                    *create_projects || is_admin || project_creator_subjects.contains(subject);
                let mut identity = CallerIdentity::from_authenticated(authenticated, role);
                identity.create_projects = may_create;
                identity.stamp_issuer = true;
                Ok(identity)
            }
        }
    }
}

impl Admission {
    /// [`Self::admit`], then logs the decision (see [`log_admitted`] and [`log_not_admitted`]).
    pub(in crate::auth) fn admit_and_log(
        &self,
        authenticated: Authenticated,
    ) -> Result<CallerIdentity, NotAdmitted> {
        let refused = (
            authenticated.kind,
            authenticated.issuer.clone(),
            authenticated.subject.clone(),
            authenticated.email.clone(),
            authenticated.hosted_domain.clone(),
        );
        match self.admit(authenticated) {
            Ok(identity) => {
                log_admitted(
                    &identity,
                    &self.matched_rule(&identity),
                    self.create_rule(&identity).as_deref(),
                );
                Ok(identity)
            }
            Err(not_admitted) => {
                let (kind, issuer, subject, email, hosted_domain) = refused;
                log_not_admitted(
                    Some(kind),
                    issuer.as_deref(),
                    &subject,
                    email.as_deref(),
                    hosted_domain.as_deref(),
                    &not_admitted.message,
                );
                Err(not_admitted)
            }
        }
    }

    /// Names the rule that admitted `identity`, for the admission log. An admin rule wins over
    /// a membership rule, as in [`Self::admit`].
    pub(in crate::auth) fn matched_rule(
        &self,
        identity: &CallerIdentity,
    ) -> std::borrow::Cow<'static, str> {
        match self {
            Self::Legacy => "legacy".into(),
            Self::Static { .. } => "static_tokens.role".into(),
            Self::Google {
                users,
                service_accounts,
            } => match identity.kind() {
                CallerKind::OidcServiceAccount => service_accounts
                    .as_ref()
                    .map_or("google".into(), |rules| rules.matched_rule(identity)),
                _ => users
                    .as_ref()
                    .map_or("google".into(), |rules| rules.matched_rule(identity)),
            },
            Self::Rules {
                admit,
                admin_subjects,
                ..
            } => {
                if admin_subjects.contains(identity.subject()) {
                    "admin_subjects".into()
                } else {
                    match admit {
                        Admit::Any => "admit.any".into(),
                        Admit::Subjects(_) => "admit.subjects".into(),
                    }
                }
            }
        }
    }
}

impl Admission {
    /// Names the rule that lets `identity` create projects, for the admission log, or `None` when
    /// it may not. Any matching rule can grant creation, so this can be another rule than the one
    /// [`Self::matched_rule`] names.
    pub(in crate::auth) fn create_rule(
        &self,
        identity: &CallerIdentity,
    ) -> Option<std::borrow::Cow<'static, str>> {
        if !identity.create_projects {
            return None;
        }
        // Admins always create, by the rule that made them admins.
        if identity.role == ServerRole::Admin {
            return Some(self.matched_rule(identity));
        }
        match self {
            Self::Legacy | Self::Static { .. } => None,
            Self::Google {
                users,
                service_accounts,
            } => match identity.kind() {
                CallerKind::OidcServiceAccount => service_accounts
                    .as_ref()
                    .and_then(|rules| rules.create_rule(identity)),
                _ => users.as_ref().and_then(|rules| rules.create_rule(identity)),
            },
            Self::Rules {
                create_projects, ..
            } => Some(
                if *create_projects {
                    "create_projects"
                } else {
                    "project_creator_subjects"
                }
                .into(),
            ),
        }
    }
}

/// How long one admission decision is remembered: the same decision for the same principal is
/// logged again only after this, so a busy caller costs one line per interval, not one per call.
const ADMISSION_LOG_INTERVAL: Duration = Duration::from_secs(300);

/// Decisions remembered at once; past it, expired entries are dropped, and if none expired the
/// memory is cleared, so a flood of principals logs more, never less.
const ADMISSION_LOG_MAX_ENTRIES: usize = 4096;

/// Recently logged decisions, by a keyed hash of what the log line says.
struct AdmissionLog {
    hasher: std::collections::hash_map::RandomState,
    seen: Mutex<HashMap<u64, Instant>>,
}

static ADMISSION_LOG: LazyLock<AdmissionLog> = LazyLock::new(|| AdmissionLog {
    hasher: std::collections::hash_map::RandomState::new(),
    seen: Mutex::new(HashMap::new()),
});

impl AdmissionLog {
    /// Whether a decision with this description should be logged at `now`, recording it if so.
    fn should_log_at(&self, decision: &impl std::hash::Hash, now: Instant) -> bool {
        let key = self.hasher.hash_one(decision);
        let mut seen = self
            .seen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let recent = |at: &Instant| now.saturating_duration_since(*at) < ADMISSION_LOG_INTERVAL;
        if seen.get(&key).is_some_and(recent) {
            return false;
        }
        if seen.len() >= ADMISSION_LOG_MAX_ENTRIES {
            seen.retain(|_, at| recent(at));
            if seen.len() >= ADMISSION_LOG_MAX_ENTRIES {
                seen.clear();
            }
        }
        seen.insert(key, now);
        true
    }
}

/// Whether an audit line describing `decision` is due: `false` while the same decision was
/// logged within [`ADMISSION_LOG_INTERVAL`].
pub(in crate::auth) fn should_log_decision(decision: &impl std::hash::Hash) -> bool {
    ADMISSION_LOG.should_log_at(decision, Instant::now())
}

/// Logs that `identity` was admitted under `rule`, on the `audit` target: kind, issuer, subject,
/// email, rule, role and the project-creation capability with the rule that grants it, never the credential. Each distinct
/// decision is logged at most once per [`ADMISSION_LOG_INTERVAL`], so an operator finds every
/// admitted principal in the log, and when its rule or role changed, without a line per call.
pub(in crate::auth) fn log_admitted(
    identity: &CallerIdentity,
    rule: &str,
    create_rule: Option<&str>,
) {
    let decision = (
        "admitted",
        identity.kind,
        identity.issuer(),
        identity.subject(),
        identity.email(),
        rule,
        identity.role,
        identity.create_projects,
        create_rule,
    );
    if !should_log_decision(&decision) {
        return;
    }
    tracing::info!(
        target: "audit",
        event = "admitted",
        caller_kind = identity.kind.as_str(),
        caller_issuer = ?identity.issuer(),
        caller_subject = %identity.subject(),
        caller_email = ?identity.email(),
        rule = rule,
        caller_role = %identity.audit_role(),
        create_projects = identity.create_projects,
        create_rule = ?create_rule,
        "Caller admitted"
    );
}

/// Logs a validly signed credential that admission refused, on the `audit` target, with the
/// reason the caller was given; never the credential. `kind` is `None` for a token that fits no
/// identity class. Rate-limited like [`log_admitted`].
pub(in crate::auth) fn log_not_admitted(
    kind: Option<CallerKind>,
    issuer: Option<&str>,
    subject: &str,
    email: Option<&str>,
    hosted_domain: Option<&str>,
    reason: &str,
) {
    let decision = (
        "not_admitted",
        kind,
        issuer,
        subject,
        email,
        hosted_domain,
        reason,
    );
    if !should_log_decision(&decision) {
        return;
    }
    tracing::warn!(
        target: "audit",
        event = "not_admitted",
        caller_kind = kind.map_or("unclassified", CallerKind::as_str),
        caller_issuer = ?issuer,
        caller_subject = %subject,
        caller_email = ?email,
        caller_hosted_domain = ?hosted_domain,
        reason = ?reason,
        "Caller not admitted"
    );
}

/// Identity for a verified commit-scoped token: read-only, single-commit, member role.
pub(in crate::auth) fn commit_scoped_identity(subject: String) -> CallerIdentity {
    let mut authenticated = Authenticated::bare(CallerKind::CommitScoped, subject);
    authenticated.is_worker_for_actor = true;
    CallerIdentity::from_authenticated(authenticated, ServerRole::Member)
}

/// Computes the 64-character lowercase hex SHA-256 stable cache key for an admitted OIDC or
/// Kubernetes caller. Returns `None` for static and commit-scoped tokens, so distinct tokens stay
/// isolated by their raw token fingerprint.
///
/// `v2` adds the role and a reserved, absent `on_behalf_of` slot to `v1`. Replicas on `v1` and
/// `v2` during a rollout make the daemon cache alternate between two valid partitions: slower,
/// not unsafe.
///
/// The project-creation capability is not hashed. The key scopes only what jj-server-daemon
/// caches, which is content and read results; every creation decision is made on the server
/// for each call (`RegisterProject` and `RegisterRepository` always go upstream, and the daemon
/// does not serve `Workspaces` or `Admin`), so a changed creation grant is never answered from a
/// daemon cache. The identity's `Hash`, which partitions server-side caches, does cover it.
pub(in crate::auth) fn compute_stable_caller_key(identity: &CallerIdentity) -> Option<String> {
    let kind_tag = match identity.kind {
        CallerKind::StaticToken | CallerKind::CommitScoped => return None,
        CallerKind::OidcActor => "oidc-actor",
        CallerKind::OidcUser => "oidc-user",
        CallerKind::OidcServiceAccount => "oidc-sa",
        CallerKind::K8sServiceAccount => "k8s-sa",
    };
    let write_str = |h: &mut Sha256, s: &str| {
        h.update((s.len() as u64).to_be_bytes());
        h.update(s.as_bytes());
    };
    let write_opt = |h: &mut Sha256, opt: Option<&str>| match opt {
        Some(s) => {
            h.update([1u8]);
            write_str(h, s);
        }
        None => h.update([0u8]),
    };

    let mut hasher = Sha256::new();
    hasher.update(b"jj-server-caller-key-v2\0");
    write_str(&mut hasher, kind_tag);
    write_opt(&mut hasher, identity.issuer());
    write_opt(&mut hasher, identity.audience());
    write_str(&mut hasher, identity.subject());
    write_opt(&mut hasher, identity.actor_uid());
    write_opt(&mut hasher, identity.actor_name());
    write_opt(&mut hasher, identity.atespace());
    hasher.update([u8::from(identity.is_worker_for_actor)]);
    write_str(&mut hasher, identity.role.as_str());
    // Reserved `on_behalf_of` slot for delegated agents, absent until delegation exists, so adding
    // it later needs no `v3`.
    write_opt(&mut hasher, None);
    Some(hex::encode(hasher.finalize()))
}

/// Test-only identity builder. Production code cannot reach it: identities come from admission.
#[cfg(test)]
#[derive(Clone, Debug)]
pub(crate) struct TestIdentity {
    pub(crate) subject: String,
    pub(crate) actor_uid: Option<String>,
    pub(crate) actor_name: Option<String>,
    pub(crate) atespace: Option<String>,
    pub(crate) is_worker_for_actor: bool,
    pub(crate) kind: CallerKind,
    pub(crate) issuer: Option<String>,
    pub(crate) audience: Option<String>,
    pub(crate) email: Option<String>,
    pub(crate) hosted_domain: Option<String>,
    pub(crate) role: ServerRole,
    /// `None`: admins may create projects and members may not.
    pub(crate) create_projects: Option<bool>,
    pub(crate) stamp_issuer: bool,
}

#[cfg(test)]
impl Default for TestIdentity {
    fn default() -> Self {
        Self {
            subject: "test-subject".to_string(),
            actor_uid: None,
            actor_name: None,
            atespace: None,
            is_worker_for_actor: false,
            kind: CallerKind::StaticToken,
            issuer: None,
            audience: None,
            email: None,
            hosted_domain: None,
            role: ServerRole::Admin,
            create_projects: None,
            stamp_issuer: false,
        }
    }
}

#[cfg(test)]
impl CallerIdentity {
    /// Copies every field into a [`TestIdentity`], for struct-update syntax in tests.
    pub(crate) fn to_test(&self) -> TestIdentity {
        TestIdentity {
            subject: self.subject.clone(),
            actor_uid: self.actor_uid.clone(),
            actor_name: self.actor_name.clone(),
            atespace: self.atespace.clone(),
            is_worker_for_actor: self.is_worker_for_actor,
            kind: self.kind,
            issuer: self.issuer.as_deref().map(str::to_string),
            audience: self.audience.as_deref().map(str::to_string),
            email: self.email.clone(),
            hosted_domain: self.hosted_domain.clone(),
            role: self.role,
            create_projects: Some(self.create_projects),
            stamp_issuer: self.stamp_issuer,
        }
    }
}

#[cfg(test)]
impl TestIdentity {
    pub(crate) fn build(self) -> CallerIdentity {
        let create_projects = self.create_projects;
        let stamp_issuer = self.stamp_issuer;
        let mut identity = CallerIdentity::from_authenticated(
            Authenticated {
                kind: self.kind,
                issuer: self.issuer.map(Arc::from),
                subject: self.subject,
                audience: self.audience.map(Arc::from),
                email: self.email,
                hosted_domain: self.hosted_domain,
                actor_uid: self.actor_uid,
                actor_name: self.actor_name,
                atespace: self.atespace,
                is_worker_for_actor: self.is_worker_for_actor,
            },
            self.role,
        );
        if let Some(create_projects) = create_projects {
            identity.create_projects = create_projects;
        }
        identity.stamp_issuer = stamp_issuer;
        identity
    }
}

#[cfg(test)]
pub(in crate::auth) mod tests {
    use std::collections::HashSet;

    use super::*;

    fn oidc_user(issuer: &str, subject: &str) -> Authenticated {
        let mut a = Authenticated::bare(CallerKind::OidcUser, subject);
        a.issuer = Some(Arc::from(issuer));
        a.audience = Some(Arc::from("jj-server"));
        a
    }

    #[test]
    fn principal_encoding_is_length_prefixed_and_round_trips() {
        let cases = [
            ("https://accounts.google.com", "112233445566778899001"),
            ("https://idp.example", "a:b#c"),
            ("https://idp.example/x", "y"),
            ("https://idp.example/", "xy"),
            ("https://idp.ex", "ample/xy"),
            ("https://idp.example", "12:https://other"),
            ("https://ü.example", "sübject"),
        ];
        let mut seen = HashSet::new();
        for (issuer, subject) in cases {
            let principal = admit_legacy(oidc_user(issuer, subject))
                .principal()
                .expect("an OIDC user has a principal");
            let encoded = principal.encode();
            assert!(encoded.starts_with("p1:"), "{encoded}");
            assert_eq!(Principal::decode(&encoded).as_ref(), Some(&principal));
            assert_eq!(principal.to_string(), encoded);
            assert!(seen.insert(encoded.clone()), "collision on {encoded}");
        }
        // Pairs a plain join would conflate encode differently.
        let joined = |issuer: &str, subject: &str| {
            admit_legacy(oidc_user(issuer, subject))
                .principal()
                .unwrap()
                .encode()
        };
        assert_ne!(
            joined("https://a.example/b", "c"),
            joined("https://a.example", "/bc")
        );
        assert_eq!(joined("https://a", "b"), "p1:9:https://ab");

        for bad in [
            "",
            "p1",
            "p1:",
            "p1:x:abc",
            "p1:00:abc",
            "p1:-1:abc",
            "p1:0:abc",
            "p1:3:abc",
            "p1:30:abc",
            "p2:3:abcd",
            "p1:1:üx",
        ] {
            assert_eq!(Principal::decode(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn principal_is_absent_without_a_real_token_issuer() {
        let mut k8s =
            Authenticated::bare(CallerKind::K8sServiceAccount, "system:serviceaccount:a:b");
        k8s.issuer = Some(Arc::from(
            "https://k8s.example/apis/authentication.k8s.io/v1",
        ));
        assert_eq!(admit_legacy(k8s).principal(), None);
        assert_eq!(
            admit_legacy(Authenticated::bare(
                CallerKind::StaticToken,
                "static-bearer-token"
            ))
            .principal(),
            None
        );
        assert_eq!(
            commit_scoped_identity("commit".to_string()).principal(),
            None
        );
        let mut actor = oidc_user("https://idp.example", "system:actor:ns:a");
        actor.kind = CallerKind::OidcActor;
        assert_eq!(
            admit_legacy(actor).principal().map(|p| p.encode()),
            Some("p1:19:https://idp.examplesystem:actor:ns:a".to_string())
        );
    }

    #[test]
    fn same_subject_from_different_issuers_never_shares_an_identity() {
        let a = admit_legacy(oidc_user("https://idp-a.example", "1234"));
        let b = admit_legacy(oidc_user("https://idp-b.example", "1234"));
        assert_ne!(a, b);
        assert_ne!(a.principal(), b.principal());
        let mut set = HashSet::new();
        set.insert(a.clone());
        assert!(!set.contains(&b), "cache partitions must differ");
        assert_ne!(
            compute_stable_caller_key(&a).unwrap(),
            compute_stable_caller_key(&b).unwrap()
        );

        // Identities differing only in email differ in the cache partition but not in the key.
        let mut with_email = oidc_user("https://idp-a.example", "1234");
        with_email.email = Some("dev@example.com".to_string());
        let with_email = admit_legacy(with_email);
        assert_ne!(a, with_email);
        assert!(!set.contains(&with_email));
        assert_eq!(
            compute_stable_caller_key(&a),
            compute_stable_caller_key(&with_email)
        );
    }

    /// Every `.rs` file under `server/src`, with its path relative to it.
    fn crate_sources() -> Vec<(String, String)> {
        fn walk(dir: &std::path::Path, root: &std::path::Path, out: &mut Vec<(String, String)>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    walk(&path, root, out);
                } else if path.extension().is_some_and(|ext| ext == "rs") {
                    let rel = path
                        .strip_prefix(root)
                        .unwrap()
                        .to_string_lossy()
                        .into_owned();
                    out.push((rel, std::fs::read_to_string(&path).unwrap()));
                }
            }
        }
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut out = Vec::new();
        walk(&root, &root, &mut out);
        assert!(out.len() > 50, "found only {} sources", out.len());
        out
    }

    /// Whether `source` has a `CallerIdentity { ... }` struct expression (a path ending in
    /// `CallerIdentity` followed by `{`, other than an item header such as `impl CallerIdentity {`
    /// or a return type such as `-> CallerIdentity {`).
    fn has_identity_literal(source: &str) -> bool {
        let mut rest = source;
        while let Some(pos) = rest.find("CallerIdentity") {
            let after = rest[pos + "CallerIdentity".len()..].trim_start();
            let before =
                rest[..pos].trim_end_matches(|c: char| c.is_alphanumeric() || c == '_' || c == ':');
            let before = before.trim_end();
            let is_header = before.ends_with("->")
                || before.ends_with("impl")
                || before.ends_with("for")
                || before.ends_with("struct");
            if after.starts_with('{') && !is_header {
                return true;
            }
            rest = &rest[pos + "CallerIdentity".len()..];
        }
        false
    }

    #[test]
    fn only_admission_builds_or_changes_a_caller_identity() {
        let source = include_str!("admission.rs");
        // Every field is private to this module, so no other module, in this crate or outside
        // it, can build an identity or set its role. A `pub` of any kind on a field fails here.
        let start = source
            .find("\npub struct CallerIdentity {\n")
            .expect("CallerIdentity definition");
        let derive = source[..start].lines().last().unwrap();
        assert!(derive.starts_with("#[derive("), "{derive}");
        for forbidden in ["Default", "Deserialize"] {
            assert!(
                !derive.contains(forbidden),
                "CallerIdentity must not derive {forbidden}: it would build an identity"
            );
        }
        let body = &source[start..];
        let body = &body[..body.find("\n}\n").unwrap()];
        let mut fields = 0;
        for line in body.lines().skip(2) {
            let line = line.trim();
            if line.is_empty() || line.starts_with("//") {
                continue;
            }
            assert!(
                !line.starts_with("pub"),
                "CallerIdentity field is visible: {line}"
            );
            fields += 1;
        }
        assert!(fields >= 11, "parsed {fields} fields");
        // The one constructor is private too.
        // (The needle is split so that this test's own source does not match it.)
        let needle = concat!("fn from_", "authenticated(");
        let constructors: Vec<&str> = source
            .lines()
            .filter(|line| line.contains(needle))
            .collect();
        assert_eq!(constructors.len(), 1, "{constructors:?}");
        assert!(
            constructors[0].trim_start().starts_with(needle),
            "the identity constructor must stay private: {}",
            constructors[0]
        );
        // And nothing else names it or builds one.
        for (path, text) in crate_sources() {
            if path == "auth/admission.rs" {
                continue;
            }
            assert!(
                !text.contains("from_authenticated"),
                "{path} calls from_authenticated"
            );
            assert!(
                !has_identity_literal(&text),
                "{path} builds a CallerIdentity literal"
            );
        }
        // The detector itself.
        assert!(has_identity_literal("let x = CallerIdentity { role };"));
        assert!(has_identity_literal(
            "Ok(crate::auth::CallerIdentity {\n role })"
        ));
        assert!(!has_identity_literal(
            "fn f() -> crate::auth::CallerIdentity {\n g()\n}"
        ));
        assert!(!has_identity_literal("impl Clone for CallerIdentity {}"));
        assert!(!has_identity_literal("impl CallerIdentity {}"));
    }

    /// The same claims under another class never share a cache key.
    #[test]
    fn the_caller_key_depends_on_the_class() {
        let key = |kind| {
            let mut caller = Authenticated::bare(kind, "100000000000000000001");
            caller.issuer = Some("https://accounts.google.com".into());
            caller.audience = Some("aud".into());
            caller.email = Some("ci@proj.iam.gserviceaccount.com".into());
            let identity = CallerIdentity::from_authenticated(caller, ServerRole::Member);
            compute_stable_caller_key(&identity).expect("a key")
        };
        assert_ne!(
            key(CallerKind::OidcServiceAccount),
            key(CallerKind::OidcUser)
        );
    }

    #[test]
    fn audit_records_print_the_role_and_nothing_else() {
        let member = commit_scoped_identity("commit-sub".to_string());
        let admin = admit_legacy(oidc_user("https://idp.example", "1234"));
        assert_eq!(member.audit_role().to_string(), "member");
        assert_eq!(format!("{:?}", Some(admin.audit_role())), "Some(admin)");
    }

    /// Runs `f` with an `audit=info` subscriber and returns what it logged.
    pub(in crate::auth) fn capture_audit(f: impl FnOnce()) -> String {
        #[derive(Clone, Default)]
        struct Buffer(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Buffer {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let buffer = Buffer::default();
        let writer = buffer.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .with_env_filter("audit=info")
            .finish();
        tracing::subscriber::with_default(subscriber, f);
        String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap()
    }

    #[test]
    fn admission_decisions_are_logged_with_the_principal_rule_and_role_once_per_interval() {
        // Unique subjects: the decision memory is process-wide.
        let unique = uuid::Uuid::new_v4().to_string();
        let member = format!("member-{unique}");
        let admin = format!("admin-{unique}");
        let stranger = format!("stranger-{unique}");
        let rules = Admission::Rules {
            admit: Admit::Subjects(BTreeSet::from([member.clone()])),
            admin_subjects: BTreeSet::from([admin.clone()]),
            create_projects: false,
            project_creator_subjects: BTreeSet::new(),
        };
        let token = |subject: &str| {
            let mut authenticated = oidc_user("https://idp.example", subject);
            authenticated.email = Some(format!("{subject}@example.com"));
            authenticated
        };
        let logs = capture_audit(|| {
            for _ in 0..3 {
                rules.admit_and_log(token(&member)).unwrap();
            }
            rules.admit_and_log(token(&admin)).unwrap();
            for _ in 0..2 {
                rules.admit_and_log(token(&stranger)).unwrap_err();
            }
        });
        let lines: Vec<&str> = logs.lines().collect();
        assert_eq!(lines.len(), 3, "one line per distinct decision:\n{logs}");
        let member_line = lines[0];
        for field in [
            "INFO",
            "audit:",
            "event=\"admitted\"",
            "caller_kind=\"oidc_user\"",
            "caller_issuer=Some(\"https://idp.example\")",
            &format!("caller_subject={member}"),
            &format!("caller_email=Some(\"{member}@example.com\")"),
            "rule=\"admit.subjects\"",
            "caller_role=member",
            "create_projects=false",
        ] {
            assert!(
                member_line.contains(field),
                "{field} missing: {member_line}"
            );
        }
        assert!(
            lines[1].contains(&format!("caller_subject={admin}"))
                && lines[1].contains("rule=\"admin_subjects\"")
                && lines[1].contains("caller_role=admin")
                && lines[1].contains("create_projects=true")
                && lines[1].contains("create_rule=Some(\"admin_subjects\")"),
            "{}",
            lines[1]
        );
        let denied = lines[2];
        for field in [
            "WARN",
            "event=\"not_admitted\"",
            &format!("caller_subject={stranger}"),
            &format!("caller_email=Some(\"{stranger}@example.com\")"),
            "is signed in but is not allowed on this server",
        ] {
            assert!(denied.contains(field), "{field} missing: {denied}");
        }
        // Other admission kinds name their rule.
        let any = Admission::Rules {
            admit: Admit::Any,
            admin_subjects: BTreeSet::new(),
            create_projects: false,
            project_creator_subjects: BTreeSet::new(),
        };
        let identity = any.admit(token(&member)).unwrap();
        assert_eq!(any.matched_rule(&identity), "admit.any");
        assert_eq!(Admission::Legacy.matched_rule(&identity), "legacy");
    }

    #[test]
    fn the_admission_log_repeats_a_decision_only_after_the_interval_and_stays_bounded() {
        let log = AdmissionLog {
            hasher: std::collections::hash_map::RandomState::new(),
            seen: Mutex::new(HashMap::new()),
        };
        let start = Instant::now();
        assert!(log.should_log_at(&"a", start));
        assert!(!log.should_log_at(&"a", start + ADMISSION_LOG_INTERVAL / 2));
        assert!(log.should_log_at(&"b", start));
        assert!(log.should_log_at(&"a", start + ADMISSION_LOG_INTERVAL));
        // Full of fresh entries: the memory is cleared, so new decisions are still logged.
        for i in 0..ADMISSION_LOG_MAX_ENTRIES {
            log.should_log_at(&i, start);
        }
        assert!(log.seen.lock().unwrap().len() <= ADMISSION_LOG_MAX_ENTRIES);
        assert!(log.should_log_at(&"new", start));
        assert!(log.seen.lock().unwrap().len() <= ADMISSION_LOG_MAX_ENTRIES);
    }

    #[test]
    fn legacy_admission_grants_admin_and_commit_tokens_are_members() {
        let admitted = admit_legacy(oidc_user("https://idp.example", "1234"));
        assert_eq!(admitted.role, ServerRole::Admin);
        let commit = commit_scoped_identity("commit-sub".to_string());
        assert_eq!(commit.role, ServerRole::Member);
        assert!(commit.is_worker_for_actor());
        assert_eq!(commit.kind(), CallerKind::CommitScoped);
    }
}
