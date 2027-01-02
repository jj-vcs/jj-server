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

//! The one authorization decision: may this caller do this to that resource?
//!
//! # Authority and Crash-Safety Ordering
//! [`authorize`] evaluates every constraint first and then the grant sources, and nothing
//! bypasses a constraint, the admin role included. Constraints: read-only credentials
//! (worker-for-actor and commit-scoped) never write; a commit-token scope reaches only object
//! reads; the actor repository-suffix guard confines repository mutations; and the Kubernetes
//! ServiceAccount project policy is a ceiling, never a grant. Grants: the admin role holds every
//! permission; members hold reads, writes and repository creation; creating a project needs the
//! admin role or the explicit create-projects capability; deleting a repository needs the admin
//! role, because deletion is a separate permission from writing.
//!
//! # Cross-Process and RPC Boundaries
//! A disabled auth layer allows everything, as before. With the layer enabled, a request without
//! an identity is an internal error and is denied. Denials are `PERMISSION_DENIED` with
//! `x-jj-server-auth-reason: not-authorized`. [`Granted`] has a private constructor, so only
//! [`authorize`] produces one.

use jj_server_common::{AUTH_REASON_HEADER, AUTH_REASON_NOT_AUTHORIZED};
use tonic::Status;

use super::{CallerIdentity, CallerKind, CommitTokenScope, ProjectAccessPolicy, ServerRole};

/// Who is asking.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Caller<'a> {
    /// The auth layer is disabled: every call is allowed, as before authentication existed.
    AuthDisabled,
    /// An admitted caller, with its commit-token scope when it presented one.
    Identified(&'a CallerIdentity, Option<&'a CommitTokenScope>),
    /// A named internal lookup that acts for no caller.
    System(SystemPurpose),
}

/// The internal lookups that may run without a caller. Each grants reads only.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SystemPurpose {
    /// Resolving a workspace's repository binding to evict cached state.
    BindingLookup,
}

impl<'a> Caller<'a> {
    /// The caller for a request: `AuthDisabled` only when the layer is disabled. With the layer
    /// enabled, a missing identity means a request bypassed authentication, so it is an internal
    /// error and denies.
    pub(crate) fn from_request(
        auth_enabled: bool,
        identity: Option<&'a CallerIdentity>,
        scope: Option<&'a CommitTokenScope>,
    ) -> Result<Self, Status> {
        match identity {
            Some(identity) => Ok(Self::Identified(identity, scope)),
            None if !auth_enabled => Ok(Self::AuthDisabled),
            None => Err(Status::internal(
                "authenticated request reached authorization without a caller identity",
            )),
        }
    }
}

/// What the caller wants to do. The full set ships now so the access-control work changes grant
/// sources, not call sites; some permissions have no caller yet.
#[allow(dead_code, reason = "reserved for the access-control tables")]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Permission {
    ObjectRead,
    ObjectWrite,
    RepoStateRead,
    RepoStateWrite,
    RepoCreate,
    RepoDelete,
    ProjectCreate,
    /// Changing the name of a project that exists.
    ProjectRename,
    GrantManage,
    ServerStats,
}

impl Permission {
    /// Every permission, for exhaustive decision tables.
    #[cfg(test)]
    pub(crate) const ALL: [Self; 10] = [
        Self::ObjectRead,
        Self::ObjectWrite,
        Self::RepoStateRead,
        Self::RepoStateWrite,
        Self::RepoCreate,
        Self::RepoDelete,
        Self::ProjectCreate,
        Self::ProjectRename,
        Self::GrantManage,
        Self::ServerStats,
    ];

    /// Whether the permission changes server state. Read-only credentials hold none of these.
    pub(crate) fn is_write(self) -> bool {
        match self {
            Self::ObjectRead | Self::RepoStateRead | Self::ServerStats => false,
            Self::ObjectWrite
            | Self::RepoStateWrite
            | Self::RepoCreate
            | Self::RepoDelete
            | Self::ProjectCreate
            | Self::ProjectRename
            | Self::GrantManage => true,
        }
    }

    /// Whether the permission mutates one repository, which the actor suffix guard confines.
    fn is_repository_mutation(self) -> bool {
        matches!(
            self,
            Self::RepoStateWrite | Self::RepoCreate | Self::RepoDelete
        )
    }
}

/// What the permission applies to.
#[allow(dead_code, reason = "reserved for the access-control tables")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Resource<'a> {
    Server,
    /// A project or repository ID, before resolution.
    Namespace(&'a str),
    Project(&'a str),
    Repository(&'a str),
}

/// One authorization question.
#[derive(Clone, Copy, Debug)]
pub(crate) struct AccessRequest<'a> {
    pub(crate) permission: Permission,
    pub(crate) resource: Resource<'a>,
    /// A path inside the resource, for later path policies. Unused today.
    #[allow(dead_code, reason = "reserved for path policies")]
    pub(crate) path: Option<&'a str>,
}

impl<'a> AccessRequest<'a> {
    pub(crate) fn new(permission: Permission, resource: Resource<'a>) -> Self {
        Self {
            permission,
            resource,
            path: None,
        }
    }
}

/// Proof that [`authorize`] allowed one permission. Only this module constructs it.
#[derive(Debug)]
#[must_use]
pub(crate) struct Granted {
    #[allow(dead_code, reason = "read once store methods consume grants")]
    permission: Permission,
}

#[allow(dead_code, reason = "read once store methods consume grants")]
impl Granted {
    pub(crate) fn permission(&self) -> Permission {
        self.permission
    }
}

/// Server-wide policy the decision reads.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct AuthorizationPolicy<'a> {
    pub(crate) enforce_actor_repo_suffix: bool,
    pub(crate) project_access_policy: Option<&'a ProjectAccessPolicy>,
}

/// Decides `request` for `caller`: every constraint, then any grant.
///
/// Async so grant sources that need storage (access-control tables) can be added without
/// changing callers; [`decide`] is its synchronous body.
pub(crate) async fn authorize(
    policy: AuthorizationPolicy<'_>,
    caller: Caller<'_>,
    request: AccessRequest<'_>,
) -> Result<Granted, Status> {
    decide(policy, caller, request)
}

/// The decision itself, with every refusal written to the audit log. Synchronous handle-minting
/// paths call it directly; it is the same rule.
pub(crate) fn decide(
    policy: AuthorizationPolicy<'_>,
    caller: Caller<'_>,
    request: AccessRequest<'_>,
) -> Result<Granted, Status> {
    let decision = evaluate(policy, caller, request);
    if let Err(refusal) = &decision {
        log_not_authorized(caller, request, refusal.message());
    }
    decision
}

/// Logs a refusal, whether a constraint, a missing grant or an internal lookup caused it, on the
/// `audit` target with the reason the caller was given. The same caller refused the same
/// permission again is logged once per interval (see
/// [`super::admission::should_log_decision`]), so a client retrying in a loop cannot flood the
/// log; the line then names the first resource it was refused on in that interval.
fn log_not_authorized(caller: Caller<'_>, request: AccessRequest<'_>, reason: &str) {
    let identity = match caller {
        Caller::Identified(identity, _) => Some(identity),
        Caller::AuthDisabled | Caller::System(_) => None,
    };
    let caller_kind = identity.map_or("system", |c| c.kind().as_str());
    let decision = (
        "not_authorized",
        caller_kind,
        identity.and_then(|c| c.issuer()),
        identity.map(|c| c.subject()),
        request.permission,
    );
    if !super::admission::should_log_decision(&decision) {
        return;
    }
    tracing::info!(
        target: "audit",
        event = "not_authorized",
        caller_kind,
        caller_issuer = ?identity.and_then(|c| c.issuer()),
        caller_subject = ?identity.map(|c| c.subject()),
        caller_email = ?identity.and_then(|c| c.email()),
        caller_role = ?identity.map(|c| c.audit_role()),
        permission = ?request.permission,
        resource = ?request.resource,
        reason = %reason,
        "Request not authorized"
    );
}

fn evaluate(
    policy: AuthorizationPolicy<'_>,
    caller: Caller<'_>,
    request: AccessRequest<'_>,
) -> Result<Granted, Status> {
    let permission = request.permission;
    let granted = Granted { permission };
    let identity = match caller {
        Caller::AuthDisabled => return Ok(granted),
        Caller::System(_) => {
            return if permission.is_write() {
                Err(not_authorized(
                    "internal lookups are restricted to reads".to_string(),
                ))
            } else {
                Ok(granted)
            };
        }
        Caller::Identified(identity, scope) => {
            check_constraints(policy, identity, scope, request)?;
            identity
        }
    };
    if grants(identity, permission) {
        Ok(granted)
    } else {
        Err(not_authorized(denial_message(identity, permission)))
    }
}

fn check_constraints(
    policy: AuthorizationPolicy<'_>,
    identity: &CallerIdentity,
    scope: Option<&CommitTokenScope>,
    request: AccessRequest<'_>,
) -> Result<(), Status> {
    let permission = request.permission;
    if permission.is_write() {
        if identity.kind() == CallerKind::CommitScoped {
            return Err(not_authorized(
                "commit-scoped tokens are restricted to read-only RPCs".to_string(),
            ));
        }
        if identity.is_worker_for_actor() {
            return Err(not_authorized(
                "worker-for-actor credentials are restricted to read-only RPCs".to_string(),
            ));
        }
    }
    if scope.is_some() && permission != Permission::ObjectRead {
        return Err(not_authorized(
            "commit-scoped credentials are restricted to single-commit read RPCs".to_string(),
        ));
    }
    if permission.is_repository_mutation()
        && let Resource::Repository(repo_id) = request.resource
    {
        super::enforce_actor_repo_suffix(Some(identity), policy.enforce_actor_repo_suffix, repo_id)
            .map_err(with_reason)?;
    }
    if let Resource::Project(project_id) = request.resource
        && let Some(project_policy) = policy.project_access_policy
        && identity.kind() == CallerKind::K8sServiceAccount
    {
        project_policy
            .check_service_account(project_id, identity.subject())
            .map_err(with_reason)?;
    }
    Ok(())
}

fn grants(identity: &CallerIdentity, permission: Permission) -> bool {
    if identity.role() == ServerRole::Admin {
        return true;
    }
    match permission {
        Permission::ObjectRead
        | Permission::ObjectWrite
        | Permission::RepoStateRead
        | Permission::RepoStateWrite
        | Permission::RepoCreate
        | Permission::ServerStats => true,
        Permission::ProjectCreate => identity.may_create_projects(),
        // Admins only until projects have owners: a creator may name the project it creates, not
        // one that somebody else did.
        Permission::RepoDelete | Permission::ProjectRename | Permission::GrantManage => false,
    }
}

/// Names the caller by verified email when there is one (a Google user's subject is a
/// number nobody recognises), else by subject.
fn denial_message(identity: &CallerIdentity, permission: Permission) -> String {
    let subject = identity.email().unwrap_or(identity.subject());
    match permission {
        Permission::RepoDelete => format!(
            "{subject} may not delete repositories: deletion requires the server admin role"
        ),
        Permission::ProjectCreate => format!(
            "{subject} may not create projects on this server; ask the operator to create the \
             project or grant project creation"
        ),
        Permission::ProjectRename => format!(
            "{subject} may not rename an existing project: renaming requires the server admin role"
        ),
        other => format!("{subject} lacks the {other:?} permission"),
    }
}

/// Refuses a read-only credential the whole RPC at `path`, before any handler names a permission
/// or a resource, with the same reason header and audit line as [`decide`]. This runs before
/// routing, so `path` can be anything: every path that is no known RPC is logged as one.
pub(in crate::auth) fn refuse_rpc(identity: &CallerIdentity, path: &str, message: &str) -> Status {
    let rpc = crate::metrics::known_rpc_or_unknown(path);
    let decision = (
        "rpc_not_authorized",
        identity.kind().as_str(),
        identity.issuer(),
        identity.subject(),
        rpc,
    );
    if super::admission::should_log_decision(&decision) {
        tracing::info!(
            target: "audit",
            event = "not_authorized",
            caller_kind = identity.kind().as_str(),
            caller_issuer = ?identity.issuer(),
            caller_subject = ?Some(identity.subject()),
            caller_email = ?identity.email(),
            caller_role = ?Some(identity.audit_role()),
            rpc,
            reason = %message,
            "Request not authorized"
        );
    }
    not_authorized(message.to_string())
}

/// `PERMISSION_DENIED` carrying the `not-authorized` reason.
pub(crate) fn not_authorized(message: String) -> Status {
    with_reason(Status::permission_denied(message))
}

fn with_reason(mut status: Status) -> Status {
    if status.code() == tonic::Code::PermissionDenied {
        status.metadata_mut().insert(
            AUTH_REASON_HEADER,
            tonic::metadata::MetadataValue::from_static(AUTH_REASON_NOT_AUTHORIZED),
        );
    }
    status
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::TestIdentity;

    fn reason(status: &Status) -> Option<&str> {
        status
            .metadata()
            .get(AUTH_REASON_HEADER)
            .and_then(|v| v.to_str().ok())
    }

    fn member() -> CallerIdentity {
        TestIdentity {
            kind: CallerKind::OidcUser,
            subject: "member".into(),
            role: ServerRole::Member,
            ..TestIdentity::default()
        }
        .build()
    }

    fn admin() -> CallerIdentity {
        TestIdentity {
            kind: CallerKind::OidcUser,
            subject: "admin".into(),
            role: ServerRole::Admin,
            ..TestIdentity::default()
        }
        .build()
    }

    fn ask(
        policy: AuthorizationPolicy<'_>,
        identity: &CallerIdentity,
        permission: Permission,
        resource: Resource<'_>,
    ) -> Result<Granted, Status> {
        decide(
            policy,
            Caller::Identified(identity, None),
            AccessRequest::new(permission, resource),
        )
    }

    #[test]
    fn member_grants_exclude_deletion_grant_management_and_unlisted_project_creation() {
        let policy = AuthorizationPolicy::default();
        let member = member();
        for permission in Permission::ALL {
            let allowed = ask(policy, &member, permission, Resource::Server).is_ok();
            let expected = !matches!(
                permission,
                Permission::RepoDelete
                    | Permission::GrantManage
                    | Permission::ProjectCreate
                    | Permission::ProjectRename
            );
            assert_eq!(allowed, expected, "{permission:?}");
        }
        let creator = TestIdentity {
            create_projects: Some(true),
            ..member.to_test()
        }
        .build();
        assert!(
            ask(
                policy,
                &creator,
                Permission::ProjectCreate,
                Resource::Server
            )
            .is_ok()
        );
        assert!(ask(policy, &creator, Permission::RepoDelete, Resource::Server).is_err());
        let admin = admin();
        for permission in Permission::ALL {
            assert!(ask(policy, &admin, permission, Resource::Server).is_ok());
        }
    }

    #[test]
    fn denials_are_permission_denied_with_the_not_authorized_reason() {
        let err = ask(
            AuthorizationPolicy::default(),
            &member(),
            Permission::RepoDelete,
            Resource::Repository("repo"),
        )
        .unwrap_err();
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
        assert_eq!(reason(&err), Some(AUTH_REASON_NOT_AUTHORIZED));
        assert!(err.message().contains("server admin role"), "{err:?}");
    }

    #[test]
    fn legacy_admin_with_a_worker_credential_is_denied_write() {
        let worker_admin = TestIdentity {
            kind: CallerKind::OidcActor,
            is_worker_for_actor: true,
            role: ServerRole::Admin,
            ..TestIdentity::default()
        }
        .build();
        for permission in Permission::ALL {
            let res = ask(
                AuthorizationPolicy::default(),
                &worker_admin,
                permission,
                Resource::Repository("repo"),
            );
            assert_eq!(res.is_ok(), !permission.is_write(), "{permission:?}");
        }
        let commit_scoped = TestIdentity {
            kind: CallerKind::CommitScoped,
            role: ServerRole::Admin,
            ..TestIdentity::default()
        }
        .build();
        let err = ask(
            AuthorizationPolicy::default(),
            &commit_scoped,
            Permission::ObjectWrite,
            Resource::Server,
        )
        .unwrap_err();
        assert_eq!(reason(&err), Some(AUTH_REASON_NOT_AUTHORIZED));
    }

    #[test]
    fn actor_suffix_guard_binds_admins_on_repository_mutations() {
        let actor_admin = TestIdentity {
            kind: CallerKind::OidcActor,
            subject: "system:actor:demo:coder-1".into(),
            actor_name: Some("coder-1".into()),
            atespace: Some("demo".into()),
            role: ServerRole::Admin,
            ..TestIdentity::default()
        }
        .build();
        let policy = AuthorizationPolicy {
            enforce_actor_repo_suffix: true,
            project_access_policy: None,
        };
        for permission in [
            Permission::RepoStateWrite,
            Permission::RepoCreate,
            Permission::RepoDelete,
        ] {
            let err = ask(
                policy,
                &actor_admin,
                permission,
                Resource::Repository("someone-elses-repo"),
            )
            .unwrap_err();
            assert_eq!(err.code(), tonic::Code::PermissionDenied, "{permission:?}");
            assert_eq!(reason(&err), Some(AUTH_REASON_NOT_AUTHORIZED));
            assert!(
                ask(
                    policy,
                    &actor_admin,
                    permission,
                    Resource::Repository("abc_demo_coder-1")
                )
                .is_ok()
            );
        }
    }

    #[test]
    fn every_refusal_is_audited_with_its_reason_once_per_caller_and_permission() {
        use crate::auth::admission::tests::capture_audit;
        // Unique subjects: the decision memory is process-wide.
        let unique = uuid::Uuid::new_v4();
        let caller = |name: &str, kind: CallerKind| TestIdentity {
            kind,
            subject: format!("{name}-{unique}"),
            role: ServerRole::Admin,
            ..TestIdentity::default()
        };
        let worker = TestIdentity {
            is_worker_for_actor: true,
            ..caller("worker", CallerKind::OidcActor)
        }
        .build();
        let actor = TestIdentity {
            actor_name: Some("coder".into()),
            atespace: Some("demo".into()),
            issuer: Some("https://idp.example.test".into()),
            ..caller("actor", CallerKind::OidcActor)
        }
        .build();
        let commit_scoped = caller("commit", CallerKind::CommitScoped).build();
        let account = caller("account", CallerKind::K8sServiceAccount).build();
        let project_policy =
            ProjectAccessPolicy::parse("proj-a=system:serviceaccount:ci:listed").unwrap();
        let policy = AuthorizationPolicy {
            enforce_actor_repo_suffix: true,
            project_access_policy: Some(&project_policy),
        };
        let repo = Resource::Repository("someone-elses-repo");
        let write = Permission::RepoStateWrite;
        let logs = capture_audit(|| {
            for _ in 0..3 {
                ask(policy, &worker, write, repo).unwrap_err();
                ask(policy, &commit_scoped, write, repo).unwrap_err();
                ask(policy, &actor, write, repo).unwrap_err();
                ask(
                    policy,
                    &account,
                    Permission::ObjectRead,
                    Resource::Project("proj-a"),
                )
                .unwrap_err();
            }
            // Another permission is another decision.
            ask(policy, &actor, Permission::RepoDelete, repo).unwrap_err();
        });
        let lines: Vec<&str> = logs.lines().collect();
        assert_eq!(
            lines.len(),
            5,
            "one line per caller and permission:\n{logs}"
        );
        for (line, subject, reason) in [
            (lines[0], "worker-", "worker-for-actor credentials"),
            (lines[1], "commit-", "commit-scoped tokens"),
            (lines[2], "actor-", "someone-elses-repo"),
            (lines[3], "account-", "proj-a"),
        ] {
            for field in ["event=\"not_authorized\"", subject, "reason=", reason] {
                assert!(line.contains(field), "{field} missing: {line}");
            }
        }
        assert!(lines[4].contains("permission=RepoDelete"), "{logs}");
        assert!(
            lines.iter().all(|l| l.contains("caller_role=Some(")),
            "{logs}"
        );
        assert!(
            lines[2].contains("caller_issuer=Some(\"https://idp.example.test\")"),
            "{logs}"
        );
    }

    #[test]
    fn denials_name_the_caller_by_verified_email_else_by_subject() {
        let policy = AuthorizationPolicy {
            enforce_actor_repo_suffix: false,
            project_access_policy: None,
        };
        let user = |email: Option<&str>| {
            TestIdentity {
                kind: CallerKind::OidcUser,
                subject: "103000136839692188006".into(),
                email: email.map(str::to_string),
                role: ServerRole::Member,
                ..TestIdentity::default()
            }
            .build()
        };
        for permission in [Permission::ProjectCreate, Permission::RepoDelete] {
            let resource = match permission {
                Permission::ProjectCreate => Resource::Server,
                _ => Resource::Repository("repo"),
            };
            let err = ask(
                policy,
                &user(Some("alice@example.com")),
                permission,
                resource,
            )
            .unwrap_err();
            assert!(
                err.message().starts_with("alice@example.com may not "),
                "{}",
                err.message()
            );
            assert!(!err.message().contains("103000136839692188006"));
            let err = ask(policy, &user(None), permission, resource).unwrap_err();
            assert!(
                err.message().starts_with("103000136839692188006 may not "),
                "{}",
                err.message()
            );
        }
    }

    #[test]
    fn unlisted_service_account_is_denied_and_the_project_policy_is_a_ceiling_not_a_grant() {
        let project_policy =
            ProjectAccessPolicy::parse("proj-a=system:serviceaccount:ci:listed").unwrap();
        let policy = AuthorizationPolicy {
            enforce_actor_repo_suffix: false,
            project_access_policy: Some(&project_policy),
        };
        let sa = |subject: &str, role: ServerRole| {
            TestIdentity {
                kind: CallerKind::K8sServiceAccount,
                subject: subject.into(),
                role,
                ..TestIdentity::default()
            }
            .build()
        };
        // Unlisted: denied everything on the project, even as an admin.
        let unlisted_admin = sa("system:serviceaccount:ci:other", ServerRole::Admin);
        for permission in Permission::ALL {
            let err = ask(
                policy,
                &unlisted_admin,
                permission,
                Resource::Project("proj-a"),
            )
            .unwrap_err();
            assert_eq!(err.code(), tonic::Code::PermissionDenied, "{permission:?}");
            assert_eq!(reason(&err), Some(AUTH_REASON_NOT_AUTHORIZED));
        }
        // Listed: the policy grants nothing; the role still decides.
        let listed_member = sa("system:serviceaccount:ci:listed", ServerRole::Member);
        assert!(
            ask(
                policy,
                &listed_member,
                Permission::ObjectWrite,
                Resource::Project("proj-a")
            )
            .is_ok()
        );
        assert!(
            ask(
                policy,
                &listed_member,
                Permission::RepoDelete,
                Resource::Project("proj-a")
            )
            .is_err()
        );
        assert!(
            ask(
                policy,
                &listed_member,
                Permission::ProjectCreate,
                Resource::Project("proj-a")
            )
            .is_err()
        );
    }

    #[test]
    fn caller_without_identity_is_allowed_only_when_auth_is_disabled() {
        let disabled = Caller::from_request(false, None, None).unwrap();
        assert!(
            decide(
                AuthorizationPolicy::default(),
                disabled,
                AccessRequest::new(Permission::RepoDelete, Resource::Repository("repo")),
            )
            .is_ok()
        );
        let err = Caller::from_request(true, None, None).unwrap_err();
        assert_eq!(err.code(), tonic::Code::Internal);
    }

    #[test]
    fn system_lookups_are_read_only() {
        let system = Caller::System(SystemPurpose::BindingLookup);
        for permission in Permission::ALL {
            let res = decide(
                AuthorizationPolicy::default(),
                system,
                AccessRequest::new(permission, Resource::Server),
            );
            assert_eq!(res.is_ok(), !permission.is_write(), "{permission:?}");
        }
    }

    #[test]
    fn commit_token_scope_reaches_only_object_reads() {
        let identity = TestIdentity {
            kind: CallerKind::CommitScoped,
            role: ServerRole::Member,
            ..TestIdentity::default()
        }
        .build();
        let scope = CommitTokenScope {
            project_id: "proj-a".into(),
            commit_id: "00".into(),
            base_tree_id: None,
            base_commit_id: None,
        };
        for permission in Permission::ALL {
            let res = decide(
                AuthorizationPolicy::default(),
                Caller::Identified(&identity, Some(&scope)),
                AccessRequest::new(permission, Resource::Project("proj-a")),
            );
            assert_eq!(
                res.is_ok(),
                permission == Permission::ObjectRead,
                "{permission:?}"
            );
        }
    }
}
