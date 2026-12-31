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

//! Type-enforced authorization boundary wrapping [`CompositeStore`] for gRPC service handlers.
//!
//! # Authority and Crash-Safety Ordering
//! [`AuthorizedStoreFactory`] keeps `Arc<CompositeStore>` private so gRPC handlers in
//! `BackendService`, `OpStoreService`, and `WorkspaceService` cannot touch storage without
//! first minting a request-scoped [`AuthorizedStore`] bound to the verified [`CallerIdentity`].
//!
//! # Concurrency and Merge Invariants
//! Compile-time access markers separate [`ReadAccess`] handles (read methods only) from
//! [`WriteAccess`] handles (reads plus policy-checked mutations). [`AuthorizedStoreFactory::authorize_write`]
//! denies `worker-for-actor` callers as defense-in-depth, every repository-scoped write method
//! unconditionally enforces OIDC actor `repo_id` suffix policy, and [`AuthorizedStore::put_commit`]
//! / [`AuthorizedStore::prepare_commit`] unconditionally stamp verified actor attribution before
//! canonical digest validation.
//!
//! # Grants
//! Every `pub` and `pub(crate)` method on [`AuthorizedStore`] first obtains a typed
//! [`Granted`] from [`authorize`] and then reads only the repository, project or namespace the
//! grant names (pinned by `boundary_tests`). The raw store leaves this module only inside a
//! [`RepoAccess`] (built from a repository grant, typed [`WriteAccess`] only for a write handle
//! and a `RepoStateWrite` grant) or a [`ProjectObjects`] (pinned to one granted project).
//!
//! # Cross-Process and RPC Boundaries
//! Extracts [`CallerIdentity`] exclusively from `tonic::Request` extensions populated by
//! [`super::ServerAuthLayer`] and maps storage errors to deterministic `tonic::Status` codes.

use std::collections::HashSet;
use std::marker::PhantomData;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use jj_server_common::backend::{Commit, TreeEntry};
use jj_server_common::op_store::{Operation, ReconcileOpHeadsResponse, View};
use jj_server_common::workspace::WorkspaceState;
use tokio::sync::{OwnedSemaphorePermit, mpsc};
use tonic::Status;
use tracing::info;

use super::audit::Created;
use super::authorize::{PermissionKind, authorize_now, perm};
use super::{
    AuthorizationPolicy, Caller, CallerIdentity, CallerKind, ChangeAudit, Granted,
    ProjectAccessPolicy, Resource, ServerAuthConfig, SystemPurpose, apply_commit_actor_attribution,
    authorize,
};
use crate::hash_utils::verify_or_compute_git_commit_hash;
use crate::jj_lib_adapters::{CallerCacheKey, ScopedCommitGraphCache, SharedCommitGraphCache};
use crate::metrics::ServerMetrics;
use crate::reconcile_op_heads::{
    ReconcileKillSwitch, reconcile_repo_op_heads_proto_with_access_policy,
};
use crate::store::{
    CommitId, CompositeStore, IdPrefixResolution, OpId, Receipted, RequestReceipt, StoreError,
    StoreResult,
};

/// Compile-time capability marker permitting only read-only store operations.
#[derive(Clone, Copy, Debug)]
pub struct ReadAccess;

/// Compile-time capability marker permitting reads and policy-enforced mutations.
#[derive(Clone, Copy, Debug)]
pub struct WriteAccess;

/// Zero-sized capability proof constructible only inside `crate::auth::authorized_store`,
/// guaranteeing that [`ScopedCommitGraphCache`] views are minted exclusively through
/// [`AuthorizedStore::authorized_commit_graph_cache`] after project ACL checks succeed.
pub(crate) struct CommitGraphCacheAuthProof(());

mod access_sealed {
    pub trait Sealed {}
    impl Sealed for super::ReadAccess {}
    impl Sealed for super::WriteAccess {}
}

/// [`ReadAccess`] or [`WriteAccess`], as a type parameter of handles and repository contexts.
pub(crate) trait AccessMode:
    access_sealed::Sealed + Clone + Copy + std::fmt::Debug + Send + Sync + 'static
{
    /// Whether the mode permits writes.
    const WRITABLE: bool;
}

impl AccessMode for ReadAccess {
    const WRITABLE: bool = false;
}

impl AccessMode for WriteAccess {
    const WRITABLE: bool = true;
}

/// A commit that has already had every client-supplied `actor-*` key stripped,
/// server-verified caller attribution stamped, and its canonical Git SHA-1 `commit_id`
/// verified or computed via [`AuthorizedStore::prepare_commit`].
///
/// Fields remain private and bind the prepared commit to the creating [`AuthorizedStore`]'s
/// [`CallerIdentity`], so callers outside `auth` cannot forge unattributed commits or pass
/// commits prepared for one caller to another caller's [`AuthorizedStore::put_commits_batch`].
#[derive(Clone, Debug)]
pub struct PreparedCommit {
    commit_id: Vec<u8>,
    commit: Commit,
    caller_identity: Option<CallerIdentity>,
}

impl PreparedCommit {
    pub fn commit_id(&self) -> &[u8] {
        &self.commit_id
    }

    pub fn commit(&self) -> &Commit {
        &self.commit
    }
}

/// Whether requests reach the store through the server's authentication layer. It decides what
/// a request that reaches authorization without a caller identity means, so
/// [`AuthorizedStoreFactory`] takes it in every constructor and has no default.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthLayerMode {
    /// [`super::ServerAuthLayer`] authenticates every request (commit tokens included). A
    /// request without a caller identity bypassed it, so it is an internal error and is denied.
    Enabled,
    /// No authentication layer runs: a request without a caller identity is allowed, as before
    /// authentication existed. Only for servers and tests that mount no auth layer.
    Disabled,
}

/// Factory holding `Arc<CompositeStore>` privately and vending request-scoped
/// [`AuthorizedStore`] handles to gRPC service implementations.
#[derive(Clone)]
pub struct AuthorizedStoreFactory {
    store: Arc<CompositeStore>,
    auth_enabled: bool,
    enforce_actor_repo_suffix: bool,
    project_access_policy: Option<Arc<ProjectAccessPolicy>>,
}

impl AuthorizedStoreFactory {
    /// Creates an [`AuthorizedStoreFactory`] with actor repository suffix enforcement disabled.
    /// `auth_mode` is required, with no default: it decides whether a request without a caller
    /// identity is denied, so every construction site has to state it.
    pub fn new(store: Arc<CompositeStore>, auth_mode: AuthLayerMode) -> Self {
        Self {
            store,
            auth_enabled: auth_mode == AuthLayerMode::Enabled,
            enforce_actor_repo_suffix: false,
            project_access_policy: None,
        }
    }

    /// Creates an [`AuthorizedStoreFactory`] deriving policy flags from [`ServerAuthConfig`].
    /// `auth_mode` comes from the constructed layer ([`super::ServerAuthLayer::authorization_mode`]),
    /// not from the config, because commit tokens alone also enable the layer.
    pub fn from_auth_config(
        store: Arc<CompositeStore>,
        auth_config: &ServerAuthConfig,
        auth_mode: AuthLayerMode,
    ) -> Self {
        Self {
            store,
            auth_enabled: auth_mode == AuthLayerMode::Enabled,
            enforce_actor_repo_suffix: auth_config.enforce_actor_repo_suffix(),
            project_access_policy: None,
        }
    }

    /// Attaches an optional per-project Kubernetes ServiceAccount allowlist
    /// (`JJ_SERVER_PROJECT_SA_ALLOWLIST`). When set, `K8sServiceAccount` callers must match a
    /// wildcard (`*`) or per-project entry to access that project across all services.
    pub fn with_project_access_policy(mut self, policy: Option<Arc<ProjectAccessPolicy>>) -> Self {
        self.project_access_policy = policy;
        self
    }

    /// Enables or disables OIDC actor `<alnum>_<atespace>_<actorName>` repository suffix
    /// enforcement on repository-scoped mutations (`RegisterRepository`, `DeleteRepository`,
    /// op-heads/ops/views, workspaces). This only confines OIDC actor tokens and does not protect
    /// an actor's repository from other authenticated identities (`OidcUser`,
    /// `OidcServiceAccount`, `K8sServiceAccount`, or `StaticToken`), while content-addressed
    /// project object writes and reads remain shared across agents in the project for
    /// deduplication.
    pub fn with_actor_repo_suffix_enforcement(mut self, enforce: bool) -> Self {
        self.enforce_actor_repo_suffix = enforce;
        self
    }

    /// Returns `true` when OIDC actor repository suffix enforcement is enabled.
    pub fn enforce_actor_repo_suffix(&self) -> bool {
        self.enforce_actor_repo_suffix
    }

    /// Mints a read-only [`AuthorizedStore`] handle bound to `request`'s verified caller identity.
    /// A commit-token scope on the request travels with the handle, so every decision on it is
    /// confined to that scope.
    pub fn authorize_read<T>(
        &self,
        request: &tonic::Request<T>,
    ) -> AuthorizedStore<'_, ReadAccess> {
        self.authorize_read_scoped(
            request.extensions().get::<CallerIdentity>(),
            request.extensions().get::<super::CommitTokenScope>(),
        )
    }

    /// Mints a read-only [`AuthorizedStore`] handle for an explicit caller identity. A
    /// commit-scoped identity needs its scope, through [`Self::authorize_read_scoped`]; here every
    /// decision on it is denied.
    pub fn authorize_read_identity(
        &self,
        identity: Option<&CallerIdentity>,
    ) -> AuthorizedStore<'_, ReadAccess> {
        self.handle(identity.cloned(), None, None)
    }

    /// Mints a read-only [`AuthorizedStore`] handle for an explicit caller identity and the
    /// verified commit-token scope the auth layer attached with it, if any.
    pub fn authorize_read_scoped(
        &self,
        identity: Option<&CallerIdentity>,
        scope: Option<&super::CommitTokenScope>,
    ) -> AuthorizedStore<'_, ReadAccess> {
        self.handle(identity.cloned(), scope.cloned(), None)
    }

    /// Mints a read-only handle for a named internal lookup that acts for no caller. Every call
    /// on it is decided as [`Caller::System`] with `purpose`, which allows only that purpose's
    /// own permission and resource kind; system callers never receive write handles.
    pub(crate) fn authorize_system(
        &self,
        purpose: SystemPurpose,
    ) -> AuthorizedStore<'_, ReadAccess> {
        self.handle(None, None, Some(purpose))
    }

    fn handle<M>(
        &self,
        identity: Option<CallerIdentity>,
        scope: Option<super::CommitTokenScope>,
        system: Option<SystemPurpose>,
    ) -> AuthorizedStore<'_, M> {
        AuthorizedStore {
            store: &self.store,
            audit: ChangeAudit::current(identity.clone()),
            identity,
            scope,
            system,
            auth_enabled: self.auth_enabled,
            enforce_actor_repo_suffix: self.enforce_actor_repo_suffix,
            project_access_policy: self.project_access_policy.clone(),
            _mode: PhantomData,
        }
    }

    /// Mints a read-write [`AuthorizedStore`] handle bound to `request`'s verified caller
    /// identity, rejecting read-only credentials (`worker-for-actor` and commit-scoped tokens)
    /// with `PERMISSION_DENIED`.
    pub fn authorize_write<T>(
        &self,
        request: &tonic::Request<T>,
    ) -> Result<AuthorizedStore<'_, WriteAccess>, Status> {
        self.authorize_write_identity(request.extensions().get::<CallerIdentity>())
    }

    /// Mints a read-write [`AuthorizedStore`] handle for an explicit caller identity, rejecting
    /// read-only credentials (`worker-for-actor` and commit-scoped tokens) with
    /// `PERMISSION_DENIED`.
    pub fn authorize_write_identity(
        &self,
        identity: Option<&CallerIdentity>,
    ) -> Result<AuthorizedStore<'_, WriteAccess>, Status> {
        let store = self.handle(identity.cloned(), None, None);
        // Read-only credentials are refused before any write handle exists.
        let _: Granted<perm::ObjectWrite> = store.grant_now(Resource::Server)?;
        Ok(store)
    }

    /// Mints a read-write [`AuthorizedStore`] handle and eagerly verifies repository-scoped write
    /// authorization for `repo_id`.
    pub fn authorize_repo_write<T>(
        &self,
        request: &tonic::Request<T>,
        repo_id: &str,
    ) -> Result<AuthorizedStore<'_, WriteAccess>, Status> {
        self.authorize_repo_write_identity(request.extensions().get::<CallerIdentity>(), repo_id)
    }

    /// Mints a read-write [`AuthorizedStore`] handle for an explicit caller identity and eagerly
    /// verifies repository-scoped write authorization for `repo_id`.
    pub fn authorize_repo_write_identity(
        &self,
        identity: Option<&CallerIdentity>,
        repo_id: &str,
    ) -> Result<AuthorizedStore<'_, WriteAccess>, Status> {
        let store = self.authorize_write_identity(identity)?;
        store.ensure_repo_write_authorized(repo_id)?;
        Ok(store)
    }
}

/// A repository the caller was authorized for, with the raw store behind it: the only way to
/// build a `RepoContext` for in-process `jj_lib` work. Built only by
/// [`AuthorizedStore::repo_access`] from a [`Granted`] repository grant resolved to its
/// project. `A` is [`WriteAccess`] only for a `RepoStateWrite` grant from a write handle, so a
/// read grant can never become a writable context.
pub(crate) struct RepoAccess<A: AccessMode> {
    store: Arc<CompositeStore>,
    project_id: String,
    repo_id: String,
    identity: Option<CallerIdentity>,
    /// False for [`AuthorizedStore::project_commit_access`]: no repository was authorized.
    repo_bound: bool,
    /// The opt-in shared commit-graph cache, bound to `project_id` and the caller when the
    /// grant was exchanged; `None` when the cache is off or the caller bypasses it.
    commit_graph_cache: Option<ScopedCommitGraphCache>,
    audit: ChangeAudit,
    access: PhantomData<A>,
}

/// The parts of a [`RepoAccess`]: the store, project, repository, identity, whether a
/// repository was authorized at all, and the shared commit-graph cache bound to them.
pub(crate) type RepoAccessParts = (
    Arc<CompositeStore>,
    String,
    String,
    Option<CallerIdentity>,
    bool,
    Option<ScopedCommitGraphCache>,
    ChangeAudit,
);

impl<A: AccessMode> RepoAccess<A> {
    /// Hands the parts to the `RepoContext` constructor, the one consumer.
    pub(crate) fn into_parts(self) -> RepoAccessParts {
        (
            self.store,
            self.project_id,
            self.repo_id,
            self.identity,
            self.repo_bound,
            self.commit_graph_cache,
            self.audit,
        )
    }
}

/// Which repository permissions a handle mode may turn into a `RepoContext`: a write handle
/// any, a read handle only reads, so the read/write handle split still gates publishing.
pub(crate) trait HandleAllows<P: RepoContextPermission> {}

impl<P: RepoContextPermission> HandleAllows<P> for WriteAccess {}

impl HandleAllows<perm::RepoStateRead> for ReadAccess {}

/// Repository permissions a `RepoContext` can be built from, and the access mode each gives.
pub(crate) trait RepoContextPermission: PermissionKind {
    type Access: AccessMode;
}

impl RepoContextPermission for perm::RepoStateRead {
    type Access = ReadAccess;
}

impl RepoContextPermission for perm::RepoStateWrite {
    type Access = WriteAccess;
}

/// Object reads in one project the caller was authorized for, for commit-scope reachability
/// checks and direct tree and blob reads. Built only by [`AuthorizedStore::project_objects`]
/// from a [`Granted`] object read; every call names the granted project, and any other project
/// is refused.
pub(crate) struct ProjectObjects {
    store: Arc<CompositeStore>,
    project_id: String,
}

impl ProjectObjects {
    /// Object reads in `project_id` over a raw store, for tests of the reachability walks.
    #[cfg(test)]
    pub(crate) fn for_test(store: Arc<CompositeStore>, project_id: &str) -> Self {
        Self {
            store,
            project_id: project_id.to_string(),
        }
    }

    fn check(&self, project_id: &str) -> StoreResult<()> {
        if project_id == self.project_id {
            Ok(())
        } else {
            Err(StoreError::AccessDenied(format!(
                "object reads were authorized for project {:?}, not {project_id:?}",
                self.project_id
            )))
        }
    }

    pub(crate) async fn get_tree(
        &self,
        project_id: &str,
        tree_id: &[u8],
    ) -> StoreResult<Vec<TreeEntry>> {
        self.check(project_id)?;
        self.store.get_tree(&self.project_id, tree_id).await
    }

    pub(crate) async fn get_commit(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> StoreResult<Commit> {
        self.check(project_id)?;
        self.store.get_commit(&self.project_id, commit_id).await
    }

    pub(crate) async fn get_blob_sizes_batch(
        &self,
        project_id: &str,
        file_ids: &[Vec<u8>],
    ) -> StoreResult<std::collections::HashMap<Vec<u8>, u64>> {
        self.check(project_id)?;
        self.store
            .get_blob_sizes_batch(&self.project_id, file_ids)
            .await
    }

    pub(crate) async fn get_symlink(
        &self,
        project_id: &str,
        symlink_id: &[u8],
    ) -> StoreResult<String> {
        self.check(project_id)?;
        self.store.get_symlink(&self.project_id, symlink_id).await
    }

    pub(crate) async fn get_file_range_stream_with_size(
        &self,
        project_id: &str,
        file_id: &[u8],
        offset: u64,
        max_bytes: Option<u64>,
    ) -> StoreResult<(u64, Option<mpsc::Receiver<StoreResult<Bytes>>>)> {
        self.check(project_id)?;
        self.store
            .get_file_range_stream_with_size(&self.project_id, file_id, offset, max_bytes)
            .await
    }
}

/// A project-scoped check through the authorization decision, for code that resolves projects
/// itself (op-heads reconciliation).
pub(crate) type ProjectGate<'a> = dyn Fn(&str) -> Result<(), Status> + Send + Sync + 'a;

/// Request-scoped facade over [`CompositeStore`] whose type parameter (`ReadAccess` vs.
/// `WriteAccess`) restricts available methods and enforces caller attribution and repository
/// write policy unconditionally.
///
/// Every public method begins by asking [`authorize`] for a typed [`Granted`] and then uses the
/// project or repository that grant names (pinned by a structural test). When
/// `enforce_actor_repo_suffix` is enabled for OIDC actor callers, enforcement isolates
/// **repository-scoped mutations** (`register_repo_in_project`, `delete_repository`,
/// `put_operation`, `put_view`, `update_op_heads`, `publish_operation`, `reconcile_op_heads`,
/// `put_workspace_cas_for_project`, `delete_workspace`) within a shared project, while
/// content-addressed project object writes (`put_commit`, `put_tree`, `put_file`,
/// `put_file_from_temp_file`, `put_symlink`) and reads remain shared across agents in the
/// project for deduplication.
pub struct AuthorizedStore<'a, M = ReadAccess> {
    store: &'a Arc<CompositeStore>,
    identity: Option<CallerIdentity>,
    /// The verified commit-token scope that came with `identity`, which [`authorize`] confines.
    scope: Option<super::CommitTokenScope>,
    system: Option<SystemPurpose>,
    auth_enabled: bool,
    enforce_actor_repo_suffix: bool,
    project_access_policy: Option<Arc<ProjectAccessPolicy>>,
    /// Who this handle's changes are logged as, and under which RPC.
    audit: ChangeAudit,
    _mode: PhantomData<M>,
}

/// A denial or a missing identity, as a store error.
fn store_denial(status: Status) -> StoreError {
    if status.code() == tonic::Code::PermissionDenied {
        StoreError::AccessDenied(status.message().to_string())
    } else {
        StoreError::Backend(status.message().to_string())
    }
}

fn no_target(kind: &str) -> StoreError {
    StoreError::Backend(format!("authorization grant names no {kind}"))
}

fn granted_namespace<P: PermissionKind>(grant: &Granted<P>) -> StoreResult<&str> {
    grant.namespace().ok_or_else(|| no_target("namespace"))
}

fn granted_repo<P: PermissionKind>(grant: &Granted<P>) -> StoreResult<(&str, Option<&str>)> {
    let repo_id = grant.repo_id().ok_or_else(|| no_target("repository"))?;
    Ok((repo_id, grant.project_id()))
}

fn granted_repo_in<P: PermissionKind>(grant: &Granted<P>) -> StoreResult<(&str, &str)> {
    let (repo_id, project_id) = granted_repo(grant)?;
    Ok((repo_id, project_id.ok_or_else(|| no_target("project"))?))
}

impl<M> AuthorizedStore<'_, M> {
    /// Returns the verified [`CallerIdentity`] attached to this request, if authenticated.
    pub fn caller_identity(&self) -> Option<&CallerIdentity> {
        self.identity.as_ref()
    }

    fn authorization_policy(&self) -> AuthorizationPolicy<'_> {
        AuthorizationPolicy {
            enforce_actor_repo_suffix: self.enforce_actor_repo_suffix,
            project_access_policy: self.project_access_policy.as_deref(),
        }
    }

    fn caller(&self) -> Result<Caller<'_>, Status> {
        match self.system {
            Some(purpose) => Ok(Caller::System(purpose)),
            None => Caller::from_request(
                self.auth_enabled,
                self.identity.as_ref(),
                self.scope.as_ref(),
            ),
        }
    }

    /// Runs [`authorize`] for this handle's caller.
    async fn grant<P: PermissionKind>(&self, resource: Resource<'_>) -> Result<Granted<P>, Status> {
        authorize(self.authorization_policy(), self.caller()?, resource).await
    }

    /// The same decision as [`Self::grant`], for synchronous paths.
    fn grant_now<P: PermissionKind>(&self, resource: Resource<'_>) -> Result<Granted<P>, Status> {
        authorize_now(self.authorization_policy(), self.caller()?, resource)
    }

    async fn grant_store<P: PermissionKind>(
        &self,
        resource: Resource<'_>,
    ) -> StoreResult<Granted<P>> {
        self.grant(resource).await.map_err(store_denial)
    }

    fn grant_project<P: PermissionKind>(&self, project_id: &str) -> Result<Granted<P>, Status> {
        self.grant_now(Resource::Project(project_id))
    }

    fn grant_project_store<P: PermissionKind>(&self, project_id: &str) -> StoreResult<Granted<P>> {
        self.grant_project(project_id).map_err(store_denial)
    }

    fn grant_repo_in_store<P: PermissionKind>(
        &self,
        repo_id: &str,
        project_id: &str,
    ) -> StoreResult<Granted<P>> {
        self.grant_now(Resource::RepositoryInProject {
            repo_id,
            project_id,
        })
        .map_err(store_denial)
    }

    /// A grant on `namespace_id`: resolved to its project and checked there when the
    /// ServiceAccount policy applies to this caller, and checked as named otherwise.
    async fn grant_namespace<P: PermissionKind>(
        &self,
        namespace_id: &str,
        action: &str,
    ) -> StoreResult<Granted<P>> {
        if !self.enforces_project_access_policy() {
            return self.grant_store(Resource::Namespace(namespace_id)).await;
        }
        self.grant_resolved_namespace(namespace_id, action).await
    }

    /// A grant on `repo_id`, checked first as named (role, credential and suffix constraints,
    /// before any lookup) and then, when the ServiceAccount policy applies, against the project
    /// it resolves to.
    async fn grant_repo<P: PermissionKind>(
        &self,
        repo_id: &str,
        action: &str,
    ) -> StoreResult<Granted<P>> {
        let named: Granted<P> = self.grant_store(Resource::Repository(repo_id)).await?;
        if !self.enforces_project_access_policy() {
            return Ok(named);
        }
        self.grant_resolved_repo(repo_id, action).await
    }

    /// Whether the ServiceAccount project policy applies to this caller, so project-scoped
    /// calls must resolve the project before deciding. The decision itself is [`authorize`]'s.
    fn enforces_project_access_policy(&self) -> bool {
        self.project_access_policy.is_some()
            && self
                .identity
                .as_ref()
                .is_some_and(|caller| caller.kind() == CallerKind::K8sServiceAccount)
    }

    /// Decides project-scoped access to `project_id` (the ServiceAccount policy is a ceiling
    /// inside [`authorize`]).
    pub fn check_project_access(&self, project_id: &str) -> Result<(), Status> {
        self.grant_project::<perm::RepoStateRead>(project_id)
            .map(drop)
    }

    fn deny_project_access_store(&self) -> StoreError {
        match self.grant_project_store::<perm::RepoStateRead>("") {
            Err(denied) => denied,
            // Only reached when the policy applies, and it refuses the empty project.
            Ok(_) => StoreError::AccessDenied("project access denied".to_string()),
        }
    }

    /// Refuses `repo_id` without naming a project. The caller's answer names neither; the audit
    /// line names the repository, so an operator sees which names somebody probes.
    fn deny_repo_access_store(&self, repo_id: &str) -> StoreError {
        match self.grant_repo_in_store::<perm::RepoStateRead>(repo_id, "") {
            Err(denied) => denied,
            // Only reached when the policy applies, and it refuses the empty project.
            Ok(_) => StoreError::AccessDenied("project access denied".to_string()),
        }
    }

    /// Answers for an absent repository exactly as for one in a project the caller may not
    /// read, so a confined ServiceAccount cannot find out which names exist. Only the
    /// ServiceAccount policy hides projects today; an account it lets into every project may
    /// read any repository, so it still learns that this one is absent.
    fn hide_absent_repo(&self, err: StoreError) -> StoreError {
        let reads_every_project = self
            .project_access_policy
            .as_ref()
            .zip(self.identity.as_ref())
            .is_some_and(|(policy, caller)| policy.allows_every_project(caller.subject()));
        match err {
            StoreError::RepoNotFound { ref repo_id, .. }
                if self.enforces_project_access_policy() && !reads_every_project =>
            {
                self.deny_repo_access_store(repo_id)
            }
            other => other,
        }
    }

    /// Keeps a store error from telling a confined ServiceAccount about a repository outside
    /// its projects, or that a repository is absent.
    async fn sanitize_repo_project_mismatch<T>(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        res: StoreResult<T>,
    ) -> StoreResult<T> {
        let msg = match res {
            Err(StoreError::FailedPrecondition(msg)) => msg,
            Err(err) => return Err(self.hide_absent_repo(err)),
            Ok(value) => return Ok(value),
        };
        if !self.enforces_project_access_policy() {
            return Err(StoreError::FailedPrecondition(msg));
        }
        if let Some(actual_project_id) =
            parse_repo_project_mismatch_actual(&msg, repo_id, expected_project_id)
        {
            let _: Granted<perm::RepoStateRead> = self.grant_project_store(actual_project_id)?;
            return Err(StoreError::FailedPrecondition(msg));
        }
        if msg.contains("belongs to project '") {
            return Err(self.deny_repo_access_store(repo_id));
        }
        if let Some(actual_project_id) = self.store.get_repo_project_id_uncached(repo_id).await? {
            let _: Granted<perm::RepoStateRead> = self.grant_project_store(&actual_project_id)?;
        }
        Err(StoreError::FailedPrecondition(msg))
    }

    /// Resolves `repo_id` to its project and decides `P` on the repository in that project. An
    /// absent repository is refused like an unreadable one (see [`Self::hide_absent_repo`]).
    async fn grant_resolved_repo<P: PermissionKind>(
        &self,
        repo_id: &str,
        action: &str,
    ) -> StoreResult<Granted<P>> {
        self.grant_resolved_repo_or_absent(repo_id, action)
            .await
            .map_err(|err| self.hide_absent_repo(err))
    }

    /// [`Self::grant_resolved_repo`] that reports an absent repository as `RepoNotFound`, for
    /// creation, which reveals taken names anyway, and for deletes: deleting what is already gone
    /// succeeds, so a caller can repeat a delete whose answer it lost.
    async fn grant_resolved_repo_or_absent<P: PermissionKind>(
        &self,
        repo_id: &str,
        action: &str,
    ) -> StoreResult<Granted<P>> {
        let (project_id, from_cache) = self
            .store
            .resolve_repo_project_with_cache_status(repo_id, action)
            .await?;
        match self.grant_repo_in_store(repo_id, &project_id) {
            Ok(grant) => Ok(grant),
            Err(denied) => {
                if from_cache {
                    // `get_repo_project_id_uncached` evicts the cached entry only when the live
                    // binding is absent or differs from the cached value, so repeated denied
                    // probes cannot thrash an owner's hot cache entry while rebinds still heal.
                    let fresh = self
                        .store
                        .get_repo_project_id_uncached(repo_id)
                        .await?
                        .ok_or_else(|| StoreError::RepoNotFound {
                            repo_id: repo_id.to_string(),
                            action: action.to_string(),
                        })?;
                    return self
                        .grant_repo_in_store(repo_id, &fresh)
                        .map_err(|_| denied);
                }
                Err(denied)
            }
        }
    }

    /// Resolves `namespace_id` to its project and decides `P` on that project.
    async fn grant_resolved_namespace<P: PermissionKind>(
        &self,
        namespace_id: &str,
        action: &str,
    ) -> StoreResult<Granted<P>> {
        let (project_id, from_cache) = self
            .store
            .resolve_project_namespace_with_cache_status(namespace_id, action)
            .await
            .map_err(|err| self.hide_absent_repo(err))?;
        match self.grant_project_store(&project_id) {
            Ok(grant) => Ok(grant),
            Err(denied) => {
                if from_cache {
                    // `resolve_project_namespace_uncached` evicts the cached entry only when the
                    // live binding is absent or differs from the cached value.
                    let fresh = self
                        .store
                        .resolve_project_namespace_uncached(namespace_id, action)
                        .await
                        .map_err(|err| self.hide_absent_repo(err))?;
                    return self.grant_project_store(&fresh).map_err(|_| denied);
                }
                Err(denied)
            }
        }
    }

    /// A repository grant resolved to its project, for building a `RepoContext` with
    /// [`Self::repo_access`].
    pub(crate) async fn authorize_repo<P: RepoContextPermission>(
        &self,
        repo_id: &str,
        action: &str,
    ) -> StoreResult<Granted<P>>
    where
        M: HandleAllows<P>,
    {
        self.grant_resolved_repo(repo_id, action).await
    }

    /// A repository grant for `repo_id` in `project_id`, decided on that pair and then checked
    /// against the live binding, so the grant never names a pair the store does not hold.
    pub(crate) async fn authorize_repo_in_project<P: RepoContextPermission>(
        &self,
        repo_id: &str,
        project_id: &str,
    ) -> StoreResult<Granted<P>>
    where
        M: HandleAllows<P>,
    {
        let grant: Granted<P> = self.grant_repo_in_store(repo_id, project_id)?;
        let (repo_id, project_id) = granted_repo_in(&grant)?;
        match self.store.get_repo_project_id_uncached(repo_id).await? {
            Some(bound) if bound == project_id => Ok(grant),
            Some(_) => {
                let mismatch = Err(StoreError::FailedPrecondition(format!(
                    "repository {repo_id:?} does not belong to project {project_id:?}"
                )));
                self.sanitize_repo_project_mismatch(repo_id, project_id, mismatch)
                    .await
            }
            None => Err(self.hide_absent_repo(StoreError::RepoNotFound {
                repo_id: repo_id.to_string(),
                action: "authorizing repository access".to_string(),
            })),
        }
    }

    /// Commit and tree reads in `project_id` for `jj_lib`, with no repository: the context
    /// refuses to load any repository's operation log. `repo_label` only names the backend.
    pub(crate) async fn project_commit_access(
        &self,
        project_id: &str,
        repo_label: &str,
        shared_commit_graph_cache: Option<&Arc<SharedCommitGraphCache>>,
    ) -> StoreResult<RepoAccess<ReadAccess>> {
        let grant: Granted<perm::ObjectRead> = self.grant_project_store(project_id)?;
        let project_id = granted_namespace(&grant)?;
        Ok(RepoAccess {
            store: Arc::clone(self.store),
            project_id: project_id.to_string(),
            repo_id: repo_label.to_string(),
            identity: self.identity.clone(),
            repo_bound: false,
            commit_graph_cache: self
                .authorized_commit_graph_cache(project_id, shared_commit_graph_cache)?,
            audit: self.audit.clone(),
            access: PhantomData,
        })
    }

    /// Exchanges a repository grant for the [`RepoAccess`] a `RepoContext` is built from, with
    /// the shared commit-graph cache (when on) bound to the grant's project.
    pub(crate) fn repo_access<P: RepoContextPermission>(
        &self,
        grant: Granted<P>,
        shared_commit_graph_cache: Option<&Arc<SharedCommitGraphCache>>,
    ) -> StoreResult<RepoAccess<P::Access>>
    where
        M: HandleAllows<P>,
    {
        let (repo_id, project_id) = granted_repo_in(&grant)?;
        Ok(RepoAccess {
            store: Arc::clone(self.store),
            project_id: project_id.to_string(),
            repo_id: repo_id.to_string(),
            identity: self.identity.clone(),
            repo_bound: true,
            commit_graph_cache: self
                .authorized_commit_graph_cache(project_id, shared_commit_graph_cache)?,
            audit: self.audit.clone(),
            access: PhantomData,
        })
    }

    /// Object reads in `project_id`, decided as `ObjectRead` on that project.
    pub(crate) async fn project_objects(&self, project_id: &str) -> StoreResult<ProjectObjects> {
        let grant: Granted<perm::ObjectRead> = self.grant_project_store(project_id)?;
        Ok(ProjectObjects {
            store: Arc::clone(self.store),
            project_id: granted_namespace(&grant)?.to_string(),
        })
    }

    /// Mints a `(project_id, caller_key)`-partitioned [`ScopedCommitGraphCache`] handle from an
    /// opt-in [`SharedCommitGraphCache`] after an `ObjectRead` grant on `project_id`.
    ///
    /// Always returns `Ok(None)` when the shared cache is unset/disabled or when the caller holds
    /// a [`CallerKind::CommitScoped`] token, and emits a structured `audit` info log on binding
    /// or bypass.
    pub(crate) fn authorized_commit_graph_cache(
        &self,
        project_id: &str,
        shared: Option<&Arc<SharedCommitGraphCache>>,
    ) -> StoreResult<Option<ScopedCommitGraphCache>> {
        // The commit graph is object data of `project_id`: decided as `ObjectRead` on it, like
        // every other object read there.
        let grant: Granted<perm::ObjectRead> = self.grant_project_store(project_id)?;
        let project_id = granted_namespace(&grant)?;
        let Some(shared) = shared else {
            return Ok(None);
        };
        if !shared.is_enabled() {
            return Ok(None);
        }
        let caller = self.identity.as_ref();
        if caller.is_some_and(|c| c.kind() == CallerKind::CommitScoped) {
            tracing::info!(
                target: "audit",
                event = "shared_commit_graph_cache_bypass",
                project_id = %project_id,
                caller_kind = CallerKind::CommitScoped.as_str(),
                reason = "commit_scoped_token",
                "Bypassing shared commit-graph cache for commit-scoped caller"
            );
            return Ok(None);
        }
        tracing::info!(
            target: "audit",
            event = "shared_commit_graph_cache_bind",
            project_id = %project_id,
            caller_kind = caller.map_or("unauthenticated", |c| c.kind().as_str()),
            caller_issuer = ?caller.and_then(|c| c.issuer()),
            caller_subject = ?caller.map(|c| c.subject()),
            caller_uid = ?caller.and_then(|c| c.actor_uid()),
            "Authorized shared commit-graph cache access"
        );
        let caller_key = CallerCacheKey::from_identity(caller);
        Ok(Some(shared.bind_authorized(
            Arc::<str>::from(project_id),
            caller_key,
            Arc::clone(self.store),
            CommitGraphCacheAuthProof(()),
        )))
    }

    /// Reads `repo_id`'s project binding without the cache, for a named system purpose
    /// (evicting cached state).
    pub(crate) async fn lookup_repo_binding(&self, repo_id: &str) -> StoreResult<Option<String>> {
        let grant: Granted<perm::RepoStateRead> = self
            .grant_store(Resource::RepositoryBinding(repo_id))
            .await?;
        let repo_id = grant
            .binding_repo_id()
            .ok_or_else(|| no_target("repository binding"))?;
        self.store.get_repo_project_id_uncached(repo_id).await
    }

    /// [`Self::resolve_repo_project`] for calls that create or delete the repository: it reports
    /// an absent one as `RepoNotFound`, also to a confined ServiceAccount. Creating a repository
    /// under a chosen name reveals whether the name is taken in any case, and a repeated delete
    /// must succeed. Reads use [`Self::resolve_repo_project`], which hides it.
    pub(crate) async fn resolve_repo_project_or_absent(
        &self,
        repo_id: &str,
        action: &str,
    ) -> StoreResult<String> {
        let grant: Granted<perm::RepoStateRead> =
            self.grant_resolved_repo_or_absent(repo_id, action).await?;
        Ok(granted_repo_in(&grant)?.1.to_string())
    }

    pub async fn resolve_repo_project(&self, repo_id: &str, action: &str) -> StoreResult<String> {
        let grant: Granted<perm::RepoStateRead> = self.grant_resolved_repo(repo_id, action).await?;
        Ok(granted_repo_in(&grant)?.1.to_string())
    }

    pub async fn resolve_project_namespace(
        &self,
        namespace_id: &str,
        action: &str,
    ) -> StoreResult<String> {
        let grant: Granted<perm::RepoStateRead> =
            self.grant_resolved_namespace(namespace_id, action).await?;
        Ok(granted_namespace(&grant)?.to_string())
    }

    pub async fn is_project_registered(&self, project_id: &str) -> StoreResult<bool> {
        let grant: Granted<perm::RepoStateRead> = self.grant_project_store(project_id)?;
        self.store
            .is_project_registered(granted_namespace(&grant)?)
            .await
    }

    pub async fn verify_repo_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        action: &str,
    ) -> StoreResult<()> {
        let grant: Granted<perm::RepoStateRead> =
            self.grant_repo_in_store(repo_id, expected_project_id)?;
        let (repo_id, project_id) = granted_repo_in(&grant)?;
        let res = self
            .store
            .verify_repo_project(repo_id, project_id, action)
            .await;
        self.sanitize_repo_project_mismatch(repo_id, project_id, res)
            .await
    }

    pub async fn get_commit(&self, namespace_id: &str, commit_id: &[u8]) -> StoreResult<Commit> {
        let grant: Granted<perm::ObjectRead> = self
            .grant_namespace(namespace_id, "reading commits")
            .await?;
        self.store
            .get_commit(granted_namespace(&grant)?, commit_id)
            .await
    }

    pub(crate) async fn get_commits_with_generations_batch_in_project(
        &self,
        project_id: &str,
        commit_ids: &[Vec<u8>],
    ) -> StoreResult<std::collections::HashMap<Vec<u8>, (Commit, u64)>> {
        let grant: Granted<perm::ObjectRead> = self.grant_project_store(project_id)?;
        self.store
            .get_commits_with_generations_batch_in_project(granted_namespace(&grant)?, commit_ids)
            .await
    }

    pub async fn has_commit(&self, namespace_id: &str, commit_id: &[u8]) -> StoreResult<bool> {
        let grant: Granted<perm::ObjectRead> = self
            .grant_namespace(namespace_id, "checking commits")
            .await?;
        self.store
            .has_commit(granted_namespace(&grant)?, commit_id)
            .await
    }

    pub async fn list_commits_with_sync(
        &self,
        namespace_id: &str,
        page_token: &[u8],
        page_size: u32,
        since_token: &[u8],
    ) -> StoreResult<(Vec<CommitId>, Vec<u8>, Vec<u8>)> {
        let grant: Granted<perm::ObjectRead> = self
            .grant_namespace(namespace_id, "listing commits")
            .await?;
        self.store
            .list_commits_with_sync(
                granted_namespace(&grant)?,
                page_token,
                page_size,
                since_token,
            )
            .await
    }

    pub async fn resolve_commit_prefix(
        &self,
        namespace_id: &str,
        hex_prefix: &str,
    ) -> StoreResult<IdPrefixResolution> {
        let grant: Granted<perm::ObjectRead> = self
            .grant_namespace(namespace_id, "resolving commit prefix")
            .await?;
        self.store
            .resolve_commit_prefix(granted_namespace(&grant)?, hex_prefix)
            .await
    }

    pub async fn get_tree_page(
        &self,
        namespace_id: &str,
        tree_id: &[u8],
        page_token: &str,
        page_size: u32,
    ) -> StoreResult<(Vec<TreeEntry>, String)> {
        let grant: Granted<perm::ObjectRead> =
            self.grant_namespace(namespace_id, "reading trees").await?;
        self.store
            .get_tree_page(granted_namespace(&grant)?, tree_id, page_token, page_size)
            .await
    }

    pub async fn find_existing_trees(
        &self,
        namespace_id: &str,
        tree_ids: &[Vec<u8>],
    ) -> StoreResult<HashSet<Vec<u8>>> {
        let grant: Granted<perm::ObjectRead> =
            self.grant_namespace(namespace_id, "checking trees").await?;
        self.store
            .find_existing_trees(granted_namespace(&grant)?, tree_ids)
            .await
    }

    pub async fn get_file_range_stream(
        &self,
        namespace_id: &str,
        file_id: &[u8],
        offset: u64,
        max_bytes: Option<u64>,
    ) -> StoreResult<mpsc::Receiver<StoreResult<Bytes>>> {
        let grant: Granted<perm::ObjectRead> =
            self.grant_namespace(namespace_id, "reading files").await?;
        self.store
            .get_file_range_stream(granted_namespace(&grant)?, file_id, offset, max_bytes)
            .await
    }

    pub async fn get_symlink(&self, namespace_id: &str, symlink_id: &[u8]) -> StoreResult<String> {
        let grant: Granted<perm::ObjectRead> = self
            .grant_namespace(namespace_id, "reading symlinks")
            .await?;
        self.store
            .get_symlink(granted_namespace(&grant)?, symlink_id)
            .await
    }

    pub async fn get_operation(
        &self,
        repo_id: &str,
        op_id: &[u8],
    ) -> StoreResult<Option<Operation>> {
        let grant: Granted<perm::RepoStateRead> =
            self.grant_repo(repo_id, "reading operations").await?;
        match granted_repo(&grant)? {
            (repo_id, Some(project_id)) => {
                let res = self
                    .store
                    .get_operation_for_project(repo_id, project_id, op_id)
                    .await;
                self.sanitize_repo_project_mismatch(repo_id, project_id, res)
                    .await
            }
            (repo_id, None) => self.store.get_operation(repo_id, op_id).await,
        }
    }

    pub async fn get_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        op_id: &[u8],
    ) -> StoreResult<Option<Operation>> {
        let grant: Granted<perm::RepoStateRead> =
            self.grant_repo_in_store(repo_id, expected_project_id)?;
        let (repo_id, project_id) = granted_repo_in(&grant)?;
        let res = self
            .store
            .get_operation_for_project(repo_id, project_id, op_id)
            .await;
        self.sanitize_repo_project_mismatch(repo_id, project_id, res)
            .await
    }

    pub(crate) async fn get_operation_in_repo(
        &self,
        repo_id: &str,
        op_id: &[u8],
    ) -> StoreResult<Option<Operation>> {
        let grant: Granted<perm::RepoStateRead> =
            self.grant_repo(repo_id, "reading operations").await?;
        match granted_repo(&grant)? {
            (repo_id, Some(project_id)) => {
                let res = self
                    .store
                    .get_operation_for_project(repo_id, project_id, op_id)
                    .await;
                self.sanitize_repo_project_mismatch(repo_id, project_id, res)
                    .await
            }
            (repo_id, None) => self.store.get_operation_in_repo(repo_id, op_id).await,
        }
    }

    pub async fn resolve_operation_prefix(
        &self,
        repo_id: &str,
        hex_prefix: &str,
    ) -> StoreResult<IdPrefixResolution> {
        let grant: Granted<perm::RepoStateRead> = self
            .grant_repo(repo_id, "resolving operation prefix")
            .await?;
        match granted_repo(&grant)? {
            (repo_id, Some(project_id)) => {
                let res = self
                    .store
                    .resolve_operation_prefix_for_project(repo_id, project_id, hex_prefix)
                    .await;
                self.sanitize_repo_project_mismatch(repo_id, project_id, res)
                    .await
            }
            (repo_id, None) => {
                self.store
                    .resolve_operation_prefix(repo_id, hex_prefix)
                    .await
            }
        }
    }

    pub async fn get_view(&self, repo_id: &str, view_id: &[u8]) -> StoreResult<Option<View>> {
        let grant: Granted<perm::RepoStateRead> = self.grant_repo(repo_id, "reading views").await?;
        match granted_repo(&grant)? {
            (repo_id, Some(project_id)) => {
                let res = self
                    .store
                    .get_view_for_project(repo_id, project_id, view_id)
                    .await;
                self.sanitize_repo_project_mismatch(repo_id, project_id, res)
                    .await
            }
            (repo_id, None) => self.store.get_view(repo_id, view_id).await,
        }
    }

    pub async fn get_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
    ) -> StoreResult<Option<View>> {
        let grant: Granted<perm::RepoStateRead> =
            self.grant_repo_in_store(repo_id, expected_project_id)?;
        let (repo_id, project_id) = granted_repo_in(&grant)?;
        let res = self
            .store
            .get_view_for_project(repo_id, project_id, view_id)
            .await;
        self.sanitize_repo_project_mismatch(repo_id, project_id, res)
            .await
    }

    pub async fn has_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
    ) -> StoreResult<bool> {
        let grant: Granted<perm::RepoStateRead> =
            self.grant_repo_in_store(repo_id, expected_project_id)?;
        let (repo_id, project_id) = granted_repo_in(&grant)?;
        let res = self
            .store
            .has_view_for_project(repo_id, project_id, view_id)
            .await;
        self.sanitize_repo_project_mismatch(repo_id, project_id, res)
            .await
    }

    pub(crate) async fn get_view_in_repo(
        &self,
        repo_id: &str,
        view_id: &[u8],
    ) -> StoreResult<Option<View>> {
        let grant: Granted<perm::RepoStateRead> = self.grant_repo(repo_id, "reading views").await?;
        match granted_repo(&grant)? {
            (repo_id, Some(project_id)) => {
                let res = self
                    .store
                    .get_view_for_project(repo_id, project_id, view_id)
                    .await;
                self.sanitize_repo_project_mismatch(repo_id, project_id, res)
                    .await
            }
            (repo_id, None) => self.store.get_view_in_repo(repo_id, view_id).await,
        }
    }

    pub async fn get_op_heads(&self, repo_id: &str) -> StoreResult<Vec<OpId>> {
        let grant: Granted<perm::RepoStateRead> =
            self.grant_store(Resource::Repository(repo_id)).await?;
        let (repo_id, _) = granted_repo(&grant)?;
        if self.enforces_project_access_policy() {
            // The binding and the heads are read together, then decided on that project.
            let (project_id, heads) = self
                .store
                .get_repo_project_and_op_heads(repo_id)
                .await
                .map_err(|err| self.hide_absent_repo(err))?;
            let _: Granted<perm::RepoStateRead> = self.grant_repo_in_store(repo_id, &project_id)?;
            return Ok(heads);
        }
        self.store.get_op_heads(repo_id).await
    }

    pub async fn get_repo_project_and_op_heads(
        &self,
        repo_id: &str,
    ) -> StoreResult<(String, Vec<OpId>)> {
        let grant: Granted<perm::RepoStateRead> =
            self.grant_store(Resource::Repository(repo_id)).await?;
        let (repo_id, _) = granted_repo(&grant)?;
        let (project_id, heads) = self
            .store
            .get_repo_project_and_op_heads(repo_id)
            .await
            .map_err(|err| self.hide_absent_repo(err))?;
        let _: Granted<perm::RepoStateRead> = self.grant_repo_in_store(repo_id, &project_id)?;
        Ok((project_id, heads))
    }

    pub async fn get_workspace(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> StoreResult<Option<WorkspaceState>> {
        let grant: Granted<perm::RepoStateRead> =
            self.grant_store(Resource::Repository(repo_id)).await?;
        let (repo_id, _) = granted_repo(&grant)?;
        if self.enforces_project_access_policy() {
            let (project_id, ws) = self
                .store
                .get_workspace_with_project(repo_id, workspace_name)
                .await
                .map_err(|err| self.hide_absent_repo(err))?;
            let _: Granted<perm::RepoStateRead> = self.grant_repo_in_store(repo_id, &project_id)?;
            return Ok(ws);
        }
        self.store.get_workspace(repo_id, workspace_name).await
    }

    pub async fn get_workspace_with_project(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> StoreResult<(String, Option<WorkspaceState>)> {
        let grant: Granted<perm::RepoStateRead> =
            self.grant_store(Resource::Repository(repo_id)).await?;
        let (repo_id, _) = granted_repo(&grant)?;
        let (project_id, ws) = self
            .store
            .get_workspace_with_project(repo_id, workspace_name)
            .await
            .map_err(|err| self.hide_absent_repo(err))?;
        let _: Granted<perm::RepoStateRead> = self.grant_repo_in_store(repo_id, &project_id)?;
        Ok((project_id, ws))
    }

    pub async fn list_workspaces_page(
        &self,
        repo_id: &str,
        after_workspace_name: Option<&str>,
        limit: usize,
        max_bytes: Option<usize>,
    ) -> StoreResult<(Vec<WorkspaceState>, bool)> {
        let grant: Granted<perm::RepoStateRead> =
            self.grant_repo(repo_id, "listing workspaces").await?;
        match granted_repo(&grant)? {
            (repo_id, Some(project_id)) => {
                let res = self
                    .store
                    .list_workspaces_page_for_project(
                        repo_id,
                        project_id,
                        after_workspace_name,
                        limit,
                        max_bytes,
                    )
                    .await;
                self.sanitize_repo_project_mismatch(repo_id, project_id, res)
                    .await
            }
            (repo_id, None) => {
                self.store
                    .list_workspaces_page(repo_id, after_workspace_name, limit, max_bytes)
                    .await
            }
        }
    }
}

impl AuthorizedStore<'_, WriteAccess> {
    /// Checks OIDC actor repository-suffix policy for a write targeting `repo_id`.
    pub fn ensure_repo_write_authorized(&self, repo_id: &str) -> Result<(), Status> {
        self.grant_now::<perm::RepoStateWrite>(Resource::Repository(repo_id))
            .map(drop)
    }

    /// Authorizes deleting `repo_id` (admin only, plus the suffix guard). Handlers call it before
    /// resolving or locking; [`Self::delete_repository`] checks again.
    pub async fn ensure_repo_delete_authorized(&self, repo_id: &str) -> Result<(), Status> {
        self.grant::<perm::RepoDelete>(Resource::Repository(repo_id))
            .await
            .map(drop)
    }

    /// Authorizes creating `project_id` if it does not exist yet, and returns whether it is
    /// missing. A project that exists needs no
    /// creation check. Projects are never deleted, so a project seen here still exists when the
    /// registration runs and the registration cannot create it; a project created concurrently
    /// by someone else after this lookup is refused, which matches an order in which this call
    /// ran first.
    async fn authorize_project_creation_if_missing(
        &self,
        project_id: &str,
    ) -> Result<bool, Status> {
        // Look the project up first: a denied check writes a refusal to the audit log, and a
        // member registering in an existing project is not refused.
        if self.store.is_project_registered(project_id).await? {
            return Ok(false);
        }
        self.grant::<perm::ProjectCreate>(Resource::Server)
            .await
            .map(drop)?;
        Ok(true)
    }

    /// Resolves `repo_id` for `RegisterRepository`: rejects omitted `repo_id` from OIDC actors
    /// when suffix enforcement is enabled, validates supplied IDs against suffix policy, and
    /// allocates a UUIDv4 otherwise.
    pub fn resolve_registration_repo_id(
        &self,
        requested_repo_id: Option<String>,
    ) -> Result<String, Status> {
        let _: Granted<perm::RepoCreate> = self.grant_now(Resource::Server)?;
        let repo_id = match requested_repo_id {
            Some(raw) => raw,
            None => {
                if self.enforce_actor_repo_suffix
                    && self
                        .identity
                        .as_ref()
                        .is_some_and(|caller| caller.kind() == CallerKind::OidcActor)
                {
                    return Err(Status::invalid_argument(
                        "explicit repo_id matching <alnum>_<atespace>_<actorName> is required \
                         when actor repository suffix enforcement is enabled",
                    ));
                }
                uuid::Uuid::new_v4().to_string()
            }
        };
        self.ensure_repo_write_authorized(&repo_id)?;
        Ok(repo_id)
    }

    pub fn stream_memory_budget_bytes(&self) -> usize {
        self.store.stream_memory_budget_bytes()
    }

    pub fn max_blob_size_bytes(&self) -> Option<u64> {
        self.store.max_blob_size_bytes()
    }

    pub fn try_acquire_stream_memory_permit(&self, bytes: usize) -> Option<OwnedSemaphorePermit> {
        self.store.try_acquire_stream_memory_permit(bytes)
    }

    /// Registers a project and returns whether this call created it: the `created` of its audit
    /// line, so that an answer built from it never contradicts the log. It is looked up before
    /// the write, so of two simultaneous first registrations both can get `true`.
    pub async fn register_project(
        &self,
        project_id: &str,
        name: Option<&str>,
    ) -> Result<bool, Status> {
        let grant: Granted<perm::RepoCreate> = self.grant_project(project_id)?;
        let project_id = granted_namespace(&grant)?;
        let name = name.map(str::trim).filter(|name| !name.is_empty());
        let mut created = self
            .authorize_project_creation_if_missing(project_id)
            .await?;
        let audited = |created| {
            self.audit.registration(
                project_id,
                None,
                Created {
                    project: created,
                    repo: false,
                },
            )
        };
        let mut registration = audited(created);
        // Naming a project sets or replaces its alias. Only admins may do that to a project that
        // exists, because projects have no owners yet; a repeat with the stored name, as after a
        // lost reply, stays open to members. The store compares the names in the transaction that
        // writes, so neither a concurrent creation nor a concurrent rename is overwritten.
        let mut res = match name {
            None => self.store.register_project(project_id, None).await,
            Some(name) => {
                self.store
                    .register_project_without_rename(project_id, name)
                    .await
            }
        };
        if let Err(StoreError::ProjectNameDiffers(_)) = &res {
            // Nothing was written, and the project exists, whatever the lookup above said.
            registration.refused();
            self.grant::<perm::ProjectRename>(Resource::Project(project_id))
                .await
                .map(drop)?;
            created = false;
            registration = audited(created);
            res = self.store.register_project(project_id, name).await;
        }
        match &res {
            Ok(()) => registration.succeeded(project_id),
            Err(err) => registration.failed(err),
        }
        match res {
            Ok(()) => Ok(created),
            Err(StoreError::ProjectAlreadyExists(msg)) if self.enforces_project_access_policy() => {
                let mut verified_conflict_project = false;
                if let Some(bound_proj) = parse_bound_to_project(&msg) {
                    self.check_project_access(bound_proj)?;
                    verified_conflict_project = true;
                } else if let Some(bound_proj) =
                    self.store.get_repo_project_id_uncached(project_id).await?
                    && bound_proj != project_id
                {
                    self.check_project_access(&bound_proj)?;
                    verified_conflict_project = true;
                }
                if !verified_conflict_project && msg.contains("bound to project '") {
                    return Err(self.deny_project_access_store().into());
                }
                Err(StoreError::ProjectAlreadyExists(msg).into())
            }
            Err(err) => Err(err.into()),
        }
    }

    pub async fn register_repo_in_project(
        &self,
        repo_id: &str,
        project_id: Option<&str>,
        name: Option<&str>,
    ) -> Result<String, Status> {
        let target_project = project_id
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(repo_id);
        let grant: Granted<perm::RepoCreate> = self.grant_now(Resource::RepositoryInProject {
            repo_id,
            project_id: target_project,
        })?;
        let (repo_id, target_project) = granted_repo_in(&grant)?;
        let project_created = self
            .authorize_project_creation_if_missing(target_project)
            .await?;
        let existing_project = self.store.get_repo_project_id_uncached(repo_id).await?;
        if self.enforces_project_access_policy()
            && let Some(existing_project) = &existing_project
        {
            self.check_project_access(existing_project)?;
        }
        let registration = self.audit.registration(
            target_project,
            Some(repo_id),
            Created {
                project: project_created,
                repo: existing_project.is_none(),
            },
        );
        let res = self
            .store
            .register_repo_in_project(repo_id, Some(target_project), name)
            .await;
        match &res {
            Ok(bound) => match self.check_project_access(bound) {
                Ok(()) => registration.succeeded(bound),
                Err(refused) => {
                    registration.refused();
                    return Err(refused);
                }
            },
            Err(err) => registration.failed(err),
        }
        let bound_project = match res {
            Ok(bound) => bound,
            Err(StoreError::RepoAlreadyExists(msg)) if self.enforces_project_access_policy() => {
                let mut verified_conflict_project = false;
                if let Some(bound_proj) = parse_bound_to_project(&msg) {
                    self.check_project_access(bound_proj)?;
                    verified_conflict_project = true;
                }
                if !verified_conflict_project
                    && let Some(existing_project) =
                        self.store.get_repo_project_id_uncached(repo_id).await?
                    && existing_project != target_project
                {
                    self.check_project_access(&existing_project)?;
                    verified_conflict_project = true;
                }
                if repo_id != target_project {
                    if !verified_conflict_project
                        && let Some(shadow_project) = self
                            .store
                            .get_repo_project_id_uncached(target_project)
                            .await?
                        && shadow_project != target_project
                    {
                        self.check_project_access(&shadow_project)?;
                        verified_conflict_project = true;
                    }
                    if msg.contains("conflicts with existing project") {
                        self.check_project_access(repo_id)?;
                    }
                }
                if !verified_conflict_project && msg.contains("bound to project '") {
                    return Err(self.deny_project_access_store().into());
                }
                return Err(StoreError::RepoAlreadyExists(msg).into());
            }
            Err(StoreError::FailedPrecondition(msg)) if self.enforces_project_access_policy() => {
                let res: StoreResult<String> = Err(StoreError::FailedPrecondition(msg));
                return self
                    .sanitize_repo_project_mismatch(repo_id, target_project, res)
                    .await
                    .map_err(Into::into);
            }
            Err(err) => return Err(err.into()),
        };
        Ok(bound_project)
    }

    pub async fn delete_repository(
        &self,
        repo_id: &str,
        expected_project_id: Option<&str>,
    ) -> Result<bool, Status> {
        // Deletion is a separate permission from writing: admins only.
        let named: Granted<perm::RepoDelete> = self.grant(Resource::Repository(repo_id)).await?;
        let (repo_id, _) = granted_repo(&named)?;
        let pinned: Option<Granted<perm::RepoDelete>> = if let Some(pid) = expected_project_id {
            Some(self.grant_repo_in_store(repo_id, pid)?)
        } else if self.enforces_project_access_policy() {
            match self
                .grant_resolved_repo_or_absent(repo_id, "deleting repository")
                .await
            {
                Ok(grant) => Some(grant),
                Err(StoreError::RepoNotFound { .. }) => return Ok(false),
                Err(err) => return Err(err.into()),
            }
        } else {
            None
        };
        let pinned_project = pinned
            .as_ref()
            .map(granted_repo_in)
            .transpose()?
            .map(|(_, project_id)| project_id);
        let res = self.store.delete_repository(repo_id, pinned_project).await;
        let existed = match pinned_project {
            Some(expected) => {
                self.sanitize_repo_project_mismatch(repo_id, expected, res)
                    .await?
            }
            None => res?,
        };
        Ok(existed)
    }

    fn prepare_commit_in_place(&self, commit: &mut Commit) -> Result<Vec<u8>, Status> {
        apply_commit_actor_attribution(self.identity.as_ref(), commit);
        let commit_id =
            verify_or_compute_git_commit_hash(commit).map_err(Status::invalid_argument)?;
        commit.commit_id = commit_id.clone();
        Ok(commit_id)
    }

    /// Strips client-supplied actor keys, stamps verified caller attribution, and validates or
    /// computes the canonical commit digest, returning a [`PreparedCommit`] bound to this
    /// handle's [`CallerIdentity`] that can be passed to [`AuthorizedStore::put_commits_batch`]
    /// without re-hashing or re-stamping.
    pub fn prepare_commit(&self, mut commit: Commit) -> Result<PreparedCommit, Status> {
        let _: Granted<perm::ObjectWrite> = self.grant_now(Resource::Server)?;
        let commit_id = self.prepare_commit_in_place(&mut commit)?;
        Ok(PreparedCommit {
            commit_id,
            commit,
            caller_identity: self.identity.clone(),
        })
    }

    /// Stamps server-verified `actor-sub` and optional `actor-uid` attribution onto `commit`,
    /// verifies or computes its canonical Git SHA-1 `commit_id`, and persists it to
    /// `CompositeStore`.
    ///
    /// Because commits are immutable content-addressed inserts, `actor-sub` and `actor-uid`
    /// record the first uploader (when authenticated via OIDC or Kubernetes `TokenReview`; later
    /// duplicate uploads of identical commit bytes keep the existing stored copy, and static-token
    /// or unauthenticated first uploads omit attribution, stripping any client-supplied values).
    pub async fn put_commit(
        &self,
        namespace_id: &str,
        commit: &mut Commit,
    ) -> Result<Vec<u8>, Status> {
        let grant: Granted<perm::ObjectWrite> = self
            .grant_namespace(namespace_id, "writing commits")
            .await?;
        let target = granted_namespace(&grant)?;
        let commit_id = self.prepare_commit_in_place(commit)?;
        info!(
            "Writing commit {} for project {}",
            hex::encode(&commit_id),
            target
        );
        self.store.put_commit(target, &commit_id, commit).await?;
        Ok(commit_id)
    }

    fn ensure_prepared_commits_match_caller(
        &self,
        commits: &[PreparedCommit],
    ) -> Result<(), Status> {
        if commits.iter().any(|c| c.caller_identity != self.identity) {
            return Err(Status::permission_denied(
                "PreparedCommit was prepared for a different caller identity",
            ));
        }
        Ok(())
    }

    async fn put_commits_with_grant(
        &self,
        grant: &Granted<perm::ObjectWrite>,
        commits: &[PreparedCommit],
    ) -> Result<(), Status> {
        self.ensure_prepared_commits_match_caller(commits)?;
        if commits.is_empty() {
            return Ok(());
        }
        let project_id = granted_namespace(grant)?;
        info!(
            "Writing {} commits for project {}",
            commits.len(),
            project_id
        );
        let refs: Vec<(&[u8], &Commit)> = commits
            .iter()
            .map(|c| (c.commit_id.as_slice(), &c.commit))
            .collect();
        self.store
            .put_commits_batch_in_project(project_id, &refs)
            .await?;
        Ok(())
    }

    /// Persists a parent-first batch of [`PreparedCommit`]s after resolving and authorizing
    /// `namespace_id` once.
    pub async fn put_commits_batch(
        &self,
        namespace_id: &str,
        commits: &[PreparedCommit],
    ) -> Result<(), Status> {
        // Decided as named first, so a foreign prepared commit is refused before any lookup.
        let _: Granted<perm::ObjectWrite> =
            self.grant_store(Resource::Namespace(namespace_id)).await?;
        self.ensure_prepared_commits_match_caller(commits)?;
        let grant: Granted<perm::ObjectWrite> = self
            .grant_resolved_namespace(namespace_id, "writing commits")
            .await?;
        self.put_commits_with_grant(&grant, commits).await
    }

    pub(crate) async fn put_commits_batch_for_project(
        &self,
        project_id: &str,
        commits: &[PreparedCommit],
    ) -> Result<(), Status> {
        let grant: Granted<perm::ObjectWrite> = self.grant_project(project_id)?;
        self.put_commits_with_grant(&grant, commits).await
    }

    pub async fn put_tree(
        &self,
        namespace_id: &str,
        tree_id: &[u8],
        entries: &[TreeEntry],
    ) -> Result<(), Status> {
        let grant: Granted<perm::ObjectWrite> =
            self.grant_namespace(namespace_id, "writing trees").await?;
        self.store
            .put_tree(granted_namespace(&grant)?, tree_id, entries)
            .await?;
        Ok(())
    }

    /// Persists a leaf-first batch of trees after resolving and authorizing `namespace_id` once.
    pub async fn put_trees_batch(
        &self,
        namespace_id: &str,
        trees: &[(&[u8], &[TreeEntry])],
    ) -> Result<(), Status> {
        let grant: Granted<perm::ObjectWrite> = self
            .grant_resolved_namespace(namespace_id, "writing trees")
            .await?;
        self.store
            .put_trees_batch_in_project(granted_namespace(&grant)?, trees)
            .await?;
        Ok(())
    }

    pub(crate) async fn put_trees_batch_for_project(
        &self,
        project_id: &str,
        trees: &[(&[u8], &[TreeEntry])],
    ) -> Result<(), Status> {
        let grant: Granted<perm::ObjectWrite> = self.grant_project(project_id)?;
        self.store
            .put_trees_batch_in_project(granted_namespace(&grant)?, trees)
            .await?;
        Ok(())
    }

    pub async fn put_file(
        &self,
        namespace_id: &str,
        file_id: &[u8],
        content: Bytes,
    ) -> Result<(), Status> {
        let grant: Granted<perm::ObjectWrite> =
            self.grant_namespace(namespace_id, "writing files").await?;
        self.store
            .put_file(granted_namespace(&grant)?, file_id, content)
            .await?;
        Ok(())
    }

    /// Persists a batch of files after resolving and authorizing `namespace_id` once.
    pub async fn put_files_batch(
        &self,
        namespace_id: &str,
        files: &[(&[u8], Bytes)],
    ) -> Result<(), Status> {
        let grant: Granted<perm::ObjectWrite> = self
            .grant_resolved_namespace(namespace_id, "writing files")
            .await?;
        self.store
            .put_files_batch_in_project(granted_namespace(&grant)?, files)
            .await?;
        Ok(())
    }

    pub(crate) async fn put_files_batch_for_project(
        &self,
        project_id: &str,
        files: &[(&[u8], Bytes)],
    ) -> Result<(), Status> {
        let grant: Granted<perm::ObjectWrite> = self.grant_project(project_id)?;
        self.store
            .put_files_batch_in_project(granted_namespace(&grant)?, files)
            .await?;
        Ok(())
    }

    pub async fn put_file_from_temp_file(
        &self,
        namespace_id: &str,
        file_id: &[u8],
        temp_path: &Path,
        content_size: u64,
    ) -> Result<(), Status> {
        let grant: Granted<perm::ObjectWrite> =
            self.grant_namespace(namespace_id, "writing files").await?;
        self.store
            .put_file_from_temp_file(granted_namespace(&grant)?, file_id, temp_path, content_size)
            .await?;
        Ok(())
    }

    pub async fn put_symlink(
        &self,
        namespace_id: &str,
        symlink_id: &[u8],
        target: &str,
    ) -> Result<(), Status> {
        let grant: Granted<perm::ObjectWrite> = self
            .grant_namespace(namespace_id, "writing symlinks")
            .await?;
        self.store
            .put_symlink(granted_namespace(&grant)?, symlink_id, target)
            .await?;
        Ok(())
    }

    /// Persists a batch of symlinks after resolving and authorizing `namespace_id` once.
    pub async fn put_symlinks_batch(
        &self,
        namespace_id: &str,
        symlinks: &[(&[u8], &str)],
    ) -> Result<(), Status> {
        let grant: Granted<perm::ObjectWrite> = self
            .grant_resolved_namespace(namespace_id, "writing symlinks")
            .await?;
        self.store
            .put_symlinks_batch_in_project(granted_namespace(&grant)?, symlinks)
            .await?;
        Ok(())
    }

    pub(crate) async fn put_symlinks_batch_for_project(
        &self,
        project_id: &str,
        symlinks: &[(&[u8], &str)],
    ) -> Result<(), Status> {
        let grant: Granted<perm::ObjectWrite> = self.grant_project(project_id)?;
        self.store
            .put_symlinks_batch_in_project(granted_namespace(&grant)?, symlinks)
            .await?;
        Ok(())
    }

    pub async fn put_operation(
        &self,
        repo_id: &str,
        op_id: &[u8],
        op: &Operation,
    ) -> Result<(), Status> {
        let grant: Granted<perm::RepoStateWrite> =
            self.grant_repo(repo_id, "writing operations").await?;
        match granted_repo(&grant)? {
            (repo_id, Some(project_id)) => {
                let res = self
                    .store
                    .put_operation_for_project(repo_id, project_id, op_id, op)
                    .await;
                self.sanitize_repo_project_mismatch(repo_id, project_id, res)
                    .await?;
            }
            (repo_id, None) => self.store.put_operation(repo_id, op_id, op).await?,
        }
        Ok(())
    }

    pub async fn put_view(&self, repo_id: &str, view_id: &[u8], view: &View) -> Result<(), Status> {
        let grant: Granted<perm::RepoStateWrite> =
            self.grant_repo(repo_id, "writing views").await?;
        match granted_repo(&grant)? {
            (repo_id, Some(project_id)) => {
                let res = self
                    .store
                    .put_view_for_project(repo_id, project_id, view_id, view)
                    .await;
                self.sanitize_repo_project_mismatch(repo_id, project_id, res)
                    .await?;
            }
            (repo_id, None) => self.store.put_view(repo_id, view_id, view).await?,
        }
        Ok(())
    }

    pub async fn update_op_heads(
        &self,
        repo_id: &str,
        old_ids: &[Vec<u8>],
        new_id: &[u8],
    ) -> Result<Vec<OpId>, Status> {
        let grant: Granted<perm::RepoStateWrite> =
            self.grant_repo(repo_id, "updating op heads").await?;
        let heads = match granted_repo(&grant)? {
            (repo_id, Some(project_id)) => {
                let change = self.audit.heads(repo_id, old_ids, new_id);
                let res = self
                    .store
                    .update_op_heads_for_project(repo_id, project_id, old_ids, new_id)
                    .await;
                change.settle_heads(&res);
                self.sanitize_repo_project_mismatch(repo_id, project_id, res)
                    .await?
            }
            (repo_id, None) => {
                let change = self.audit.heads(repo_id, old_ids, new_id);
                let res = self.store.update_op_heads(repo_id, old_ids, new_id).await;
                change.settle_heads(&res);
                res?
            }
        };
        Ok(heads.heads)
    }

    pub async fn publish_operation(
        &self,
        repo_id: &str,
        view_id: &[u8],
        view: &View,
        op_id: &[u8],
        op: &Operation,
        old_ids: &[Vec<u8>],
    ) -> Result<Vec<OpId>, Status> {
        let grant: Granted<perm::RepoStateWrite> =
            self.grant_repo(repo_id, "publishing operations").await?;
        let heads = match granted_repo(&grant)? {
            (repo_id, Some(project_id)) => {
                let change = self.audit.heads(repo_id, old_ids, op_id);
                let res = self
                    .store
                    .publish_operation_for_project(
                        repo_id, project_id, view_id, view, op_id, op, old_ids,
                    )
                    .await;
                change.settle_heads(&res);
                self.sanitize_repo_project_mismatch(repo_id, project_id, res)
                    .await?
            }
            (repo_id, None) => {
                let change = self.audit.heads(repo_id, old_ids, op_id);
                let res = self
                    .store
                    .publish_operation(repo_id, view_id, view, op_id, op, old_ids)
                    .await;
                change.settle_heads(&res);
                res?
            }
        };
        Ok(heads.heads)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn publish_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
        view: &View,
        op_id: &[u8],
        op: &Operation,
        old_ids: &[Vec<u8>],
    ) -> Result<Vec<OpId>, Status> {
        let grant: Granted<perm::RepoStateWrite> =
            self.grant_repo_in_store(repo_id, expected_project_id)?;
        let (repo_id, project_id) = granted_repo_in(&grant)?;
        let change = self.audit.heads(repo_id, old_ids, op_id);
        let res = self
            .store
            .publish_operation_for_project(repo_id, project_id, view_id, view, op_id, op, old_ids)
            .await;
        change.settle_heads(&res);
        let published = self
            .sanitize_repo_project_mismatch(repo_id, project_id, res)
            .await?;
        Ok(published.heads)
    }

    pub async fn reconcile_op_heads(
        &self,
        repo_id: &str,
        kill_switch: Option<&ReconcileKillSwitch>,
        metrics: Option<&ServerMetrics>,
    ) -> Result<ReconcileOpHeadsResponse, Status> {
        let grant: Granted<perm::RepoStateWrite> = self.grant_now(Resource::Repository(repo_id))?;
        let (repo_id, _) = granted_repo(&grant)?;
        // Reconciliation resolves the project itself, possibly several times; each resolution is
        // decided through the same function.
        let gate = |project_id: &str| {
            self.grant_now::<perm::RepoStateWrite>(Resource::RepositoryInProject {
                repo_id,
                project_id,
            })
            .map(drop)
        };
        let res = reconcile_repo_op_heads_proto_with_access_policy(
            Arc::clone(self.store),
            repo_id,
            kill_switch,
            metrics,
            self.enforces_project_access_policy()
                .then_some(&gate as &ProjectGate<'_>),
            Some(&self.audit),
        )
        .await;
        if matches!(&res, Err(status) if status.code() == tonic::Code::NotFound) {
            // The repository or one of its operations is missing. For the repository, answer as
            // every read does.
            let _: Granted<perm::RepoStateWrite> =
                self.grant_repo(repo_id, "reconciling op heads").await?;
        }
        res
    }

    /// Publishes an operation and moves `workspace`'s record in one transaction, for the
    /// project `expected_project_id` that `repo_id` must still be bound to.
    #[allow(clippy::too_many_arguments)]
    pub async fn publish_operation_with_workspace_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
        view: &View,
        op_id: &[u8],
        op: &Operation,
        old_ids: &[Vec<u8>],
        workspace: &WorkspaceState,
        expected_operation_id: &[u8],
        receipt: &RequestReceipt,
    ) -> Result<Receipted<Vec<OpId>>, Status> {
        let grant: Granted<perm::RepoStateWrite> =
            self.grant_repo_in_store(repo_id, expected_project_id)?;
        let (repo_id, project_id) = granted_repo_in(&grant)?;
        let heads_change = self.audit.heads(repo_id, old_ids, op_id);
        let workspace_change = self
            .audit
            .workspace_update(repo_id, &workspace.workspace_name);
        let res = self
            .store
            .publish_operation_with_workspace_for_project(
                repo_id,
                project_id,
                view_id,
                view,
                op_id,
                op,
                old_ids,
                workspace,
                expected_operation_id,
                receipt,
            )
            .await;
        heads_change.settle_receipted_heads(&res);
        workspace_change.settle_receipted(&res, |_| None);
        let published = self
            .sanitize_repo_project_mismatch(repo_id, project_id, res)
            .await?;
        Ok(Receipted {
            answer: published.answer.heads,
            replayed: published.replayed,
            record_unchanged: published.record_unchanged,
        })
    }

    pub async fn put_workspace_cas_for_project(
        &self,
        expected_project_id: &str,
        workspace: &WorkspaceState,
        expected_operation_id: Option<&[u8]>,
        receipt: Option<&RequestReceipt>,
    ) -> Result<Receipted<()>, Status> {
        let grant: Granted<perm::RepoStateWrite> =
            self.grant_repo_in_store(&workspace.repo_id, expected_project_id)?;
        let (repo_id, project_id) = granted_repo_in(&grant)?;
        let change = self
            .audit
            .workspace_update(repo_id, &workspace.workspace_name);
        let res = self
            .store
            .put_workspace_cas_for_project(project_id, workspace, expected_operation_id, receipt)
            .await;
        change.settle_receipted(&res, |()| None);
        let updated = self
            .sanitize_repo_project_mismatch(repo_id, project_id, res)
            .await?;
        Ok(updated)
    }

    pub async fn delete_workspace(
        &self,
        repo_id: &str,
        workspace_name: &str,
        receipt: Option<&RequestReceipt>,
    ) -> Result<Receipted<bool>, Status> {
        let named: Granted<perm::RepoStateWrite> =
            self.grant(Resource::Repository(repo_id)).await?;
        let (repo_id, _) = granted_repo(&named)?;
        if self.enforces_project_access_policy() {
            let grant: Granted<perm::RepoStateWrite> = match self
                .grant_resolved_repo_or_absent(repo_id, "deleting workspaces")
                .await
            {
                Ok(grant) => grant,
                Err(StoreError::RepoNotFound { .. }) => return Ok(Receipted::fresh(false)),
                Err(err) => return Err(err.into()),
            };
            let (repo_id, project_id) = granted_repo_in(&grant)?;
            let change = self.audit.workspace_delete(repo_id, workspace_name);
            let res = self
                .store
                .delete_workspace_for_project(repo_id, project_id, workspace_name, receipt)
                .await;
            change.settle_delete(&res);
            let deleted = self
                .sanitize_repo_project_mismatch(repo_id, project_id, res)
                .await?;
            return Ok(deleted);
        }
        if receipt.is_some() {
            // The receipt is stored in the project-checked delete's transaction, so the project
            // comes from `resolve_repo_project`, which may be cached: after the repository is
            // registered again under another project, a stale cache entry fails this call once
            // with `FAILED_PRECONDITION`, where the delete without a receipt below succeeds. The
            // error evicts the entry, so the retry works, as on `UpdateWorkspace`.
            let project_id = match self
                .store
                .resolve_repo_project(repo_id, "deleting workspaces")
                .await
            {
                Ok(pid) => pid,
                Err(StoreError::RepoNotFound { .. }) => return Ok(Receipted::fresh(false)),
                Err(err) => return Err(err.into()),
            };
            let change = self.audit.workspace_delete(repo_id, workspace_name);
            let res = self
                .store
                .delete_workspace_for_project(repo_id, &project_id, workspace_name, receipt)
                .await;
            change.settle_delete(&res);
            return Ok(res?);
        }
        let change = self.audit.workspace_delete(repo_id, workspace_name);
        let res = self
            .store
            .delete_workspace(repo_id, workspace_name)
            .await
            .map(Receipted::fresh);
        change.settle_delete(&res);
        Ok(res?)
    }
}

pub(crate) fn parse_repo_project_mismatch_actual<'a>(
    msg: &'a str,
    repo_id: &str,
    expected_project_id: &str,
) -> Option<&'a str> {
    let prefix = format!("repository '{repo_id}' belongs to project '");
    let rest = msg.strip_prefix(&prefix)?;
    let suffix_expected = format!("', expected '{expected_project_id}'");
    if let Some(actual) = rest.strip_suffix(&suffix_expected)
        && !actual.is_empty()
    {
        return Some(actual);
    }
    let suffix_not = format!("', not '{expected_project_id}'");
    if let Some(actual) = rest.strip_suffix(&suffix_not)
        && !actual.is_empty()
    {
        return Some(actual);
    }
    None
}

fn parse_bound_to_project(msg: &str) -> Option<&str> {
    let (_, rest) = msg.split_once("bound to project '")?;
    let (project, _) = rest.split_once('\'')?;
    (!project.is_empty()).then_some(project)
}
