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
//! # Cross-Process and RPC Boundaries
//! Extracts [`CallerIdentity`] exclusively from `tonic::Request` extensions populated by
//! [`super::ServerAuthLayer`] and maps storage errors to deterministic `tonic::Status` codes.

use std::borrow::Cow;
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

use super::{
    AccessRequest, AuthorizationPolicy, Caller, CallerIdentity, CallerKind, Granted, Permission,
    ProjectAccessPolicy, Resource, ServerAuthConfig, SystemPurpose, apply_commit_actor_attribution,
    authorize, decide,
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
    pub fn authorize_read<T>(
        &self,
        request: &tonic::Request<T>,
    ) -> AuthorizedStore<'_, ReadAccess> {
        self.authorize_read_identity(request.extensions().get::<CallerIdentity>())
    }

    /// Mints a read-only [`AuthorizedStore`] handle for an explicit caller identity.
    pub fn authorize_read_identity(
        &self,
        identity: Option<&CallerIdentity>,
    ) -> AuthorizedStore<'_, ReadAccess> {
        AuthorizedStore {
            store: &self.store,
            identity: identity.cloned(),
            auth_enabled: self.auth_enabled,
            enforce_actor_repo_suffix: self.enforce_actor_repo_suffix,
            project_access_policy: self.project_access_policy.clone(),
            _mode: PhantomData,
        }
    }

    /// Mints a read-only handle for a named internal lookup that acts for no caller. The
    /// [`SystemPurpose`] names why; system callers never receive write handles.
    pub(crate) fn authorize_system_read(
        &self,
        purpose: SystemPurpose,
    ) -> Result<AuthorizedStore<'_, ReadAccess>, Status> {
        let store = self.authorize_read_identity(None);
        let _: Granted = decide(
            store.authorization_policy(),
            Caller::System(purpose),
            AccessRequest::new(Permission::RepoStateRead, Resource::Server),
        )?;
        Ok(store)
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
        let store = AuthorizedStore {
            store: &self.store,
            identity: identity.cloned(),
            auth_enabled: self.auth_enabled,
            enforce_actor_repo_suffix: self.enforce_actor_repo_suffix,
            project_access_policy: self.project_access_policy.clone(),
            _mode: PhantomData,
        };
        // Read-only credentials are refused before any write handle exists.
        let _: Granted = store.decide_now(Permission::ObjectWrite, Resource::Server)?;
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

/// Request-scoped facade over [`CompositeStore`] whose type parameter (`ReadAccess` vs.
/// `WriteAccess`) restricts available methods and enforces caller attribution and repository
/// write policy unconditionally.
///
/// When `enforce_actor_repo_suffix` is enabled for OIDC actor callers, enforcement isolates
/// **repository-scoped mutations** (`register_repo_in_project`, `delete_repository`,
/// `put_operation`, `put_view`, `update_op_heads`, `publish_operation`, `reconcile_op_heads`,
/// `put_workspace_cas_for_project`, `delete_workspace`) within a shared project, while
/// content-addressed project object writes (`put_commit`, `put_tree`, `put_file`,
/// `put_file_from_temp_file`, `put_symlink`) and reads remain shared across agents in the
/// project for deduplication (per-project and per-repository RBAC is planned for M2).
pub struct AuthorizedStore<'a, M = ReadAccess> {
    store: &'a Arc<CompositeStore>,
    identity: Option<CallerIdentity>,
    auth_enabled: bool,
    enforce_actor_repo_suffix: bool,
    project_access_policy: Option<Arc<ProjectAccessPolicy>>,
    _mode: PhantomData<M>,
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

    /// Runs [`authorize`] for this handle's caller.
    async fn authorize(
        &self,
        permission: Permission,
        resource: Resource<'_>,
    ) -> Result<Granted, Status> {
        let caller = Caller::from_request(self.auth_enabled, self.identity.as_ref(), None)?;
        authorize(
            self.authorization_policy(),
            caller,
            AccessRequest::new(permission, resource),
        )
        .await
    }

    /// The same decision as [`Self::authorize`], for synchronous handle-minting paths.
    fn decide_now(
        &self,
        permission: Permission,
        resource: Resource<'_>,
    ) -> Result<Granted, Status> {
        let caller = Caller::from_request(self.auth_enabled, self.identity.as_ref(), None)?;
        decide(
            self.authorization_policy(),
            caller,
            AccessRequest::new(permission, resource),
        )
    }

    /// Writes the registration audit line, with the canonical principal, that records who
    /// created a project or repository until creator columns exist. `created` is `false` for a
    /// repeat of an existing registration, which names a caller who did not create it. It comes
    /// from a lookup before the write, so of two concurrent first registrations both may say
    /// `true`.
    fn audit_registration(
        &self,
        event: &'static str,
        project_id: &str,
        repo_id: Option<&str>,
        created: bool,
    ) {
        let caller = self.identity.as_ref();
        info!(
            target: "audit",
            event = event,
            project_id = %project_id,
            repo_id = ?repo_id,
            created,
            caller_kind = caller.map_or("unauthenticated", |c| c.kind().as_str()),
            caller_principal = ?caller.and_then(|c| c.principal()).map(|p| p.encode()),
            caller_issuer = ?caller.and_then(|c| c.issuer()),
            caller_subject = ?caller.map(|c| c.subject()),
            caller_email = ?caller.and_then(|c| c.email()),
            caller_role = ?caller.map(|c| c.audit_role()),
            "Namespace registered"
        );
    }

    fn project_access_check(&self) -> Option<(&ProjectAccessPolicy, &str)> {
        let policy = self.project_access_policy.as_deref()?;
        let caller = self.identity.as_ref()?;
        (caller.kind() == CallerKind::K8sServiceAccount).then_some((policy, caller.subject()))
    }

    fn enforces_project_access_policy(&self) -> bool {
        self.project_access_check().is_some()
    }

    /// Checks per-project Kubernetes ServiceAccount ACLs when configured.
    pub fn check_project_access(&self, project_id: &str) -> Result<(), Status> {
        if let Some((policy, sa_sub)) = self.project_access_check() {
            policy.check_service_account(project_id, sa_sub)?;
        }
        Ok(())
    }

    fn check_project_access_store(&self, project_id: &str) -> StoreResult<()> {
        self.check_project_access(project_id)
            .map_err(|status| StoreError::AccessDenied(status.message().to_string()))
    }

    fn deny_project_access_store(&self) -> StoreError {
        let status = self
            .check_project_access("")
            .expect_err("empty project_id must fail closed under project ACL");
        StoreError::AccessDenied(status.message().to_string())
    }

    async fn sanitize_repo_project_mismatch<T>(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        res: StoreResult<T>,
    ) -> StoreResult<T> {
        let Err(StoreError::FailedPrecondition(msg)) = res else {
            return res;
        };
        if !self.enforces_project_access_policy() {
            return Err(StoreError::FailedPrecondition(msg));
        }
        if let Some(actual_project_id) =
            parse_repo_project_mismatch_actual(&msg, repo_id, expected_project_id)
        {
            self.check_project_access_store(actual_project_id)?;
            return Err(StoreError::FailedPrecondition(msg));
        }
        if msg.contains("belongs to project '") {
            return Err(self.deny_project_access_store());
        }
        if let Some(actual_project_id) = self.store.get_repo_project_id_uncached(repo_id).await? {
            self.check_project_access_store(&actual_project_id)?;
        }
        Err(StoreError::FailedPrecondition(msg))
    }

    async fn resolve_checked_repo_project(
        &self,
        repo_id: &str,
        action: &str,
    ) -> StoreResult<String> {
        let (project_id, from_cache) = self
            .store
            .resolve_repo_project_with_cache_status(repo_id, action)
            .await?;
        match self.check_project_access_store(&project_id) {
            Ok(()) => Ok(project_id),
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
                    if self.check_project_access_store(&fresh).is_err() {
                        return Err(denied);
                    }
                    return Ok(fresh);
                }
                Err(denied)
            }
        }
    }

    async fn resolve_checked_project_namespace(
        &self,
        namespace_id: &str,
        action: &str,
    ) -> StoreResult<String> {
        let (project_id, from_cache) = self
            .store
            .resolve_project_namespace_with_cache_status(namespace_id, action)
            .await?;
        match self.check_project_access_store(&project_id) {
            Ok(()) => Ok(project_id),
            Err(denied) => {
                if from_cache {
                    // `resolve_project_namespace_uncached` evicts the cached entry only when the
                    // live binding is absent or differs from the cached value.
                    let fresh = self
                        .store
                        .resolve_project_namespace_uncached(namespace_id, action)
                        .await?;
                    if self.check_project_access_store(&fresh).is_err() {
                        return Err(denied);
                    }
                    return Ok(fresh);
                }
                Err(denied)
            }
        }
    }

    async fn resolve_authorized_namespace<'a>(
        &self,
        namespace_id: &'a str,
        action: &str,
    ) -> StoreResult<Cow<'a, str>> {
        if !self.enforces_project_access_policy() {
            return Ok(Cow::Borrowed(namespace_id));
        }
        let project_id = self
            .resolve_checked_project_namespace(namespace_id, action)
            .await?;
        Ok(Cow::Owned(project_id))
    }

    async fn resolve_authorized_repo_project(
        &self,
        repo_id: &str,
        action: &str,
    ) -> StoreResult<Option<String>> {
        if !self.enforces_project_access_policy() {
            return Ok(None);
        }
        let project_id = self.resolve_checked_repo_project(repo_id, action).await?;
        Ok(Some(project_id))
    }

    pub async fn resolve_repo_project(&self, repo_id: &str, action: &str) -> StoreResult<String> {
        self.resolve_checked_repo_project(repo_id, action).await
    }

    pub async fn resolve_project_namespace(
        &self,
        namespace_id: &str,
        action: &str,
    ) -> StoreResult<String> {
        self.resolve_checked_project_namespace(namespace_id, action)
            .await
    }

    pub async fn is_project_registered(&self, project_id: &str) -> StoreResult<bool> {
        self.check_project_access_store(project_id)?;
        self.store.is_project_registered(project_id).await
    }

    /// Hands the underlying store to in-process `jj_lib` adapters once this handle's policy
    /// checks have passed; commits written through it must carry this handle's identity via
    /// `ServerBackend::with_actor_identity`.
    pub(crate) fn composite_store(&self) -> Arc<CompositeStore> {
        Arc::clone(self.store)
    }

    /// Mints a `(project_id, caller_key)`-partitioned [`ScopedCommitGraphCache`] handle from an
    /// opt-in [`SharedCommitGraphCache`] after verifying project access policy.
    ///
    /// Always returns `Ok(None)` when the shared cache is unset/disabled or when the caller holds
    /// a [`CallerKind::CommitScoped`] token, and emits a structured `audit` info log on binding
    /// or bypass.
    pub(crate) fn authorized_commit_graph_cache(
        &self,
        project_id: &str,
        shared: Option<&Arc<SharedCommitGraphCache>>,
    ) -> StoreResult<Option<ScopedCommitGraphCache>> {
        self.check_project_access_store(project_id)?;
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
            CommitGraphCacheAuthProof(()),
        )))
    }

    pub async fn verify_repo_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        action: &str,
    ) -> StoreResult<()> {
        self.check_project_access_store(expected_project_id)?;
        let res = self
            .store
            .verify_repo_project(repo_id, expected_project_id, action)
            .await;
        self.sanitize_repo_project_mismatch(repo_id, expected_project_id, res)
            .await
    }

    pub async fn get_commit(&self, namespace_id: &str, commit_id: &[u8]) -> StoreResult<Commit> {
        let target = self
            .resolve_authorized_namespace(namespace_id, "reading commits")
            .await?;
        self.store.get_commit(&target, commit_id).await
    }

    pub(crate) async fn get_commits_with_generations_batch_in_project(
        &self,
        project_id: &str,
        commit_ids: &[Vec<u8>],
    ) -> StoreResult<std::collections::HashMap<Vec<u8>, (Commit, u64)>> {
        self.check_project_access_store(project_id)?;
        self.store
            .get_commits_with_generations_batch_in_project(project_id, commit_ids)
            .await
    }

    pub async fn has_commit(&self, namespace_id: &str, commit_id: &[u8]) -> StoreResult<bool> {
        let target = self
            .resolve_authorized_namespace(namespace_id, "checking commits")
            .await?;
        self.store.has_commit(&target, commit_id).await
    }

    pub async fn list_commits_with_sync(
        &self,
        namespace_id: &str,
        page_token: &[u8],
        page_size: u32,
        since_token: &[u8],
    ) -> StoreResult<(Vec<CommitId>, Vec<u8>, Vec<u8>)> {
        let target = self
            .resolve_authorized_namespace(namespace_id, "listing commits")
            .await?;
        self.store
            .list_commits_with_sync(&target, page_token, page_size, since_token)
            .await
    }

    pub async fn resolve_commit_prefix(
        &self,
        namespace_id: &str,
        hex_prefix: &str,
    ) -> StoreResult<IdPrefixResolution> {
        let target = self
            .resolve_authorized_namespace(namespace_id, "resolving commit prefix")
            .await?;
        self.store.resolve_commit_prefix(&target, hex_prefix).await
    }

    pub async fn get_tree_page(
        &self,
        namespace_id: &str,
        tree_id: &[u8],
        page_token: &str,
        page_size: u32,
    ) -> StoreResult<(Vec<TreeEntry>, String)> {
        let target = self
            .resolve_authorized_namespace(namespace_id, "reading trees")
            .await?;
        self.store
            .get_tree_page(&target, tree_id, page_token, page_size)
            .await
    }

    pub async fn find_existing_trees(
        &self,
        namespace_id: &str,
        tree_ids: &[Vec<u8>],
    ) -> StoreResult<HashSet<Vec<u8>>> {
        let target = self
            .resolve_authorized_namespace(namespace_id, "checking trees")
            .await?;
        self.store.find_existing_trees(&target, tree_ids).await
    }

    pub async fn get_file_range_stream(
        &self,
        namespace_id: &str,
        file_id: &[u8],
        offset: u64,
        max_bytes: Option<u64>,
    ) -> StoreResult<mpsc::Receiver<StoreResult<Bytes>>> {
        let target = self
            .resolve_authorized_namespace(namespace_id, "reading files")
            .await?;
        self.store
            .get_file_range_stream(&target, file_id, offset, max_bytes)
            .await
    }

    pub async fn get_symlink(&self, namespace_id: &str, symlink_id: &[u8]) -> StoreResult<String> {
        let target = self
            .resolve_authorized_namespace(namespace_id, "reading symlinks")
            .await?;
        self.store.get_symlink(&target, symlink_id).await
    }

    pub async fn get_operation(
        &self,
        repo_id: &str,
        op_id: &[u8],
    ) -> StoreResult<Option<Operation>> {
        if let Some(project_id) = self
            .resolve_authorized_repo_project(repo_id, "reading operations")
            .await?
        {
            let res = self
                .store
                .get_operation_for_project(repo_id, &project_id, op_id)
                .await;
            return self
                .sanitize_repo_project_mismatch(repo_id, &project_id, res)
                .await;
        }
        self.store.get_operation(repo_id, op_id).await
    }

    pub async fn get_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        op_id: &[u8],
    ) -> StoreResult<Option<Operation>> {
        self.check_project_access_store(expected_project_id)?;
        let res = self
            .store
            .get_operation_for_project(repo_id, expected_project_id, op_id)
            .await;
        self.sanitize_repo_project_mismatch(repo_id, expected_project_id, res)
            .await
    }

    pub(crate) async fn get_operation_in_repo(
        &self,
        repo_id: &str,
        op_id: &[u8],
    ) -> StoreResult<Option<Operation>> {
        if let Some(project_id) = self
            .resolve_authorized_repo_project(repo_id, "reading operations")
            .await?
        {
            let res = self
                .store
                .get_operation_for_project(repo_id, &project_id, op_id)
                .await;
            return self
                .sanitize_repo_project_mismatch(repo_id, &project_id, res)
                .await;
        }
        self.store.get_operation_in_repo(repo_id, op_id).await
    }

    pub async fn resolve_operation_prefix(
        &self,
        repo_id: &str,
        hex_prefix: &str,
    ) -> StoreResult<IdPrefixResolution> {
        if let Some(project_id) = self
            .resolve_authorized_repo_project(repo_id, "resolving operation prefix")
            .await?
        {
            let res = self
                .store
                .resolve_operation_prefix_for_project(repo_id, &project_id, hex_prefix)
                .await;
            return self
                .sanitize_repo_project_mismatch(repo_id, &project_id, res)
                .await;
        }
        self.store
            .resolve_operation_prefix(repo_id, hex_prefix)
            .await
    }

    pub async fn get_view(&self, repo_id: &str, view_id: &[u8]) -> StoreResult<Option<View>> {
        if let Some(project_id) = self
            .resolve_authorized_repo_project(repo_id, "reading views")
            .await?
        {
            let res = self
                .store
                .get_view_for_project(repo_id, &project_id, view_id)
                .await;
            return self
                .sanitize_repo_project_mismatch(repo_id, &project_id, res)
                .await;
        }
        self.store.get_view(repo_id, view_id).await
    }

    pub async fn get_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
    ) -> StoreResult<Option<View>> {
        self.check_project_access_store(expected_project_id)?;
        let res = self
            .store
            .get_view_for_project(repo_id, expected_project_id, view_id)
            .await;
        self.sanitize_repo_project_mismatch(repo_id, expected_project_id, res)
            .await
    }

    pub async fn has_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
    ) -> StoreResult<bool> {
        self.check_project_access_store(expected_project_id)?;
        let res = self
            .store
            .has_view_for_project(repo_id, expected_project_id, view_id)
            .await;
        self.sanitize_repo_project_mismatch(repo_id, expected_project_id, res)
            .await
    }

    pub(crate) async fn get_view_in_repo(
        &self,
        repo_id: &str,
        view_id: &[u8],
    ) -> StoreResult<Option<View>> {
        if let Some(project_id) = self
            .resolve_authorized_repo_project(repo_id, "reading views")
            .await?
        {
            let res = self
                .store
                .get_view_for_project(repo_id, &project_id, view_id)
                .await;
            return self
                .sanitize_repo_project_mismatch(repo_id, &project_id, res)
                .await;
        }
        self.store.get_view_in_repo(repo_id, view_id).await
    }

    pub async fn get_op_heads(&self, repo_id: &str) -> StoreResult<Vec<OpId>> {
        if self.enforces_project_access_policy() {
            let (project_id, heads) = self.store.get_repo_project_and_op_heads(repo_id).await?;
            self.check_project_access_store(&project_id)?;
            return Ok(heads);
        }
        self.store.get_op_heads(repo_id).await
    }

    pub async fn get_repo_project_and_op_heads(
        &self,
        repo_id: &str,
    ) -> StoreResult<(String, Vec<OpId>)> {
        let (project_id, heads) = self.store.get_repo_project_and_op_heads(repo_id).await?;
        self.check_project_access_store(&project_id)?;
        Ok((project_id, heads))
    }

    pub async fn get_workspace(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> StoreResult<Option<WorkspaceState>> {
        if self.enforces_project_access_policy() {
            let (project_id, ws) = self
                .store
                .get_workspace_with_project(repo_id, workspace_name)
                .await?;
            self.check_project_access_store(&project_id)?;
            return Ok(ws);
        }
        self.store.get_workspace(repo_id, workspace_name).await
    }

    pub async fn get_workspace_with_project(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> StoreResult<(String, Option<WorkspaceState>)> {
        let (project_id, ws) = self
            .store
            .get_workspace_with_project(repo_id, workspace_name)
            .await?;
        self.check_project_access_store(&project_id)?;
        Ok((project_id, ws))
    }

    pub async fn list_workspaces_page(
        &self,
        repo_id: &str,
        after_workspace_name: Option<&str>,
        limit: usize,
        max_bytes: Option<usize>,
    ) -> StoreResult<(Vec<WorkspaceState>, bool)> {
        if let Some(project_id) = self
            .resolve_authorized_repo_project(repo_id, "listing workspaces")
            .await?
        {
            let res = self
                .store
                .list_workspaces_page_for_project(
                    repo_id,
                    &project_id,
                    after_workspace_name,
                    limit,
                    max_bytes,
                )
                .await;
            return self
                .sanitize_repo_project_mismatch(repo_id, &project_id, res)
                .await;
        }
        self.store
            .list_workspaces_page(repo_id, after_workspace_name, limit, max_bytes)
            .await
    }
}

impl AuthorizedStore<'_, WriteAccess> {
    /// Checks OIDC actor repository-suffix policy for a write targeting `repo_id`.
    pub fn ensure_repo_write_authorized(&self, repo_id: &str) -> Result<(), Status> {
        self.decide_now(Permission::RepoStateWrite, Resource::Repository(repo_id))
            .map(drop)
    }

    /// Authorizes deleting `repo_id` (admin only, plus the suffix guard). Handlers call it before
    /// resolving or locking; [`Self::delete_repository`] checks again.
    pub async fn ensure_repo_delete_authorized(&self, repo_id: &str) -> Result<(), Status> {
        self.authorize(Permission::RepoDelete, Resource::Repository(repo_id))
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
        self.authorize(Permission::ProjectCreate, Resource::Server)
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

    pub async fn register_project(
        &self,
        project_id: &str,
        name: Option<&str>,
    ) -> Result<(), Status> {
        self.check_project_access(project_id)?;
        // Naming a project sets or replaces its alias, so on a project that exists it is a
        // rename, not the idempotent repeat a member may send, and only admins rename: projects
        // have no owners yet. A repeat without a name changes nothing and stays open to members.
        // Of two concurrent first registrations, both may pass as creations, so a creator can
        // still name a project that another call created after this lookup.
        let created = self
            .authorize_project_creation_if_missing(project_id)
            .await?;
        if !created && name.is_some_and(|name| !name.trim().is_empty()) {
            self.authorize(Permission::ProjectRename, Resource::Project(project_id))
                .await
                .map(drop)?;
        }
        match self.store.register_project(project_id, name).await {
            Ok(()) => {
                self.audit_registration("register_project", project_id, None, created);
                Ok(())
            }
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
                    return Err(self
                        .check_project_access("")
                        .expect_err("empty project_id must fail closed under project ACL"));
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
        self.ensure_repo_write_authorized(repo_id)?;
        let target_project = project_id
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(repo_id);
        self.check_project_access(target_project)?;
        self.authorize_project_creation_if_missing(target_project)
            .await?;
        let existing_project = self.store.get_repo_project_id_uncached(repo_id).await?;
        if self.enforces_project_access_policy()
            && let Some(existing_project) = &existing_project
        {
            self.check_project_access(existing_project)?;
        }
        let created = existing_project.is_none();
        let bound_project = match self
            .store
            .register_repo_in_project(repo_id, Some(target_project), name)
            .await
        {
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
                    return Err(self
                        .check_project_access("")
                        .expect_err("empty project_id must fail closed under project ACL"));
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
        self.check_project_access(&bound_project)?;
        self.audit_registration(
            "register_repository",
            &bound_project,
            Some(repo_id),
            created,
        );
        Ok(bound_project)
    }

    pub async fn delete_repository(
        &self,
        repo_id: &str,
        expected_project_id: Option<&str>,
    ) -> Result<bool, Status> {
        // Deletion is a separate permission from writing: admins only.
        let _: Granted = self
            .authorize(Permission::RepoDelete, Resource::Repository(repo_id))
            .await?;
        let pinned_project: Option<String> = if let Some(pid) = expected_project_id {
            self.check_project_access(pid)?;
            Some(pid.to_string())
        } else if self.enforces_project_access_policy() {
            match self
                .resolve_checked_repo_project(repo_id, "deleting repository")
                .await
            {
                Ok(pid) => Some(pid),
                Err(StoreError::RepoNotFound { .. }) => return Ok(false),
                Err(err) => return Err(err.into()),
            }
        } else {
            None
        };
        let res = self
            .store
            .delete_repository(repo_id, pinned_project.as_deref())
            .await;
        let existed = match pinned_project.as_deref() {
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
        let target = self
            .resolve_authorized_namespace(namespace_id, "writing commits")
            .await?;
        let commit_id = self.prepare_commit_in_place(commit)?;
        info!(
            "Writing commit {} for project {}",
            hex::encode(&commit_id),
            target
        );
        self.store.put_commit(&target, &commit_id, commit).await?;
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

    /// Persists a parent-first batch of [`PreparedCommit`]s after resolving and authorizing
    /// `namespace_id` once.
    pub async fn put_commits_batch(
        &self,
        namespace_id: &str,
        commits: &[PreparedCommit],
    ) -> Result<(), Status> {
        self.ensure_prepared_commits_match_caller(commits)?;
        let project_id = self
            .resolve_checked_project_namespace(namespace_id, "writing commits")
            .await?;
        self.put_commits_batch_for_project(&project_id, commits)
            .await
    }

    pub(crate) async fn put_commits_batch_for_project(
        &self,
        project_id: &str,
        commits: &[PreparedCommit],
    ) -> Result<(), Status> {
        self.check_project_access(project_id)?;
        self.ensure_prepared_commits_match_caller(commits)?;
        if commits.is_empty() {
            return Ok(());
        }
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

    pub async fn put_tree(
        &self,
        namespace_id: &str,
        tree_id: &[u8],
        entries: &[TreeEntry],
    ) -> Result<(), Status> {
        let target = self
            .resolve_authorized_namespace(namespace_id, "writing trees")
            .await?;
        self.store.put_tree(&target, tree_id, entries).await?;
        Ok(())
    }

    /// Persists a leaf-first batch of trees after resolving and authorizing `namespace_id` once.
    pub async fn put_trees_batch(
        &self,
        namespace_id: &str,
        trees: &[(&[u8], &[TreeEntry])],
    ) -> Result<(), Status> {
        let project_id = self
            .resolve_checked_project_namespace(namespace_id, "writing trees")
            .await?;
        self.put_trees_batch_for_project(&project_id, trees).await
    }

    pub(crate) async fn put_trees_batch_for_project(
        &self,
        project_id: &str,
        trees: &[(&[u8], &[TreeEntry])],
    ) -> Result<(), Status> {
        self.check_project_access(project_id)?;
        self.store
            .put_trees_batch_in_project(project_id, trees)
            .await?;
        Ok(())
    }

    pub async fn put_file(
        &self,
        namespace_id: &str,
        file_id: &[u8],
        content: Bytes,
    ) -> Result<(), Status> {
        let target = self
            .resolve_authorized_namespace(namespace_id, "writing files")
            .await?;
        self.store.put_file(&target, file_id, content).await?;
        Ok(())
    }

    /// Persists a batch of files after resolving and authorizing `namespace_id` once.
    pub async fn put_files_batch(
        &self,
        namespace_id: &str,
        files: &[(&[u8], Bytes)],
    ) -> Result<(), Status> {
        let project_id = self
            .resolve_checked_project_namespace(namespace_id, "writing files")
            .await?;
        self.put_files_batch_for_project(&project_id, files).await
    }

    pub(crate) async fn put_files_batch_for_project(
        &self,
        project_id: &str,
        files: &[(&[u8], Bytes)],
    ) -> Result<(), Status> {
        self.check_project_access(project_id)?;
        self.store
            .put_files_batch_in_project(project_id, files)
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
        let target = self
            .resolve_authorized_namespace(namespace_id, "writing files")
            .await?;
        self.store
            .put_file_from_temp_file(&target, file_id, temp_path, content_size)
            .await?;
        Ok(())
    }

    pub async fn put_symlink(
        &self,
        namespace_id: &str,
        symlink_id: &[u8],
        target: &str,
    ) -> Result<(), Status> {
        let namespace = self
            .resolve_authorized_namespace(namespace_id, "writing symlinks")
            .await?;
        self.store
            .put_symlink(&namespace, symlink_id, target)
            .await?;
        Ok(())
    }

    /// Persists a batch of symlinks after resolving and authorizing `namespace_id` once.
    pub async fn put_symlinks_batch(
        &self,
        namespace_id: &str,
        symlinks: &[(&[u8], &str)],
    ) -> Result<(), Status> {
        let project_id = self
            .resolve_checked_project_namespace(namespace_id, "writing symlinks")
            .await?;
        self.put_symlinks_batch_for_project(&project_id, symlinks)
            .await
    }

    pub(crate) async fn put_symlinks_batch_for_project(
        &self,
        project_id: &str,
        symlinks: &[(&[u8], &str)],
    ) -> Result<(), Status> {
        self.check_project_access(project_id)?;
        self.store
            .put_symlinks_batch_in_project(project_id, symlinks)
            .await?;
        Ok(())
    }

    pub async fn put_operation(
        &self,
        repo_id: &str,
        op_id: &[u8],
        op: &Operation,
    ) -> Result<(), Status> {
        self.ensure_repo_write_authorized(repo_id)?;
        if let Some(project_id) = self
            .resolve_authorized_repo_project(repo_id, "writing operations")
            .await?
        {
            let res = self
                .store
                .put_operation_for_project(repo_id, &project_id, op_id, op)
                .await;
            self.sanitize_repo_project_mismatch(repo_id, &project_id, res)
                .await?;
        } else {
            self.store.put_operation(repo_id, op_id, op).await?;
        }
        Ok(())
    }

    pub async fn put_view(&self, repo_id: &str, view_id: &[u8], view: &View) -> Result<(), Status> {
        self.ensure_repo_write_authorized(repo_id)?;
        if let Some(project_id) = self
            .resolve_authorized_repo_project(repo_id, "writing views")
            .await?
        {
            let res = self
                .store
                .put_view_for_project(repo_id, &project_id, view_id, view)
                .await;
            self.sanitize_repo_project_mismatch(repo_id, &project_id, res)
                .await?;
        } else {
            self.store.put_view(repo_id, view_id, view).await?;
        }
        Ok(())
    }

    pub async fn update_op_heads(
        &self,
        repo_id: &str,
        old_ids: &[Vec<u8>],
        new_id: &[u8],
    ) -> Result<Vec<OpId>, Status> {
        self.ensure_repo_write_authorized(repo_id)?;
        let heads = if let Some(project_id) = self
            .resolve_authorized_repo_project(repo_id, "updating op heads")
            .await?
        {
            let res = self
                .store
                .update_op_heads_for_project(repo_id, &project_id, old_ids, new_id)
                .await;
            self.sanitize_repo_project_mismatch(repo_id, &project_id, res)
                .await?
        } else {
            self.store.update_op_heads(repo_id, old_ids, new_id).await?
        };
        Ok(heads)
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
        self.ensure_repo_write_authorized(repo_id)?;
        let heads = if let Some(project_id) = self
            .resolve_authorized_repo_project(repo_id, "publishing operations")
            .await?
        {
            let res = self
                .store
                .publish_operation_for_project(
                    repo_id,
                    &project_id,
                    view_id,
                    view,
                    op_id,
                    op,
                    old_ids,
                )
                .await;
            self.sanitize_repo_project_mismatch(repo_id, &project_id, res)
                .await?
        } else {
            self.store
                .publish_operation(repo_id, view_id, view, op_id, op, old_ids)
                .await?
        };
        Ok(heads)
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
        self.ensure_repo_write_authorized(repo_id)?;
        self.check_project_access(expected_project_id)?;
        let res = self
            .store
            .publish_operation_for_project(
                repo_id,
                expected_project_id,
                view_id,
                view,
                op_id,
                op,
                old_ids,
            )
            .await;
        let published = self
            .sanitize_repo_project_mismatch(repo_id, expected_project_id, res)
            .await?;
        Ok(published)
    }

    pub async fn reconcile_op_heads(
        &self,
        repo_id: &str,
        kill_switch: Option<&ReconcileKillSwitch>,
        metrics: Option<&ServerMetrics>,
    ) -> Result<ReconcileOpHeadsResponse, Status> {
        self.ensure_repo_write_authorized(repo_id)?;
        reconcile_repo_op_heads_proto_with_access_policy(
            Arc::clone(self.store),
            repo_id,
            kill_switch,
            metrics,
            self.project_access_check(),
        )
        .await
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
        self.ensure_repo_write_authorized(repo_id)?;
        self.check_project_access(expected_project_id)?;
        let res = self
            .store
            .publish_operation_with_workspace_for_project(
                repo_id,
                expected_project_id,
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
        let heads = self
            .sanitize_repo_project_mismatch(repo_id, expected_project_id, res)
            .await?;
        Ok(heads)
    }

    pub async fn put_workspace_cas_for_project(
        &self,
        expected_project_id: &str,
        workspace: &WorkspaceState,
        expected_operation_id: Option<&[u8]>,
        receipt: Option<&RequestReceipt>,
    ) -> Result<Receipted<()>, Status> {
        self.ensure_repo_write_authorized(&workspace.repo_id)?;
        self.check_project_access(expected_project_id)?;
        let res = self
            .store
            .put_workspace_cas_for_project(
                expected_project_id,
                workspace,
                expected_operation_id,
                receipt,
            )
            .await;
        let updated = self
            .sanitize_repo_project_mismatch(&workspace.repo_id, expected_project_id, res)
            .await?;
        Ok(updated)
    }

    pub async fn delete_workspace(
        &self,
        repo_id: &str,
        workspace_name: &str,
        receipt: Option<&RequestReceipt>,
    ) -> Result<Receipted<bool>, Status> {
        self.ensure_repo_write_authorized(repo_id)?;
        if self.enforces_project_access_policy() {
            let project_id = match self
                .resolve_checked_repo_project(repo_id, "deleting workspaces")
                .await
            {
                Ok(pid) => pid,
                Err(StoreError::RepoNotFound { .. }) => return Ok(Receipted::fresh(false)),
                Err(err) => return Err(err.into()),
            };
            let res = self
                .store
                .delete_workspace_for_project(repo_id, &project_id, workspace_name, receipt)
                .await;
            let deleted = self
                .sanitize_repo_project_mismatch(repo_id, &project_id, res)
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
            let deleted = self
                .store
                .delete_workspace_for_project(repo_id, &project_id, workspace_name, receipt)
                .await?;
            return Ok(deleted);
        }
        let existed = self.store.delete_workspace(repo_id, workspace_name).await?;
        Ok(Receipted::fresh(existed))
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
