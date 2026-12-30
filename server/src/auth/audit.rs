// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Audit lines for changes to repository state: one before and one after each change to operation
//! heads or a workspace record, naming the caller and the RPC, and each registration and deletion.
//!
//! # Cross-Process and RPC Boundaries
//! [`super::ServerAuthService`] sets the RPC for the time a handler runs, and a store handle
//! takes it from there when it is minted, so the line is right even where the change happens on
//! another thread. A [`PendingChange`] exists from before the store call until its result is
//! known. If the caller goes away in between, the store may still finish the change, so
//! dropping the pending change writes the line with `outcome="unknown"`: a client cannot keep a
//! change out of the log by hanging up. [`PendingRegistration`] and [`DeletionAudit`] do the same
//! for registrations and deletions.
//!
//! A process that is killed drops nothing. So a line with `outcome="started"` goes out before the
//! store call, and every such line gets exactly one more with the same `audit_id`, also when
//! nothing changed. A started line without its second one means that the server died in between
//! and the store may or may not have the change.

use std::sync::Arc;

use super::CallerIdentity;
use crate::store::{HeadsUpdate, Receipted, StoreError, StoreResult};

tokio::task_local! {
    /// The path of the RPC whose handler this task runs.
    static CURRENT_RPC: Arc<str>;
}

/// Runs an RPC handler with `path` as the RPC its changes are logged under.
pub(in crate::auth) async fn with_rpc<F: Future>(path: &str, handler: F) -> F::Output {
    CURRENT_RPC.scope(Arc::from(path), handler).await
}

/// At most this many head IDs in one line; the number left out is logged.
const MAX_LOGGED_HEADS: usize = 32;

/// Who changes a repository, and through which RPC.
#[derive(Clone, Debug)]
pub(crate) struct ChangeAudit {
    identity: Option<CallerIdentity>,
    rpc: Option<Arc<str>>,
}

#[derive(Clone, Copy, Debug)]
enum Change<'a> {
    Heads {
        replaced: &'a [Vec<u8>],
        new: &'a [u8],
    },
    WorkspaceUpdated {
        name: &'a str,
    },
    WorkspaceDeleted {
        name: &'a str,
    },
}

impl ChangeAudit {
    /// For `identity`, in the RPC the current task serves.
    pub(crate) fn current(identity: Option<CallerIdentity>) -> Self {
        Self {
            identity,
            rpc: CURRENT_RPC.try_with(Arc::clone).ok(),
        }
    }

    /// Before a store call that replaces `replaced` with `new` in the repository's heads.
    pub(crate) fn heads<'a>(
        &'a self,
        repo_id: &'a str,
        replaced: &'a [Vec<u8>],
        new: &'a [u8],
    ) -> PendingChange<'a> {
        self.pending(repo_id, Change::Heads { replaced, new })
    }

    /// Before a store call that writes the record of workspace `name`.
    pub(crate) fn workspace_update<'a>(
        &'a self,
        repo_id: &'a str,
        name: &'a str,
    ) -> PendingChange<'a> {
        self.pending(repo_id, Change::WorkspaceUpdated { name })
    }

    /// Before a store call that deletes the record of workspace `name`.
    pub(crate) fn workspace_delete<'a>(
        &'a self,
        repo_id: &'a str,
        name: &'a str,
    ) -> PendingChange<'a> {
        self.pending(repo_id, Change::WorkspaceDeleted { name })
    }

    fn pending<'a>(&'a self, repo_id: &'a str, change: Change<'a>) -> PendingChange<'a> {
        let pending = PendingChange {
            audit: self,
            id: AuditId::new(),
            repo_id,
            change,
            settled: false,
        };
        pending.log("started", None);
        pending
    }

    fn log(
        &self,
        id: &AuditId,
        repo_id: &str,
        change: Change<'_>,
        outcome: &str,
        heads: Option<&[Vec<u8>]>,
    ) {
        let message = match outcome {
            "started" => "Repository change started",
            "unchanged" | "failed" => "Repository not changed",
            _ => "Repository changed",
        };
        let caller = self.identity.as_ref();
        let (event, workspace, replaced, new) = match change {
            Change::Heads { replaced, new } => {
                ("op_heads_changed", None, Some(replaced), Some(new))
            }
            Change::WorkspaceUpdated { name } => ("workspace_updated", Some(name), None, None),
            Change::WorkspaceDeleted { name } => ("workspace_deleted", Some(name), None, None),
        };
        tracing::info!(
            target: "audit",
            event,
            outcome,
            audit_id = %id.0,
            rpc = self.rpc.as_deref().unwrap_or("none"),
            repo_id = %repo_id,
            workspace = workspace.map(tracing::field::debug),
            replaced_heads = replaced.map(|ids| tracing::field::display(hex_ids(ids))),
            new_head = new.map(|id| tracing::field::display(hex::encode(id))),
            current_heads = heads.map(|ids| tracing::field::display(hex_ids(ids))),
            caller_kind = caller.map_or("unauthenticated", |c| c.kind().as_str()),
            caller_issuer = ?caller.and_then(|c| c.issuer()),
            caller_principal = ?caller.and_then(|c| c.principal()).map(|p| p.encode()),
            caller_subject = ?caller.map(|c| c.subject()),
            caller_email = ?caller.and_then(|c| c.email()),
            caller_role = ?caller.map(|c| c.audit_role()),
            "{message}"
        );
    }
}

/// Joins the line written before a store call with the one written after it.
struct AuditId(uuid::fmt::Simple);

impl AuditId {
    fn new() -> Self {
        Self(uuid::Uuid::new_v4().simple())
    }
}

/// `[<hex>, <hex>]`, cut after [`MAX_LOGGED_HEADS`]: the caller chooses how many it sends.
fn hex_ids(ids: &[Vec<u8>]) -> String {
    let mut listed: Vec<String> = ids.iter().take(MAX_LOGGED_HEADS).map(hex::encode).collect();
    if ids.len() > MAX_LOGGED_HEADS {
        listed.push(format!("{} more", ids.len() - MAX_LOGGED_HEADS));
    }
    format!("[{}]", listed.join(", "))
}

/// A change handed to the store whose result is not known yet. See the module documentation.
#[must_use = "dropping it logs the change with an unknown outcome"]
pub(crate) struct PendingChange<'a> {
    audit: &'a ChangeAudit,
    id: AuditId,
    repo_id: &'a str,
    change: Change<'a>,
    settled: bool,
}

impl PendingChange<'_> {
    /// Settles a compare-and-swap of heads: on success the new head is the only one.
    pub(crate) fn settle_swap(self, result: &StoreResult<()>) {
        let new_heads = match self.change {
            Change::Heads { new, .. } => vec![new.to_vec()],
            Change::WorkspaceUpdated { .. } | Change::WorkspaceDeleted { .. } => Vec::new(),
        };
        match result {
            Ok(()) => self.succeeded(Some(&new_heads)),
            Err(err) => self.failed(err),
        }
    }

    /// Settles a write of heads: a repeat that found its operation published
    /// changed nothing.
    pub(crate) fn settle_heads(self, result: &StoreResult<HeadsUpdate>) {
        match result {
            Ok(update) if !update.changed => self.unchanged(),
            Ok(update) => self.succeeded(Some(&update.heads)),
            Err(err) => self.failed(err),
        }
    }

    /// [`Self::settle_heads`] for a call with a receipt.
    pub(crate) fn settle_receipted_heads(self, result: &StoreResult<Receipted<HeadsUpdate>>) {
        match result {
            Ok(update) if update.replayed || !update.answer.changed => self.unchanged(),
            Ok(update) => self.succeeded(Some(&update.answer.heads)),
            Err(err) => self.failed(err),
        }
    }

    /// Settles a call with a receipt: a replayed answer changed nothing now, and neither did a
    /// call that found the record as it asked for.
    pub(crate) fn settle_receipted<T>(
        self,
        result: &StoreResult<Receipted<T>>,
        heads: impl FnOnce(&T) -> Option<&[Vec<u8>]>,
    ) {
        match result {
            Ok(value) if value.replayed || value.record_unchanged => self.unchanged(),
            Ok(value) => self.succeeded(heads(&value.answer)),
            Err(err) => self.failed(err),
        }
    }

    /// [`Self::settle_receipted`] for a delete, whose answer says whether there was a record.
    pub(crate) fn settle_delete(self, result: &StoreResult<Receipted<bool>>) {
        match result {
            Ok(deleted) if deleted.replayed || !deleted.answer => self.unchanged(),
            Ok(_) => self.succeeded(None),
            Err(err) => self.failed(err),
        }
    }

    fn succeeded(mut self, heads: Option<&[Vec<u8>]>) {
        self.settled = true;
        self.log("ok", heads);
    }

    fn unchanged(mut self) {
        self.settled = true;
        self.log("unchanged", None);
    }

    /// A refused call changed nothing; one that may have committed is logged on drop, as unknown.
    fn failed(mut self, err: &StoreError) {
        if !may_have_committed(err) {
            self.settled = true;
            self.log("failed", None);
        }
    }

    fn log(&self, outcome: &str, heads: Option<&[Vec<u8>]>) {
        self.audit
            .log(&self.id, self.repo_id, self.change, outcome, heads);
    }
}

/// Whether a store call that failed with `err` may have finished its write all the same: it ran
/// out of time, was cut off from the database, or failed in a way the store cannot name (a
/// failed commit, a connection lost without a status).
fn may_have_committed(err: &StoreError) -> bool {
    matches!(
        err,
        StoreError::DeadlineExceeded(_) | StoreError::Unavailable(_) | StoreError::Backend(_)
    )
}

impl Drop for PendingChange<'_> {
    fn drop(&mut self) {
        if !self.settled {
            self.log("unknown", None);
        }
    }
}

/// A registration handed to the store whose result is not known yet; dropping it logs the
/// registration with an unknown outcome.
#[must_use = "dropping it logs the registration with an unknown outcome"]
pub(crate) struct PendingRegistration<'a> {
    audit: &'a ChangeAudit,
    id: AuditId,
    project_id: &'a str,
    /// `None` for the registration of a project.
    repo_id: Option<&'a str>,
    created: Created,
    settled: bool,
}

/// What a registration creates, from lookups before the write: of two concurrent first
/// registrations both may say `true`. `false` is a repeat, which names a caller who did not
/// create it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Created {
    pub(crate) project: bool,
    /// `false` for the registration of a project.
    pub(crate) repo: bool,
}

impl ChangeAudit {
    /// Before a store call that registers `repo_id` in `project_id`, or the project alone.
    pub(crate) fn registration<'a>(
        &'a self,
        project_id: &'a str,
        repo_id: Option<&'a str>,
        created: Created,
    ) -> PendingRegistration<'a> {
        let pending = PendingRegistration {
            audit: self,
            id: AuditId::new(),
            project_id,
            repo_id,
            created,
            settled: false,
        };
        pending.log("started", project_id);
        pending
    }
}

impl PendingRegistration<'_> {
    /// The store registered it, in `project_id`.
    pub(crate) fn succeeded(mut self, project_id: &str) {
        self.settled = true;
        self.log("ok", project_id);
    }

    /// The call is refused after all: the repository was registered elsewhere before.
    pub(crate) fn refused(mut self) {
        self.settled = true;
        self.log("failed", self.project_id);
    }

    pub(crate) fn failed(mut self, err: &StoreError) {
        if !may_have_committed(err) {
            self.settled = true;
            self.log("failed", self.project_id);
        }
    }

    /// Records who created a project or repository until creator columns exist.
    fn log(&self, outcome: &str, project_id: &str) {
        let caller = self.audit.identity.as_ref();
        let (event, created) = match self.repo_id {
            Some(_) => ("register_repository", self.created.repo),
            None => ("register_project", self.created.project),
        };
        let message = match outcome {
            "started" => "Namespace registration started",
            "failed" => "Namespace not registered",
            _ => "Namespace registered",
        };
        tracing::info!(
            target: "audit",
            event,
            outcome,
            audit_id = %self.id.0,
            project_id = %project_id,
            repo_id = ?self.repo_id,
            created,
            project_created = self.created.project,
            caller_kind = caller.map_or("unauthenticated", |c| c.kind().as_str()),
            caller_principal = ?caller.and_then(|c| c.principal()).map(|p| p.encode()),
            caller_issuer = ?caller.and_then(|c| c.issuer()),
            caller_subject = ?caller.map(|c| c.subject()),
            caller_email = ?caller.and_then(|c| c.email()),
            caller_role = ?caller.map(|c| c.audit_role()),
            "{message}"
        );
    }
}

impl Drop for PendingRegistration<'_> {
    fn drop(&mut self) {
        if !self.settled {
            self.log("unknown", self.project_id);
        }
    }
}

/// The audit lines of one `DeleteRepository` call, for both services that serve it. Until
/// [`Self::sent_to_store`] a dropped call deleted nothing. That call writes
/// the started line, and one more always follows.
#[must_use = "it logs only what it is told"]
pub(crate) struct DeletionAudit<'a> {
    identity: Option<CallerIdentity>,
    remote_addr: String,
    repo_id: &'a str,
    project_id: Option<&'a str>,
    /// Set once the store has the delete.
    id: Option<AuditId>,
    /// The store has the delete, and its answer is not logged yet.
    in_store: bool,
}

impl<'a> DeletionAudit<'a> {
    pub(crate) fn new(
        identity: Option<&CallerIdentity>,
        remote_addr: Option<std::net::SocketAddr>,
        repo_id: &'a str,
        project_id: Option<&'a str>,
    ) -> Self {
        Self {
            identity: identity.cloned(),
            remote_addr: remote_addr.map_or_else(|| "unknown".to_string(), |a| a.to_string()),
            repo_id,
            project_id,
            id: None,
            in_store: false,
        }
    }

    /// Right before the store call.
    pub(crate) fn sent_to_store(&mut self) {
        self.id = Some(AuditId::new());
        self.in_store = true;
        self.log(
            "delete_repository",
            Some("started"),
            None,
            None,
            "Repository deletion started",
        );
    }

    /// The store answered: `existed` says whether there was a repository to delete.
    pub(crate) fn deleted(mut self, existed: bool) {
        self.in_store = false;
        self.log(
            "delete_repository",
            Some("ok"),
            Some(existed),
            None,
            "Repository deleted",
        );
    }

    /// The call fails with `status`. Once the store has the delete, only a refusal proves that
    /// nothing was deleted: a large repository goes in several transactions, the first of which
    /// already makes it unusable, and a later one can fail in any way. Every other status leaves
    /// the outcome unknown.
    pub(crate) fn failed(mut self, status: &tonic::Status) {
        let refused = matches!(
            status.code(),
            tonic::Code::FailedPrecondition | tonic::Code::NotFound
        ) || super::authorize::is_not_authorized(status);
        if self.in_store && !refused {
            return;
        }
        self.in_store = false;
        self.log(
            "delete_repository_rejected",
            Some("failed"),
            None,
            Some(status),
            "Repository deletion rejected",
        );
    }

    fn log(
        &self,
        event: &str,
        outcome: Option<&str>,
        existed: Option<bool>,
        status: Option<&tonic::Status>,
        message: &str,
    ) {
        let caller = self.identity.as_ref();
        tracing::warn!(
            target: "audit",
            event,
            outcome,
            audit_id = self.id.as_ref().map(|id| tracing::field::display(&id.0)),
            repo_id = %self.repo_id,
            project_id = ?self.project_id,
            remote_addr = %self.remote_addr,
            caller_kind = caller.map_or("unauthenticated", |c| c.kind().as_str()),
            caller_issuer = ?caller.and_then(|c| c.issuer()),
            caller_subject = ?caller.map(|c| c.subject()),
            caller_principal = ?caller.and_then(|c| c.principal()).map(|p| p.encode()),
            caller_email = ?caller.and_then(|c| c.email()),
            caller_role = ?caller.map(|c| c.audit_role()),
            caller_uid = ?caller.and_then(|c| c.actor_uid()),
            existed,
            code = status.map(|s| tracing::field::debug(s.code())),
            error = status.map(|s| tracing::field::display(s.message().to_string())),
            "{message}"
        );
    }
}

impl Drop for DeletionAudit<'_> {
    fn drop(&mut self) {
        if self.in_store {
            self.log(
                "delete_repository",
                Some("unknown"),
                None,
                None,
                "Repository deletion has an unknown outcome",
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::admission::tests::capture_audit;

    /// A cancelled handler drops the pending change; an answer that does not say whether the
    /// store committed is as unknown. Definite failures and replays are never logged as changes.
    #[test]
    fn a_change_is_logged_with_what_is_known_of_its_result() {
        let audit = ChangeAudit::current(None);
        let old = [vec![0xaa; 4]];
        let logs = |act: &dyn Fn(PendingChange<'_>)| {
            let text = capture_audit(|| act(audit.heads("repo", &old, &[0xbb; 4])));
            let results = crate::backend::tests::audit_results(&text);
            assert_eq!((results.len(), text.lines().count()), (1, 2), "{text}");
            results[0].to_string()
        };
        let not_changed = |line: String, outcome: &str| {
            assert!(line.contains(&format!("outcome=\"{outcome}\"")), "{line}");
            assert!(line.contains("Repository not changed"), "{line}");
        };
        let settled =
            |result: StoreResult<HeadsUpdate>| logs(&|change| change.settle_heads(&result));

        for unknown in [
            logs(&|change| drop(change)),
            settled(Err(StoreError::DeadlineExceeded("late".into()))),
            settled(Err(StoreError::Unavailable("gone".into()))),
            settled(Err(StoreError::Backend("commit failed".into()))),
        ] {
            assert!(unknown.contains("outcome=\"unknown\""), "{unknown}");
            assert!(unknown.contains("new_head=bbbbbbbb"), "{unknown}");
        }
        not_changed(
            settled(Err(StoreError::CasConflict("moved".into()))),
            "failed",
        );
        not_changed(
            settled(Err(StoreError::AccessDenied("no".into()))),
            "failed",
        );
        let heads = vec![vec![0xbb; 4], vec![0xcc; 4]];
        not_changed(
            settled(Ok(HeadsUpdate::unchanged(heads.clone()))),
            "unchanged",
        );
        let ok = settled(Ok(HeadsUpdate {
            heads,
            changed: true,
        }));
        assert!(ok.contains("replaced_heads=[aaaaaaaa]"), "{ok}");
        assert!(ok.contains("current_heads=[bbbbbbbb, cccccccc]"), "{ok}");
        for nothing_written in [Receipted::replay(()), Receipted::ran((), false)] {
            let result = Ok(nothing_written);
            not_changed(
                logs(&|change| change.settle_receipted(&result, |()| None)),
                "unchanged",
            );
        }
    }

    /// A deletion the store has started is a rejection only if the call was refused: the store
    /// may have deleted a part before it failed.
    #[test]
    fn a_deletion_that_fails_in_the_store_is_unknown_unless_it_was_refused() {
        let failed = |in_store: bool, status: tonic::Status| {
            capture_audit(|| {
                let mut audit = DeletionAudit::new(None, None, "repo", None);
                if in_store {
                    audit.sent_to_store();
                }
                audit.failed(&status);
            })
        };
        for err in [
            StoreError::ResourceExhausted("quota".into()),
            StoreError::PermissionDenied("storage role".into()),
            StoreError::InvalidArgument("too many mutations".into()),
            StoreError::Unavailable("gone".into()),
            StoreError::Backend("commit failed".into()),
        ] {
            let status = tonic::Status::from(err);
            let line = failed(true, status.clone());
            assert!(line.contains("outcome=\"unknown\""), "{status:?}: {line}");
            let line = failed(false, status);
            assert!(line.contains("delete_repository_rejected"), "{line}");
        }
        for err in [
            StoreError::FailedPrecondition("other project".into()),
            StoreError::AccessDenied("not an admin".into()),
        ] {
            let line = failed(true, err.into());
            assert!(line.contains("delete_repository_rejected"), "{line}");
            assert!(line.contains("outcome=\"failed\""), "{line}");
        }
    }

    #[test]
    fn a_long_list_of_heads_is_cut() {
        let ids = vec![vec![1]; MAX_LOGGED_HEADS + 3];
        assert!(hex_ids(&ids).ends_with("01, 3 more]"));
        assert_eq!(hex_ids(&ids[..2]), "[01, 01]");
    }
}
