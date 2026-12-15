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

//! Lock-free `jj-lib` `OpHeadsStore` backed by jj-server additive `OpStoreService::UpdateOpHeads`,
//! pure read-only `OpStoreService::GetOpHeads`, and server-side CAS `StoreExt::ReconcileOpHeads`
//! with bounded jittered retry on `ABORTED` and local `jj-lib` merge fallback on
//! `FAILED_PRECONDITION`, `UNIMPLEMENTED`, or exhausted `ABORTED`.

use std::fmt::{Debug, Formatter};
use std::future::Future;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use jjserver_proto::jjserver::v1::{ReconcileOpHeadsRequest, ReconcileOpHeadsResponse};
use jjserver_proto::commit_store::op_store::{GetOpHeadsRequest, UpdateOpHeadsRequest};
use jj_lib::backend::{BackendInitError, BackendLoadError};
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_heads_store::{OpHeadsStore, OpHeadsStoreError, OpHeadsStoreLock};
use jj_lib::op_store::OperationId;
use jj_lib::settings::UserSettings;
use tonic::{Code, Status};
use tracing::debug;

use crate::config::{
    is_transient_transport_status, jitter_backoff_with_sample, next_jitter_sample, run_on_tokio,
    JjServerRpcClients, JjRepoConfig, JJSERVER_STORE_TYPE, OPERATION_ID_LENGTH,
    ROOT_OPERATION_ID_BYTES, TRANSIENT_BACKOFF_BASE_MS, TRANSIENT_BACKOFF_MAX_MS,
    TRANSIENT_MAX_RETRIES,
};

/// Maximum retries on `Code::Aborted` (server-side CAS contention) before `try_server_reconcile`
/// falls back to lock-free local `jj-lib` merge + additive `UpdateOpHeads`.
pub const RECONCILE_ABORTED_MAX_RETRIES: u32 = 3;
/// Maximum retries on transient `Code::Aborted` (e.g. Postgres 40001/40P01) during idempotent
/// lock-free additive `UpdateOpHeads`.
const UPDATE_OP_HEADS_ABORTED_MAX_RETRIES: u32 = 4;
const ABORTED_BACKOFF_BASE_MS: u64 = 25;
const ABORTED_BACKOFF_MAX_MS: u64 = 400;

async fn retry_unavailable_or_aborted_with<F, Fut, T, R, S, SFut>(
    mut op: F,
    max_aborted_retries: u32,
    mut on_transport_error: R,
    mut sleep_fn: S,
) -> Result<T, Status>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, Status>>,
    R: FnMut(),
    S: FnMut(Duration) -> SFut,
    SFut: Future<Output = ()>,
{
    let mut unavailable_attempts = 0u32;
    let mut aborted_attempts = 0u32;
    loop {
        match op().await {
            Ok(val) => return Ok(val),
            Err(status)
                if is_transient_transport_status(&status)
                    && unavailable_attempts < TRANSIENT_MAX_RETRIES =>
            {
                on_transport_error();
                let delay = jitter_backoff_with_sample(
                    unavailable_attempts,
                    TRANSIENT_BACKOFF_BASE_MS,
                    TRANSIENT_BACKOFF_MAX_MS,
                    next_jitter_sample(),
                );
                unavailable_attempts += 1;
                sleep_fn(delay).await;
            }
            Err(status)
                if status.code() == Code::Aborted && aborted_attempts < max_aborted_retries =>
            {
                let delay = jitter_backoff_with_sample(
                    aborted_attempts,
                    ABORTED_BACKOFF_BASE_MS,
                    ABORTED_BACKOFF_MAX_MS,
                    next_jitter_sample(),
                );
                debug!(
                    aborted_attempt = aborted_attempts + 1,
                    max_aborted_retries,
                    delay_ms = delay.as_millis() as u64,
                    reason = %status.message(),
                    "retrying gRPC op-heads RPC after ABORTED"
                );
                aborted_attempts += 1;
                sleep_fn(delay).await;
            }
            Err(status) => return Err(status),
        }
    }
}

/// No-op write lock guard: jj-server publishes operation heads lock-free via atomic set-delta
/// `UpdateOpHeads` and reconciles forks via CAS-guarded `ReconcileOpHeads`.
struct NoOpHeadsLock;

impl OpHeadsStoreLock for NoOpHeadsLock {}

/// Classification of a server-side `StoreExt::ReconcileOpHeads` attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReconcileAttempt {
    /// Server converged (or took single-head fast path) to `op_head_id`.
    ServerReconciled { op_head_id: OperationId, reconciled: bool, merged_head_count: u32 },
    /// Server reported `FAILED_PRECONDITION` (e.g. cap > 256 heads / 100k edges / 200k steps),
    /// `UNIMPLEMENTED`, or `ABORTED` (CAS contention under high concurrent writers); caller
    /// falls back to lock-free local `jj-lib` 3-way view merge + additive `UpdateOpHeads`.
    FallbackToLocal { code: Code, message: String },
}

/// Pure status classifier: `FAILED_PRECONDITION`, `UNIMPLEMENTED`, and `ABORTED` (server-side CAS
/// contention) trigger local `jj-lib` merge fallback, while `PERMISSION_DENIED` (kill switch /
/// ACL), `UNAUTHENTICATED`, and other failures propagate verbatim.
pub fn classify_reconcile_result(
    res: Result<ReconcileOpHeadsResponse, Status>,
) -> Result<ReconcileAttempt, Status> {
    match res {
        Ok(resp) => {
            if resp.op_head_id.len() != OPERATION_ID_LENGTH {
                return Err(Status::internal(format!(
                    "ReconcileOpHeads returned op_head_id len {}, expected {OPERATION_ID_LENGTH}",
                    resp.op_head_id.len()
                )));
            }
            Ok(ReconcileAttempt::ServerReconciled {
                op_head_id: OperationId::from_bytes(&resp.op_head_id),
                reconciled: resp.reconciled,
                merged_head_count: resp.merged_head_count,
            })
        }
        Err(status)
            if matches!(
                status.code(),
                Code::FailedPrecondition | Code::Unimplemented | Code::Aborted
            ) =>
        {
            Ok(ReconcileAttempt::FallbackToLocal {
                code: status.code(),
                message: status.message().to_string(),
            })
        }
        Err(status) => Err(status),
    }
}

pub struct JjServerOpHeadsStore {
    project_id: String,
    repo_id: String,
    rpc: JjServerRpcClients,
    /// Tracks whether the previous pure `get_op_heads()` observed `> 1` heads so
    /// `jj_lib::op_heads_store::resolve_op_heads()`'s `lock()` triggers server-side
    /// `ReconcileOpHeads` without adding an extra RPC on ordinary single-head commits.
    observed_multi_head: AtomicBool,
}

impl Debug for JjServerOpHeadsStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JjServerOpHeadsStore")
            .field("project_id", &self.project_id)
            .field("repo_id", &self.repo_id)
            .finish()
    }
}

impl JjServerOpHeadsStore {
    pub fn from_config(cfg: &JjRepoConfig) -> anyhow::Result<Self> {
        cfg.validate()?;
        let rpc = JjServerRpcClients::from_config(cfg)?;
        Ok(Self {
            project_id: cfg.project_id.clone(),
            repo_id: cfg.repo_id.clone(),
            rpc,
            observed_multi_head: AtomicBool::new(false),
        })
    }

    pub fn init(
        _settings: &UserSettings,
        _store_path: &Path,
        _root_op_id: &OperationId,
        cfg: &JjRepoConfig,
    ) -> Result<Self, BackendInitError> {
        // Intentionally does NOT overwrite remote `cc_op_heads` so initializing a `jj` workspace
        // against an existing shared repository preserves all live operations.
        Self::from_config(cfg).map_err(|e| BackendInitError(e.into_boxed_dyn_error()))
    }

    pub fn load(_settings: &UserSettings, store_path: &Path) -> Result<Self, BackendLoadError> {
        let cfg = JjRepoConfig::load_for_store_dir(store_path)
            .map_err(|e| BackendLoadError(e.into_boxed_dyn_error()))?;
        Self::from_config(&cfg).map_err(|e| BackendLoadError(e.into_boxed_dyn_error()))
    }

    /// Invokes server-side CAS-guarded `StoreExt::ReconcileOpHeads` with bounded jittered retries
    /// on `Code::Unavailable` / `Code::Aborted`, classifying `FAILED_PRECONDITION`,
    /// `UNIMPLEMENTED`, or exhausted `ABORTED` as lock-free local `jj-lib` fallback.
    pub async fn try_server_reconcile(&self) -> Result<ReconcileAttempt, Status> {
        let rpc = self.rpc.clone();
        let project_id = self.project_id.clone();
        let repo_id = self.repo_id.clone();
        let res = run_on_tokio(async move {
            let last_gen = AtomicU64::new(rpc.channel_generation());
            retry_unavailable_or_aborted_with(
                || {
                    last_gen.store(rpc.channel_generation(), Ordering::Relaxed);
                    let mut cli = rpc.store_ext();
                    let req = ReconcileOpHeadsRequest {
                        project_id: project_id.clone(),
                        repo_id: repo_id.clone(),
                    };
                    async move { cli.reconcile_op_heads(req).await.map(|r| r.into_inner()) }
                },
                RECONCILE_ABORTED_MAX_RETRIES,
                || {
                    rpc.reconnect_if_stale(last_gen.load(Ordering::Relaxed));
                },
                tokio::time::sleep,
            )
            .await
        })
        .await;
        classify_reconcile_result(res)
    }
}

#[async_trait]
impl OpHeadsStore for JjServerOpHeadsStore {
    fn name(&self) -> &str {
        JJSERVER_STORE_TYPE
    }

    async fn update_op_heads(
        &self,
        old_ids: &[OperationId],
        new_id: &OperationId,
    ) -> Result<(), OpHeadsStoreError> {
        self.observed_multi_head.store(false, Ordering::Release);
        let old_vec: Vec<Vec<u8>> = old_ids.iter().map(|id| id.as_bytes().to_vec()).collect();
        let new_vec = new_id.as_bytes().to_vec();
        let rpc = self.rpc.clone();
        let repo_id = self.repo_id.clone();

        run_on_tokio(async move {
            let last_gen = AtomicU64::new(rpc.channel_generation());
            retry_unavailable_or_aborted_with(
                || {
                    last_gen.store(rpc.channel_generation(), Ordering::Relaxed);
                    let mut cli = rpc.op_store();
                    let req = UpdateOpHeadsRequest {
                        repo_id: repo_id.clone(),
                        old_op_head_ids: old_vec.clone(),
                        new_op_head_id: new_vec.clone(),
                    };
                    async move { cli.update_op_heads(req).await.map(|r| r.into_inner()) }
                },
                UPDATE_OP_HEADS_ABORTED_MAX_RETRIES,
                || {
                    rpc.reconnect_if_stale(last_gen.load(Ordering::Relaxed));
                },
                tokio::time::sleep,
            )
            .await
        })
        .await
        .map_err(|e| OpHeadsStoreError::Write { new_op_id: new_id.clone(), source: Box::new(e) })?;
        Ok(())
    }

    async fn get_op_heads(&self) -> Result<Vec<OperationId>, OpHeadsStoreError> {
        let rpc = self.rpc.clone();
        let repo_id = self.repo_id.clone();
        let resp = run_on_tokio(async move {
            rpc.retry_transient(|| {
                let mut cli = rpc.op_store();
                let req = GetOpHeadsRequest { repo_id: repo_id.clone() };
                async move { cli.get_op_heads(req).await.map(|r| r.into_inner()) }
            })
            .await
        })
        .await
        .map_err(|e| OpHeadsStoreError::Read(Box::new(e)))?;

        if resp.op_head_ids.is_empty() {
            self.observed_multi_head.store(false, Ordering::Release);
            return Ok(vec![OperationId::from_bytes(&ROOT_OPERATION_ID_BYTES)]);
        }

        let mut heads = Vec::with_capacity(resp.op_head_ids.len());
        for raw in resp.op_head_ids {
            if raw.len() != OPERATION_ID_LENGTH {
                return Err(OpHeadsStoreError::Read(
                    format!(
                        "GetOpHeads returned op_id len {}, expected {OPERATION_ID_LENGTH}",
                        raw.len()
                    )
                    .into(),
                ));
            }
            heads.push(OperationId::from_bytes(&raw));
        }
        self.observed_multi_head.store(heads.len() > 1, Ordering::Release);
        Ok(heads)
    }

    async fn lock(&self) -> Result<Box<dyn OpHeadsStoreLock + '_>, OpHeadsStoreError> {
        if self.observed_multi_head.swap(false, Ordering::AcqRel) {
            match self.try_server_reconcile().await {
                Ok(ReconcileAttempt::ServerReconciled {
                    op_head_id,
                    reconciled,
                    merged_head_count,
                }) => {
                    debug!(
                        repo_id = %self.repo_id,
                        op_head = %op_head_id.hex(),
                        reconciled,
                        merged_head_count,
                        "server ReconcileOpHeads completed"
                    );
                }
                Ok(ReconcileAttempt::FallbackToLocal { code, message }) => {
                    debug!(
                        repo_id = %self.repo_id,
                        code = ?code,
                        reason = %message,
                        "falling back to local jj-lib op-head reconciliation"
                    );
                }
                Err(status) => {
                    return Err(OpHeadsStoreError::Lock(Box::new(status)));
                }
            }
        }
        Ok(Box::new(NoOpHeadsLock))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classify_reconcile_falls_back_on_failed_precondition_unimplemented_and_aborted() {
        let fp = classify_reconcile_result(Err(Status::failed_precondition(
            "op head count 300 exceeds cap 256",
        )))
        .unwrap();
        assert!(matches!(
            fp,
            ReconcileAttempt::FallbackToLocal { code: Code::FailedPrecondition, .. }
        ));

        let unimpl = classify_reconcile_result(Err(Status::unimplemented("no StoreExt"))).unwrap();
        assert!(matches!(
            unimpl,
            ReconcileAttempt::FallbackToLocal { code: Code::Unimplemented, .. }
        ));

        let aborted = classify_reconcile_result(Err(Status::aborted(
            "reconcile_op_heads lost CAS race after 3 attempts",
        )))
        .unwrap();
        assert!(matches!(aborted, ReconcileAttempt::FallbackToLocal { code: Code::Aborted, .. }));
    }

    #[test]
    fn classify_reconcile_propagates_permission_denied_unauthenticated_and_bad_len() {
        let perm =
            classify_reconcile_result(Err(Status::permission_denied("blocked by kill switch")))
                .unwrap_err();
        assert_eq!(perm.code(), Code::PermissionDenied);

        let unauth =
            classify_reconcile_result(Err(Status::unauthenticated("missing token"))).unwrap_err();
        assert_eq!(unauth.code(), Code::Unauthenticated);

        let bad_len = classify_reconcile_result(Ok(ReconcileOpHeadsResponse {
            op_head_id: vec![0xaa; 4],
            reconciled: true,
            merged_head_count: 2,
        }))
        .unwrap_err();
        assert_eq!(bad_len.code(), Code::Internal);
    }

    #[test]
    fn classify_reconcile_accepts_valid_16_byte_head() {
        let ok = classify_reconcile_result(Ok(ReconcileOpHeadsResponse {
            op_head_id: vec![0x42; OPERATION_ID_LENGTH],
            reconciled: true,
            merged_head_count: 3,
        }))
        .unwrap();
        assert_eq!(
            ok,
            ReconcileAttempt::ServerReconciled {
                op_head_id: OperationId::from_bytes(&[0x42; OPERATION_ID_LENGTH]),
                reconciled: true,
                merged_head_count: 3,
            }
        );
    }

    #[test]
    fn jitter_backoff_bounds_are_monotone_and_clamped() {
        assert_eq!(jitter_backoff_with_sample(0, 25, 400, 0.0), Duration::from_millis(25));
        assert_eq!(jitter_backoff_with_sample(0, 25, 400, 1.0), Duration::from_millis(50));
        assert_eq!(jitter_backoff_with_sample(1, 25, 400, 0.0), Duration::from_millis(50));
        assert_eq!(jitter_backoff_with_sample(1, 25, 400, 1.0), Duration::from_millis(100));
        assert_eq!(jitter_backoff_with_sample(2, 25, 400, 0.5), Duration::from_millis(150));
        assert_eq!(jitter_backoff_with_sample(9, 25, 400, 1.0), Duration::from_millis(400));
        assert_eq!(jitter_backoff_with_sample(0, 25, 400, f64::NAN), Duration::from_millis(25));
    }

    #[tokio::test]
    async fn retry_reconcile_succeeds_after_transient_aborted() {
        let mut calls = 0u32;
        let mut sleeps = Vec::new();
        let res = retry_unavailable_or_aborted_with(
            || {
                calls += 1;
                let n = calls;
                async move {
                    if n <= 2 {
                        Err(Status::aborted(format!("CAS conflict #{n}")))
                    } else {
                        Ok(ReconcileOpHeadsResponse {
                            op_head_id: vec![0x77; OPERATION_ID_LENGTH],
                            reconciled: true,
                            merged_head_count: 32,
                        })
                    }
                }
            },
            RECONCILE_ABORTED_MAX_RETRIES,
            || {},
            |d| {
                sleeps.push(d);
                async {}
            },
        )
        .await;

        assert_eq!(calls, 3);
        assert_eq!(sleeps.len(), 2);
        assert!(sleeps[0] >= Duration::from_millis(25) && sleeps[0] <= Duration::from_millis(50));
        assert!(sleeps[1] >= Duration::from_millis(50) && sleeps[1] <= Duration::from_millis(100));
        assert_eq!(
            classify_reconcile_result(res).unwrap(),
            ReconcileAttempt::ServerReconciled {
                op_head_id: OperationId::from_bytes(&[0x77; OPERATION_ID_LENGTH]),
                reconciled: true,
                merged_head_count: 32,
            }
        );
    }

    #[tokio::test]
    async fn retry_reconcile_falls_back_after_exhausting_aborted_retries() {
        let mut calls = 0u32;
        let mut sleeps = Vec::new();
        let res: Result<ReconcileOpHeadsResponse, Status> = retry_unavailable_or_aborted_with(
            || {
                calls += 1;
                async { Err(Status::aborted("CAS race exhausted")) }
            },
            RECONCILE_ABORTED_MAX_RETRIES,
            || {},
            |d| {
                sleeps.push(d);
                async {}
            },
        )
        .await;

        assert_eq!(calls, 1 + RECONCILE_ABORTED_MAX_RETRIES);
        assert_eq!(sleeps.len(), RECONCILE_ABORTED_MAX_RETRIES as usize);
        let attempt = classify_reconcile_result(res).unwrap();
        assert!(matches!(
            attempt,
            ReconcileAttempt::FallbackToLocal { code: Code::Aborted, .. }
        ));
    }

    #[tokio::test]
    async fn retry_reconcile_does_not_retry_permission_denied_or_failed_precondition() {
        let mut perm_calls = 0u32;
        let perm_res: Result<ReconcileOpHeadsResponse, Status> = retry_unavailable_or_aborted_with(
            || {
                perm_calls += 1;
                async { Err(Status::permission_denied("kill switch")) }
            },
            RECONCILE_ABORTED_MAX_RETRIES,
            || {},
            |_| async {},
        )
        .await;
        assert_eq!(perm_calls, 1);
        assert_eq!(classify_reconcile_result(perm_res).unwrap_err().code(), Code::PermissionDenied);

        let mut fp_calls = 0u32;
        let fp_res: Result<ReconcileOpHeadsResponse, Status> = retry_unavailable_or_aborted_with(
            || {
                fp_calls += 1;
                async { Err(Status::failed_precondition("exceeds 256 heads")) }
            },
            RECONCILE_ABORTED_MAX_RETRIES,
            || {},
            |_| async {},
        )
        .await;
        assert_eq!(fp_calls, 1);
        assert!(matches!(
            classify_reconcile_result(fp_res).unwrap(),
            ReconcileAttempt::FallbackToLocal { code: Code::FailedPrecondition, .. }
        ));
    }
}
