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

//! Dedicated async background uploader task draining `WriteJournal` mutations into sequenced
//! `Workspaces::WriteChanges` RPCs with exponential backoff on server outage.
//!
//! Runs completely outside FUSE callbacks so FUSE writes NEVER block on network I/O.

use std::sync::Arc;
use std::time::Duration;

use jjserver_proto::jjserver::v1::{ChangeEntry, WriteChangesRequest};
use tokio::sync::watch;
use tracing::{debug, warn};

use crate::overlay::VfsOverlay;

const MAX_BATCH_PATHS: usize = 64;
const MAX_BATCH_BYTES: usize = 1024 * 1024;
const INITIAL_BACKOFF_MS: u64 = 50;
const MAX_BACKOFF_MS: u64 = 1_000;

/// Runs the background uploader loop until `shutdown_rx` becomes `true`.
pub async fn run_uploader(
    workspace_id: String,
    overlay: Arc<VfsOverlay>,
    debounce: Duration,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let journal = overlay.journal().clone();
    let remote = overlay.remote().clone();
    let mut backoff_ms = INITIAL_BACKOFF_MS;

    loop {
        if *shutdown_rx.borrow() {
            break;
        }

        let candidates = journal.snapshot_dirty(MAX_BATCH_PATHS);
        if candidates.is_empty() {
            tokio::select! {
                _ = journal.wait_for_work() => {}
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
            }
            continue;
        }

        // Brief debounce to coalesce rapid bursts unless a flush or shutdown arrives immediately.
        if !debounce.is_zero() {
            tokio::select! {
                _ = tokio::time::sleep(debounce) => {}
                _ = journal.wait_for_flush_request() => {}
                _ = shutdown_rx.changed() => {}
            }
        }

        // Re-snapshot after debounce to pick up latest generations for batched paths.
        let batch_paths = journal.snapshot_dirty(MAX_BATCH_PATHS);
        if batch_paths.is_empty() {
            continue;
        }

        let base_seq = journal.applied_seq() + 1;
        let mut next_seq = base_seq;
        let mut changes: Vec<ChangeEntry> = Vec::with_capacity(batch_paths.len());
        let mut included: Vec<(String, u64)> = Vec::with_capacity(batch_paths.len());
        let mut skipped: Vec<(String, u64)> = Vec::new();
        let mut batch_bytes = 0usize;

        for (path, gen) in batch_paths {
            match overlay.build_change_entry_for_path(&path, next_seq) {
                Ok(Some(entry)) => {
                    let entry_bytes = entry.content.len() + entry.path.len() + entry.symlink_target.len();
                    if !changes.is_empty() && batch_bytes + entry_bytes > MAX_BATCH_BYTES {
                        break;
                    }
                    batch_bytes += entry_bytes;
                    next_seq += 1;
                    changes.push(entry);
                    included.push((path, gen));
                }
                Ok(None) => {
                    skipped.push((path, gen));
                }
                Err(e) => {
                    warn!(path = %path, error = %e, "failed reading local upper entry for upload");
                    journal.record_upload_error(e.to_string());
                    break;
                }
            }
        }

        if !skipped.is_empty() {
            journal.drop_settled(&skipped);
        }

        if changes.is_empty() {
            continue;
        }

        let req = WriteChangesRequest {
            workspace_id: workspace_id.clone(),
            first_seq: base_seq,
            changes,
        };

        match remote.write_changes(req).await {
            Ok(resp) => {
                debug!(
                    workspace_id = %workspace_id,
                    uploaded = included.len(),
                    applied_seq = resp.applied_seq,
                    "uploaded WriteChanges batch"
                );
                journal.mark_uploaded(&included, resp.applied_seq);
                backoff_ms = INITIAL_BACKOFF_MS;
            }
            Err(status) => {
                let msg = format!("{:?}: {}", status.code(), status.message());
                warn!(
                    workspace_id = %workspace_id,
                    backoff_ms,
                    error = %msg,
                    "WriteChanges upload failed; keeping journal pending for retry"
                );
                journal.record_upload_error(msg);
                let sleep_dur = Duration::from_millis(backoff_ms);
                backoff_ms = (backoff_ms * 2).min(MAX_BACKOFF_MS);
                tokio::select! {
                    _ = tokio::time::sleep(sleep_dur) => {}
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                }
            }
        }
    }
}
