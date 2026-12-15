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

//! Durable, non-blocking write journal tracking mutated repository-relative paths
//! for the background `Workspaces::WriteChanges` uploader.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

#[derive(Debug, Serialize, Deserialize)]
struct JournalLine {
    gen: u64,
    path: String,
}

#[derive(Debug, Serialize, Deserialize, Default)]
struct UploaderPersistedState {
    applied_seq: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct JournalSnapshot {
    pub applied_seq: i64,
    pub pending_paths: usize,
    pub mutation_gen: u64,
    pub flushed_gen: u64,
    pub total_recorded: u64,
    pub total_uploaded_entries: u64,
    pub total_uploaded_batches: u64,
    pub uploader_connected: bool,
    pub last_upload_error: Option<String>,
}

struct JournalInner {
    mutation_counter: u64,
    flushed_gen: u64,
    applied_seq: i64,
    dirty: BTreeMap<String, u64>,
    journal_file: Option<File>,
    total_recorded: u64,
    total_uploaded_entries: u64,
    total_uploaded_batches: u64,
    uploader_connected: bool,
    last_upload_error: Option<String>,
}

/// Thread-safe, strictly local write journal shared between synchronous FUSE write callbacks
/// and the asynchronous background uploader task.
pub struct WriteJournal {
    journal_path: PathBuf,
    state_path: PathBuf,
    inner: Mutex<JournalInner>,
    dirty_notify: Notify,
    flush_request_notify: Notify,
    flush_done_notify: Notify,
}

impl WriteJournal {
    pub fn open(state_dir: &Path, initial_seq: i64) -> Result<Arc<Self>> {
        fs::create_dir_all(state_dir)
            .with_context(|| format!("create VFS state dir {}", state_dir.display()))?;
        let journal_path = state_dir.join("write_journal.jsonl");
        let state_path = state_dir.join("uploader_state.json");

        let persisted_seq = fs::read_to_string(&state_path)
            .ok()
            .and_then(|s| serde_json::from_str::<UploaderPersistedState>(&s).ok())
            .map(|st| st.applied_seq)
            .unwrap_or(0);
        let applied_seq = initial_seq.max(persisted_seq);

        let mut dirty = BTreeMap::new();
        let mut max_gen = 0u64;
        if journal_path.is_file() {
            if let Ok(f) = File::open(&journal_path) {
                for line in BufReader::new(f).lines().map_while(Result::ok) {
                    if let Ok(rec) = serde_json::from_str::<JournalLine>(&line) {
                        if !rec.path.is_empty() {
                            max_gen = max_gen.max(rec.gen);
                            dirty.insert(rec.path, rec.gen);
                        }
                    }
                }
            }
        }

        let journal_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&journal_path)
            .with_context(|| format!("open write journal {}", journal_path.display()))?;

        let flushed_gen = if dirty.is_empty() { max_gen } else { 0 };
        Ok(Arc::new(Self {
            journal_path,
            state_path,
            inner: Mutex::new(JournalInner {
                mutation_counter: max_gen,
                flushed_gen,
                applied_seq,
                dirty,
                journal_file: Some(journal_file),
                total_recorded: 0,
                total_uploaded_entries: 0,
                total_uploaded_batches: 0,
                uploader_connected: true,
                last_upload_error: None,
            }),
            dirty_notify: Notify::new(),
            flush_request_notify: Notify::new(),
            flush_done_notify: Notify::new(),
        }))
    }

    /// Records a mutation to `rel_path` purely locally (never touches network, never blocks).
    pub fn record_path(&self, rel_path: &str) -> u64 {
        let normalized = rel_path.trim_matches('/');
        if normalized.is_empty() {
            return self.current_gen();
        }
        let gen = {
            let mut guard = self.inner.lock();
            guard.mutation_counter += 1;
            let gen = guard.mutation_counter;
            guard.total_recorded += 1;
            let was_dirty = guard.dirty.contains_key(normalized);
            guard.dirty.insert(normalized.to_string(), gen);
            // Append to the durable JSONL journal only when transitioning clean -> dirty so
            // tight streaming FUSE writes don't amplify disk appends while staying crash-safe.
            if !was_dirty {
                if let Some(ref mut file) = guard.journal_file {
                    if let Ok(line) = serde_json::to_string(&JournalLine {
                        gen,
                        path: normalized.to_string(),
                    }) {
                        let _ = writeln!(file, "{line}");
                    }
                }
            }
            gen
        };
        self.dirty_notify.notify_one();
        gen
    }

    pub fn record_paths<I, S>(&self, paths: I) -> u64
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut last = self.current_gen();
        for p in paths {
            last = self.record_path(p.as_ref());
        }
        last
    }

    pub fn current_gen(&self) -> u64 {
        self.inner.lock().mutation_counter
    }

    pub fn applied_seq(&self) -> i64 {
        self.inner.lock().applied_seq
    }

    pub fn is_dirty(&self, rel_path: &str) -> bool {
        let normalized = rel_path.trim_matches('/');
        self.inner.lock().dirty.contains_key(normalized)
    }

    pub fn snapshot(&self) -> JournalSnapshot {
        let g = self.inner.lock();
        JournalSnapshot {
            applied_seq: g.applied_seq,
            pending_paths: g.dirty.len(),
            mutation_gen: g.mutation_counter,
            flushed_gen: g.flushed_gen,
            total_recorded: g.total_recorded,
            total_uploaded_entries: g.total_uploaded_entries,
            total_uploaded_batches: g.total_uploaded_batches,
            uploader_connected: g.uploader_connected,
            last_upload_error: g.last_upload_error.clone(),
        }
    }

    /// Takes up to `max_paths` dirty paths and their generation numbers for upload.
    pub fn snapshot_dirty(&self, max_paths: usize) -> Vec<(String, u64)> {
        let g = self.inner.lock();
        g.dirty
            .iter()
            .take(max_paths)
            .map(|(p, &gen)| (p.clone(), gen))
            .collect()
    }

    /// Marks `uploaded` paths as acked through `new_applied_seq`. Any path modified again while
    /// the RPC was in flight keeps its newer generation in `dirty`.
    pub fn mark_uploaded(&self, uploaded: &[(String, u64)], new_applied_seq: i64) {
        let persist_seq = {
            let mut g = self.inner.lock();
            if new_applied_seq > g.applied_seq {
                g.applied_seq = new_applied_seq;
            }
            g.total_uploaded_batches += 1;
            g.total_uploaded_entries += uploaded.len() as u64;
            g.uploader_connected = true;
            g.last_upload_error = None;

            for (path, gen) in uploaded {
                if g.dirty.get(path) == Some(gen) {
                    g.dirty.remove(path);
                }
            }
            if g.dirty.is_empty() {
                g.flushed_gen = g.mutation_counter;
                // Compact the durable journal file once fully drained.
                g.journal_file = None;
                if let Ok(f) = OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(true)
                    .open(&self.journal_path)
                {
                    g.journal_file = Some(f);
                }
            }
            g.applied_seq
        };

        let tmp_state = self.state_path.with_extension("json.tmp");
        if let Ok(bytes) = serde_json::to_vec(&UploaderPersistedState {
            applied_seq: persist_seq,
        }) {
            if fs::write(&tmp_state, bytes).is_ok() {
                let _ = fs::rename(&tmp_state, &self.state_path);
            }
        }
        self.flush_done_notify.notify_waiters();
    }

    /// Marks paths that turned out to be no-op (e.g. ignored or empty dir) as settled without
    /// advancing `applied_seq`.
    pub fn drop_settled(&self, settled: &[(String, u64)]) {
        let mut g = self.inner.lock();
        for (path, gen) in settled {
            if g.dirty.get(path) == Some(gen) {
                g.dirty.remove(path);
            }
        }
        if g.dirty.is_empty() {
            g.flushed_gen = g.mutation_counter;
            g.journal_file = None;
            if let Ok(f) = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&self.journal_path)
            {
                g.journal_file = Some(f);
            }
            drop(g);
            self.flush_done_notify.notify_waiters();
        }
    }

    /// Clears all pending dirty paths from the write journal and truncates the on-disk journal
    /// file (used by `clear_dirty` and `swap_base(clear_dirty: true)`).
    pub fn clear_dirty(&self) {
        {
            let mut g = self.inner.lock();
            g.dirty.clear();
            g.flushed_gen = g.mutation_counter;
            g.journal_file = None;
            if let Ok(f) = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&self.journal_path)
            {
                g.journal_file = Some(f);
            }
        }
        self.flush_done_notify.notify_waiters();
    }

    pub fn record_upload_error(&self, err: String) {
        let mut g = self.inner.lock();
        g.uploader_connected = false;
        g.last_upload_error = Some(err);
    }

    /// Waits for either new dirty writes or an explicit flush wakeup.
    pub async fn wait_for_work(&self) {
        tokio::select! {
            _ = self.dirty_notify.notified() => {}
            _ = self.flush_request_notify.notified() => {}
        }
    }

    pub async fn wait_for_flush_request(&self) {
        self.flush_request_notify.notified().await;
    }

    /// Triggers an immediate upload cycle and waits until all mutations up to the current
    /// generation are durably stored on `jj-server`, returning the resulting `applied_seq`.
    pub async fn flush(&self, timeout: Duration) -> Result<i64> {
        let target_gen = self.current_gen();
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.flush_done_notify.notified();
            {
                let g = self.inner.lock();
                let all_acked = g.dirty.values().all(|&gen| gen > target_gen);
                if all_acked {
                    return Ok(g.applied_seq);
                }
            }
            self.flush_request_notify.notify_one();
            let now = tokio::time::Instant::now();
            if now >= deadline {
                let snap = self.snapshot();
                bail!(
                    "flush timed out after {:?} ({} pending paths, last_error={:?})",
                    timeout,
                    snap.pending_paths,
                    snap.last_upload_error
                );
            }
            let remaining = (deadline - now).min(Duration::from_millis(250));
            let _ = tokio::time::timeout(remaining, notified).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn journal_deduplicates_persists_and_preserves_concurrent_mutations() {
        let tmp = tempfile::Builder::new().prefix("jj-vfs-jnl-").tempdir().unwrap();
        let j = WriteJournal::open(tmp.path(), 0).unwrap();
        let g1 = j.record_path("a.txt");
        let g2 = j.record_path("a.txt");
        let g3 = j.record_path("b.txt");
        assert!(g2 > g1 && g3 > g2);

        let batch = j.snapshot_dirty(10);
        assert_eq!(batch, vec![("a.txt".into(), g2), ("b.txt".into(), g3)]);

        // Concurrent mutation on a.txt while batch is in flight.
        let g4 = j.record_path("a.txt");
        j.mark_uploaded(&batch, 2);
        assert_eq!(j.applied_seq(), 2);
        // b.txt was cleared; a.txt stayed dirty because gen advanced to g4.
        assert!(!j.is_dirty("b.txt"));
        assert!(j.is_dirty("a.txt"));
        assert_eq!(j.snapshot_dirty(10), vec![("a.txt".into(), g4)]);

        j.mark_uploaded(&[("a.txt".into(), g4)], 3);
        assert!(!j.is_dirty("a.txt"));
        assert_eq!(j.applied_seq(), 3);

        // Reopen recovers applied_seq.
        let j2 = WriteJournal::open(tmp.path(), 0).unwrap();
        assert_eq!(j2.applied_seq(), 3);

        // clear_dirty drains pending paths and compacts the durable journal file.
        j2.record_path("c.txt");
        assert!(j2.is_dirty("c.txt"));
        j2.clear_dirty();
        assert!(!j2.is_dirty("c.txt"));
        assert_eq!(j2.snapshot().pending_paths, 0);
        let j3 = WriteJournal::open(tmp.path(), 0).unwrap();
        assert_eq!(j3.snapshot().pending_paths, 0);
    }
}
