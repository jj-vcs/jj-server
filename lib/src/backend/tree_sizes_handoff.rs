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

//! File sizes from a `ReadTree` answer, handed from `read_tree` to the
//! `read_tree_file_sizes` call for the same path and tree that a file system
//! client makes after it, so that the second call needs no `ReadTree`.
//!
//! Only clients that ask for sizes pay for this: nothing is kept until the
//! first `read_tree_file_sizes` call on the backend turns the hand-off on.
//! The jj CLI never makes that call.
//!
//! # Ordering and Concurrency
//! `read_tree` puts a tree's sizes only after it fetched the tree from the
//! server and verified it, with no `.await` after the put; a staged tree, a
//! failed read or one cancelled before its answer puts nothing.
//! `read_tree_file_sizes` takes them out with no `.await` after the take: each
//! put is used at most once, and a later call asks the server again. One `std`
//! mutex guards the slot; it is taken only by `put` and `take`, never held
//! across an `.await` or a call, and no other lock is taken under it.
//! A `read_tree` racing the first `read_tree_file_sizes` call may skip
//! collecting, or leave an entry nobody takes; either costs at most one extra
//! `ReadTree`, and a leftover entry is still correct (sizes are keyed by
//! verified, content-addressed ids).
//!
//! # Bounds
//! The slot holds at most `MAX_BYTES` of keys and entries, counted by [`cost`]:
//! the oldest trees leave first, and a tree larger than the bound is not kept.
//! Sizes that are never taken (a client that has them already) leave the same
//! way. A take typically follows its put within milliseconds, so the bound
//! only has to hold the trees other threads read in between. The vector a
//! `read_tree` collects before `put` admits it, and spare vector capacity, are
//! outside the bound.

use std::collections::{HashMap, VecDeque};
use std::mem::size_of;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, PoisonError};

use jj_lib::backend::{FileId, TreeId};
use jj_lib::object_id::ObjectId as _;
use jj_lib::repo_path::{RepoPath, RepoPathBuf};

/// The file entries of one tree: each file's id and the size the server stored
/// with it, if any.
pub(super) type FileSizes = Vec<(FileId, Option<u64>)>;

/// Bytes of keys and entries kept, across trees, as [`cost`] counts them:
/// about 30,000 files with 20-byte ids, so one very large directory still
/// fits.
const MAX_BYTES: usize = 2 << 20;

type Key = (RepoPathBuf, TreeId);

#[derive(Debug)]
pub(super) struct TreeSizesHandoff {
    max_bytes: usize,
    /// Set by the first `read_tree_file_sizes` call; until then nothing is
    /// kept.
    on: AtomicBool,
    slot: Mutex<Slot>,
}

#[derive(Debug, Default)]
struct Slot {
    trees: HashMap<Key, FileSizes>,
    /// Keys of `trees`, oldest first.
    order: VecDeque<Key>,
    /// Sum of [`cost`] over `trees`.
    bytes: usize,
}

/// What a tree counts against the bound: its key twice (in `trees` and
/// `order`) and its file entries, inline parts and heap bytes. Allocator
/// rounding and the spare capacity of the map and the queue are not counted;
/// the number of trees is at most `MAX_BYTES / (2 * size_of::<Key>())`.
fn cost(key: &Key, sizes: &FileSizes) -> usize {
    let (path, id) = key;
    let key_bytes = size_of::<Key>() + path.as_internal_file_string().len() + id.as_bytes().len();
    let entry_bytes: usize = sizes
        .iter()
        .map(|(file_id, _)| size_of::<(FileId, Option<u64>)>() + file_id.as_bytes().len())
        .sum();
    2 * key_bytes + entry_bytes
}

impl Default for TreeSizesHandoff {
    fn default() -> Self {
        Self::with_max_bytes(MAX_BYTES)
    }
}

impl TreeSizesHandoff {
    fn with_max_bytes(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            on: AtomicBool::new(false),
            slot: Mutex::default(),
        }
    }

    /// Turns the hand-off on: from now on `put` keeps sizes.
    pub(super) fn turn_on(&self) {
        self.on.store(true, Ordering::Relaxed);
    }

    /// Whether `put` keeps sizes; when not, callers need not collect them.
    pub(super) fn is_on(&self) -> bool {
        self.on.load(Ordering::Relaxed)
    }

    /// Keeps the sizes of tree `id` at `path`, as the newest, replacing any
    /// kept for it before. Does nothing until the hand-off is turned on.
    pub(super) fn put(&self, path: &RepoPath, id: &TreeId, sizes: FileSizes) {
        if !self.is_on() {
            return;
        }
        let key = (path.to_owned(), id.clone());
        let new_cost = cost(&key, &sizes);
        // The slot is consistent between statements, so a poisoned lock is
        // still usable.
        let mut slot = self.slot.lock().unwrap_or_else(PoisonError::into_inner);
        slot.remove(&key);
        if new_cost > self.max_bytes {
            return;
        }
        while slot.bytes + new_cost > self.max_bytes {
            let Some(oldest) = slot.order.pop_front() else {
                break;
            };
            if let Some(old) = slot.trees.remove(&oldest) {
                slot.bytes -= cost(&oldest, &old);
            }
        }
        slot.bytes += new_cost;
        slot.order.push_back(key.clone());
        slot.trees.insert(key, sizes);
    }

    /// Takes out the sizes kept for tree `id` at `path`, if any.
    pub(super) fn take(&self, path: &RepoPath, id: &TreeId) -> Option<FileSizes> {
        let key = (path.to_owned(), id.clone());
        let mut slot = self.slot.lock().unwrap_or_else(PoisonError::into_inner);
        slot.remove(&key)
    }
}

impl Slot {
    fn remove(&mut self, key: &Key) -> Option<FileSizes> {
        let sizes = self.trees.remove(key)?;
        self.bytes -= cost(key, &sizes);
        // Usually the newest: sizes are asked for right after the read.
        if let Some(position) = self.order.iter().rposition(|k| k == key) {
            self.order.remove(position);
        }
        Some(sizes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sizes(n: usize) -> FileSizes {
        (0..n)
            .map(|i| (FileId::new(vec![i as u8; 20]), Some(i as u64)))
            .collect()
    }

    fn tree(i: u8) -> TreeId {
        TreeId::new(vec![i; 20])
    }

    /// What a tree of `n` files at the root counts against the bound.
    fn cost_of(n: usize) -> usize {
        cost(&(RepoPathBuf::root(), tree(0)), &sizes(n))
    }

    /// A hand-off that is on, bounded at `max_bytes`.
    fn on(max_bytes: usize) -> TreeSizesHandoff {
        let handoff = TreeSizesHandoff::with_max_bytes(max_bytes);
        handoff.turn_on();
        handoff
    }

    #[test]
    fn test_a_trees_key_counts_twice() {
        // Once in `trees` and once in `order`.
        assert_eq!(cost_of(0), 2 * (size_of::<Key>() + 20));
    }

    #[test]
    fn test_nothing_is_kept_until_the_handoff_is_on() {
        let handoff = TreeSizesHandoff::default();
        handoff.put(RepoPath::root(), &tree(1), sizes(2));
        assert_eq!(handoff.take(RepoPath::root(), &tree(1)), None);
        assert!(handoff.slot.lock().unwrap().trees.is_empty());
    }

    #[test]
    fn test_sizes_are_taken_once() {
        let handoff = on(MAX_BYTES);
        handoff.put(RepoPath::root(), &tree(1), sizes(2));
        assert_eq!(handoff.take(RepoPath::root(), &tree(1)), Some(sizes(2)));
        assert_eq!(handoff.take(RepoPath::root(), &tree(1)), None);
    }

    #[test]
    fn test_sizes_are_kept_per_path() {
        let handoff = on(MAX_BYTES);
        let other = RepoPath::from_internal_string("a").unwrap();
        handoff.put(RepoPath::root(), &tree(1), sizes(2));
        assert_eq!(handoff.take(other, &tree(1)), None);
        assert_eq!(handoff.take(RepoPath::root(), &tree(1)), Some(sizes(2)));
    }

    #[test]
    fn test_the_oldest_trees_leave_first() {
        let handoff = on(3 * cost_of(2) - 1);
        handoff.put(RepoPath::root(), &tree(1), sizes(2));
        handoff.put(RepoPath::root(), &tree(2), sizes(2));
        handoff.put(RepoPath::root(), &tree(3), sizes(2));
        assert_eq!(handoff.take(RepoPath::root(), &tree(1)), None);
        assert_eq!(handoff.take(RepoPath::root(), &tree(2)), Some(sizes(2)));
        assert_eq!(handoff.take(RepoPath::root(), &tree(3)), Some(sizes(2)));
        assert_eq!(handoff.slot.lock().unwrap().bytes, 0);
    }

    #[test]
    fn test_trees_without_files_count_against_the_bound() {
        let handoff = on(2 * cost_of(0));
        for i in 0..3 {
            handoff.put(RepoPath::root(), &tree(i), sizes(0));
        }
        assert_eq!(handoff.take(RepoPath::root(), &tree(0)), None);
        assert_eq!(handoff.slot.lock().unwrap().trees.len(), 2);
    }

    #[test]
    fn test_a_long_path_counts_against_the_bound() {
        // Room for two trees at the root, and for one at an 81-byte path, but
        // not for both.
        let handoff = on(2 * cost_of(1) + 1);
        let long = "d/".repeat(40) + "f";
        let long = RepoPath::from_internal_string(&long).unwrap();
        handoff.put(RepoPath::root(), &tree(1), sizes(1));
        handoff.put(long, &tree(2), sizes(1));
        assert_eq!(handoff.take(RepoPath::root(), &tree(1)), None);
        assert_eq!(handoff.take(long, &tree(2)), Some(sizes(1)));
    }

    #[test]
    fn test_a_tree_over_the_bound_is_not_kept() {
        let handoff = on(cost_of(3));
        handoff.put(RepoPath::root(), &tree(1), sizes(2));
        handoff.put(RepoPath::root(), &tree(2), sizes(4));
        assert_eq!(handoff.take(RepoPath::root(), &tree(2)), None);
        // Nothing was evicted for it.
        assert_eq!(handoff.take(RepoPath::root(), &tree(1)), Some(sizes(2)));
    }

    #[test]
    fn test_a_second_put_replaces_the_first() {
        let handoff = on(cost_of(3));
        handoff.put(RepoPath::root(), &tree(1), sizes(2));
        handoff.put(RepoPath::root(), &tree(1), sizes(3));
        let slot = handoff.slot.lock().unwrap();
        assert_eq!((slot.bytes, slot.order.len()), (cost_of(3), 1));
    }
}
