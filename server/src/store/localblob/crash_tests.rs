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

//! Crash test for `LocalFsBlobStore`: a writer process is killed with SIGKILL in the middle of
//! its writes, and the store is checked after each kill.
//!
//! The writer is this test binary, run again on the ignored `crash_writer` test with
//! `CRASH_ROOT_ENV` set. It writes blobs of up to 3 MiB one after another, switching between
//! `put_blob` and `put_blob_from_file` every four blobs, until it is killed.
//!
//! A kill exposes a non-atomic write only when it lands inside the write calls; one in the
//! final `fsync` leaves complete data in the page cache. So the writer sets a test-only hook
//! that pauses `put_blob_from_file` for `MID_COPY_PAUSE` after the first 64 KiB chunk of a
//! copy, even rounds kill as soon as a file is partly written, and the test runs more rounds
//! until one such kill left a partly written file. This catches `put_blob_from_file` writing
//! straight to the blob path; `put_blob` writes with one `write_all`, which a kill rarely
//! interrupts. Power loss, which can drop unsynced data, is not simulated.
//!
//! Each round keeps only the last blob its writer stored and deletes the others once they are
//! verified, and the final check deletes each blob it stores anew, so the store holds at most
//! one round's blobs (16 of up to 3 MiB each) plus one kept blob per round, which matters on
//! RAM-backed temp directories.

use std::collections::{BTreeMap, HashMap};
use std::os::unix::fs::MetadataExt as _;
use std::os::unix::process::ExitStatusExt as _;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::time::{Duration, Instant};

use bytes::Bytes;
use jj_server_common::FILE_ID_LENGTH;
use tokio::io::AsyncReadExt as _;
use tokio::process::{Child, Command};

use super::{LocalFsBlobStore, test_hooks};
use crate::store::BlobStore as _;

/// Store root for the writer process; the writer test does nothing without it.
const CRASH_ROOT_ENV: &str = "JJ_SERVER_LOCALBLOB_CRASH_ROOT";
/// Directory for the writer's `put_blob_from_file` source; the parent owns and removes it.
const CRASH_STAGING_ENV: &str = "JJ_SERVER_LOCALBLOB_CRASH_STAGING";
/// Round number; the writer's blob ids include it, so every round writes new blobs.
const CRASH_ROUND_ENV: &str = "JJ_SERVER_LOCALBLOB_CRASH_ROUND";
/// Pid of the test that starts the writer; the writer stops once that is no longer its parent.
const CRASH_PARENT_ENV: &str = "JJ_SERVER_LOCALBLOB_CRASH_PARENT";
/// Kills per run. The test adds rounds, up to `MAX_ROUNDS`, until one kill has landed inside
/// the write calls.
const MIN_ROUNDS: u8 = 16;
const MAX_ROUNDS: u8 = 64;
/// Large enough that most of the writer's time, and so most kills, fall inside a write.
/// None is a multiple of the 64 KiB copy chunk, so a partly copied file never has a blob's size.
const BLOB_SIZES: [usize; 4] = [100, 70_000, (1 << 20) + 3, (3 << 20) + 5];
/// Bounds what a writer can write (about 16 MiB): enough for every size on both write paths.
/// A writer that gets there waits to be killed.
const MAX_BLOBS_PER_WRITER: u32 = 16;
/// How long the writer's `put_blob_from_file` pauses after the first chunk of a copy, so a kill
/// sent once the file is seen partly written lands inside the copy.
const MID_COPY_PAUSE: Duration = Duration::from_millis(100);
/// How long a round waits for a partly written file before it kills anyway.
const MID_WRITE_WAIT: Duration = Duration::from_millis(500);

// `blob_id` puts the round and a 4-byte index at the start of the id.
const _: () = assert!(FILE_ID_LENGTH >= 5 && FILE_ID_LENGTH <= BLOB_SIZES[0]);

/// Id of the `index`-th blob the writer stores in `round`.
fn blob_id(round: u8, index: u32) -> Vec<u8> {
    let mut id = vec![0; FILE_ID_LENGTH];
    id[0] = round;
    id[1..5].copy_from_slice(&index.to_be_bytes());
    id
}

/// The round and index `blob_id` encoded.
fn round_and_index(id: &[u8]) -> (u8, u32) {
    (id[0], u32::from_be_bytes(id[1..5].try_into().unwrap()))
}

/// Length of the blob with `id`; `blob_content` picks its template by index.
fn blob_len(id: &[u8]) -> u64 {
    let (_, index) = round_and_index(id);
    BLOB_SIZES[index as usize % BLOB_SIZES.len()] as u64
}

/// One buffer per size in `BLOB_SIZES`; `blob_content` copies these instead of generating
/// bytes, so the writer spends its time in the store.
fn templates() -> Vec<Vec<u8>> {
    BLOB_SIZES
        .iter()
        .map(|&len| (0..len).map(|i| (i.wrapping_mul(31) >> 3) as u8).collect())
        .collect()
}

/// Content of the blob with `id`: a template whose start is overwritten with the id, so
/// every blob differs and a blob holding another blob's bytes is caught.
fn blob_content(templates: &[Vec<u8>], id: &[u8]) -> Vec<u8> {
    let (_, index) = round_and_index(id);
    let mut content = templates[index as usize % templates.len()].clone();
    content[..id.len()].copy_from_slice(id);
    content
}

/// Blob files and leftover temporary files under the store's `blobs/` directory.
struct Listing {
    blobs: HashMap<Vec<u8>, PathBuf>,
    temp_files: usize,
    /// Temporary files whose length is no blob size: the write into them was cut short.
    partial_temp_files: usize,
    /// Blob files shorter or longer than their blob: a write the store made visible too early.
    partial_blobs: usize,
}

fn list_store(root: &Path) -> Listing {
    let mut listing = Listing {
        blobs: HashMap::new(),
        temp_files: 0,
        partial_temp_files: 0,
        partial_blobs: 0,
    };
    let Ok(level_a) = std::fs::read_dir(root.join("blobs")) else {
        return listing;
    };
    for a in level_a {
        for b in std::fs::read_dir(a.unwrap().path()).unwrap() {
            for entry in std::fs::read_dir(b.unwrap().path()).unwrap() {
                let path = entry.unwrap().path();
                let name = path.file_name().unwrap().to_str().unwrap().to_owned();
                if name.starts_with(".tmp-") {
                    listing.temp_files += 1;
                    // The writer may be renaming it away; a vanished file is not partial.
                    let len = std::fs::metadata(&path).map_or(0, |m| m.len());
                    if !BLOB_SIZES.contains(&(len as usize)) && len > 0 {
                        listing.partial_temp_files += 1;
                    }
                } else {
                    let id = hex::decode(&name)
                        .unwrap_or_else(|e| panic!("unexpected file {}: {e}", path.display()));
                    let len = std::fs::metadata(&path).map_or(0, |m| m.len());
                    if len != blob_len(&id) {
                        listing.partial_blobs += 1;
                    }
                    listing.blobs.insert(id, path);
                }
            }
        }
    }
    listing
}

/// Fails the test with the writer's stderr, which holds its panic message.
async fn writer_failed(child: &mut Child, status: ExitStatus) -> ! {
    let mut stderr = String::new();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .await
        .unwrap();
    panic!("writer exited before it was killed ({status}):\n{stderr}");
}

/// Runs the writer for `round` and kills it with SIGKILL once it has stored a blob. Even
/// rounds kill as soon as a file is partly written, so the kill lands inside the write calls;
/// odd rounds kill after a varying delay, in `fsync`, between blobs or inside a copy.
///
/// Blocking calls are fine here: the test runs on a current-thread runtime with nothing else
/// to do.
async fn run_writer_until_killed(root: &Path, staging: &Path, round: u8) {
    let partial_before = list_store(root).partial_temp_files;
    // `kill_on_drop` kills the writer if the test fails before it does.
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "store::localblob::crash_tests::crash_writer",
            "--exact",
            "--ignored",
            "--nocapture",
        ])
        .env(CRASH_ROOT_ENV, root)
        .env(CRASH_STAGING_ENV, staging)
        .env(CRASH_ROUND_ENV, round.to_string())
        .env(CRASH_PARENT_ENV, std::process::id().to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(60);
    while !list_store(root).blobs.keys().any(|id| id[0] == round) {
        if let Some(status) = child.try_wait().unwrap() {
            writer_failed(&mut child, status).await;
        }
        assert!(Instant::now() < deadline, "writer stored no blob in 60 s");
        std::thread::sleep(Duration::from_millis(2));
    }
    if round.is_multiple_of(2) {
        let deadline = Instant::now() + MID_WRITE_WAIT;
        loop {
            let listing = list_store(root);
            if listing.partial_temp_files > partial_before
                || listing.partial_blobs > 0
                || Instant::now() >= deadline
            {
                break;
            }
            std::thread::sleep(Duration::from_micros(200));
        }
    } else {
        std::thread::sleep(Duration::from_millis(5 + (23 * u64::from(round)) % 120));
    }
    child.start_kill().unwrap();
    let status = child.wait().await.unwrap();
    // Any other end means the writer failed on its own.
    if status.signal() != Some(libc::SIGKILL) {
        writer_failed(&mut child, status).await;
    }
}

/// The writer process. Ignored in normal runs; `run_writer_until_killed` runs it.
#[tokio::test]
#[ignore = "run by localfs_blob_store_survives_sigkill_mid_write"]
async fn crash_writer() {
    let Some(root) = std::env::var_os(CRASH_ROOT_ENV) else {
        return;
    };
    let round: u8 = std::env::var(CRASH_ROUND_ENV).unwrap().parse().unwrap();
    let source = PathBuf::from(std::env::var_os(CRASH_STAGING_ENV).unwrap()).join("source");
    let parent: u32 = std::env::var(CRASH_PARENT_ENV).unwrap().parse().unwrap();
    test_hooks::set_pause_after_first_chunk(MID_COPY_PAUSE);
    let templates = templates();
    let store = LocalFsBlobStore::open(&root).unwrap();
    for index in 0..MAX_BLOBS_PER_WRITER {
        // Stop if the test that started this writer is gone.
        if std::os::unix::process::parent_id() != parent {
            return;
        }
        let id = blob_id(round, index);
        let content = blob_content(&templates, &id);
        // Each path gets every size: the size follows `index % 4`, the path `index / 4`.
        if (index / 4).is_multiple_of(2) {
            store.put_blob(&id, Bytes::from(content)).await.unwrap();
        } else {
            std::fs::write(&source, &content).unwrap();
            store
                .put_blob_from_file(&id, &source, content.len() as u64)
                .await
                .unwrap();
        }
    }
    while std::os::unix::process::parent_id() == parent {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn localfs_blob_store_survives_sigkill_mid_write() {
    let dir = tempfile::tempdir().unwrap();
    let root = &dir.path().join("store");
    let staging = &dir.path().join("staging");
    std::fs::create_dir(staging).unwrap();
    let templates = templates();
    let mut inodes: HashMap<Vec<u8>, u64> = HashMap::new();

    let mut rounds = 0;
    let partial_temp_files = loop {
        let round = rounds;
        run_writer_until_killed(root, staging, round).await;
        rounds += 1;

        // Reopen the store, as a restarted server would. Every blob this round's writer left
        // must be complete; writers only write their own round's ids, so earlier rounds were
        // checked already. Keep the round's last blob, noting its file to check below that
        // rewrites keep it, and delete the others.
        let store = LocalFsBlobStore::open(root).unwrap();
        let listing = list_store(root);
        let mut round_blobs: Vec<_> = listing
            .blobs
            .iter()
            .filter(|(id, _)| id[0] == round)
            .collect();
        round_blobs.sort();
        for (id, path) in &round_blobs {
            let content = store.get_blob(id).await.unwrap().unwrap();
            assert!(
                content == blob_content(&templates, id),
                "round {round}: {} holds {} bytes that are not its blob",
                path.display(),
                content.len()
            );
        }
        let ((last_id, last_path), verified) = round_blobs.split_last().unwrap();
        inodes.insert(
            last_id.to_vec(),
            std::fs::metadata(last_path).unwrap().ino(),
        );
        for (_, path) in verified {
            std::fs::remove_file(path).unwrap();
        }
        // A kill between creating a temporary file and renaming it leaves that file, which no
        // blob id maps to; a kill inside the write calls leaves it partly written. Go on until
        // some kill did, or the checks above tested little.
        if rounds == MAX_ROUNDS || (rounds >= MIN_ROUNDS && listing.partial_temp_files > 0) {
            eprintln!(
                "{rounds} kills: {} left a temporary file, {} a partly written one",
                listing.temp_files, listing.partial_temp_files
            );
            break listing.partial_temp_files;
        }
    };
    assert!(
        partial_temp_files > 0,
        "no kill in {rounds} rounds landed inside the write calls"
    );

    // After the crashes, the store accepts every blob again through both write paths, up to
    // the next one each writer would have written (usually the one it was killed on), and
    // storing a blob that is already there keeps its file: first writer wins. Only each round's
    // last blob is still there; the others are stored anew.
    let mut last_stored: BTreeMap<u8, u32> = BTreeMap::new();
    for id in list_store(root).blobs.keys() {
        let (round, index) = round_and_index(id);
        let last = last_stored.entry(round).or_default();
        *last = (*last).max(index);
    }
    assert!(
        last_stored.keys().copied().eq(0..rounds),
        "every round stores a blob"
    );
    let store = LocalFsBlobStore::open(root).unwrap();
    let source = staging.join("source");
    for (&round, &last) in &last_stored {
        for index in 0..=last + 1 {
            let id = blob_id(round, index);
            let content = blob_content(&templates, &id);
            store
                .put_blob(&id, Bytes::from(content.clone()))
                .await
                .unwrap();
            std::fs::write(&source, &content).unwrap();
            store
                .put_blob_from_file(&id, &source, content.len() as u64)
                .await
                .unwrap();
            assert!(store.get_blob(&id).await.unwrap().unwrap() == content);
        }
        // The blob kept from the crash rounds keeps its file; the ones stored anew are deleted,
        // so the store stays small here too.
        for (id, path) in list_store(root).blobs {
            match inodes.get(&id) {
                Some(&inode) => {
                    let now = std::fs::metadata(&path).unwrap().ino();
                    assert_eq!(inode, now, "{} was replaced", path.display());
                }
                None => std::fs::remove_file(&path).unwrap(),
            }
        }
    }
}
