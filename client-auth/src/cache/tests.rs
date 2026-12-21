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

//! Cache tests: directory and entry checks on real file systems, and parallel processes.

use std::os::unix::fs::PermissionsExt as _;
use std::process::Command;
use std::sync::Arc;

use super::*;
use crate::source::gcloud::GcloudSource;
use crate::source::gcloud::tests::{ACCOUNT, FakeGcloud, token_for};

const CHILD_BASE_VAR: &str = "JJ_SERVER_TOKEN_CACHE_TEST_BASE";
const CHILD_GCLOUD_VAR: &str = "JJ_SERVER_TOKEN_CACHE_TEST_GCLOUD";

/// A fresh directory on a memory-backed file system, or `None` (with a note) if the machine
/// has none we can use.
fn tmpfs_base() -> Option<tempfile::TempDir> {
    let candidates = [
        "/dev/shm".into(),
        std::env::var_os("XDG_RUNTIME_DIR").unwrap_or_default(),
    ];
    for base in candidates {
        let Ok(dir) = tempfile::tempdir_in(&base) else {
            continue;
        };
        if File::open(dir.path()).is_ok_and(|f| is_memory_backed(&f).unwrap_or(false)) {
            return Some(dir);
        }
    }
    // Standard CI runners have a tmpfs /dev/shm; never skip these checks silently there.
    assert!(
        std::env::var_os("CI").is_none() || !cfg!(target_os = "linux"),
        "no memory-backed directory on a Linux CI runner"
    );
    eprintln!("skipping: no memory-backed directory");
    None
}

/// A directory on the build's own (persistent) file system.
fn persistent_base() -> tempfile::TempDir {
    let exe = std::env::current_exe().unwrap();
    tempfile::tempdir_in(exe.parent().unwrap()).unwrap()
}

/// An independent check of the file-system type, so the code under test is not its own oracle.
fn on_tmpfs_by_statfs(path: &Path) -> bool {
    let st = rustix::fs::statfs(path).unwrap();
    #[allow(clippy::unnecessary_cast)]
    let kind = st.f_type as i64;
    kind == 0x0102_1994 || kind == 0x8584_58f6
}

fn leak(cache: TokenCache) -> &'static TokenCache {
    Box::leak(Box::new(cache))
}

fn fetched(email: &str, lifetime: u64) -> FetchedToken {
    FetchedToken::accept(token_for(email, lifetime), SystemTime::now(), None, "test").unwrap()
}

#[test]
fn the_cache_is_off_unless_the_directory_is_private_and_memory_backed() {
    let persistent = persistent_base();
    if !on_tmpfs_by_statfs(persistent.path()) {
        let err = TokenCache::open_in(persistent.path()).unwrap_err();
        assert!(err.contains("memory-backed"), "{err}");
        assert!(
            !persistent.path().join(CACHE_DIR_NAME).exists(),
            "nothing is created on persistent storage"
        );
    }
    assert!(TokenCache::open_in(Path::new("relative")).is_err());
    let Some(base) = tmpfs_base() else { return };
    let cache = TokenCache::open_in(base.path()).unwrap();
    let dir = base.path().join(CACHE_DIR_NAME);
    assert_eq!(std::fs::metadata(&dir).unwrap().mode() & 0o777, 0o700);
    drop(cache);
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o750)).unwrap();
    let err = TokenCache::open_in(base.path()).unwrap_err();
    assert!(err.contains("mode 750"), "{err}");
    // A symlink in place of the directory is refused, even to a private tmpfs directory.
    std::fs::remove_dir(&dir).unwrap();
    let target = base.path().join("elsewhere");
    std::fs::create_dir(&target).unwrap();
    std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::os::unix::fs::symlink(&target, &dir).unwrap();
    assert!(TokenCache::open_in(base.path()).is_err());
}

#[test]
fn entries_are_used_only_when_private_unlinked_and_for_the_pinned_account() {
    let Some(base) = tmpfs_base() else { return };
    let cache = TokenCache::open_in(base.path()).unwrap();
    let dir = base.path().join(CACHE_DIR_NAME);
    let key = TokenCache::key("gcloud", ACCOUNT);
    assert_eq!(key, TokenCache::key("gcloud", "Alice@Example.com"));
    assert_ne!(key, TokenCache::key("gcloud", "bob@example.com"));
    assert!(!key.contains("alice"));

    cache.write(&key, &fetched(ACCOUNT, 3600)).unwrap();
    let path = dir.join(&key);
    assert_eq!(std::fs::metadata(&path).unwrap().mode() & 0o777, 0o600);
    assert!(cache.read(&key, ACCOUNT).is_some());
    // No temporary files are left behind.
    let names: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(names.len(), 1, "{names:?}");

    // Another account's token under this key is discarded and deleted, but not by a look
    // without the lock: another process may just have replaced the entry.
    assert!(cache.peek(&key, "bob@example.com").is_err());
    assert!(path.exists());
    assert!(cache.read(&key, "bob@example.com").is_none());
    assert!(!path.exists());

    // A readable-by-others entry is discarded.
    cache.write(&key, &fetched(ACCOUNT, 3600)).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert!(cache.read(&key, ACCOUNT).is_none());
    assert!(!path.exists());

    // A hard link (two names for one file) is discarded.
    cache.write(&key, &fetched(ACCOUNT, 3600)).unwrap();
    std::fs::hard_link(&path, dir.join("other-name")).unwrap();
    assert!(cache.read(&key, ACCOUNT).is_none());
    std::fs::remove_file(dir.join("other-name")).unwrap();

    // A symlink to a valid entry is not followed.
    cache
        .write(&format!("{key}-real"), &fetched(ACCOUNT, 3600))
        .unwrap();
    std::os::unix::fs::symlink(dir.join(format!("{key}-real")), &path).unwrap();
    assert!(cache.read(&key, ACCOUNT).is_none());

    // An entry written long ago is capped at one hour after it was written, whatever its
    // token's `exp` says.
    assert!(!path.exists(), "the symlink was deleted");
    cache.write(&key, &fetched(ACCOUNT, 3 * 3600)).unwrap();
    assert!(cache.read(&key, ACCOUNT).is_some());
    File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(SystemTime::now() - std::time::Duration::from_secs(2 * 3600))
        .unwrap();
    assert!(cache.read(&key, ACCOUNT).is_none());

    // A token too close to expiry is a miss, so the caller fetches a fresh one.
    cache.write(&key, &fetched(ACCOUNT, 60)).unwrap();
    assert!(cache.read(&key, ACCOUNT).is_none());
}

#[test]
fn a_cached_source_runs_gcloud_once_and_forget_deletes_the_entry() {
    let Some(base) = tmpfs_base() else { return };
    let cache = leak(TokenCache::open_in(base.path()).unwrap());
    let fake = FakeGcloud::printing_token(&token_for(ACCOUNT, 3600));
    let source = || CachedSource::new(fake.source(), Some(cache), "gcloud", ACCOUNT.to_string());
    source().fetch().unwrap();
    source().fetch().unwrap();
    assert_eq!(fake.runs(), 1);
    source().forget();
    assert!(
        !base
            .path()
            .join(CACHE_DIR_NAME)
            .join(TokenCache::key("gcloud", ACCOUNT))
            .exists()
    );
    source().fetch().unwrap();
    assert_eq!(fake.runs(), 2);
    // A token for another account from gcloud is never written.
    fake.set_token(&token_for("bob@example.com", 3600));
    source().forget();
    assert!(source().fetch().is_err());
    assert!(
        !base
            .path()
            .join(CACHE_DIR_NAME)
            .join(TokenCache::key("gcloud", ACCOUNT))
            .exists()
    );
}

/// Runs in a child process started by the parallel test; a no-op otherwise.
#[test]
fn child_fetches_through_the_cache() {
    let (Some(base), Some(gcloud)) = (
        std::env::var_os(CHILD_BASE_VAR),
        std::env::var_os(CHILD_GCLOUD_VAR),
    ) else {
        return;
    };
    let cache = leak(TokenCache::open_in(Path::new(&base)).unwrap());
    let source = CachedSource::new(
        GcloudSource::new(Some(gcloud.into()), ACCOUNT.to_string()),
        Some(cache),
        "gcloud",
        ACCOUNT.to_string(),
    );
    let managed = Arc::new(crate::managed::ManagedToken::new(Arc::new(source)));
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    rt.block_on(managed.ensure()).unwrap();
    assert!(managed.current().is_ok());
}

#[test]
fn parallel_processes_run_gcloud_once() {
    let Some(base) = tmpfs_base() else { return };
    let fake = FakeGcloud::new("sleep 0.5\necho run >> \"$DIR/count\"\ncat \"$DIR/token\"");
    fake.set_token(&token_for(ACCOUNT, 3600));
    let exe = std::env::current_exe().unwrap();
    let children: Vec<_> = (0..6)
        .map(|_| {
            Command::new(&exe)
                .args([
                    "--exact",
                    "cache::tests::child_fetches_through_the_cache",
                    "--test-threads=1",
                ])
                .env(CHILD_BASE_VAR, base.path())
                .env(CHILD_GCLOUD_VAR, fake.path())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    for child in children {
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success() && String::from_utf8_lossy(&out.stdout).contains("1 passed"),
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }
    assert_eq!(fake.runs(), 1);
}

#[test]
fn a_held_lock_times_out_and_a_non_private_lock_file_is_replaced() {
    let Some(base) = tmpfs_base() else { return };
    let mut cache = TokenCache::open_in(base.path()).unwrap();
    cache.lock_timeout = std::time::Duration::from_millis(200);
    let cache = leak(cache);
    let key = TokenCache::key("gcloud", ACCOUNT);
    let held = cache.lock(&key).unwrap();
    // flock locks belong to the open file description, so a second open conflicts. The wait
    // runs on its own thread so that a lock that never gives up fails this test instead of
    // hanging it.
    let (tx, rx) = std::sync::mpsc::channel();
    let waiter_key = key.clone();
    std::thread::spawn(move || {
        let _ = tx.send(cache.lock(&waiter_key).map(drop));
    });
    let err = rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("the lock wait did not give up within 5 s")
        .unwrap_err();
    assert!(err.contains("too long"), "{err}");
    drop(held);
    let lock_path = base.path().join(CACHE_DIR_NAME).join(format!("{key}.lock"));
    std::fs::set_permissions(&lock_path, std::fs::Permissions::from_mode(0o644)).unwrap();
    cache.lock(&key).unwrap();
    assert_eq!(std::fs::metadata(&lock_path).unwrap().mode() & 0o777, 0o600);
}

/// A process that holds the entry's lock and never releases it, such as a stopped `jj`, does not
/// keep the others from a good cached token.
#[test]
fn a_held_lock_does_not_delay_a_cached_token() {
    let Some(base) = tmpfs_base() else { return };
    let mut cache = TokenCache::open_in(base.path()).unwrap();
    // Without the early look, the fetch gives up on the lock after this and runs gcloud.
    cache.lock_timeout = std::time::Duration::from_millis(200);
    let cache = leak(cache);
    let fake = FakeGcloud::printing_token(&token_for(ACCOUNT, 3600));
    let source = || CachedSource::new(fake.source(), Some(cache), "gcloud", ACCOUNT.to_string());
    let first = source().fetch().unwrap();
    assert_eq!(fake.runs(), 1);

    let _held = cache.lock(&TokenCache::key("gcloud", ACCOUNT)).unwrap();
    let again = source().fetch().unwrap();
    assert_eq!(again.raw(), first.raw());
    assert_eq!(fake.runs(), 1, "the cached token was not used");
    // A token this process discarded is not taken from the cache, lock or no lock.
    let rejecting = source();
    rejecting.discarded.add(&first);
    rejecting.fetch().unwrap();
    assert_eq!(fake.runs(), 2);
}

#[test]
fn stale_temporary_files_are_removed_on_the_next_write() {
    let Some(base) = tmpfs_base() else { return };
    let cache = TokenCache::open_in(base.path()).unwrap();
    let key = TokenCache::key("gcloud", ACCOUNT);
    let dir = base.path().join(CACHE_DIR_NAME);
    let stale = dir.join(format!(".{key}.999999.0.tmp"));
    std::fs::write(&stale, "leftover").unwrap();
    let other = dir.join(".gcloud-other.1.0.tmp");
    std::fs::write(&other, "not ours").unwrap();
    cache.write(&key, &fetched(ACCOUNT, 3600)).unwrap();
    assert!(!stale.exists());
    assert!(other.exists());
}

/// A `forget` during a slow fetch through the cache: the token that fetch stores is deleted
/// again, so the caller's second fetch really runs gcloud.
#[test]
fn a_forget_during_a_cached_fetch_does_not_bring_the_old_token_back() {
    let Some(base) = tmpfs_base() else { return };
    let cache = leak(TokenCache::open_in(base.path()).unwrap());
    // Each run records that it started, then waits for `go`, so the test acts inside a fetch
    // whatever the machine's load.
    let fake = FakeGcloud::new(
        "echo x >> \"$DIR/entered\"\n\
         while [ ! -e \"$DIR/go\" ]; do sleep 0.01; done\n\
         rm -f \"$DIR/go\"\n\
         echo run >> \"$DIR/count\"\ncat \"$DIR/token\"",
    );
    fake.set_token(&token_for(ACCOUNT, 3600));
    let go = fake.dir.path().join("go");
    let entered = |runs: usize| {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while fake.read("entered").lines().count() < runs {
            assert!(
                std::time::Instant::now() < deadline,
                "gcloud run {runs} never started"
            );
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    };
    let source = CachedSource::new(fake.source(), Some(cache), "gcloud", ACCOUNT.to_string());
    let managed = Arc::new(crate::managed::ManagedToken::new(Arc::new(source)));
    // A worker thread drives `ensure`, so this thread can wait for gcloud meanwhile.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_time()
        .build()
        .unwrap();
    let racing = Arc::clone(&managed);
    let ensure = rt.spawn(async move { racing.ensure().await });
    entered(1);
    managed.forget();
    std::fs::write(&go, "").unwrap();
    entered(2);
    std::fs::write(&go, "").unwrap();
    rt.block_on(ensure).unwrap().unwrap();
    assert_eq!(
        fake.runs(),
        2,
        "the second fetch ran gcloud instead of reading the cache"
    );
}

/// A source that calls `during` in the middle of its fetch.
struct Interrupted<F>(F);

impl<F> std::fmt::Debug for Interrupted<F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Interrupted")
    }
}

impl<F: Fn() + Send + Sync> TokenSource for Interrupted<F> {
    fn fetch(&self) -> Result<FetchedToken, AuthError> {
        (self.0)();
        Ok(fetched(ACCOUNT, 3600))
    }
    fn describe(&self) -> String {
        "interrupted".into()
    }
}

/// A token whose fetch was running when the user's tokens were dropped is not stored.
#[test]
fn a_token_dropped_during_its_fetch_is_not_written_to_the_cache() {
    let Some(base) = tmpfs_base() else { return };
    let cache = leak(TokenCache::open_in(base.path()).unwrap());
    let entry = base
        .path()
        .join(CACHE_DIR_NAME)
        .join(TokenCache::key("gcloud", ACCOUNT));
    for (drop_it, stored) in [(false, true), (true, false)] {
        let outer = Arc::new(std::sync::OnceLock::<std::sync::Weak<dyn TokenSource>>::new());
        let during = Arc::clone(&outer);
        let source: Arc<dyn TokenSource> = Arc::new(CachedSource::new(
            Interrupted(move || {
                if drop_it {
                    during.get().unwrap().upgrade().unwrap().forget();
                }
            }),
            Some(cache),
            "gcloud",
            ACCOUNT.to_string(),
        ));
        outer.set(Arc::downgrade(&source)).unwrap();
        source.fetch().unwrap();
        assert_eq!(
            entry.exists(),
            stored,
            "dropped during the fetch: {drop_it}"
        );
        source.forget();
    }
}

/// Two writers share one entry. Discarding a token deletes the entry only while it still
/// holds that token: a newer token the other writer stored meanwhile is served, not deleted.
#[test]
fn a_discarded_token_is_deleted_only_while_the_entry_still_holds_it() {
    let Some(base) = tmpfs_base() else { return };
    let cache = leak(TokenCache::open_in(base.path()).unwrap());
    let entry = base
        .path()
        .join(CACHE_DIR_NAME)
        .join(TokenCache::key("gcloud", ACCOUNT));
    let fake_a = FakeGcloud::printing_token(&token_for(ACCOUNT, 3600));
    let fake_b = FakeGcloud::printing_token(&token_for(ACCOUNT, 3500));
    let a = CachedSource::new(fake_a.source(), Some(cache), "gcloud", ACCOUNT.to_string());
    let b = CachedSource::new(fake_b.source(), Some(cache), "gcloud", ACCOUNT.to_string());

    let first = a.fetch().unwrap();
    assert_eq!(fake_a.runs(), 1);
    // The other writer stores a newer token in the shared entry.
    b.forget();
    let newer = b.fetch().unwrap();
    assert_eq!(fake_b.runs(), 1);
    assert_ne!(first.raw(), newer.raw());

    a.discard(&first);
    a.purge(&first);
    assert_eq!(std::fs::read_to_string(&entry).unwrap(), newer.raw());
    let got = a.fetch().unwrap();
    assert_eq!(got.raw(), newer.raw(), "the newer token is served");
    assert_eq!(fake_a.runs(), 1, "no fetch was needed");
    assert_eq!(std::fs::read_to_string(&entry).unwrap(), newer.raw());

    // Discarding the token the entry holds deletes it, so the next fetch runs gcloud.
    fake_a.set_token(&token_for(ACCOUNT, 3400));
    a.discard(&newer);
    a.purge(&newer);
    let fresh = a.fetch().unwrap();
    assert_eq!(fake_a.runs(), 2);
    assert_ne!(fresh.raw(), newer.raw());
    assert_eq!(std::fs::read_to_string(&entry).unwrap(), fresh.raw());
    // The other writer never discarded anything, so it reads the fresh entry.
    assert_eq!(b.fetch().unwrap().raw(), fresh.raw());
}

/// A rejected token leaves the shared entry when it is rejected, not at this process's next
/// fetch, so a command that exits first does not hand it to the next command. While another
/// fetch holds the lock, the entry is left to the deferred path.
#[test]
fn a_rejected_token_leaves_the_cache_at_once_when_the_lock_is_free() {
    let Some(base) = tmpfs_base() else { return };
    let cache = leak(TokenCache::open_in(base.path()).unwrap());
    let key = TokenCache::key("gcloud", ACCOUNT);
    let entry = base.path().join(CACHE_DIR_NAME).join(&key);
    let fake = FakeGcloud::printing_token(&token_for(ACCOUNT, 3600));
    let a = CachedSource::new(fake.source(), Some(cache), "gcloud", ACCOUNT.to_string());
    let first = a.fetch().unwrap();
    assert!(entry.exists());
    a.discard(&first);
    a.purge(&first);
    assert!(!entry.exists(), "the rejected token is still cached");

    fake.set_token(&token_for(ACCOUNT, 3500));
    let second = a.fetch().unwrap();
    assert_eq!(fake.runs(), 2);
    let held = cache.lock(&key).unwrap();
    a.discard(&second);
    a.purge(&second);
    assert!(
        entry.exists(),
        "the entry was deleted under another holder's lock"
    );
    drop(held);
    fake.set_token(&token_for(ACCOUNT, 3400));
    let third = a.fetch().unwrap();
    assert_eq!(
        fake.runs(),
        3,
        "the deferred path did not delete the rejected token"
    );
    assert_ne!(third.raw(), second.raw());
}

/// A token set aside, because one server does not admit its user, stays in the cache for the
/// commands that talk to other servers; only this process fetches another one.
#[test]
fn a_token_set_aside_stays_in_the_cache_for_others() {
    let Some(base) = tmpfs_base() else { return };
    let cache = leak(TokenCache::open_in(base.path()).unwrap());
    let fake = FakeGcloud::printing_token(&token_for(ACCOUNT, 3600));
    let source = || CachedSource::new(fake.source(), Some(cache), "gcloud", ACCOUNT.to_string());
    let refused_here = Arc::new(crate::managed::ManagedToken::new(Arc::new(source())));
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    rt.block_on(refused_here.ensure()).unwrap();
    let first = refused_here.current().unwrap();
    refused_here.set_aside_if_current(Some(first.as_bytes()));

    assert_eq!(source().fetch().unwrap().header, first);
    assert_eq!(fake.runs(), 1, "another command had to run gcloud");

    fake.set_token(&token_for(ACCOUNT, 3500));
    rt.block_on(refused_here.ensure_replaced()).unwrap();
    assert_eq!(fake.runs(), 2, "the refused token was taken from the cache");
    let fresh = refused_here.current().unwrap();
    assert_ne!(fresh, first);
    assert_eq!(source().fetch().unwrap().header, fresh);
    assert_eq!(fake.runs(), 2);
}

/// A server rejection in one process while another process has stored a newer token in the
/// shared entry: the entry keeps the newer token, and the replacement uses it without running
/// gcloud. When the entry still holds the rejected token, the replacement deletes it and runs
/// gcloud.
#[test]
fn a_rejection_keeps_a_newer_token_another_process_stored() {
    let Some(base) = tmpfs_base() else { return };
    let cache = leak(TokenCache::open_in(base.path()).unwrap());
    let entry = base
        .path()
        .join(CACHE_DIR_NAME)
        .join(TokenCache::key("gcloud", ACCOUNT));
    let fake_a = FakeGcloud::printing_token(&token_for(ACCOUNT, 3600));
    let fake_b = FakeGcloud::printing_token(&token_for(ACCOUNT, 3500));
    let managed = Arc::new(crate::managed::ManagedToken::new(Arc::new(
        CachedSource::new(fake_a.source(), Some(cache), "gcloud", ACCOUNT.to_string()),
    )));
    let other = CachedSource::new(fake_b.source(), Some(cache), "gcloud", ACCOUNT.to_string());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();

    rt.block_on(managed.ensure()).unwrap();
    let rejected = managed.current().unwrap();
    // The other process refreshes and stores a newer token.
    other.forget();
    let newer = other.fetch().unwrap();

    rt.block_on(managed.reject_if_current(Some(rejected.as_bytes())));
    assert_eq!(
        std::fs::read_to_string(&entry).unwrap(),
        newer.raw(),
        "the rejection deleted another process's newer token"
    );
    rt.block_on(managed.ensure_replaced()).unwrap();
    assert_eq!(managed.current().unwrap(), newer.header);
    assert_eq!(fake_a.runs(), 1, "the newer cached token was used");

    // Now the entry holds the token that is rejected: it is deleted and gcloud runs.
    fake_a.set_token(&token_for(ACCOUNT, 3400));
    rt.block_on(managed.reject_if_current(Some(newer.header.as_bytes())));
    assert!(!entry.exists(), "the refused token is still in the cache");
    rt.block_on(managed.ensure_replaced()).unwrap();
    assert_eq!(fake_a.runs(), 2);
    let fresh = managed.current().unwrap();
    assert_ne!(fresh, newer.header);
    assert_eq!(
        format!("Bearer {}", std::fs::read_to_string(&entry).unwrap()),
        fresh.to_str().unwrap()
    );
}

const UMASK_CHILD_VAR: &str = "JJ_SERVER_TOKEN_CACHE_TEST_UMASK_BASE";

/// Runs in a child process, so its umask does not affect other tests; a no-op otherwise.
#[test]
fn umask_child() {
    let Some(base) = std::env::var_os(UMASK_CHILD_VAR) else {
        return;
    };
    // Changes only this (child) process's file-creation mask.
    rustix::process::umask(rustix::fs::Mode::from_raw_mode(0o277));
    let cache = TokenCache::open_in(Path::new(&base)).unwrap();
    let key = TokenCache::key("gcloud", ACCOUNT);
    drop(cache.lock(&key).unwrap());
    cache.write(&key, &fetched(ACCOUNT, 3600)).unwrap();
    assert!(cache.read(&key, ACCOUNT).is_some());
}

#[test]
fn modes_are_exact_whatever_the_umask() {
    let Some(base) = tmpfs_base() else { return };
    let out = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "cache::tests::umask_child", "--test-threads=1"])
        .env(UMASK_CHILD_VAR, base.path())
        .output()
        .unwrap();
    assert!(
        out.status.success() && String::from_utf8_lossy(&out.stdout).contains("1 passed"),
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

/// A fetch whose caller gave up still runs to its end on its own thread. When the token was
/// forgotten meanwhile, it must not put its token back for other processes.
#[test]
fn a_cancelled_ensure_does_not_republish_a_forgotten_token() {
    let Some(base) = tmpfs_base() else { return };
    let cache = leak(TokenCache::open_in(base.path()).unwrap());
    let fake = FakeGcloud::new(
        "echo x >> \"$DIR/entered\"\n\
         while [ ! -e \"$DIR/go\" ]; do sleep 0.01; done\n\
         echo run >> \"$DIR/count\"\ncat \"$DIR/token\"",
    );
    fake.set_token(&token_for(ACCOUNT, 3600));
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let source = CachedSource::new(fake.source(), Some(cache), "gcloud", ACCOUNT.to_string());
    let managed = Arc::new(crate::managed::ManagedToken::new(Arc::new(source)));
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_time()
        .build()
        .unwrap();
    let racing = Arc::clone(&managed);
    let ensure = rt.spawn(async move { racing.ensure().await });
    while fake.read("entered").lines().count() < 1 {
        assert!(std::time::Instant::now() < deadline, "gcloud never started");
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    managed.forget();
    ensure.abort();
    assert!(rt.block_on(ensure).unwrap_err().is_cancelled());
    std::fs::write(fake.dir.path().join("go"), "").unwrap();
    // The fetch holds the entry's lock until it is done, so taking the lock waits for it.
    let key = TokenCache::key("gcloud", ACCOUNT);
    let _lock = cache.lock(&key).unwrap();
    assert_eq!(fake.runs(), 1);
    assert!(
        cache.read(&key, ACCOUNT).is_none(),
        "the forgotten fetch's token is back in the shared cache"
    );
}
