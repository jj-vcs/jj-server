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

//! The per-user token cache, so each `jj` command does not run gcloud again.
//!
//! # Invariants
//! The cache lives in `$XDG_RUNTIME_DIR/jj-server-tokens` and only on a memory-backed file
//! system (tmpfs or ramfs, Linux only): tokens never reach persistent storage. The directory
//! is opened once without following a symlink; its owner (the effective user), mode (`0700`)
//! and file-system type are checked on that descriptor with `fstat` and `fstatfs`. When any
//! check fails, or `XDG_RUNTIME_DIR` is unset or relative, the cache is off and tokens stay
//! in memory; there is no fallback to `~/.cache`. Entries are opened relative to the
//! directory descriptor without following links and used only when they are regular files
//! owned by the user, mode `0600`, with one link. An entry is keyed by source and a hash of
//! the pinned account, and is used only when its token's `email` equals the pin; otherwise it
//! is deleted. Writes go to a fresh temporary file that is renamed into place, so a good entry
//! is used without a lock. Without one, an advisory lock per entry wraps "read again, else
//! fetch, write", so parallel processes run gcloud once; a process that cannot get the lock
//! within 15 s fetches without the cache. A token this
//! process must not use again (the server rejected it, or a fetch that overlapped a `forget`
//! returned it) is remembered by its SHA-256 digest; the next fetch deletes the entry, with the
//! lock held, only if the entry still holds that token, so a newer token another process
//! stored meanwhile is kept. A fetch that started before a `forget` does not store its token
//! at all, even when its caller has given up and nothing discards the token. A cached token lives until it expires (at most one hour);
//! deleting the directory drops them all.

use rustix::fs::{self, Mode, OFlags};
use std::fs::File;
use std::io::{Read as _, Write as _};
use std::os::unix::fs::MetadataExt as _;
use std::path::Path;
use std::sync::OnceLock;
use std::time::SystemTime;

use sha2::{Digest as _, Sha256};

use crate::error::AuthError;
use crate::managed::REFRESH_MARGIN;
use crate::source::{FetchedToken, TokenSource};

pub(crate) const CACHE_DIR_NAME: &str = "jj-server-tokens";
const MAX_ENTRY_BYTES: u64 = 16 * 1024;

/// The open, verified cache directory.
#[derive(Debug)]
pub(crate) struct TokenCache {
    dir: File,
    /// The directory's path, only to list stale temporary files; every open, rename and
    /// unlink goes through `dir`.
    path: std::path::PathBuf,
    lock_timeout: std::time::Duration,
}

/// How long a process waits for another one's fetch before fetching without the cache. A
/// live holder finishes within the gcloud timeout; a stopped one must not hang everyone.
const LOCK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);

/// How long purging a token waits for the entry's lock. Long enough for a lock that is held for
/// a moment, such as by a child process between fork and exec, which inherits the descriptor;
/// short, because the refused call waits for it.
const DISCARD_LOCK_WAIT: std::time::Duration = std::time::Duration::from_millis(10);

/// Why the cache is off; for diagnostics only.
pub(crate) type CacheOff = String;

impl TokenCache {
    /// The cache under `$XDG_RUNTIME_DIR`, opened once per process; `None` keeps tokens in
    /// memory only.
    pub(crate) fn per_user() -> Option<&'static TokenCache> {
        static CACHE: OnceLock<Option<TokenCache>> = OnceLock::new();
        CACHE
            .get_or_init(|| {
                let base = std::env::var_os("XDG_RUNTIME_DIR")?;
                match Self::open_in(Path::new(&base)) {
                    Ok(cache) => Some(cache),
                    Err(why) => {
                        tracing::debug!("jj-server token cache is off: {why}");
                        None
                    }
                }
            })
            .as_ref()
    }

    /// Opens (creating if needed) `base/jj-server-tokens` and verifies it.
    pub(crate) fn open_in(base: &Path) -> Result<Self, CacheOff> {
        if !base.is_absolute() {
            return Err("XDG_RUNTIME_DIR is not absolute".into());
        }
        let base_fd = open_dir(None, base, false)?;
        // Check the base first, so no directory is created where it could never be used.
        if !is_memory_backed(&base_fd)? {
            return Err("XDG_RUNTIME_DIR is not on a memory-backed file system".into());
        }
        let created = match fs::mkdirat(&base_fd, CACHE_DIR_NAME, Mode::RWXU) {
            Ok(()) => true,
            Err(rustix::io::Errno::EXIST) => false,
            Err(err) => return Err(format!("cannot create the cache directory: {err}")),
        };
        let dir = open_dir(Some(&base_fd), Path::new(CACHE_DIR_NAME), true)?;
        if created {
            // The umask may have narrowed the mode; a directory this call made is set exactly.
            fchmod(&dir, Mode::RWXU);
        }
        let meta = dir.metadata().map_err(|e| e.to_string())?;
        let euid = rustix::process::geteuid().as_raw();
        if !meta.is_dir() || meta.uid() != euid {
            return Err("the cache directory is not a directory owned by the user".into());
        }
        if meta.mode() & 0o777 != 0o700 {
            return Err(format!(
                "the cache directory has mode {:o}, not 700",
                meta.mode() & 0o7777
            ));
        }
        if !is_memory_backed(&dir)? {
            return Err("the cache directory is not on a memory-backed file system".into());
        }
        Ok(Self {
            dir,
            path: base.join(CACHE_DIR_NAME),
            lock_timeout: LOCK_TIMEOUT,
        })
    }

    /// The entry name for `source` pinned to `account`.
    pub(crate) fn key(source: &str, account: &str) -> String {
        let digest = Sha256::digest(account.to_ascii_lowercase().as_bytes());
        let hex: String = digest[..16].iter().map(|b| format!("{b:02x}")).collect();
        format!("{source}-{hex}")
    }

    fn open_entry(&self, name: &str, flags: OFlags, mode: Mode) -> std::io::Result<File> {
        Ok(fs::openat(
            &self.dir,
            name,
            flags | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            mode,
        )?
        .into())
    }

    /// Whether `file` is a private entry: regular, owned by the user, mode 0600, one link.
    fn is_private(file: &File) -> bool {
        let Ok(meta) = file.metadata() else {
            return false;
        };
        let euid = rustix::process::geteuid().as_raw();
        meta.is_file() && meta.uid() == euid && meta.mode() & 0o777 == 0o600 && meta.nlink() == 1
    }

    /// Holds the entry's advisory lock until the returned file is dropped. A lock file that
    /// is not private is replaced once. Gives up after the lock timeout.
    pub(crate) fn lock(&self, key: &str) -> Result<File, CacheOff> {
        self.lock_within(key, self.lock_timeout)
    }

    /// [`TokenCache::lock`], giving up after `wait`.
    fn lock_within(&self, key: &str, wait: std::time::Duration) -> Result<File, CacheOff> {
        let name = format!("{key}.lock");
        let open = || {
            self.open_entry(
                &name,
                OFlags::RDWR | OFlags::CREATE | OFlags::NONBLOCK,
                Mode::RUSR | Mode::WUSR,
            )
            .map_err(|e| format!("cannot open the lock: {e}"))
        };
        let mut file = open()?;
        // A lock file holds no secret: one of ours that the umask narrowed is set to 0600.
        if let Ok(meta) = file.metadata()
            && meta.uid() == rustix::process::geteuid().as_raw()
            && meta.is_file()
            && meta.nlink() == 1
        {
            fchmod(&file, Mode::RUSR | Mode::WUSR);
        }
        if !Self::is_private(&file) {
            self.remove(&name);
            file = open()?;
            if !Self::is_private(&file) {
                return Err("the lock file is not private to the user".into());
            }
        }
        let deadline = std::time::Instant::now() + wait;
        let pause = (wait / 5).min(std::time::Duration::from_millis(50));
        loop {
            match file.try_lock() {
                Ok(()) => return Ok(file),
                Err(std::fs::TryLockError::WouldBlock) if std::time::Instant::now() < deadline => {
                    std::thread::sleep(pause);
                }
                Err(std::fs::TryLockError::WouldBlock) => {
                    return Err("another process held the lock too long".into());
                }
                Err(std::fs::TryLockError::Error(e)) => return Err(format!("cannot lock: {e}")),
            }
        }
    }

    /// Deletes temporary files left for `key` by a process that died between writing and
    /// renaming. Called with the entry's lock held, so no writer for `key` is running.
    fn remove_stale_temporaries(&self, key: &str) {
        let prefix = format!(".{key}.");
        let Ok(entries) = std::fs::read_dir(&self.path) else {
            return;
        };
        for entry in entries.flatten() {
            if let Some(name) = entry.file_name().to_str()
                && name.starts_with(&prefix)
                && name.ends_with(".tmp")
            {
                self.remove(name);
            }
        }
    }

    /// The cached token for `key`, as [`Self::peek`] reads it; a bad entry is deleted. Only for
    /// a caller that holds the entry's lock, so the entry deleted is the one just read.
    pub(crate) fn read(&self, key: &str, pinned: &str) -> Option<FetchedToken> {
        self.peek(key, pinned).unwrap_or_else(|BadEntry| {
            self.remove(key);
            None
        })
    }

    /// The cached token for `key`, if it is private, for `pinned`, and usable for longer than
    /// the refresh margin. Changes nothing, so it needs no lock: writers rename a whole entry
    /// into place, and this reads either the old one or the new one.
    fn peek(&self, key: &str, pinned: &str) -> Result<Option<FetchedToken>, BadEntry> {
        let mut file = match self.open_entry(key, OFlags::RDONLY | OFlags::NONBLOCK, Mode::empty())
        {
            Ok(file) => file,
            // A symlink in place of the entry is bad; after any other error (a full descriptor
            // table, say) the shared entry may still be valid.
            Err(e) if e.raw_os_error() == Some(rustix::io::Errno::LOOP.raw_os_error()) => {
                return Err(BadEntry);
            }
            Err(_) => return Ok(None),
        };
        let Ok(meta) = file.metadata() else {
            return Ok(None);
        };
        if !Self::is_private(&file) || meta.len() > MAX_ENTRY_BYTES {
            return Err(BadEntry);
        }
        let mut raw = String::new();
        if (&mut file)
            .take(MAX_ENTRY_BYTES)
            .read_to_string(&mut raw)
            .is_err()
        {
            return Err(BadEntry);
        }
        // The file's mtime is the fetch time, so the one-hour cap still holds.
        let fetched_at = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
        match FetchedToken::accept(raw, fetched_at, Some(pinned), "the token cache") {
            Ok(tok) if tok.usable_until > SystemTime::now() + REFRESH_MARGIN => Ok(Some(tok)),
            Ok(_) => Ok(None),
            Err(_) => Err(BadEntry),
        }
    }

    /// Stores `token` under `key` by renaming a fresh private file into place.
    pub(crate) fn write(&self, key: &str, token: &FetchedToken) -> Result<(), CacheOff> {
        self.remove_stale_temporaries(key);
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let tmp = format!(
            ".{key}.{}.{}.tmp",
            std::process::id(),
            COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        let result = (|| {
            let mut file = self
                .open_entry(
                    &tmp,
                    OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL,
                    Mode::RUSR | Mode::WUSR,
                )
                .map_err(|e| format!("cannot create an entry: {e}"))?;
            // Created just now by this call (`O_EXCL`), so set the mode the umask may narrow.
            fchmod(&file, Mode::RUSR | Mode::WUSR);
            if !Self::is_private(&file) {
                return Err("a new entry is not private to the user".to_string());
            }
            file.write_all(token.raw().as_bytes())
                .map_err(|e| format!("cannot write an entry: {e}"))?;
            fs::renameat(&self.dir, &tmp, &self.dir, key)
                .map_err(|e| format!("cannot rename an entry into place: {e}"))?;
            Ok(())
        })();
        if result.is_err() {
            self.remove(&tmp);
        }
        result
    }

    /// Deletes `key`; a missing entry is not an error.
    pub(crate) fn remove(&self, key: &str) {
        let _ = fs::unlinkat(&self.dir, key, fs::AtFlags::empty());
    }
}

/// A cache entry that must not be used and should be deleted: a symlink, not private, too
/// large, unreadable, or not a token for the pinned account.
#[derive(Debug)]
struct BadEntry;

fn fchmod(file: &File, mode: Mode) {
    // The following metadata check verifies the resulting mode.
    let _ = fs::fchmod(file, mode);
}

fn open_dir(at: Option<&File>, path: &Path, nofollow: bool) -> Result<File, CacheOff> {
    let mut flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC;
    if nofollow {
        flags |= OFlags::NOFOLLOW;
    }
    let dir = match at {
        Some(parent) => fs::openat(parent, path, flags, Mode::empty()),
        None => fs::open(path, flags, Mode::empty()),
    };
    dir.map(File::from)
        .map_err(|e| format!("cannot open {}: {e}", path.display()))
}

#[cfg(target_os = "linux")]
fn is_memory_backed(dir: &File) -> Result<bool, CacheOff> {
    const TMPFS_MAGIC: i64 = 0x0102_1994;
    const RAMFS_MAGIC: i64 = 0x8584_58f6;
    let st = fs::fstatfs(dir).map_err(|e| format!("fstatfs: {e}"))?;
    #[allow(clippy::unnecessary_cast)]
    let kind = st.f_type as i64;
    Ok(kind == TMPFS_MAGIC || kind == RAMFS_MAGIC)
}

#[cfg(not(target_os = "linux"))]
fn is_memory_backed(_dir: &File) -> Result<bool, CacheOff> {
    // No portable check; tokens stay in memory, and nothing is created.
    Ok(false)
}

/// How many discarded tokens a source remembers. Each one comes from a server rejection or
/// a fetch that overlapped a `forget`, so a handful covers every token still cached.
const MAX_DISCARDED: usize = 16;

/// SHA-256 digests of tokens a [`CachedSource`] must not take from the cache again.
#[derive(Default)]
struct Discarded(std::sync::Mutex<std::collections::VecDeque<[u8; 32]>>);

impl Discarded {
    fn digest(token: &FetchedToken) -> [u8; 32] {
        Sha256::digest(token.raw().as_bytes()).into()
    }

    fn add(&self, token: &FetchedToken) {
        let mut list = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if list.len() == MAX_DISCARDED {
            list.pop_front();
        }
        list.push_back(Self::digest(token));
    }

    fn contains(&self, token: &FetchedToken) -> bool {
        let digest = Self::digest(token);
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&digest)
    }
}

impl std::fmt::Debug for Discarded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Discarded")
    }
}

/// A source whose tokens go through the per-user cache.
#[derive(Debug)]
pub(crate) struct CachedSource<S> {
    inner: S,
    cache: Option<&'static TokenCache>,
    key: String,
    pinned: String,
    discarded: Discarded,
    /// Tokens this process does not take from the cache either, but leaves there for others: a
    /// server that does not admit the user says nothing about the token.
    set_aside: Discarded,
    /// How many times [`TokenSource::forget`] ran. Held while `forget` deletes the entry and
    /// while a fetch compares the count and stores its token, so a token whose fetch started
    /// before a `forget` is never stored after it. Only file operations in memory (tmpfs) run
    /// under it, never the source or the wait for the entry's lock.
    forgets: std::sync::Mutex<u64>,
}

impl<S: TokenSource> CachedSource<S> {
    /// Whether this process may use `token` from the cache.
    fn may_use(&self, token: &FetchedToken) -> bool {
        !self.discarded.contains(token) && !self.set_aside.contains(token)
    }

    fn forgets(&self) -> std::sync::MutexGuard<'_, u64> {
        self.forgets.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn new(
        inner: S,
        cache: Option<&'static TokenCache>,
        source: &str,
        pinned: String,
    ) -> Self {
        Self {
            inner,
            cache,
            key: TokenCache::key(source, &pinned),
            pinned,
            discarded: Discarded::default(),
            set_aside: Discarded::default(),
            forgets: std::sync::Mutex::new(0),
        }
    }
}

impl<S: TokenSource> TokenSource for CachedSource<S> {
    fn fetch(&self) -> Result<FetchedToken, AuthError> {
        let Some(cache) = self.cache else {
            return self.inner.fetch();
        };
        let started = *self.forgets();
        // A good entry needs no lock, so a process that holds the lock and is stuck delays only
        // those that need a new token.
        if let Ok(Some(tok)) = cache.peek(&self.key, &self.pinned)
            && self.may_use(&tok)
        {
            return Ok(tok);
        }
        let _lock = match cache.lock(&self.key) {
            Ok(lock) => lock,
            Err(why) => {
                tracing::debug!("jj-server token cache unusable: {why}");
                return self.inner.fetch();
            }
        };
        if let Some(tok) = cache.read(&self.key, &self.pinned) {
            if self.may_use(&tok) {
                return Ok(tok);
            }
            // Writers replace an entry only with this lock held, so an entry deleted here is
            // the one just read. A token set aside stays until the write below replaces it.
            if self.discarded.contains(&tok) {
                cache.remove(&self.key);
            }
        }
        let tok = self.inner.fetch()?;
        let forgets = self.forgets();
        if *forgets != started {
            tracing::debug!("jj-server token not cached: it was dropped during the fetch");
        } else if let Err(why) = cache.write(&self.key, &tok) {
            tracing::debug!("jj-server token cache not written: {why}");
        }
        Ok(tok)
    }

    fn forget(&self) {
        if let Some(cache) = self.cache {
            let mut forgets = self.forgets();
            *forgets += 1;
            cache.remove(&self.key);
        }
        self.inner.forget();
    }

    fn discard(&self, token: &FetchedToken) {
        if self.cache.is_some() {
            self.discarded.add(token);
        }
        self.inner.discard(token);
    }

    fn purge(&self, token: &FetchedToken) {
        if let Some(cache) = self.cache {
            // Delete the entry now if it still holds this token, so a command that exits
            // before its next fetch does not leave it for the next command. Only when the lock
            // is free within `DISCARD_LOCK_WAIT`: a holder is fetching and replaces the entry
            // itself, and `discard` covers this process's next fetch either way.
            if let Ok(_lock) = cache.lock_within(&self.key, DISCARD_LOCK_WAIT)
                && cache
                    .read(&self.key, &self.pinned)
                    .is_some_and(|stored| Discarded::digest(&stored) == Discarded::digest(token))
            {
                cache.remove(&self.key);
            }
        }
        self.inner.purge(token);
    }

    fn set_aside(&self, token: &FetchedToken) {
        if self.cache.is_some() {
            self.set_aside.add(token);
        }
        self.inner.set_aside(token);
    }

    fn describe(&self) -> String {
        self.inner.describe()
    }

    fn rejection_hint(&self) -> String {
        self.inner.rejection_hint()
    }
}

#[cfg(test)]
mod tests;
