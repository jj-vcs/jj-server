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

//! A refreshing token for one origin, kept off the request path.
//!
//! # Invariants
//! The synchronous interceptor only reads the warm value ([`ManagedToken::current`]); it never
//! runs a source. Fetches happen in [`ManagedToken::ensure`], awaited by the async
//! client-construction path, and in the refresh task, which renews five minutes before the
//! token stops being usable and retries failures with backoff (5 s doubling to 5 min). One
//! fetch runs at a time per origin; concurrent callers wait for it. A fetch that fails while
//! the current token is still usable keeps that token. The task sleeps at most
//! [`MAX_REFRESH_SLEEP`] at a time and compares expiry with the wall clock when it wakes, so a
//! suspend longer than the token's life is noticed within a minute of resuming. It holds the
//! token weakly and ends once the token is dropped. [`ManagedToken::forget`] drops the
//! token and its stored copy; a fetch that started before it is discarded, and the caller
//! that awaited it fetches once more (the generation guards this process only).
//! [`ManagedToken::reject_if_current`] makes sure the stored copy of the rejected token is not
//! served again (the next fetch deletes it if the store still holds that token, keeping a newer
//! token another process stored), but the rejected token keeps being sent until a fetch
//! replaces it, so no call fails locally for want of one.
//! Both wake the refresh task, so a client that is already connected gets a fresh token
//! without reconnecting, and the fetch starts at once. The status layer's 30 s block
//! ([`ManagedToken::block_refetch`]) stops further rejections, so it starts at most one fetch per
//! block.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant, SystemTime};

use tonic::metadata::{Ascii, MetadataValue};

use crate::error::{AuthError, LocalFailure};
use crate::source::{FetchedToken, TokenSource, run_blocking};

/// How long before a token stops being usable it is renewed.
pub(crate) const REFRESH_MARGIN: Duration = Duration::from_secs(5 * 60);
const MIN_BACKOFF: Duration = Duration::from_secs(5);
const MAX_BACKOFF: Duration = Duration::from_secs(5 * 60);
/// Longest single sleep of the refresh task. Its timer is monotonic and does not advance while
/// the machine is suspended, but token expiry is wall-clock time.
const MAX_REFRESH_SLEEP: Duration = Duration::from_secs(60);
/// How long a rejected fresh token stops re-fetching for its origin.
pub(crate) const REJECTED_TOKEN_BACKOFF: Duration = Duration::from_secs(30);

#[derive(Default)]
struct State {
    current: Option<FetchedToken>,
    // Share the short-token renewal deadline across foreground and background fetches.
    short_refresh_at: Option<Instant>,
    last_error: Option<AuthError>,
    retry_at: Option<Instant>,
    backoff: Duration,
    /// Bumped by [`ManagedToken::forget`] and [`ManagedToken::reject_if_current`]; a fetch
    /// that started before is discarded.
    generation: u64,
    /// The server rejected `current`. It keeps being sent until a fetch replaces it, so calls
    /// made meanwhile reach the server and wait for that one fetch in their retry, instead of
    /// failing locally for want of a token.
    rejected: bool,
    /// Until then, a server rejection does not drop the token or fetch a new one: a fresh
    /// token was just rejected, so another would be too.
    refetch_blocked_until: Option<Instant>,
}

pub(crate) struct ManagedToken {
    source: Arc<dyn TokenSource>,
    state: Mutex<State>,
    fetch_lock: tokio::sync::Mutex<()>,
    refresh_started: AtomicBool,
    /// Wakes the refresh task after a forget or a rejection, so a client that is already
    /// connected (its interceptor reads only warm state) gets a token without reconnecting.
    wake: Arc<tokio::sync::Notify>,
}

impl std::fmt::Debug for ManagedToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ManagedToken")
            .field("source", &self.source)
            .finish_non_exhaustive()
    }
}

impl ManagedToken {
    pub(crate) fn new(source: Arc<dyn TokenSource>) -> Self {
        Self {
            source,
            state: Mutex::new(State::default()),
            fetch_lock: tokio::sync::Mutex::new(()),
            refresh_started: AtomicBool::new(false),
            wake: Arc::new(tokio::sync::Notify::new()),
        }
    }

    pub(crate) fn describe(&self) -> String {
        self.source.describe()
    }

    pub(crate) fn rejection_hint(&self) -> String {
        self.source.rejection_hint()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The warm `authorization` value, or why there is none.
    pub(crate) fn current(&self) -> Result<MetadataValue<Ascii>, AuthError> {
        let st = self.lock();
        if let Some(tok) = &st.current
            && tok.usable_until > SystemTime::now()
        {
            return Ok(tok.header.clone());
        }
        Err(st.last_error.clone().unwrap_or_else(|| {
            AuthError::new(
                LocalFailure::TokenUnavailable,
                format!("no current token from {}", self.source.describe()),
            )
        }))
    }

    /// A rejected token needs a fetch at once, as does one about to expire. The 30 s block
    /// ([`ManagedToken::block_refetch`]) stops the status layer from rejecting again, so a
    /// rejection starts at most one fetch per block.
    fn needs_fetch(&self, margin: Duration) -> bool {
        let st = self.lock();
        let now = SystemTime::now();
        st.rejected
            || st.current.as_ref().is_none_or(|tok| {
                tok.usable_until <= now
                    || st.short_refresh_at.map_or_else(
                        || tok.usable_until <= now + margin,
                        |due| due <= Instant::now(),
                    )
            })
    }

    /// Reuse a warm token until its scheduled renewal or expiry.
    ///
    /// If the caller drops this future while a fetch runs, the fetch thread finishes on its
    /// own and its result is discarded; a later call may then start a second fetch. Callers
    /// in this workspace always await it to completion.
    pub(crate) async fn ensure(&self) -> Result<(), AuthError> {
        if !self.needs_fetch(REFRESH_MARGIN) {
            return Ok(());
        }
        let _guard = self.fetch_lock.lock().await;
        if !self.needs_fetch(REFRESH_MARGIN) {
            return Ok(());
        }
        // After a failure, new connections wait out the backoff like the refresh task, so a
        // broken source does not add its timeout to every connection attempt.
        let backing_off = {
            let st = self.lock();
            match (st.retry_at, &st.last_error) {
                (Some(at), Some(err)) if at > Instant::now() => Some(err.clone()),
                _ => None,
            }
        };
        if let Some(err) = backing_off {
            return if self.current().is_ok() {
                Ok(())
            } else {
                Err(err)
            };
        }
        let generation = self.lock().generation;
        let mut result = self.fetch_now().await;
        // A `forget` during the fetch discarded its token; fetch once more for this caller.
        if result.is_err() && self.lock().generation != generation {
            result = self.fetch_now().await;
        }
        match result {
            Ok(()) => Ok(()),
            // A still-usable token keeps serving while the refresh task retries.
            Err(_) if self.current().is_ok() => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// [`ManagedToken::ensure`] for a retry after a rejection: a token still marked rejected
    /// is not good enough, so a failed fetch is reported (with the source's message) instead
    /// of the rejected token being served again.
    pub(crate) async fn ensure_replaced(&self) -> Result<(), AuthError> {
        self.ensure().await?;
        let st = self.lock();
        if !st.rejected {
            return Ok(());
        }
        Err(st.last_error.clone().unwrap_or_else(|| {
            AuthError::new(
                LocalFailure::TokenUnavailable,
                format!("no fresh token from {}", self.source.describe()),
            )
        }))
    }

    /// Fetches once; the caller holds `fetch_lock`.
    async fn fetch_now(&self) -> Result<(), AuthError> {
        let started = self.lock().generation;
        let source = Arc::clone(&self.source);
        let result = run_blocking(move || source.fetch()).await;
        let mut st = self.lock();
        if st.generation != started {
            drop(st);
            // The fetch may have stored its token after `forget` deleted the stored copy, so
            // that stored copy must not be served again; another process's newer token is kept.
            if let Ok(tok) = &result {
                self.source.discard(tok);
            }
            return Err(AuthError::new(
                LocalFailure::TokenUnavailable,
                "the token was dropped while it was being fetched; try again",
            ));
        }
        match result {
            Ok(tok) => {
                let remaining = tok
                    .usable_until
                    .duration_since(SystemTime::now())
                    .unwrap_or_default();
                st.short_refresh_at = (remaining <= REFRESH_MARGIN)
                    .then(|| Instant::now() + (remaining / 2).max(MIN_BACKOFF));
                st.current = Some(tok);
                st.rejected = false;
                st.last_error = None;
                st.retry_at = None;
                st.backoff = Duration::ZERO;
                Ok(())
            }
            Err(e) => {
                st.backoff = if st.backoff.is_zero() {
                    MIN_BACKOFF
                } else {
                    (st.backoff * 2).min(MAX_BACKOFF)
                };
                st.retry_at = Some(Instant::now() + st.backoff);
                st.last_error = Some(e.clone());
                Err(e)
            }
        }
    }

    /// Records that a freshly fetched token was rejected: for [`REJECTED_TOKEN_BACKOFF`],
    /// rejections neither drop the token nor fetch another.
    pub(crate) fn block_refetch(&self) {
        self.lock().refetch_blocked_until = Some(Instant::now() + REJECTED_TOKEN_BACKOFF);
    }

    pub(crate) fn refetch_blocked(&self) -> bool {
        self.lock()
            .refetch_blocked_until
            .is_some_and(|until| until > Instant::now())
    }

    /// Marks the token rejected only if it is still the one whose `authorization` value is
    /// `sent` (any current token when `sent` is `None`), and not already marked: a concurrent
    /// call may already have marked or replaced it. The stored copy is discarded (see
    /// [`TokenSource::discard`]) and the refresh task woken, but the token keeps being sent
    /// until the fetch replaces it.
    pub(crate) fn reject_if_current(&self, sent: Option<&[u8]>) {
        let mut st = self.lock();
        let Some(current) = &st.current else { return };
        if st.rejected || sent.is_some_and(|sent| current.header.as_bytes() != sent) {
            return;
        }
        // All under the state lock (discarding only records the token's digest), so a fetch
        // that completes meanwhile cannot install the rejected token as good: one that
        // started before is discarded through the generation. Only the rejected token is
        // discarded: another process may have stored a newer one, which stays usable.
        self.source.discard(current);
        st.rejected = true;
        st.generation += 1;
        drop(st);
        self.wake.notify_one();
    }

    /// Drops the token in memory and any stored copy, so the next [`ManagedToken::ensure`]
    /// fetches a fresh one.
    ///
    /// The stored copy goes first, so no fetch can read it back after the memory is cleared;
    /// a fetch already running is discarded through the generation.
    pub(crate) fn forget(&self) {
        self.source.forget();
        let mut st = self.lock();
        st.current = None;
        st.short_refresh_at = None;
        st.rejected = false;
        st.last_error = None;
        st.retry_at = None;
        st.backoff = Duration::ZERO;
        st.refetch_blocked_until = None;
        st.generation += 1;
        drop(st);
        self.wake.notify_one();
    }

    /// How long the refresh task sleeps before its next attempt, at most [`MAX_REFRESH_SLEEP`].
    fn next_wait(&self) -> Duration {
        self.next_attempt_in().min(MAX_REFRESH_SLEEP)
    }

    fn next_attempt_in(&self) -> Duration {
        let st = self.lock();
        if let Some(at) = st.retry_at {
            return at.saturating_duration_since(Instant::now());
        }
        if let Some(at) = st.short_refresh_at {
            return at.saturating_duration_since(Instant::now());
        }
        match &st.current {
            Some(tok) => {
                let remaining = tok
                    .usable_until
                    .duration_since(SystemTime::now())
                    .unwrap_or(Duration::ZERO);
                remaining.saturating_sub(REFRESH_MARGIN)
            }
            None => Duration::ZERO,
        }
    }

    /// At most one live refresh future. Dropping it releases the reservation even before polling.
    pub(crate) fn refresh_task(
        self: &Arc<Self>,
    ) -> Option<impl std::future::Future<Output = ()> + Send + 'static> {
        if self.refresh_started.swap(true, Ordering::AcqRel) {
            return None;
        }
        // Clears the flag when the task ends or is dropped, so a later caller can start one.
        // Holds the token weakly, like the loop.
        struct Reservation(Weak<ManagedToken>);
        impl Drop for Reservation {
            fn drop(&mut self) {
                if let Some(token) = self.0.upgrade() {
                    token.refresh_started.store(false, Ordering::Release);
                }
            }
        }
        let reservation = Reservation(Arc::downgrade(self));
        Some(async move {
            Self::refresh_loop(Weak::clone(&reservation.0)).await;
            drop(reservation);
        })
    }

    /// Ends once the token is dropped; holds it only while deciding or fetching, never across
    /// the sleep.
    async fn refresh_loop(this: Weak<Self>) {
        loop {
            let Some((wait, wake)) = this
                .upgrade()
                .map(|token| (token.next_wait(), Arc::clone(&token.wake)))
            else {
                return;
            };
            // A forget ends the wait early; the checks below decide whether to fetch.
            let _ = tokio::time::timeout(wait, wake.notified()).await;
            let Some(token) = this.upgrade() else {
                return;
            };
            let _guard = token.fetch_lock.lock().await;
            let retry_due = token.lock().retry_at.is_some_and(|at| at <= Instant::now());
            if (retry_due || token.needs_fetch(REFRESH_MARGIN))
                && let Err(e) = token.fetch_now().await
            {
                tracing::warn!("refreshing the jj-server credential failed: {e}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use super::*;
    use crate::jwt::make_test_jwt;

    #[derive(Debug)]
    struct Scripted {
        calls: AtomicUsize,
        lifetime_secs: u64,
        fail_from: usize,
        delay: Duration,
        forgets: AtomicUsize,
    }

    impl TokenSource for Scripted {
        fn fetch(&self) -> Result<FetchedToken, AuthError> {
            let n = self.calls.fetch_add(1, Ordering::SeqCst);
            std::thread::sleep(self.delay);
            if n >= self.fail_from {
                return Err(AuthError::new(
                    LocalFailure::TokenUnavailable,
                    format!("fail {n}"),
                ));
            }
            let now = SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_secs();
            let tok = make_test_jwt(&serde_json::json!({"exp": now + self.lifetime_secs, "n": n}));
            FetchedToken::accept(tok, SystemTime::now(), None, "scripted")
        }
        fn forget(&self) {
            self.forgets.fetch_add(1, Ordering::SeqCst);
        }
        fn describe(&self) -> String {
            "scripted".into()
        }
    }

    fn managed(lifetime_secs: u64, fail_from: usize, delay_ms: u64) -> Arc<ManagedToken> {
        Arc::new(ManagedToken::new(Arc::new(Scripted {
            calls: AtomicUsize::new(0),
            lifetime_secs,
            fail_from,
            delay: Duration::from_millis(delay_ms),
            forgets: AtomicUsize::new(0),
        })))
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ensure_fetches_once_for_concurrent_callers_on_a_current_thread_runtime() {
        let source = Arc::new(Scripted {
            calls: AtomicUsize::new(0),
            lifetime_secs: 3600,
            fail_from: usize::MAX,
            delay: Duration::from_millis(50),
            forgets: AtomicUsize::new(0),
        });
        let m = ManagedToken::new(Arc::clone(&source) as Arc<dyn TokenSource>);
        assert!(m.current().is_err());
        let (a, b, c) = tokio::join!(m.ensure(), m.ensure(), m.ensure());
        a.unwrap();
        b.unwrap();
        c.unwrap();
        assert!(
            m.current()
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("Bearer ")
        );
        assert_eq!(source.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_failed_refresh_keeps_a_usable_token_and_backs_off() {
        let m = managed(3600, 1, 0);
        m.ensure().await.unwrap();
        let first = m.current().unwrap();
        // Force the next ensure to fetch by expiring the margin.
        m.lock().current.as_mut().unwrap().usable_until =
            SystemTime::now() + Duration::from_secs(60);
        m.ensure().await.unwrap();
        assert_eq!(m.current().unwrap(), first);
        let wait = m.next_wait();
        assert!(
            wait > Duration::from_secs(4) && wait <= MIN_BACKOFF,
            "{wait:?}"
        );
        let _guard = m.fetch_lock.lock().await;
        let _ = m.fetch_now().await;
        assert_eq!(m.lock().backoff, MIN_BACKOFF * 2);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn forget_drops_the_token_and_discards_a_fetch_already_running() {
        let (entered_tx, mut entered) = tokio::sync::mpsc::unbounded_channel();
        let (release, release_rx) = std::sync::mpsc::channel();
        let source = Arc::new(Gated {
            inner: Scripted {
                calls: AtomicUsize::new(0),
                lifetime_secs: 3600,
                fail_from: usize::MAX,
                delay: Duration::ZERO,
                forgets: AtomicUsize::new(0),
            },
            entered: entered_tx,
            release: std::sync::Mutex::new(release_rx),
        });
        let m = Arc::new(ManagedToken::new(
            Arc::clone(&source) as Arc<dyn TokenSource>
        ));
        release.send(()).unwrap();
        m.ensure().await.unwrap();
        entered.recv().await.unwrap();
        m.forget();
        assert!(m.current().is_err());
        assert_eq!(source.inner.forgets.load(Ordering::SeqCst), 1);
        // A fetch that overlaps `forget` does not install its token. The source waits until
        // released, so `forget` lands inside the fetch whatever the machine's load.
        let racing = Arc::clone(&m);
        let fetch = tokio::spawn(async move {
            let _guard = racing.fetch_lock.lock().await;
            racing.fetch_now().await
        });
        entered.recv().await.unwrap();
        m.forget();
        release.send(()).unwrap();
        assert!(fetch.await.unwrap().is_err());
        // `ensure` overlapping `forget` still ends with a token: it fetches once more.
        let racing = Arc::clone(&m);
        let ensure = tokio::spawn(async move { racing.ensure().await });
        entered.recv().await.unwrap();
        m.forget();
        release.send(()).unwrap();
        entered.recv().await.unwrap();
        release.send(()).unwrap();
        ensure.await.unwrap().unwrap();
        assert!(m.current().is_ok());
        m.forget();
        assert!(m.current().is_err());
        release.send(()).unwrap();
        m.ensure().await.unwrap();
        assert!(m.current().is_ok());
    }

    /// A [`Scripted`] source whose fetch reports that it started and then waits to be released,
    /// so a test can act during a fetch without depending on timing.
    #[derive(Debug)]
    struct Gated {
        inner: Scripted,
        entered: tokio::sync::mpsc::UnboundedSender<()>,
        release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
    }

    impl TokenSource for Gated {
        fn fetch(&self) -> Result<FetchedToken, AuthError> {
            let _ = self.entered.send(());
            self.release
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(30))
                .expect("the test releases every fetch");
            self.inner.fetch()
        }
        fn forget(&self) {
            self.inner.forget();
        }
        fn describe(&self) -> String {
            self.inner.describe()
        }
    }

    /// A rejected token is replaced at once, by `ensure` and by the refresh task, even while
    /// the 30 s block is set: the block only stops further rejections (see `AuthStatus`).
    #[tokio::test(flavor = "current_thread")]
    async fn a_rejection_fetches_a_fresh_token_at_once() {
        let source = Arc::new(Scripted {
            calls: AtomicUsize::new(0),
            lifetime_secs: 3600,
            fail_from: usize::MAX,
            delay: Duration::ZERO,
            forgets: AtomicUsize::new(0),
        });
        let m = Arc::new(ManagedToken::new(
            Arc::clone(&source) as Arc<dyn TokenSource>
        ));
        m.ensure().await.unwrap();
        m.block_refetch();
        m.reject_if_current(None);
        m.ensure().await.unwrap();
        assert_eq!(
            source.calls.load(Ordering::SeqCst),
            2,
            "ensure did not fetch"
        );
        assert!(!m.lock().rejected);
        // The refresh task, woken by the rejection, fetches without waiting for the block.
        let task = tokio::spawn(m.refresh_task().expect("the task"));
        m.reject_if_current(None);
        tokio::time::timeout(Duration::from_secs(5), async {
            while source.calls.load(Ordering::SeqCst) < 3 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the refresh task fetches at once");
        assert!(m.refetch_blocked(), "the block stays for the status layer");
        task.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn short_lived_tokens_coalesce_across_waiters() {
        let source = Arc::new(Scripted {
            calls: AtomicUsize::new(0),
            lifetime_secs: 60,
            fail_from: usize::MAX,
            delay: Duration::from_millis(10),
            forgets: AtomicUsize::new(0),
        });
        let m = ManagedToken::new(source.clone());
        tokio::try_join!(m.ensure(), m.ensure(), m.ensure()).unwrap();
        assert_eq!(source.calls.load(Ordering::SeqCst), 1);
        m.lock().short_refresh_at = Some(Instant::now());
        m.ensure().await.unwrap();
        assert_eq!(source.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_short_lived_token_is_not_refreshed_in_a_tight_loop() {
        let m = managed(60, usize::MAX, 0);
        m.ensure().await.unwrap();
        let wait = m.next_wait();
        assert!(
            wait >= MIN_BACKOFF && wait <= Duration::from_secs(30),
            "{wait:?}"
        );
        let long = managed(3600, usize::MAX, 0);
        long.ensure().await.unwrap();
        assert!(
            long.next_attempt_in() > Duration::from_secs(3600 - 5 * 60 - 5),
            "{:?}",
            long.next_attempt_in()
        );
        // The task wakes at least once a minute, so wall-clock expiry after a suspend is
        // noticed then.
        assert_eq!(long.next_wait(), MAX_REFRESH_SLEEP);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn the_refresh_task_ends_once_the_token_is_dropped() {
        let m = managed(3600, usize::MAX, 0);
        m.ensure().await.unwrap();
        // Due in 50 ms, so the task wakes soon after the token is dropped.
        m.lock().current.as_mut().unwrap().usable_until =
            SystemTime::now() + REFRESH_MARGIN + Duration::from_millis(50);
        let handle = tokio::spawn(m.refresh_task().expect("the task"));
        // Let the task start its sleep.
        tokio::time::sleep(Duration::from_millis(10)).await;
        let weak = Arc::downgrade(&m);
        drop(m);
        assert!(
            weak.upgrade().is_none(),
            "the sleeping task must not hold the token"
        );
        tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("the task ends at its next wake-up")
            .expect("the task does not panic");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn without_a_usable_token_the_error_is_reported_and_retries_wait_for_the_backoff() {
        let source = Arc::new(Scripted {
            calls: AtomicUsize::new(0),
            lifetime_secs: 3600,
            fail_from: 0,
            delay: Duration::ZERO,
            forgets: AtomicUsize::new(0),
        });
        let m = ManagedToken::new(Arc::clone(&source) as Arc<dyn TokenSource>);
        let err = m.ensure().await.unwrap_err();
        assert_eq!(err.message(), "fail 0");
        assert_eq!(m.current().unwrap_err().message(), "fail 0");
        // A second connection inside the backoff gets the same error without a new fetch.
        assert_eq!(m.ensure().await.unwrap_err().message(), "fail 0");
        assert_eq!(source.calls.load(Ordering::SeqCst), 1);
        m.lock().retry_at = Some(Instant::now());
        assert_eq!(m.ensure().await.unwrap_err().message(), "fail 1");
        assert_eq!(source.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn the_refresh_task_renews_before_expiry_and_starts_once() {
        let m = managed(3600, usize::MAX, 0);
        m.ensure().await.unwrap();
        let first = m.current().unwrap();
        // Make the token due for refresh in 50 ms.
        m.lock().current.as_mut().unwrap().usable_until =
            SystemTime::now() + REFRESH_MARGIN + Duration::from_millis(50);
        let task = m.refresh_task().expect("first call returns the task");
        assert!(m.refresh_task().is_none());
        drop(task);
        let handle = tokio::spawn(m.refresh_task().unwrap());
        for _ in 0..200 {
            tokio::time::sleep(Duration::from_millis(10)).await;
            if m.current().unwrap() != first {
                break;
            }
        }
        assert_ne!(m.current().unwrap(), first);
        handle.abort();
        let _ = handle.await;
        assert!(m.refresh_task().is_some());
    }
}
