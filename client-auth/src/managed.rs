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
//! token weakly and ends once the token is dropped. The fetch thread itself holds the fetch lock
//! and installs the token, so a caller that gives up during a fetch (a call's deadline) neither
//! loses the token nor lets a second fetch start beside the first. [`ManagedToken::forget`] drops the
//! token and its stored copy; a fetch that started before it is discarded, and the caller
//! that awaited it fetches once more (the generation guards this process only).
//! [`ManagedToken::reject_if_current`] makes sure the stored copy of the rejected token is not
//! served again (it is deleted at once, or by the next fetch if another process holds the
//! entry's lock, and only if the store still holds that token, keeping a newer token another
//! process stored), but the rejected token keeps being sent until a fetch
//! replaces it, so no call fails locally for want of one. A renewal already running is kept if
//! it brings another token. [`ManagedToken::set_aside_if_current`] does the same without
//! touching the stored copy.
//! All of them wake the refresh task, so a client that is already connected gets a fresh token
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
/// Longest wait between the fetches that `not-admitted` refusals start.
const MAX_NOT_ADMITTED_BACKOFF: Duration = Duration::from_secs(5 * 60);

#[derive(Default)]
struct State {
    current: Option<FetchedToken>,
    // Share the short-token renewal deadline across foreground and background fetches.
    short_refresh_at: Option<Instant>,
    last_error: Option<AuthError>,
    retry_at: Option<Instant>,
    backoff: Duration,
    /// Bumped by [`ManagedToken::forget`]; a fetch that started before is discarded.
    generation: u64,
    /// How many times a server refused the current token. A fetch that started before a refusal
    /// is discarded only if it brings the refused token again, or fails.
    refusals: u64,
    /// The server rejected `current`. It keeps being sent until a fetch replaces it, so calls
    /// made meanwhile reach the server and wait for that one fetch in their retry, instead of
    /// failing locally for want of a token.
    rejected: bool,
    /// Until then, a server rejection does not drop the token or fetch a new one: a fresh
    /// token was just rejected, so another would be too.
    refetch_blocked_until: Option<Instant>,
    /// Until then, a `not-admitted` refusal fetches no token. Kept apart from
    /// `refetch_blocked_until`, so this longer wait never holds up the replacement of a token
    /// that a server rejected as invalid.
    not_admitted_until: Option<Instant>,
    /// The last wait that `not_admitted_until` was set to; zero once a call was admitted.
    not_admitted_backoff: Duration,
}

pub(crate) struct ManagedToken {
    source: Arc<dyn TokenSource>,
    state: Mutex<State>,
    fetch_lock: Arc<tokio::sync::Mutex<()>>,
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
            fetch_lock: Arc::new(tokio::sync::Mutex::new(())),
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
    /// If the caller drops this future while a fetch runs (the status layer does at a call's
    /// deadline), the fetch thread finishes on its own and still installs its token; a later
    /// call waits for that fetch instead of starting a second one.
    pub(crate) async fn ensure(self: &Arc<Self>) -> Result<(), AuthError> {
        if !self.needs_fetch(REFRESH_MARGIN) {
            return Ok(());
        }
        let guard = Arc::clone(&self.fetch_lock).lock_owned().await;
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
        let started = self.epoch();
        let (mut result, guard) = self.fetch_now(guard).await;
        // A `forget` or a refusal during the fetch discarded its token; fetch once more for
        // this caller.
        if result.is_err()
            && self.epoch() != started
            && let Some(guard) = guard
        {
            (result, _) = self.fetch_now(guard).await;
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
    pub(crate) async fn ensure_replaced(self: &Arc<Self>) -> Result<(), AuthError> {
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

    /// Fetches once. The fetch thread holds `guard` (of `fetch_lock`) and installs the result,
    /// whether or not the caller still waits; the guard comes back with the result, unless the
    /// thread could not start or panicked.
    async fn fetch_now(
        self: &Arc<Self>,
        guard: tokio::sync::OwnedMutexGuard<()>,
    ) -> (
        Result<(), AuthError>,
        Option<tokio::sync::OwnedMutexGuard<()>>,
    ) {
        let started = self.epoch();
        let this = Arc::clone(self);
        let fetched = run_blocking(move || {
            let result = this.install(started, this.source.fetch());
            Ok((result, guard))
        })
        .await;
        match fetched {
            Ok((result, guard)) => (result, Some(guard)),
            Err(e) => (self.install(started, Err(e)), None),
        }
    }

    /// What a fetch compares to see whether a `forget` or a refusal overlapped it.
    fn epoch(&self) -> (u64, u64) {
        let st = self.lock();
        (st.generation, st.refusals)
    }

    /// Records the result of a fetch that started at `started` (see [`Self::epoch`]). Blocking
    /// when it discards a token.
    fn install(
        &self,
        started: (u64, u64),
        result: Result<FetchedToken, AuthError>,
    ) -> Result<(), AuthError> {
        let mut st = self.lock();
        // A renewal that was running when the server refused the old token is still welcome if
        // it brings another one.
        let replaces_refused = matches!((&result, &st.current), (Ok(new), Some(refused))
            if new.header != refused.header);
        if st.generation != started.0 || (st.refusals != started.1 && !replaces_refused) {
            drop(st);
            // The fetch may have stored its token after `forget` deleted the stored copy, so
            // that stored copy must not be served again; another process's newer token is kept.
            if let Ok(tok) = &result {
                self.source.discard(tok);
                self.source.purge(tok);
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

    /// Whether a `not-admitted` refusal of `sent` may fetch a token now. It may not when `sent` was
    /// replaced already or is being replaced: no fetch would follow, so no wait starts either. If so, it starts the stop of
    /// [`Self::block_refetch`], and the next refusal of this kind has to wait longer: 30 s,
    /// doubling to [`MAX_NOT_ADMITTED_BACKOFF`] until [`Self::admitted`].
    pub(crate) fn start_not_admitted_fetch(&self, sent: Option<&[u8]>) -> bool {
        let now = Instant::now();
        let mut st = self.lock();
        let replaceable = !st.rejected
            && st
                .current
                .as_ref()
                .is_some_and(|current| sent.is_none_or(|sent| current.header.as_bytes() == sent));
        if !replaceable {
            return false;
        }
        if [st.refetch_blocked_until, st.not_admitted_until]
            .into_iter()
            .flatten()
            .any(|until| until > now)
        {
            return false;
        }
        st.not_admitted_backoff =
            (st.not_admitted_backoff * 2).clamp(REJECTED_TOKEN_BACKOFF, MAX_NOT_ADMITTED_BACKOFF);
        st.not_admitted_until = Some(now + st.not_admitted_backoff);
        st.refetch_blocked_until = Some(now + REJECTED_TOKEN_BACKOFF);
        true
    }

    #[cfg(test)]
    pub(crate) fn waits_after_not_admitted(&self) -> bool {
        self.lock().not_admitted_until.is_some()
    }

    /// A server answered a call: the next `not-admitted` refusal is a new one.
    pub(crate) fn admitted(&self) {
        let mut st = self.lock();
        st.not_admitted_until = None;
        st.not_admitted_backoff = Duration::ZERO;
    }

    pub(crate) fn refetch_blocked(&self) -> bool {
        self.lock()
            .refetch_blocked_until
            .is_some_and(|until| until > Instant::now())
    }

    /// Marks the token rejected only if it is still the one whose `authorization` value is
    /// `sent` (any current token when `sent` is `None`), and not already marked: a concurrent
    /// call may already have marked or replaced it. The refresh task is woken, but the token
    /// keeps being sent until the fetch replaces it.
    ///
    /// The stored copy is deleted on a thread of its own, and this waits for that (a few
    /// milliseconds), so a command that exits next does not leave it to the next command. A
    /// caller that gives up while waiting loses nothing: the deletion goes on, and this process
    /// already avoids the token.
    pub(crate) async fn reject_if_current(&self, sent: Option<&[u8]>) {
        let Some(token) = self.mark_rejected(sent, |source, token| source.discard(token)) else {
            return;
        };
        let source = Arc::clone(&self.source);
        let purged = run_blocking(move || {
            source.purge(&token);
            Ok(())
        })
        .await;
        if let Err(e) = purged {
            tracing::debug!("a rejected jj-server token may still be in the cache: {e}");
        }
    }

    /// [`ManagedToken::reject_if_current`] for a server that verified the token but does not
    /// admit its user: a fresh token may help here, and the stored copy stays, because the token
    /// is still good for other servers.
    pub(crate) fn set_aside_if_current(&self, sent: Option<&[u8]>) {
        self.mark_rejected(sent, |source, token| source.set_aside(token));
    }

    /// Marks the current token rejected, tells the source with `tell`, and returns the token;
    /// `None` if it is not `sent` or already marked. `tell` runs under the state lock, so no
    /// fetch can install the token as good in between; it must not block.
    fn mark_rejected(
        &self,
        sent: Option<&[u8]>,
        tell: impl FnOnce(&dyn TokenSource, &FetchedToken),
    ) -> Option<FetchedToken> {
        let mut st = self.lock();
        let current = st.current.clone()?;
        if st.rejected || sent.is_some_and(|sent| current.header.as_bytes() != sent) {
            return None;
        }
        tell(self.source.as_ref(), &current);
        st.rejected = true;
        st.refusals += 1;
        drop(st);
        self.wake.notify_one();
        Some(current)
    }

    /// Whether a call refused with `sent` can expect another token without a new rejection: one
    /// is there already, or the token is marked and its one replacement is on the way.
    pub(crate) fn replacement_expected(&self, sent: Option<&[u8]>) -> bool {
        let st = self.lock();
        st.rejected
            || matches!((&st.current, sent), (Some(current), Some(sent))
                if current.header.as_bytes() != sent)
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
        st.not_admitted_until = None;
        st.not_admitted_backoff = Duration::ZERO;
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
            let guard = Arc::clone(&token.fetch_lock).lock_owned().await;
            // After a failure the backoff alone decides: a wake from the capped sleep inside the
            // renewal margin must not shorten it.
            let retry_at = token.lock().retry_at;
            let due = match retry_at {
                Some(at) => at <= Instant::now(),
                None => token.needs_fetch(REFRESH_MARGIN),
            };
            if due && let (Err(e), _) = token.fetch_now(guard).await {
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

    /// Each `not-admitted` refusal after a wait doubles the next one, up to 5 minutes, and an
    /// admitted call starts over. The stop for rejected tokens stays at 30 s all the while.
    #[tokio::test]
    async fn repeated_not_admitted_refusals_wait_longer_until_a_call_is_admitted() {
        let m = managed(3600, usize::MAX, 0);
        assert!(!m.start_not_admitted_fetch(None), "no token to replace");
        m.ensure().await.unwrap();
        // A late refusal of a token that was replaced meanwhile fetches nothing, so it must not
        // make the next refusal wait.
        assert!(!m.start_not_admitted_fetch(Some(b"Bearer replaced")));
        assert!(!m.waits_after_not_admitted() && !m.refetch_blocked());
        // Both stops end, as if their time had passed.
        let pass_time = || {
            let mut st = m.lock();
            st.refetch_blocked_until = None;
            st.not_admitted_until = None;
        };
        let round = || {
            assert!(m.start_not_admitted_fetch(None));
            assert!(!m.start_not_admitted_fetch(None), "one fetch per wait");
            let st = m.lock();
            let left = |until: Option<Instant>| {
                until
                    .unwrap()
                    .saturating_duration_since(Instant::now())
                    .as_secs_f64()
                    .round()
            };
            (left(st.not_admitted_until), left(st.refetch_blocked_until))
        };
        let mut waits = Vec::new();
        for _ in 0..6 {
            waits.push(round());
            pass_time();
        }
        assert_eq!(
            waits,
            [30.0, 60.0, 120.0, 240.0, 300.0, 300.0].map(|wait| (wait, 30.0))
        );
        m.admitted();
        assert_eq!(round(), (30.0, 30.0));
        // The longer wait counts by itself, and so does the stop for rejected tokens.
        m.lock().refetch_blocked_until = None;
        assert!(!m.refetch_blocked() && !m.start_not_admitted_fetch(None));
        pass_time();
        m.block_refetch();
        assert!(!m.start_not_admitted_fetch(None));
        // Nor does one start while the replacement is on its way.
        pass_time();
        m.lock().rejected = true;
        assert!(!m.start_not_admitted_fetch(None));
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
        let m = Arc::new(ManagedToken::new(
            Arc::clone(&source) as Arc<dyn TokenSource>
        ));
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
        let guard = Arc::clone(&m.fetch_lock).lock_owned().await;
        let _ = m.fetch_now(guard).await;
        assert_eq!(m.lock().backoff, MIN_BACKOFF * 2);
    }

    /// The refresh task wakes at least once a minute; while a failed source backs off for
    /// longer than that, a wake inside the renewal margin does not run it.
    #[tokio::test(flavor = "current_thread")]
    async fn a_refresh_wake_does_not_override_backoff() {
        let m = managed(3600, 1, 0);
        m.ensure().await.unwrap();
        m.lock().current.as_mut().unwrap().usable_until =
            SystemTime::now() + REFRESH_MARGIN + Duration::from_millis(25);
        let mut task = std::pin::pin!(m.refresh_task().unwrap());
        // One poll starts the 25 ms sleep; the backoff is then set while the task sleeps.
        assert!(futures_poll_once(task.as_mut()).await);
        {
            let mut st = m.lock();
            st.current.as_mut().unwrap().usable_until = SystemTime::now() + Duration::from_secs(60);
            st.retry_at = Some(Instant::now() + Duration::from_secs(80));
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(250), task)
                .await
                .is_err()
        );
        // Every fetch after the first fails and would have set a backoff.
        assert!(m.lock().backoff.is_zero(), "fetched during backoff");
    }

    /// Polls `future` once; whether it is still pending.
    async fn futures_poll_once(mut future: std::pin::Pin<&mut impl Future<Output = ()>>) -> bool {
        std::future::poll_fn(|cx| std::task::Poll::Ready(future.as_mut().poll(cx).is_pending()))
            .await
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
            let guard = Arc::clone(&racing.fetch_lock).lock_owned().await;
            racing.fetch_now(guard).await.0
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

    /// A caller that gives up during a fetch loses nothing: the fetch installs its token, and
    /// the next caller waits for it instead of running the source again.
    #[tokio::test(flavor = "current_thread")]
    async fn a_fetch_outlives_a_caller_that_gives_up() {
        let source = Arc::new(Scripted {
            calls: AtomicUsize::new(0),
            lifetime_secs: 3600,
            fail_from: usize::MAX,
            delay: Duration::from_millis(300),
            forgets: AtomicUsize::new(0),
        });
        let m = Arc::new(ManagedToken::new(
            Arc::clone(&source) as Arc<dyn TokenSource>
        ));
        m.ensure().await.unwrap();
        let rejected = m.current().unwrap();
        m.reject_if_current(None).await;
        let gave_up = tokio::time::timeout(Duration::from_millis(50), m.ensure_replaced()).await;
        assert!(gave_up.is_err(), "the fetch takes 300 ms");
        m.ensure_replaced().await.unwrap();
        assert_ne!(m.current().unwrap(), rejected);
        assert_eq!(source.calls.load(Ordering::SeqCst), 2);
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
        m.reject_if_current(None).await;
        m.ensure().await.unwrap();
        assert_eq!(
            source.calls.load(Ordering::SeqCst),
            2,
            "ensure did not fetch"
        );
        assert!(!m.lock().rejected);
        // The refresh task, woken by the rejection, fetches without waiting for the block.
        let task = tokio::spawn(m.refresh_task().expect("the task"));
        m.reject_if_current(None).await;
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

    /// The server refuses the old token while its renewal is already running: the token that
    /// renewal brings is kept, and nothing more is fetched.
    #[tokio::test(flavor = "current_thread")]
    async fn a_renewal_running_at_a_refusal_keeps_its_new_token() {
        let (entered_tx, mut entered) = tokio::sync::mpsc::unbounded_channel();
        let (release, release_rx) = std::sync::mpsc::channel();
        let source = Arc::new(Gated {
            inner: Scripted {
                calls: AtomicUsize::new(0),
                lifetime_secs: 3600,
                // Only the first token and its renewal succeed.
                fail_from: 2,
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
        let old = m.current().unwrap();
        let renewing = Arc::clone(&m);
        let renewal = tokio::spawn(async move {
            let guard = Arc::clone(&renewing.fetch_lock).lock_owned().await;
            renewing.fetch_now(guard).await.0
        });
        entered.recv().await.unwrap();
        m.reject_if_current(Some(old.as_bytes())).await;
        // Enough for a needless second fetch too, which would fail.
        release.send(()).unwrap();
        release.send(()).unwrap();
        m.ensure_replaced().await.unwrap();
        renewal.await.unwrap().unwrap();
        assert_ne!(m.current().unwrap(), old);
        assert_eq!(source.inner.calls.load(Ordering::SeqCst), 2);
    }

    /// The server refuses a call that carried an older token after a newer one was installed: the
    /// newer one stays good and nothing is fetched.
    #[tokio::test(flavor = "current_thread")]
    async fn a_late_refusal_of_an_older_token_keeps_the_current_one() {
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
        let old = m.current().unwrap();
        m.reject_if_current(Some(old.as_bytes())).await;
        m.ensure().await.unwrap();
        let new = m.current().unwrap();
        assert_ne!(old, new);

        m.reject_if_current(Some(old.as_bytes())).await;
        assert!(!m.lock().rejected, "the newer token was marked rejected");
        m.ensure().await.unwrap();
        assert_eq!(m.current().unwrap(), new);
        assert_eq!(source.calls.load(Ordering::SeqCst), 2, "fetched again");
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
        let m = Arc::new(ManagedToken::new(source.clone()));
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
        let m = Arc::new(ManagedToken::new(
            Arc::clone(&source) as Arc<dyn TokenSource>
        ));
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
        // The reservation lasts as long as the task, not just until its first poll.
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(
            m.refresh_task().is_none(),
            "a second task beside a running one"
        );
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
