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

//! The accept loop of the main gRPC listener and of the observability listener.
//!
//! # Failure Modes
//! tonic 0.12 ends its accept stream at the first error it yields, and the server then returns
//! as if shut down, with exit code 0 and no error. An `accept` error is a condition of the
//! moment, not of the listener: too many open files (`EMFILE`, `ENFILE`), no buffer space, or a
//! connection that the peer aborted before it was accepted. [`accept_stream`] therefore never
//! yields an error. It logs the error (at most once per [`ACCEPT_ERROR_WARNING_INTERVAL`]),
//! counts it, waits [`ACCEPT_ERROR_BACKOFF`] so a persistent `EMFILE` does not spin a core, and
//! accepts again; connections queue in the kernel backlog meanwhile. A connection its peer
//! aborted is only skipped: it is the client's doing, so it neither counts towards the alert
//! nor delays the connections behind it.

use std::future::Future;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use futures::Stream;
use tokio::net::{TcpListener, TcpStream};

/// How long the loop waits after an `accept` error before accepting again.
pub const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(100);

/// At most one warning per this interval while `accept` keeps failing.
pub const ACCEPT_ERROR_WARNING_INTERVAL: Duration = Duration::from_secs(10);

/// Accepted connections of `listener`, with `TCP_NODELAY` set (tonic's own setting is ignored
/// by `serve_with_incoming_shutdown`, and delayed ACKs stall short CLI calls by 40 ms). The
/// stream never ends and never yields an error; `errors` counts the `accept` errors it skipped,
/// except connections their peer aborted.
pub fn accept_stream(
    listener: TcpListener,
    errors: Arc<AtomicU64>,
) -> impl Stream<Item = io::Result<TcpStream>> {
    let listener = Arc::new(listener);
    retrying_accept(
        move || {
            let listener = Arc::clone(&listener);
            async move {
                let (stream, _) = listener.accept().await?;
                // Best effort: a socket that refuses the option still serves.
                let _ = stream.set_nodelay(true);
                Ok(stream)
            }
        },
        errors,
    )
}

/// Whether an `accept` error concerns only the connection it would have returned.
fn aborted_by_peer(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionRefused
    )
}

/// The successes of repeated `accept` calls; see the module documentation for errors.
fn retrying_accept<T, F, Fut>(
    accept: F,
    errors: Arc<AtomicU64>,
) -> impl Stream<Item = io::Result<T>>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = io::Result<T>>,
{
    let state = (accept, errors, None::<Instant>, 0u64);
    futures::stream::unfold(
        state,
        |(mut accept, errors, mut last_warning, mut unreported)| async move {
            loop {
                match accept().await {
                    Ok(conn) => {
                        return Some((Ok(conn), (accept, errors, last_warning, unreported)));
                    }
                    // The failed call removed the aborted connection from the queue, so
                    // accepting again at once cannot spin.
                    Err(err) if aborted_by_peer(&err) => {
                        tracing::debug!(error = %err, "a client left before it was accepted");
                    }
                    Err(err) => {
                        errors.fetch_add(1, Ordering::Relaxed);
                        unreported += 1;
                        let now = Instant::now();
                        if last_warning.is_none_or(|at| {
                            now.duration_since(at) >= ACCEPT_ERROR_WARNING_INTERVAL
                        }) {
                            tracing::warn!(
                                error = %err,
                                kind = ?err.kind(),
                                failures = unreported,
                                "accepting a connection failed; retrying (too many open \
                                 files shows as EMFILE). See jj_server_accept_errors_total"
                            );
                            last_warning = Some(now);
                            unreported = 0;
                        }
                        tokio::time::sleep(ACCEPT_ERROR_BACKOFF).await;
                    }
                }
            }
        },
    )
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use futures::StreamExt as _;

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn accept_errors_are_skipped_counted_and_backed_off() {
        let results: VecDeque<io::Result<u32>> = VecDeque::from([
            Err(io::Error::from_raw_os_error(24)), // EMFILE
            Err(io::Error::from(io::ErrorKind::ConnectionAborted)),
            Ok(1),
            Err(io::Error::from_raw_os_error(24)),
            Ok(2),
        ]);
        let results = std::sync::Mutex::new(results);
        let errors = Arc::new(AtomicU64::new(0));
        let start = tokio::time::Instant::now();
        let stream = retrying_accept(
            || {
                let next = results.lock().expect("not poisoned").pop_front();
                async move { next.unwrap_or(Ok(0)) }
            },
            Arc::clone(&errors),
        );
        let got: Vec<u32> = stream
            .take(3)
            .map(|res| res.expect("the stream yields no error"))
            .collect()
            .await;
        assert_eq!(got, [1, 2, 0]);
        // The aborted connection is neither counted nor waited for; each other error waits for
        // the backoff before the next accept.
        assert_eq!(errors.load(Ordering::Relaxed), 2);
        let took = tokio::time::Instant::now() - start;
        assert!(
            took >= ACCEPT_ERROR_BACKOFF * 2 && took < ACCEPT_ERROR_BACKOFF * 3,
            "{took:?}"
        );
    }
}
