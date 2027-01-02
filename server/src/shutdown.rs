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

//! Stopping a listener: refuse new connections at once and give open ones a limited time.
//!
//! # Invariants
//! The listening socket is closed before tonic starts to drain. tonic alone stops accepting but
//! keeps the socket open until the last connection ends, and the kernel completes connections
//! that nobody will ever answer.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use futures::Stream;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio_stream::wrappers::TcpListenerStream;

/// The connections `listener` accepts until `shutdown` resolves, and a future that resolves once
/// the listening socket is closed after that. Pass both to tonic's `serve_with_incoming_shutdown`.
///
/// Every accepted socket gets `TCP_NODELAY`: tonic's `Server::tcp_nodelay` does nothing for a
/// server that is given its connections, and without it short client connections stall for 40 ms.
pub fn accept_until(
    listener: TcpListener,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> (AcceptUntil, impl Future<Output = ()> + Send + 'static) {
    let (closed_tx, closed_rx) = oneshot::channel();
    let incoming = AcceptUntil {
        open: Some((
            TcpListenerStream::new(listener),
            Box::pin(shutdown),
            closed_tx,
        )),
    };
    // An error means the stream was dropped, and the socket with it.
    (incoming, async move {
        let _ = closed_rx.await;
    })
}

type Shutdown = Pin<Box<dyn Future<Output = ()> + Send>>;

/// See [`accept_until`].
pub struct AcceptUntil {
    /// `None` once the socket is closed.
    open: Option<(TcpListenerStream, Shutdown, oneshot::Sender<()>)>,
}

impl Stream for AcceptUntil {
    type Item = io::Result<TcpStream>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let Some((_, shutdown, _)) = &mut self.open
            && shutdown.as_mut().poll(cx).is_ready()
            && let Some((listener, _, closed)) = self.open.take()
        {
            drop(listener);
            let _ = closed.send(());
        }
        let Some((listener, ..)) = &mut self.open else {
            // Not the end of the stream: tonic would then skip the graceful part and wait on
            // connections it never told to finish. The `closed` signal wakes it instead.
            return Poll::Pending;
        };
        Pin::new(listener).poll_next(cx).map(|accepted| {
            accepted.map(|res| {
                res.inspect(|stream| {
                    let _ = stream.set_nodelay(true);
                })
            })
        })
    }
}

/// Runs `serve` to its end, but for at most `grace` after `shutdown` resolves (`None`: no limit).
/// Returns `None` when the time ran out; the connections still open are then cut off when the
/// process exits.
pub async fn drain_within<T>(
    serve: impl Future<Output = T>,
    shutdown: impl Future<Output = ()>,
    grace: Option<Duration>,
) -> Option<T> {
    let out_of_time = async {
        shutdown.await;
        match grace {
            Some(grace) => tokio::time::sleep(grace).await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        biased;
        served = serve => Some(served),
        () = out_of_time => None,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::sync::{Notify, watch};

    use super::*;

    /// While a request is still running, a new connection is refused, and the request finishes.
    #[tokio::test]
    async fn shutdown_refuses_new_connections_and_lets_a_running_request_finish() {
        let (started, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let (on_start, on_release) = (started.clone(), release.clone());
        let app = axum::Router::new().route(
            "/slow",
            axum::routing::get(|| async move {
                on_start.notify_one();
                on_release.notified().await;
                "finished"
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, mut stopped) = watch::channel(false);
        let (incoming, closed) = accept_until(listener, async move {
            let _ = stopped.wait_for(|&s| s).await;
        });
        let server = tokio::spawn(
            tonic::transport::Server::builder()
                .accept_http1(true)
                .add_routes(tonic::service::Routes::from(app))
                .serve_with_incoming_shutdown(incoming, closed),
        );

        let mut running = TcpStream::connect(addr).await.unwrap();
        running
            .write_all(b"GET /slow HTTP/1.1\r\nhost: test\r\nconnection: close\r\n\r\n")
            .await
            .unwrap();
        started.notified().await;
        stop.send(true).unwrap();
        let refused = async {
            loop {
                match TcpStream::connect(addr).await {
                    Err(e) if e.kind() == io::ErrorKind::ConnectionRefused => break,
                    _ => tokio::time::sleep(Duration::from_millis(5)).await,
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(5), refused)
            .await
            .expect("the port should refuse connections while a request is still running");
        assert!(!server.is_finished(), "the running request was dropped");

        release.notify_one();
        let mut response = String::new();
        running.read_to_string(&mut response).await.unwrap();
        assert!(response.ends_with("finished"), "{response}");
        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("the server should stop once the request is done")
            .unwrap()
            .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn draining_ends_at_the_limit_and_only_after_shutdown() {
        let limit = Duration::from_secs(8);
        let hour = Duration::from_secs(3600);
        let start = tokio::time::Instant::now();
        let shutdown = tokio::time::sleep(hour);
        let drain = drain_within(std::future::pending::<()>(), shutdown, Some(limit));
        let drained = tokio::time::timeout(2 * hour, drain).await;
        assert_eq!(drained.expect("the limit should end the drain"), None);
        assert_eq!(start.elapsed().as_secs(), 3608);

        // Without a limit, and when it ends in time, the server's own end counts.
        let serve = async {
            tokio::time::sleep(hour).await;
            7
        };
        assert_eq!(drain_within(serve, async {}, None).await, Some(7));
        assert_eq!(
            drain_within(async { 7 }, async {}, Some(limit)).await,
            Some(7)
        );
    }
}
