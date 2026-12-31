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

//! Dialling an origin's channel.
//!
//! # Invariants
//! An origin whose host is the name `localhost` is exempt from the plaintext rule
//! ([`crate::Origin::is_loopback`]), so it is never handed to the resolver: `getaddrinfo` could
//! answer with a non-loopback address and the credential would leave in clear. [`connect`]
//! dials `127.0.0.1`, then `::1`, at the origin's port instead. Only the TCP connection
//! changes: the endpoint still carries the origin, so the HTTP/2 `:authority`, the TLS server
//! name and the caller's channel-pool key stay `localhost`. Every other host is dialled as
//! tonic dials it; IP literals never reach a resolver there.
//!
//! The time limit given to [`connect`] bounds the whole dial: the lookup, every address tried
//! and the TLS handshake. tonic's own `Endpoint::connect` would leave the handshake unbounded.

use std::future::Future;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use http::Uri;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;
use tonic::transport::{Channel, Endpoint};

/// The addresses `localhost` is dialled at, in order.
const LOOPBACK: [IpAddr; 2] = [
    IpAddr::V4(Ipv4Addr::LOCALHOST),
    IpAddr::V6(Ipv6Addr::LOCALHOST),
];

/// Whether `host` is the name exempt from the plaintext rule as loopback. Shared with
/// [`crate::Origin::is_loopback`], so the name that is exempt is the name dialled without a
/// lookup.
pub(crate) fn is_localhost_name(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
}

/// The port to dial at a literal loopback address when `uri` names `localhost`; `None` for
/// every other host.
fn localhost_port(uri: &Uri) -> Option<u16> {
    if !is_localhost_name(uri.host()?) {
        return None;
    }
    uri.port_u16().or(match uri.scheme_str() {
        Some(s) if s.eq_ignore_ascii_case("https") => Some(443),
        _ => Some(80),
    })
}

/// Connects `endpoint` within `limit`, which replaces the endpoint's `connect_timeout`; a
/// `localhost` endpoint is dialled at a literal loopback address with no resolver lookup (see
/// the module invariants).
pub async fn connect(
    endpoint: &Endpoint,
    limit: Duration,
) -> Result<Channel, tonic::transport::Error> {
    let endpoint = endpoint.clone().connect_timeout(limit);
    match localhost_port(endpoint.uri()) {
        Some(port) => {
            endpoint
                .connect_with_connector(LoopbackConnector { port })
                .await
        }
        // The connector `Endpoint::connect` would make. Passed in like this, tonic applies the
        // limit around the TLS handshake too, not only to the TCP connection.
        None => {
            let mut http = HttpConnector::new();
            http.enforce_http(false);
            http.set_nodelay(true);
            // Shared out over the addresses, so a dead one leaves time for the next.
            http.set_connect_timeout(Some(limit));
            endpoint.connect_with_connector(http).await
        }
    }
}

/// Dials `127.0.0.1`, then `::1`, at a fixed port, with `TCP_NODELAY` (every caller sets
/// it). The `Uri` it is called with is not read, so no name in it can reach a resolver. An
/// endpoint's `tcp_keepalive` is not applied (tonic sets it in its own connector only); no
/// caller sets it, and HTTP/2 keepalive works as usual.
#[derive(Clone, Copy, Debug)]
struct LoopbackConnector {
    port: u16,
}

impl tower_service::Service<Uri> for LoopbackConnector {
    type Response = TokioIo<TcpStream>;
    type Error = io::Error;
    type Future = Pin<Box<dyn Future<Output = io::Result<Self::Response>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _uri: Uri) -> Self::Future {
        let port = self.port;
        Box::pin(async move {
            let [v4, v6] = LOOPBACK.map(|ip| SocketAddr::new(ip, port));
            // The IPv4 error is reported when both fail: 127.0.0.1 is the address tried first.
            let stream = match TcpStream::connect(v4).await {
                Ok(stream) => stream,
                Err(e) => TcpStream::connect(v6).await.map_err(|_| e)?,
            };
            stream.set_nodelay(true)?;
            Ok(TokioIo::new(stream))
        })
    }
}

#[cfg(test)]
mod tests {
    use tokio::net::TcpListener;
    use tonic::transport::ClientTlsConfig;
    use tower_service::Service as _;

    use super::*;

    #[test]
    fn only_the_name_localhost_is_dialled_without_a_lookup() {
        for (uri, port) in [
            ("http://localhost:8080", Some(8080)),
            ("http://LOCALHOST:1", Some(1)),
            ("http://localhost", Some(80)),
            ("https://localhost", Some(443)),
            ("http://localhost.example:1", None),
            ("http://sub.localhost:1", None),
            ("http://127.0.0.1:1", None),
            ("http://[::1]:1", None),
            ("https://jj.example.com", None),
        ] {
            assert_eq!(localhost_port(&uri.parse().unwrap()), port, "{uri}");
        }
    }

    /// The connector dials the loopback address whatever name it is called with: given a name
    /// in `.invalid` (RFC 6761: never resolves), it still reaches a listener on 127.0.0.1, so
    /// no lookup takes part.
    #[tokio::test(flavor = "current_thread")]
    async fn localhost_is_dialled_at_127_0_0_1_without_a_lookup() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let uri: Uri = format!("http://jj-server.invalid:{port}").parse().unwrap();
        let io = LoopbackConnector { port }.call(uri).await.unwrap();
        let (_, peer) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            io.inner().peer_addr().unwrap().ip(),
            IpAddr::V4(Ipv4Addr::LOCALHOST)
        );
        assert!(peer.ip().is_loopback());
        assert!(io.inner().nodelay().unwrap());
    }

    /// With nothing on 127.0.0.1 at the port, `::1` is tried next.
    #[tokio::test(flavor = "current_thread")]
    async fn localhost_falls_back_to_ipv6_loopback() {
        let Ok(listener) = TcpListener::bind((Ipv6Addr::LOCALHOST, 0)).await else {
            // No IPv6 loopback on this machine: nothing to fall back to.
            return;
        };
        let port = listener.local_addr().unwrap().port();
        let uri: Uri = format!("http://jj-server.invalid:{port}").parse().unwrap();
        let io = LoopbackConnector { port }.call(uri).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), listener.accept())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            io.inner().peer_addr().unwrap().ip(),
            IpAddr::V6(Ipv6Addr::LOCALHOST)
        );
    }

    /// With a listener on both loopback addresses, `localhost` reaches the IPv4 one, which the
    /// connector tries first. A resolver that answers `::1` first would reach the other.
    #[tokio::test(flavor = "current_thread")]
    async fn connect_dials_localhost_through_the_loopback_connector() {
        let v4 = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = v4.local_addr().unwrap().port();
        let Ok(v6) = TcpListener::bind((Ipv6Addr::LOCALHOST, port)).await else {
            // No IPv6 loopback, or the port is taken there: nothing to tell apart.
            return;
        };
        let endpoint = Endpoint::from_shared(format!("http://localhost:{port}")).unwrap();
        let _channel = connect(&endpoint, Duration::from_secs(5)).await.unwrap();
        let reached = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                r = v4.accept() => r.map(|_| "127.0.0.1"),
                r = v6.accept() => r.map(|_| "::1"),
            }
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(reached, "127.0.0.1", "localhost went through the resolver");
    }

    /// A `localhost` channel is connected through the loopback connector, and keeps
    /// `localhost` as its URI (the `:authority` and the TLS server name come from it).
    #[tokio::test(flavor = "current_thread")]
    async fn a_localhost_endpoint_connects_to_the_loopback_listener() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let endpoint = Endpoint::from_shared(format!("http://localhost:{port}")).unwrap();
        let accepted = tokio::spawn(async move { listener.accept().await.map(|(_, peer)| peer) });
        let _channel = connect(&endpoint, Duration::from_secs(5)).await.unwrap();
        assert_eq!(endpoint.uri().host(), Some("localhost"));
        let peer = tokio::time::timeout(Duration::from_secs(5), accepted)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(peer.ip().is_loopback());
    }

    /// A server that accepts the connection and then says nothing, so the TLS handshake never
    /// ends, fails the dial at the limit, whatever the host.
    #[tokio::test(flavor = "current_thread")]
    async fn a_silent_tls_server_fails_the_dial_at_the_limit() {
        // As every caller does: a workspace build enables two providers, and rustls picks none.
        let _ = rustls::crypto::ring::default_provider().install_default();
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        for host in ["127.0.0.1", "localhost"] {
            let endpoint = Endpoint::from_shared(format!("https://{host}:{port}"))
                .unwrap()
                .tls_config(ClientTlsConfig::new())
                .unwrap();
            let (dialled, accepted) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(
                    connect(&endpoint, Duration::from_millis(300)),
                    listener.accept()
                )
            })
            .await
            .unwrap_or_else(|_| panic!("{host}: the dial outlived its limit"));
            accepted.unwrap();
            assert!(dialled.is_err(), "{host}: connected without a handshake");
        }
    }
}
