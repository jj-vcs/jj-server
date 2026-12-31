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

//! The `gce_metadata` source: a service-account ID token from the GCE metadata server.
//!
//! # Invariants
//! The request goes to the link-local metadata address `169.254.169.254:80`, never through
//! DNS, with `Metadata-Flavor: Google`, and asks for `format=full` so the token carries the
//! service account's `email` (the standard format has none). A response is accepted only with
//! status 200 and the `Metadata-Flavor: Google` response header. The response is bounded, and
//! one deadline ([`FETCH_DEADLINE`]) bounds the whole request from its start to the last byte
//! of the body, so a responder that drips bytes cannot hold a fetch (and the origin's fetch
//! lock, which new connections to the origin wait on) open past it. The client ignores proxy
//! variables (`HTTP_PROXY` and the like) and follows no redirect, so the service account's
//! token never passes through, or is fetched from, anything but the metadata address. The
//! blocking client never runs on a thread inside a Tokio runtime, where it would panic.

use std::io::Read as _;
use std::net::SocketAddr;
use std::time::{Duration, SystemTime};

use super::{FetchedToken, TokenSource};
use crate::error::{AuthError, LocalFailure};

const METADATA_ADDR: ([u8; 4], u16) = ([169, 254, 169, 254], 80);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
/// Bounds one fetch from its start to the last byte of the response.
const FETCH_DEADLINE: Duration = Duration::from_secs(5);
const MAX_RESPONSE_BYTES: u64 = 64 * 1024;

/// Validates a configured audience.
pub(crate) fn validate_audience(audience: &str) -> Result<(), String> {
    if audience.is_empty()
        || audience.len() > 2048
        || !audience.bytes().all(|b| b.is_ascii_graphic())
    {
        return Err("`audience` must be non-empty visible ASCII".to_string());
    }
    Ok(())
}

#[derive(Debug)]
pub(crate) struct GceMetadataSource {
    audience: String,
    addr: SocketAddr,
    deadline: Duration,
}

impl GceMetadataSource {
    pub(crate) fn new(audience: String) -> Self {
        Self {
            audience,
            addr: SocketAddr::from(METADATA_ADDR),
            deadline: FETCH_DEADLINE,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_addr(mut self, addr: SocketAddr) -> Self {
        self.addr = addr;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_deadline(mut self, deadline: Duration) -> Self {
        self.deadline = deadline;
        self
    }

    fn failure(&self, detail: impl std::fmt::Display) -> AuthError {
        AuthError::new(
            LocalFailure::TokenUnavailable,
            format!(
                "Could not get an identity token from the GCE metadata server for audience {}: \
                 {detail}",
                self.audience
            ),
        )
    }

    fn request(&self) -> reqwest::Result<reqwest::blocking::RequestBuilder> {
        let client = reqwest::blocking::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(CONNECT_TIMEOUT)
            .build()?;
        Ok(client
            .get(format!(
                "http://{}/computeMetadata/v1/instance/service-accounts/default/identity",
                self.addr
            ))
            .header(reqwest::header::HOST, "metadata.google.internal")
            .header("Metadata-Flavor", "Google")
            .query(&[("audience", self.audience.as_str()), ("format", "full")])
            // A request timeout is a total deadline: reqwest arms it when the request starts
            // and it also ends a body read in progress, unlike the client builder's timeout,
            // which the blocking client restarts for each read.
            .timeout(self.deadline))
    }

    fn accept_response(
        &self,
        response: reqwest::blocking::Response,
        fetched_at: SystemTime,
    ) -> Result<FetchedToken, AuthError> {
        if response.status() != reqwest::StatusCode::OK {
            return Err(self.failure(format!("HTTP status {}", response.status())));
        }
        if !response
            .headers()
            .get("Metadata-Flavor")
            .is_some_and(|v| v == "Google")
        {
            return Err(self.failure("missing Google metadata response header"));
        }
        // Preallocated to its bound, so it never reallocates and leaves a copy of the token.
        let mut raw = zeroize::Zeroizing::new(Vec::with_capacity(MAX_RESPONSE_BYTES as usize + 1));
        response
            .take(MAX_RESPONSE_BYTES + 1)
            .read_to_end(&mut raw)
            .map_err(|e| self.failure(body_failure(&e)))?;
        if raw.len() as u64 > MAX_RESPONSE_BYTES {
            return Err(self.failure("the response is too large"));
        }
        let body = std::str::from_utf8(&raw).map_err(|_| self.failure("the body is not UTF-8"))?;
        FetchedToken::accept(body.to_owned(), fetched_at, None, "the GCE metadata server")
    }
}

impl GceMetadataSource {
    fn fetch_on_this_thread(&self) -> Result<FetchedToken, AuthError> {
        let fetched_at = SystemTime::now();
        let response = self
            .request()
            .and_then(|r| r.send())
            .map_err(|e| self.failure(request_failure(&e)))?;
        self.accept_response(response, fetched_at)
    }
}

/// Why the request failed, which reqwest's own message leaves out. It says nothing the peer wrote:
/// only the I/O error's kind is added.
fn request_failure(err: &reqwest::Error) -> String {
    let kind = std::iter::successors(std::error::Error::source(err), |e| e.source())
        .find_map(|e| e.downcast_ref::<std::io::Error>())
        .map(|e| format!(": {}", e.kind()))
        .unwrap_or_default();
    if err.is_timeout() {
        "timed out; is this a Google Cloud VM?".into()
    } else if err.is_connect() {
        format!("cannot connect{kind}; is this a Google Cloud VM?")
    } else {
        format!("no valid HTTP response{kind}")
    }
}

/// Why reading the response's body failed. reqwest hands its own error over inside an
/// [`std::io::Error`], and neither says when the deadline ended the read.
fn body_failure(err: &std::io::Error) -> String {
    let timed_out = err.kind() == std::io::ErrorKind::TimedOut
        || err
            .get_ref()
            .and_then(|e| e.downcast_ref::<reqwest::Error>())
            .is_some_and(reqwest::Error::is_timeout);
    if timed_out {
        "timed out while reading the response".into()
    } else {
        err.to_string()
    }
}

impl TokenSource for GceMetadataSource {
    fn fetch(&self) -> Result<FetchedToken, AuthError> {
        // reqwest's blocking client runs a Tokio runtime of its own and panics when it is
        // built or dropped on a thread inside another runtime. Callers fetch on a dedicated
        // thread, but a fetch on a runtime thread moves to one rather than panic.
        if tokio::runtime::Handle::try_current().is_err() {
            return self.fetch_on_this_thread();
        }
        std::thread::scope(|scope| {
            std::thread::Builder::new()
                .name("jj-server-gce-metadata".into())
                .spawn_scoped(scope, || self.fetch_on_this_thread())
                .map_err(|e| self.failure(format!("cannot start a thread: {e}")))?
                .join()
                .unwrap_or_else(|_| Err(self.failure("the fetch thread panicked")))
        })
    }

    fn rejection_hint(&self) -> String {
        format!(
            "Check that this VM's service account may use this server, and that its audience \
             is {}.",
            self.audience
        )
    }

    fn describe(&self) -> String {
        format!("the GCE metadata server (audience {})", self.audience)
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::UNIX_EPOCH;

    use super::*;
    use crate::jwt::make_test_jwt;

    fn serve_once(response: Vec<u8>) -> (SocketAddr, std::thread::JoinHandle<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = std::thread::spawn(move || {
            let (mut conn, _) = listener.accept().unwrap();
            let mut req = Vec::new();
            let mut buf = [0u8; 1024];
            while !req.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = conn.read(&mut buf).unwrap();
                if n == 0 {
                    break;
                }
                req.extend_from_slice(&buf[..n]);
            }
            conn.write_all(&response).unwrap();
            String::from_utf8(req).unwrap()
        });
        (addr, handle)
    }

    fn sa_token() -> String {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        make_test_jwt(&serde_json::json!({
            "aud": "https://jj.example.internal",
            "azp": "112233445566778899001",
            "sub": "112233445566778899001",
            "email": "bench@proj.iam.gserviceaccount.com",
            "email_verified": true,
            "exp": now + 3600,
        }))
    }

    #[test]
    fn response_checks_do_not_require_a_live_metadata_server() {
        let source = GceMetadataSource::new("aud".into());
        let accept = |status: u16, flavor: &str, body: String| {
            let response = http::Response::builder()
                .status(status)
                .header("metadata-flavor", flavor)
                .body(body)
                .unwrap();
            source.accept_response(response.into(), SystemTime::now())
        };
        assert!(accept(200, "Google", sa_token()).is_ok());
        assert!(accept(200, "Other", sa_token()).is_err());
        assert!(accept(404, "Google", sa_token()).is_err());
        let oversized = "a".repeat(MAX_RESPONSE_BYTES as usize + 1);
        assert!(
            accept(200, "Google", oversized)
                .unwrap_err()
                .message()
                .contains("too large")
        );
    }

    #[test]
    fn requests_a_full_format_token_for_the_audience() {
        let token = sa_token();
        let (addr, server) = serve_once(
            format!("HTTP/1.0 200 OK\r\nMetadata-Flavor: Google\r\nContent-Type: application/text\r\n\r\n{token}")
                .into_bytes(),
        );
        let fetched = GceMetadataSource::new("https://jj.example.internal/a b".into())
            .with_addr(addr)
            .fetch()
            .unwrap();
        assert_eq!(
            fetched.email.as_deref(),
            Some("bench@proj.iam.gserviceaccount.com")
        );
        let req = server.join().unwrap();
        assert!(
            req.starts_with(
                "GET /computeMetadata/v1/instance/service-accounts/default/identity?audience=https%3A%2F%2Fjj.example.internal%2Fa+b&format=full HTTP/1.1\r\n"
            ),
            "{req}"
        );
        assert!(
            req.to_ascii_lowercase()
                .contains("\r\nmetadata-flavor: google\r\n"),
            "{req}"
        );
    }

    #[test]
    fn accepts_a_chunked_body() {
        let token = sa_token();
        let (addr, _server) = serve_once(
            format!(
                "HTTP/1.1 200 OK\r\nMetadata-Flavor: Google\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{token}\r\n0\r\n\r\n",
                token.len()
            )
            .into_bytes(),
        );
        assert!(
            GceMetadataSource::new("aud".into())
                .with_addr(addr)
                .fetch()
                .is_ok()
        );
    }

    #[test]
    fn refuses_responses_without_the_flavor_header_or_with_an_error_status() {
        let token = sa_token();
        for response in [
            format!("HTTP/1.0 200 OK\r\n\r\n{token}"),
            format!("HTTP/1.0 200 OK\r\nContent-Type: application/text\r\n\r\n{token}"),
            format!("HTTP/1.0 200 OK\r\nMetadata-Flavor: Other\r\n\r\n{token}"),
            "HTTP/1.0 404 Not Found\r\nMetadata-Flavor: Google\r\n\r\nnot found".to_string(),
            format!("garbage{token}"),
        ] {
            let (addr, _server) = serve_once(response.into_bytes());
            let err = GceMetadataSource::new("aud".into())
                .with_addr(addr)
                .fetch()
                .unwrap_err();
            assert_eq!(err.kind(), LocalFailure::TokenUnavailable);
            assert!(!err.message().contains(&token), "{err}");
        }
    }

    #[test]
    fn a_failed_request_names_its_cause() {
        let message = |addr| {
            GceMetadataSource::new("aud".into())
                .with_addr(addr)
                .with_deadline(Duration::from_millis(300))
                .fetch()
                .unwrap_err()
                .message()
                .to_string()
        };
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        // The listener's backlog takes the connection and nobody answers.
        let silent = message(addr);
        assert!(silent.contains("timed out"), "{silent}");
        drop(listener);
        let refused = message(addr);
        assert!(
            refused.contains("cannot connect: connection refused"),
            "{refused}"
        );
        let (addr, _server) = serve_once(b"garbage\r\n\r\n".to_vec());
        let garbage = message(addr);
        assert!(garbage.contains("no valid HTTP response"), "{garbage}");
    }

    /// A response that starts in time but trickles in is cut off at the deadline, and says so.
    #[test]
    fn a_body_that_does_not_end_in_time_is_reported_as_a_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let _ = stream.read(&mut [0; 4096]);
            let head = "HTTP/1.1 200 OK\r\nMetadata-Flavor: Google\r\nContent-Length: 200\r\n\r\n";
            let mut sent = stream.write_all(head.as_bytes());
            // Ends when the client closes the connection, or after 10 s.
            for _ in 0..200 {
                if sent.is_err() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(50));
                sent = stream.write_all(b"x");
            }
        });
        let err = GceMetadataSource::new("aud".into())
            .with_addr(addr)
            .with_deadline(Duration::from_millis(400))
            .fetch()
            .unwrap_err();
        assert!(
            err.message()
                .contains("timed out while reading the response"),
            "{err}"
        );
        server.join().unwrap();
    }

    /// The status line is written by whoever answers on the metadata address; none of it but a
    /// status code reaches the error, which is logged.
    #[test]
    fn status_line_bytes_do_not_reach_the_error() {
        let (addr, _server) = serve_once(
            b"HTTP/1.1 SENTINEL-7f3a\nInjected-log-line OK\r\nMetadata-Flavor: Google\r\n\r\nx"
                .to_vec(),
        );
        let err = GceMetadataSource::new("aud".into())
            .with_addr(addr)
            .fetch()
            .unwrap_err();
        let shown = format!("{err} {err:?}");
        assert!(!shown.contains("SENTINEL-7f3a"), "{shown}");
        assert!(!shown.contains("Injected"), "{shown}");
    }

    #[test]
    fn a_body_cut_short_of_its_content_length_is_refused() {
        let token = sa_token();
        let respond = |body: &str| {
            let (addr, _server) = serve_once(
                format!(
                    "HTTP/1.1 200 OK\r\nMetadata-Flavor: Google\r\nContent-Length: {}\r\n\r\n{body}",
                    token.len()
                )
                .into_bytes(),
            );
            GceMetadataSource::new("aud".into()).with_addr(addr).fetch()
        };
        assert!(respond(&token).is_ok());
        assert!(
            respond(&token[..token.len() - 5]).is_err(),
            "a truncated token was accepted"
        );
    }

    #[test]
    fn request_binds_the_metadata_endpoint_and_encodes_the_audience() {
        let source = GceMetadataSource::new("https://example.com/a?b=c&d".into());
        let request = source.request().unwrap().build().unwrap();
        assert_eq!(request.url().host_str(), Some("169.254.169.254"));
        assert_eq!(request.headers()["metadata-flavor"], "Google");
        assert_eq!(
            request.url().query(),
            Some("audience=https%3A%2F%2Fexample.com%2Fa%3Fb%3Dc%26d&format=full")
        );
    }

    fn ok_response(token: &str) -> Vec<u8> {
        format!("HTTP/1.0 200 OK\r\nMetadata-Flavor: Google\r\n\r\n{token}").into_bytes()
    }

    /// A server that records whether anything connected and answers every connection like the
    /// metadata server, so a request that reaches it succeeds and only the record shows it.
    fn decoy(token: String) -> (SocketAddr, Arc<AtomicBool>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let used = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&used);
        std::thread::spawn(move || {
            for mut conn in listener.incoming().flatten() {
                flag.store(true, Ordering::SeqCst);
                let mut buf = [0u8; 4096];
                let _ = conn.read(&mut buf);
                let _ = conn.write_all(&ok_response(&token));
            }
        });
        (addr, used)
    }

    const PROXY_CHILD_VAR: &str = "JJ_SERVER_GCE_METADATA_TEST_PROXY_CHILD";

    /// Runs in a child process started with proxy variables set, so they never reach other
    /// tests; a no-op otherwise.
    #[test]
    fn proxy_child() {
        let Some(addr) = std::env::var_os(PROXY_CHILD_VAR) else {
            return;
        };
        let addr: SocketAddr = addr.to_str().unwrap().parse().unwrap();
        GceMetadataSource::new("aud".into())
            .with_addr(addr)
            .fetch()
            .unwrap();
    }

    /// The service account's token must never pass through a proxy named in the environment:
    /// the request goes straight to the metadata address.
    #[test]
    fn the_request_ignores_proxy_variables() {
        let token = sa_token();
        let (proxy, proxy_used) = decoy(token.clone());
        let (addr, server) = serve_once(ok_response(&token));
        let proxy_url = format!("http://{proxy}");
        let mut child = std::process::Command::new(std::env::current_exe().unwrap());
        child
            .args([
                "--exact",
                "source::gce_metadata::tests::proxy_child",
                "--test-threads=1",
            ])
            .env(PROXY_CHILD_VAR, addr.to_string())
            .env_remove("NO_PROXY")
            .env_remove("no_proxy");
        for var in ["HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy"] {
            child.env(var, &proxy_url);
        }
        let out = child.output().unwrap();
        assert!(
            out.status.success() && String::from_utf8_lossy(&out.stdout).contains("1 passed"),
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            !proxy_used.load(Ordering::SeqCst),
            "the request went through the proxy"
        );
        assert!(server.join().unwrap().starts_with("GET /computeMetadata/"));
    }

    /// A redirect is refused, not followed: the request and its answer stay with the metadata
    /// address.
    #[test]
    fn redirects_are_not_followed() {
        let token = sa_token();
        let (target, target_used) = decoy(token.clone());
        let (addr, _server) = serve_once(
            format!(
                "HTTP/1.1 302 Found\r\nLocation: http://{target}/computeMetadata/v1/\r\n\
                 Metadata-Flavor: Google\r\nContent-Length: 0\r\n\r\n"
            )
            .into_bytes(),
        );
        let err = GceMetadataSource::new("aud".into())
            .with_addr(addr)
            .fetch()
            .unwrap_err();
        assert!(err.message().contains("302"), "{err}");
        assert!(
            !target_used.load(Ordering::SeqCst),
            "the redirect was followed"
        );
    }

    /// reqwest's blocking client panics when built or dropped on a thread inside a Tokio
    /// runtime; a fetch called there still works.
    #[tokio::test(flavor = "current_thread")]
    async fn a_fetch_on_a_current_thread_runtime_does_not_panic() {
        let (addr, _server) = serve_once(ok_response(&sa_token()));
        let source = GceMetadataSource::new("aud".into()).with_addr(addr);
        assert!(source.fetch().is_ok());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fetch_on_a_multi_thread_runtime_does_not_panic() {
        let (addr, _server) = serve_once(ok_response(&sa_token()));
        let source = GceMetadataSource::new("aud".into()).with_addr(addr);
        assert!(source.fetch().is_ok());
    }

    #[test]
    fn audience_validation() {
        assert!(validate_audience("https://jj.example.internal").is_ok());
        for bad in ["", "a b", "a\nb", &"a".repeat(2049)] {
            assert!(validate_audience(bad).is_err());
        }
    }

    /// A responder on the metadata address that sends the headers and then one byte at a time
    /// must not keep the fetch, which holds the origin's fetch lock, open past the deadline.
    #[test]
    fn dripping_response_is_bounded_by_a_whole_exchange_deadline() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let _server = std::thread::spawn(move || {
            let (mut conn, _) = listener.accept().unwrap();
            let mut buf = [0u8; 1024];
            let _ = conn.read(&mut buf);
            let _ = conn.write_all(
                b"HTTP/1.1 200 OK\r\nMetadata-Flavor: Google\r\nContent-Length: 64\r\n\r\n",
            );
            for _ in 0..64 {
                std::thread::sleep(Duration::from_millis(250));
                if conn.write_all(b"x").is_err() {
                    return;
                }
            }
        });
        let started = std::time::Instant::now();
        let err = GceMetadataSource::new("aud".into())
            .with_addr(addr)
            .with_deadline(Duration::from_secs(1))
            .fetch()
            .unwrap_err();
        let took = started.elapsed();
        assert!(took < Duration::from_secs(3), "fetch took {took:?}");
        assert_eq!(err.kind(), LocalFailure::TokenUnavailable);
    }
}
