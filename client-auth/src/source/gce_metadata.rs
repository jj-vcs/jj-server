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
//! one deadline ([`FETCH_DEADLINE`]) set when the fetch starts bounds the whole exchange:
//! connecting, sending, and reading the headers and body. Every socket wait is limited to what
//! is left of it, so a responder that drips bytes cannot hold a fetch (and the origin's fetch
//! lock, which new connections to the origin wait on) open past the deadline.

use std::io::{Read as _, Write as _};
use std::net::{SocketAddr, TcpStream};
use std::time::{Duration, Instant, SystemTime};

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

    fn request(&self) -> String {
        format!(
            "GET /computeMetadata/v1/instance/service-accounts/default/identity?audience={}&format=full HTTP/1.0\r\n\
             Host: metadata.google.internal\r\nMetadata-Flavor: Google\r\nConnection: close\r\n\r\n",
            percent_encode(&self.audience)
        )
    }
}

fn percent_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

impl TokenSource for GceMetadataSource {
    fn fetch(&self) -> Result<FetchedToken, AuthError> {
        let fetched_at = SystemTime::now();
        let deadline = Instant::now() + self.deadline;
        let mut raw = Vec::with_capacity(MAX_RESPONSE_BYTES as usize + READ_CHUNK);
        let exchanged = self.exchange(deadline, &mut raw);
        let body = exchanged.and_then(|()| parse_response(&raw).map_err(|e| self.failure(e)));
        crate::token_file::scrub(raw);
        FetchedToken::accept(body?, fetched_at, None, "the GCE metadata server")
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

/// Bytes read per `read` call while collecting the response.
const READ_CHUNK: usize = 4096;

impl GceMetadataSource {
    /// What is left of `deadline`, or the failure for a fetch that ran out of time.
    fn remaining(&self, deadline: Instant) -> Result<Duration, AuthError> {
        deadline
            .checked_duration_since(Instant::now())
            .filter(|left| !left.is_zero())
            .ok_or_else(|| {
                self.failure(format!(
                    "no complete response within {} s",
                    self.deadline.as_secs_f32()
                ))
            })
    }

    /// Connects, sends the request and reads the whole response into `raw` (preallocated so it
    /// never reallocates and leaves a copy of the token behind), each step bounded by what is
    /// left of `deadline`.
    fn exchange(&self, deadline: Instant, raw: &mut Vec<u8>) -> Result<(), AuthError> {
        let connect_timeout = CONNECT_TIMEOUT.min(self.remaining(deadline)?);
        let mut stream = TcpStream::connect_timeout(&self.addr, connect_timeout)
            .map_err(|e| self.failure(format!("cannot connect: {e}")))?;
        let request = self.request();
        let mut unsent = request.as_bytes();
        while !unsent.is_empty() {
            stream
                .set_write_timeout(Some(self.remaining(deadline)?))
                .map_err(|e| self.failure(e))?;
            match stream.write(unsent) {
                Ok(0) => return Err(self.failure("the connection closed while sending")),
                Ok(n) => unsent = &unsent[n..],
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(e) if is_timeout(&e) => {
                    return Err(self
                        .remaining(deadline)
                        .err()
                        .unwrap_or_else(|| self.failure(e)));
                }
                Err(e) => return Err(self.failure(format!("cannot send the request: {e}"))),
            }
        }
        loop {
            stream
                .set_read_timeout(Some(self.remaining(deadline)?))
                .map_err(|e| self.failure(e))?;
            let start = raw.len();
            raw.resize(start + READ_CHUNK, 0);
            let read = stream.read(&mut raw[start..]);
            raw.truncate(start + *read.as_ref().unwrap_or(&0));
            match read {
                Ok(0) => return Ok(()),
                Ok(_) if raw.len() as u64 > MAX_RESPONSE_BYTES => {
                    return Err(self.failure("the response is too large"));
                }
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(e) if is_timeout(&e) => {
                    return Err(self
                        .remaining(deadline)
                        .err()
                        .unwrap_or_else(|| self.failure(e)));
                }
                Err(e) => return Err(self.failure(format!("cannot read the response: {e}"))),
            }
        }
    }
}

/// A socket timeout: `WouldBlock` on Unix, `TimedOut` on Windows.
fn is_timeout(e: &std::io::Error) -> bool {
    matches!(
        e.kind(),
        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
    )
}

/// Returns the body of a 200 response that carries `Metadata-Flavor: Google`.
fn parse_response(raw: &[u8]) -> Result<String, String> {
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or("malformed HTTP response")?;
    let head = std::str::from_utf8(&raw[..split]).map_err(|_| "malformed HTTP response")?;
    let body = &raw[split + 4..];
    let mut lines = head.split("\r\n");
    let status_line = lines.next().unwrap_or_default();
    let mut parts = status_line.split(' ');
    let (Some(version), Some(code)) = (parts.next(), parts.next()) else {
        return Err("malformed HTTP status line".into());
    };
    if !version.starts_with("HTTP/1.") {
        return Err("malformed HTTP status line".into());
    }
    // Nothing else from the status line may reach the message: whoever answers on the metadata
    // address writes it, and the message is logged.
    if code.len() != 3 || !code.bytes().all(|b| b.is_ascii_digit()) {
        return Err("malformed HTTP status line".into());
    }
    if code != "200" {
        return Err(format!("HTTP status {code}"));
    }
    let mut flavor = false;
    let mut chunked = false;
    let mut length = None;
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let (name, value) = (name.trim(), value.trim());
        if name.eq_ignore_ascii_case("metadata-flavor") && value == "Google" {
            flavor = true;
        }
        if name.eq_ignore_ascii_case("transfer-encoding") && value.eq_ignore_ascii_case("chunked") {
            chunked = true;
        }
        if name.eq_ignore_ascii_case("content-length") {
            length = Some(
                value
                    .parse::<usize>()
                    .map_err(|_| "malformed Content-Length")?,
            );
        }
    }
    if !flavor {
        return Err("the response is not from the metadata server (no Metadata-Flavor)".into());
    }
    let body = if chunked {
        dechunk(body).ok_or("malformed chunked body")?
    } else if let Some(length) = length {
        body.get(..length)
            .ok_or("the response ended before its Content-Length")?
            .to_vec()
    } else {
        body.to_vec()
    };
    String::from_utf8(body).map_err(|_| "the body is not UTF-8".into())
}

fn dechunk(mut body: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let line_end = body.windows(2).position(|w| w == b"\r\n")?;
        let size_str = std::str::from_utf8(&body[..line_end]).ok()?;
        let size = usize::from_str_radix(size_str.split(';').next()?.trim(), 16).ok()?;
        body = &body[line_end + 2..];
        if size == 0 {
            return Some(out);
        }
        if body.len() < size.checked_add(2)? {
            return None;
        }
        out.extend_from_slice(&body[..size]);
        body = &body[size + 2..];
    }
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;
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
                "GET /computeMetadata/v1/instance/service-accounts/default/identity?audience=https%3A%2F%2Fjj.example.internal%2Fa%20b&format=full HTTP/1.0\r\n"
            ),
            "{req}"
        );
        assert!(req.contains("\r\nMetadata-Flavor: Google\r\n"), "{req}");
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
            let _ = conn.write_all(b"HTTP/1.0 200 OK\r\nMetadata-Flavor: Google\r\n\r\n");
            for _ in 0..64 {
                std::thread::sleep(Duration::from_millis(250));
                if conn.write_all(b"x").is_err() {
                    return;
                }
            }
        });
        let started = Instant::now();
        let err = GceMetadataSource::new("aud".into())
            .with_addr(addr)
            .with_deadline(Duration::from_secs(1))
            .fetch()
            .unwrap_err();
        let took = started.elapsed();
        assert!(took < Duration::from_secs(3), "fetch took {took:?}");
        assert_eq!(err.kind(), LocalFailure::TokenUnavailable);
    }

    #[test]
    fn huge_chunk_length_is_an_error_not_a_panic() {
        let response = b"HTTP/1.1 200 OK\r\nMetadata-Flavor: Google\r\nTransfer-Encoding: chunked\r\n\r\nffffffffffffffff\r\nab\r\n0\r\n\r\n";
        assert!(parse_response(response).is_err());
    }
}
