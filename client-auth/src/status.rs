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

//! What an authentication failure means, and what the client does about it.
//!
//! # Invariants
//! A status is classified by its code, the server's `x-jj-server-auth-reason` value and the
//! local-failure marker, never by message text. The marker and the client hint count only
//! when their HMAC tag verifies under this process's key, so a server cannot pass its
//! status off as local.
//! [`AuthStatus`] sits between the interceptor and the channel. On a server
//! `UNAUTHENTICATED` it marks the token rejected (deleting the stored copy) and, for a
//! refreshing source and a request body it holds in full, fetches a fresh token and retries
//! once. A rejected token keeps being sent until the fetch replaces it, so calls made
//! meanwhile reach the server and join that fetch in their own retry. On `not-admitted` it
//! marks the token rejected for this process only, without a retry, and a fresh token is
//! fetched at once, so a user who logs in again, was just admitted, or held a stale token is
//! not made to wait; the stored copy stays, because the token is still good for the user's
//! other servers. While such refusals go on, each fetch they start doubles the wait before the
//! next, from 30 s to 5 minutes; an answered call ends it. So a process that keeps being refused
//! picks up a changed claim after at most 5 minutes; a new process fetches at its first refusal.
//! `not-authorized` and unknown reasons change nothing: no hint, no retry, no eviction.
//! jj-server-daemon's own refusals carry the reason `local-daemon` and change nothing. Only
//! trailers-only responses (how jj-server refuses a call) are acted on, and a retry assumes
//! the call is safe to repeat, as jj-server's content-addressed and compare-and-swap writes
//! are. Only the token a call was sent with is rejected, so concurrent rejections do not undo
//! each other's fresh tokens. When the fresh token is rejected too, the origin stops
//! fetching for 30 s and rejections report the hint at once, so a server that refuses every
//! token does not make every call run the source. A request is kept for a retry only when
//! it is ready at once and at most [`REPLAY_LIMIT`] bytes; larger requests (file uploads)
//! pass through and are not retried, and a refused one starts the 30 s stop, since nothing
//! shows whether the fresh token is accepted. A smaller call refused meanwhile with the old
//! token still waits for the fresh one. The retry relies on jj-server rejecting a token in its
//! authentication layer, before any handler runs, so a rejected call changed nothing.
//! A call with a deadline (`grpc-timeout`) keeps it across the retry: fetching the fresh token
//! (up to about 26 s: the cache lock, gcloud and its pipes) is cut off at the deadline, the
//! retry is skipped once the deadline has passed, and the retry carries the time left as its
//! `grpc-timeout`, so the server never gets a fresh full window.

use std::collections::VecDeque;
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::Bytes;
use futures_util::FutureExt as _;
use http_body::{Body, Frame};
use http_body_util::BodyExt as _;
use jj_server_common::{AUTH_REASON_HEADER, AUTH_REASON_NOT_ADMITTED, AUTH_REASON_NOT_AUTHORIZED};
use tonic::body::BoxBody;
use tonic::metadata::MetadataMap;
use tonic::{Code, Status};

use crate::error::LocalFailure;
use crate::resolve::OriginCredential;

/// The [`crate::seal`] label of the client hint.
const HINT_LABEL: &str = "client-hint";

/// The `x-jj-server-auth-reason` value jj-server-daemon puts on its own refusals (a missing
/// daemon secret, a plaintext credential, a malformed `authorization`), so the client does not
/// mistake them for the server rejecting its token. A server that sends it only gives up its
/// own retry.
pub const LOCAL_DAEMON_REASON: &str = "local-daemon";

/// Marks `status` as jj-server-daemon's own refusal.
pub fn daemon_refusal(mut status: Status) -> Status {
    status.metadata_mut().insert(
        AUTH_REASON_HEADER,
        tonic::metadata::MetadataValue::from_static(LOCAL_DAEMON_REASON),
    );
    status
}

/// Response header the client adds to a refused call: this process's HMAC tag of the hint,
/// `;`, a hint naming the credential source to fix.
pub const CLIENT_HINT_HEADER: &str = "x-jj-server-client-auth-hint";

/// The kind of authentication failure.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum AuthProblem {
    /// Detected on this machine before any request was sent.
    Local(LocalFailure),
    /// The server did not accept the credential (`UNAUTHENTICATED`), after one retry with a
    /// fresh token where possible.
    CredentialRejected,
    /// The server knows the caller and does not admit it (`not-admitted`).
    NotAdmitted,
    /// The caller is admitted but may not do this (`not-authorized`).
    NotAuthorized,
    /// `PERMISSION_DENIED` with no reason, or one this client does not know.
    Denied,
    /// The user's jj-server-daemon refused the request itself; its message says why.
    DaemonRefused,
}

/// A classified status: the problem and, where a user action can fix it, a hint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthDiagnosis {
    pub problem: AuthProblem,
    /// The status's own message: the local explanation or the server's words.
    pub message: String,
    pub hint: Option<String>,
}

impl fmt::Display for AuthDiagnosis {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.problem {
            AuthProblem::CredentialRejected => {
                f.write_str("jj-server rejected the credential")?;
                if !self.message.trim().is_empty() {
                    write!(f, ": {}", Printable(&self.message))?;
                }
            }
            _ => write!(f, "{}", Printable(&self.message))?,
        }
        if let Some(hint) = &self.hint {
            // Servers rarely end a message with a period; without one the hint would run on.
            let last = self
                .message
                .chars()
                .rfind(|c| !c.is_control() && !c.is_whitespace());
            if last.is_none_or(|c| !matches!(c, '.' | '!' | '?')) {
                f.write_str(".")?;
            }
            write!(f, " {hint}")?;
        }
        Ok(())
    }
}

/// A server's message without control characters, so it cannot rewrite the terminal around
/// the client's own hint.
struct Printable<'a>(&'a str);

impl fmt::Display for Printable<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0
            .chars()
            .filter(|c| !c.is_control())
            .try_for_each(|c| fmt::Write::write_char(f, c))
    }
}

/// Classifies `status`; `None` when it is not an authentication failure.
pub fn diagnose_status(status: &Status) -> Option<AuthDiagnosis> {
    let message = status.message().to_string();
    if let Some(kind) = LocalFailure::from_metadata(status.metadata()) {
        return Some(AuthDiagnosis {
            problem: AuthProblem::Local(kind),
            message,
            hint: None,
        });
    }
    let reason = status
        .metadata()
        .get(AUTH_REASON_HEADER)
        .and_then(|v| v.to_str().ok());
    let problem = match (status.code(), reason) {
        (Code::Unauthenticated | Code::PermissionDenied, Some(LOCAL_DAEMON_REASON)) => {
            AuthProblem::DaemonRefused
        }
        (Code::Unauthenticated, _) => AuthProblem::CredentialRejected,
        (Code::PermissionDenied, Some(AUTH_REASON_NOT_ADMITTED)) => AuthProblem::NotAdmitted,
        (Code::PermissionDenied, Some(AUTH_REASON_NOT_AUTHORIZED)) => AuthProblem::NotAuthorized,
        (Code::PermissionDenied, _) => AuthProblem::Denied,
        _ => return None,
    };
    let hint = (problem == AuthProblem::CredentialRejected)
        .then(|| client_hint(status.metadata()))
        .flatten();
    Some(AuthDiagnosis {
        problem,
        message,
        hint,
    })
}

/// The first status or local [`crate::error::AuthError`] in `err`'s source chain that is an
/// authentication failure, classified.
pub fn find_auth_diagnosis(err: &(dyn std::error::Error + 'static)) -> Option<AuthDiagnosis> {
    std::iter::successors(Some(err), |e| e.source()).find_map(|e| {
        if let Some(status) = e.downcast_ref::<Status>() {
            diagnose_status(status)
        } else {
            // A refusal before anything was sent, such as an unbound origin.
            e.downcast_ref::<crate::error::AuthError>()
                .and_then(|local| diagnose_status(&local.to_status()))
        }
    })
}

fn client_hint(md: &MetadataMap) -> Option<String> {
    let value = md.get(CLIENT_HINT_HEADER)?.to_str().ok()?;
    let (tag, hint) = value.split_once(';')?;
    crate::seal::verify(HINT_LABEL, hint, tag).then(|| hint.to_string())
}

/// What a trailers-only response asks of the client.
#[derive(Debug, PartialEq, Eq)]
enum Verdict {
    Pass,
    Rejected,
    NotAdmitted,
}

fn verdict(headers: &http::HeaderMap) -> Verdict {
    let md = MetadataMap::from_headers(headers.clone());
    let code = headers
        .get("grpc-status")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<i32>().ok());
    if LocalFailure::from_metadata(&md).is_some()
        || headers
            .get(AUTH_REASON_HEADER)
            .is_some_and(|v| v == LOCAL_DAEMON_REASON)
    {
        return Verdict::Pass;
    }
    match code {
        Some(c) if c == Code::Unauthenticated as i32 => Verdict::Rejected,
        Some(c)
            if c == Code::PermissionDenied as i32
                && headers
                    .get(AUTH_REASON_HEADER)
                    .is_some_and(|v| v == AUTH_REASON_NOT_ADMITTED) =>
        {
            Verdict::NotAdmitted
        }
        _ => Verdict::Pass,
    }
}

/// Ends the growing wait between fetches for `not-admitted` once a call is answered. An error
/// such as `UNAVAILABLE`, or a proxy's HTTP error, says nothing about admission; an answered call
/// is HTTP 200 with no status in its headers, or `OK`.
fn note_admitted<B>(credential: &OriginCredential, response: &http::Response<B>) {
    let status = response.headers().get("grpc-status");
    if response.status() == http::StatusCode::OK && status.is_none_or(|v| v == "0") {
        credential.admitted();
    }
}

/// The request body read so far without waiting, then the rest.
struct Replay {
    frames: VecDeque<Frame<Bytes>>,
    /// An error the body returned while it was read ahead; yielded after `frames`.
    error: Option<Status>,
    rest: Option<BoxBody>,
}

impl Body for Replay {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        if let Some(frame) = self.frames.pop_front() {
            return Poll::Ready(Some(Ok(frame)));
        }
        if let Some(err) = self.error.take() {
            self.rest = None;
            return Poll::Ready(Some(Err(err)));
        }
        match self.rest.as_mut() {
            Some(rest) => Pin::new(rest).poll_frame(cx),
            None => Poll::Ready(None),
        }
    }

    fn is_end_stream(&self) -> bool {
        self.frames.is_empty()
            && self.error.is_none()
            && self.rest.as_ref().is_none_or(Body::is_end_stream)
    }
}

/// The most request body kept for a retry. Frames are read ahead until they reach it, so the
/// prefix read can exceed it by one frame, but a body larger than it (a file upload, or one
/// large message) is not retried, and the rest of it is passed through as it is produced.
pub(crate) const REPLAY_LIMIT: usize = 4 * 1024 * 1024;

/// What [`take_ready`] read ahead of the transport.
struct ReadAhead {
    frames: Vec<Frame<Bytes>>,
    /// The data bytes in `frames`.
    size: usize,
    error: Option<Status>,
    rest: Option<BoxBody>,
}

impl ReadAhead {
    /// The whole body is in `frames`, so the request can be sent again.
    fn replayable(&self) -> bool {
        self.error.is_none() && self.rest.is_none() && self.size <= REPLAY_LIMIT
    }
}

/// Reads the frames of `body` that are ready now, up to [`REPLAY_LIMIT`] bytes. An error the
/// body returns is kept and passed on in order; the rest of a body that is still being
/// produced, or is too large, is passed on as it comes.
fn take_ready(mut body: BoxBody) -> ReadAhead {
    let mut frames = Vec::new();
    let mut size = 0usize;
    loop {
        if body.is_end_stream() {
            return ReadAhead {
                frames,
                size,
                error: None,
                rest: None,
            };
        }
        if size >= REPLAY_LIMIT {
            return ReadAhead {
                frames,
                size,
                error: None,
                rest: Some(body),
            };
        }
        match body.frame().now_or_never() {
            Some(Some(Ok(frame))) => {
                size += frame.data_ref().map_or(0, Bytes::len);
                frames.push(frame);
            }
            Some(None) => {
                return ReadAhead {
                    frames,
                    size,
                    error: None,
                    rest: None,
                };
            }
            Some(Some(Err(err))) => {
                return ReadAhead {
                    frames,
                    size,
                    error: Some(err),
                    rest: None,
                };
            }
            None => {
                return ReadAhead {
                    frames,
                    size,
                    error: None,
                    rest: Some(body),
                };
            }
        }
    }
}

fn clone_frame(frame: &Frame<Bytes>) -> Frame<Bytes> {
    match frame.data_ref() {
        Some(data) => Frame::data(data.clone()),
        None => Frame::trailers(frame.trailers_ref().cloned().unwrap_or_default()),
    }
}

/// The tower layer wrapping a channel for one origin's credential.
#[derive(Clone, Debug)]
pub struct AuthStatus<S> {
    inner: S,
    /// `None`: every response passes through unchanged.
    credential: Option<Arc<OriginCredential>>,
}

impl<S> AuthStatus<S> {
    pub fn new(inner: S, credential: Arc<OriginCredential>) -> Self {
        Self {
            inner,
            credential: Some(credential),
        }
    }

    /// Passes every call and response through unchanged, for calls whose credential is not
    /// the origin's bearer (jj-server-thin's commit token): a rejection must neither replace
    /// the bearer nor add it to a retry, nor attach a hint about it.
    pub fn pass_through(inner: S) -> Self {
        Self {
            inner,
            credential: None,
        }
    }
}

impl<S, ResBody> tower_service::Service<http::Request<BoxBody>> for AuthStatus<S>
where
    S: tower_service::Service<http::Request<BoxBody>, Response = http::Response<ResBody>>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
    ResBody: Send + 'static,
{
    type Response = http::Response<ResBody>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, S::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: http::Request<BoxBody>) -> Self::Future {
        // The ready service handles this call; a clone handles a retry.
        let clone = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, clone);
        let Some(credential) = self.credential.clone() else {
            return Box::pin(inner.call(req));
        };
        let (parts, body) = req.into_parts();
        let (method, uri, version, headers, extensions) = (
            parts.method.clone(),
            parts.uri.clone(),
            parts.version,
            parts.headers.clone(),
            parts.extensions.clone(),
        );
        let sent = headers.get(http::header::AUTHORIZATION).cloned();
        // The call's deadline, counted from now: the retry gets only what is left of it.
        let deadline = grpc_timeout(&headers).map(|t| tokio::time::Instant::now() + t);
        let read = take_ready(body);
        let replayable = read.replayable();
        let ReadAhead {
            frames,
            error,
            rest,
            ..
        } = read;
        let first_body = Replay {
            frames: frames.iter().map(clone_frame).collect(),
            error,
            rest,
        };
        // A body that cannot be replayed is not kept past the first attempt.
        let frames = if replayable { frames } else { Vec::new() };
        let first = http::Request::from_parts(parts, BoxBody::new(first_body));
        Box::pin(async move {
            let response = inner.call(first).await?;
            let sent = sent.as_ref().map(http::HeaderValue::as_bytes);
            match verdict(response.headers()) {
                Verdict::Pass => {
                    note_admitted(&credential, &response);
                    return Ok(response);
                }
                Verdict::NotAdmitted => {
                    // A fresh token most likely carries the same claims, so a client that keeps
                    // calling, such as a daemon that polls, asks its source ever less often.
                    if credential.start_not_admitted_fetch(sent) {
                        credential.set_token_aside_if_current(sent);
                    }
                    return Ok(response);
                }
                Verdict::Rejected => {}
            }
            // A fresh token was rejected moments ago: running the source again would only be
            // rejected again, so report the rejection at once. A replacement that is there or on
            // the way costs no further fetch, so a call that can be sent again takes it.
            if credential.refetch_blocked()
                && !(replayable && credential.replacement_expected(sent))
            {
                return Ok(with_hint(response, &credential.rejection_hint()));
            }
            // Only the token this call was sent with is rejected; a concurrent call may already
            // have replaced it, and then this call retries with the replacement.
            credential.reject_token_if_current(sent).await;
            if !(replayable && credential.is_refreshable()) {
                // This call cannot show whether the replacement is accepted. If the server
                // refuses every token, the next large call must not fetch yet another one.
                credential.block_refetch();
                return Ok(with_hint(response, &credential.rejection_hint()));
            }
            let prepared = match deadline {
                // Giving up at the deadline leaves the fetch running on its own thread, which
                // installs the token for later calls (see `ManagedToken::ensure`).
                Some(deadline) => {
                    tokio::time::timeout_at(deadline, credential.prepare_replacement())
                        .await
                        .unwrap_or_else(|_| Err(renewal_past_deadline()))
                }
                None => credential.prepare_replacement().await,
            };
            if let Err(e) = prepared {
                return Ok(with_hint(response, e.message()));
            }
            let mut headers = headers;
            if let Some(deadline) = deadline {
                let left = deadline.saturating_duration_since(tokio::time::Instant::now());
                if left.is_zero() {
                    return Ok(with_hint(response, renewal_past_deadline().message()));
                }
                headers.insert("grpc-timeout", encode_grpc_timeout(left));
            }
            let fresh = credential.authorization().ok().flatten();
            if let Some(v) = &fresh
                && Some(v.as_bytes()) == sent
            {
                // The source handed back the rejected token, as the metadata server does until
                // near expiry: it is as rejected as a fresh one, so stop fetching for a while.
                credential.block_refetch();
                return Ok(with_hint(response, &credential.rejection_hint()));
            }
            let Some(value) = fresh
                .and_then(|v| http::HeaderValue::from_bytes(v.as_bytes()).ok())
                .map(|mut v| {
                    v.set_sensitive(true);
                    v
                })
            else {
                return Ok(with_hint(response, &credential.rejection_hint()));
            };
            let mut retry = http::Request::new(BoxBody::new(Replay {
                frames: frames.into(),
                error: None,
                rest: None,
            }));
            *retry.method_mut() = method;
            *retry.uri_mut() = uri;
            *retry.version_mut() = version;
            *retry.headers_mut() = headers;
            *retry.extensions_mut() = extensions;
            let resent = value.clone();
            retry
                .headers_mut()
                .insert(http::header::AUTHORIZATION, value);
            let mut retry_svc = inner;
            std::future::poll_fn(|cx| retry_svc.poll_ready(cx)).await?;
            let retried = retry_svc.call(retry).await?;
            Ok(match verdict(retried.headers()) {
                Verdict::Rejected => {
                    // The fresh token is kept: dropping it would make the next call fetch
                    // again. Rejections stop fetching for a while instead.
                    credential.block_refetch();
                    with_hint(retried, &credential.rejection_hint())
                }
                Verdict::NotAdmitted => {
                    let resent = Some(resent.as_bytes());
                    if credential.start_not_admitted_fetch(resent) {
                        credential.set_token_aside_if_current(resent);
                    }
                    retried
                }
                Verdict::Pass => {
                    note_admitted(&credential, &retried);
                    retried
                }
            })
        })
    }
}

fn renewal_past_deadline() -> crate::error::AuthError {
    crate::error::AuthError::new(
        LocalFailure::TokenUnavailable,
        "the server rejected the token, and getting a fresh one took longer than the call's \
         deadline; try again",
    )
}

/// The `grpc-timeout` of a request: 1 to 8 ASCII digits and a unit (`H`, `M`, `S`, `m`, `u`,
/// `n`), as the gRPC HTTP/2 protocol defines it; `None` when absent or malformed.
fn grpc_timeout(headers: &http::HeaderMap) -> Option<std::time::Duration> {
    use std::time::Duration;
    let value = headers.get("grpc-timeout")?.to_str().ok()?;
    let (digits, unit) = value.split_at(value.len().checked_sub(1)?);
    if digits.is_empty() || digits.len() > 8 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let n: u64 = digits.parse().ok()?;
    Some(match unit {
        "H" => Duration::from_secs(n.checked_mul(3600)?),
        "M" => Duration::from_secs(n.checked_mul(60)?),
        "S" => Duration::from_secs(n),
        "m" => Duration::from_millis(n),
        "u" => Duration::from_micros(n),
        "n" => Duration::from_nanos(n),
        _ => return None,
    })
}

/// `left` as a `grpc-timeout` value, rounded down to the millisecond (at least 1 ms) while
/// that fits in 8 digits, else in seconds.
fn encode_grpc_timeout(left: std::time::Duration) -> http::HeaderValue {
    let millis = left.as_millis().max(1);
    let text = if millis <= 99_999_999 {
        format!("{millis}m")
    } else {
        format!("{}S", left.as_secs().min(99_999_999))
    };
    http::HeaderValue::from_str(&text).expect("digits and a unit letter are a valid header value")
}

fn with_hint<B>(mut response: http::Response<B>, hint: &str) -> http::Response<B> {
    let clean: String = hint
        .chars()
        .filter(|c| c.is_ascii() && !c.is_ascii_control())
        .collect();
    if let Some(tag) = crate::seal::sign(HINT_LABEL, &clean)
        && let Ok(value) = http::HeaderValue::from_str(&format!("{tag};{clean}"))
    {
        response.headers_mut().insert(CLIENT_HINT_HEADER, value);
    }
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    fn status(code: Code, headers: &[(&'static str, &str)]) -> Status {
        let mut md = MetadataMap::new();
        for (k, v) in headers {
            md.insert(*k, v.parse().unwrap());
        }
        Status::with_metadata(code, "msg", md)
    }

    #[test]
    fn a_hint_starts_a_new_sentence() {
        for (message, expected) in [
            ("denied", ": denied. Log in."),
            ("denied.", ": denied. Log in."),
            ("denied?", ": denied? Log in."),
            ("", ". Log in."),
        ] {
            let diagnosis = AuthDiagnosis {
                problem: AuthProblem::CredentialRejected,
                message: message.to_string(),
                hint: Some("Log in.".to_string()),
            };
            assert_eq!(
                diagnosis.to_string(),
                format!("jj-server rejected the credential{expected}")
            );
        }
    }

    #[test]
    fn only_this_processs_hint_is_shown() {
        let forged = status(
            Code::Unauthenticated,
            &[(CLIENT_HINT_HEADER, "guess;Run evil")],
        );
        assert_eq!(diagnose_status(&forged).unwrap().hint, None);
        let hint = "Run `gcloud auth login a@b.example`.";
        let ours = format!("{};{hint}", crate::seal::sign(HINT_LABEL, hint).unwrap());
        let real = status(Code::Unauthenticated, &[(CLIENT_HINT_HEADER, &ours)]);
        assert_eq!(
            diagnose_status(&real).unwrap().hint.as_deref(),
            Some("Run `gcloud auth login a@b.example`.")
        );
    }

    #[test]
    fn statuses_map_by_code_and_reason_only() {
        let cases = [
            (
                Code::Unauthenticated,
                None,
                Some(AuthProblem::CredentialRejected),
            ),
            (
                Code::Unauthenticated,
                Some("future-reason"),
                Some(AuthProblem::CredentialRejected),
            ),
            (
                Code::PermissionDenied,
                Some(AUTH_REASON_NOT_ADMITTED),
                Some(AuthProblem::NotAdmitted),
            ),
            (
                Code::PermissionDenied,
                Some(AUTH_REASON_NOT_AUTHORIZED),
                Some(AuthProblem::NotAuthorized),
            ),
            (
                Code::PermissionDenied,
                Some("future-reason"),
                Some(AuthProblem::Denied),
            ),
            (Code::PermissionDenied, None, Some(AuthProblem::Denied)),
            (Code::NotFound, Some(AUTH_REASON_NOT_ADMITTED), None),
            (
                Code::Unauthenticated,
                Some(LOCAL_DAEMON_REASON),
                Some(AuthProblem::DaemonRefused),
            ),
        ];
        for (code, reason, want) in cases {
            let headers: Vec<(&'static str, &str)> = reason
                .map(|r| (AUTH_REASON_HEADER, r))
                .into_iter()
                .collect();
            assert_eq!(
                diagnose_status(&status(code, &headers)).map(|d| d.problem),
                want,
                "{code:?} {reason:?}"
            );
        }
    }

    fn body_of(items: Vec<Result<Frame<Bytes>, Status>>) -> BoxBody {
        BoxBody::new(http_body_util::StreamBody::new(futures_util::stream::iter(
            items,
        )))
    }

    fn drain(body: Replay) -> Vec<Result<usize, Code>> {
        let mut body = std::pin::pin!(body);
        let mut out = Vec::new();
        while let Some(frame) = body.as_mut().frame().now_or_never().expect("ready") {
            out.push(
                frame
                    .map(|f| f.data_ref().map_or(0, Bytes::len))
                    .map_err(|e| e.code()),
            );
        }
        out
    }

    #[test]
    fn a_body_error_read_ahead_still_reaches_the_transport_and_is_not_replayed() {
        let read = take_ready(body_of(vec![
            Ok(Frame::data(Bytes::from_static(b"abc"))),
            Err(Status::out_of_range("encoded message length too large")),
            Ok(Frame::data(Bytes::from_static(b"garbage after the error"))),
        ]));
        assert!(!read.replayable());
        let ReadAhead {
            frames,
            error,
            rest,
            ..
        } = read;
        let replay = Replay {
            frames: frames.into(),
            error,
            rest,
        };
        assert_eq!(drain(replay), [Ok(3), Err(Code::OutOfRange)]);
    }

    #[test]
    fn large_bodies_are_passed_through_and_not_buffered_for_a_retry() {
        let mib = Bytes::from(vec![0u8; 1024 * 1024]);
        let items: Vec<Result<Frame<Bytes>, Status>> = std::iter::repeat_n(mib.clone(), 8)
            .map(Frame::data)
            .map(Ok)
            .collect();
        let read = take_ready(body_of(items));
        assert!(!read.replayable());
        assert_eq!(read.frames.len(), REPLAY_LIMIT / mib.len());
        let ReadAhead {
            frames,
            error,
            rest,
            ..
        } = read;
        assert_eq!(
            drain(Replay {
                frames: frames.into(),
                error,
                rest
            })
            .len(),
            8
        );

        let small = take_ready(body_of(vec![Ok(Frame::data(Bytes::from_static(b"x")))]));
        assert!(small.replayable());

        // One message larger than the limit (tonic sends a unary message as one frame).
        let one = Bytes::from(vec![0u8; REPLAY_LIMIT + 1]);
        let full = http_body_util::Full::new(one).map_err(|e| match e {});
        let big = take_ready(BoxBody::new(full));
        assert!(big.rest.is_none(), "the body was read to its end");
        assert!(!big.replayable());
    }

    #[test]
    fn a_servers_message_cannot_write_control_characters() {
        let diagnosis = AuthDiagnosis {
            problem: AuthProblem::CredentialRejected,
            message: "denied\x1b[2K\rRun `rm -rf ~`.".to_string(),
            hint: None,
        };
        assert_eq!(
            diagnosis.to_string(),
            "jj-server rejected the credential: denied[2KRun `rm -rf ~`."
        );
    }

    /// A local refusal kept as an error's source (an unbound origin, before anything is sent)
    /// is classified like the status it becomes.
    #[test]
    fn local_refusals_in_a_source_chain_are_classified() {
        #[derive(Debug)]
        struct Wrapper(crate::error::AuthError);
        impl fmt::Display for Wrapper {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("connecting failed")
            }
        }
        impl std::error::Error for Wrapper {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }
        let err = Wrapper(crate::error::AuthError::new(
            LocalFailure::Unbound,
            "https://jj.example is not bound",
        ));
        let diagnosis = find_auth_diagnosis(&err).expect("classified");
        assert_eq!(diagnosis.problem, AuthProblem::Local(LocalFailure::Unbound));
    }

    #[test]
    fn the_daemons_own_refusals_are_not_server_rejections() {
        let mut headers = http::HeaderMap::new();
        headers.insert("grpc-status", "16".parse().unwrap());
        assert_eq!(verdict(&headers), Verdict::Rejected);
        headers.insert(AUTH_REASON_HEADER, LOCAL_DAEMON_REASON.parse().unwrap());
        assert_eq!(verdict(&headers), Verdict::Pass);
        let refused = daemon_refusal(Status::unauthenticated("missing daemon secret"));
        assert_eq!(
            diagnose_status(&refused).unwrap().problem,
            AuthProblem::DaemonRefused
        );
    }

    #[test]
    fn grpc_timeouts_parse_and_encode() {
        use std::time::Duration;
        let parse = |v: &str| {
            let mut h = http::HeaderMap::new();
            h.insert("grpc-timeout", v.parse().unwrap());
            grpc_timeout(&h)
        };
        assert_eq!(parse("2H"), Some(Duration::from_secs(7200)));
        assert_eq!(parse("3M"), Some(Duration::from_secs(180)));
        assert_eq!(parse("10S"), Some(Duration::from_secs(10)));
        assert_eq!(parse("1500m"), Some(Duration::from_millis(1500)));
        assert_eq!(parse("7u"), Some(Duration::from_micros(7)));
        assert_eq!(parse("9n"), Some(Duration::from_nanos(9)));
        for bad in ["", "S", "123456789S", "1.5S", "10s", "-1S", "10"] {
            assert_eq!(parse(bad), None, "{bad:?}");
        }
        assert_eq!(encode_grpc_timeout(Duration::from_micros(10)), "1m");
        assert_eq!(encode_grpc_timeout(Duration::from_millis(2500)), "2500m");
        assert_eq!(encode_grpc_timeout(Duration::from_secs(200_000)), "200000S");
    }

    /// A source whose first fetch is quick and later ones take `later`.
    #[derive(Debug)]
    struct Slow {
        calls: std::sync::atomic::AtomicUsize,
        later: std::time::Duration,
        /// How many times the stored copy was deleted.
        purges: std::sync::atomic::AtomicUsize,
    }

    impl crate::source::TokenSource for Slow {
        fn purge(&self, _: &crate::source::FetchedToken) {
            self.purges
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        fn fetch(&self) -> Result<crate::source::FetchedToken, crate::error::AuthError> {
            let n = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if n > 0 {
                std::thread::sleep(self.later);
            }
            let exp = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs()
                + 3600;
            let token = crate::jwt::make_test_jwt(&serde_json::json!({"exp": exp, "n": n}));
            crate::source::FetchedToken::accept(token, std::time::SystemTime::now(), None, "slow")
        }
        fn describe(&self) -> String {
            "slow".into()
        }
    }

    type Seen = Arc<std::sync::Mutex<Vec<(Option<String>, Option<String>)>>>;

    /// A channel that refuses the first call with a trailers-only `UNAUTHENTICATED` and passes
    /// the rest, recording each call's `authorization` and `grpc-timeout`.
    #[derive(Clone)]
    struct RefuseFirst {
        seen: Seen,
    }

    impl tower_service::Service<http::Request<BoxBody>> for RefuseFirst {
        type Response = http::Response<BoxBody>;
        type Error = std::convert::Infallible;
        type Future = std::future::Ready<Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, req: http::Request<BoxBody>) -> Self::Future {
            let header = |name: &str| {
                req.headers()
                    .get(name)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string)
            };
            let calls = {
                let mut seen = self.seen.lock().unwrap();
                seen.push((header("authorization"), header("grpc-timeout")));
                seen.len()
            };
            let mut response = http::Response::new(tonic::body::empty_body());
            let code = if calls == 1 { "16" } else { "0" };
            response
                .headers_mut()
                .insert("grpc-status", http::HeaderValue::from_static(code));
            std::future::ready(Ok(response))
        }
    }

    /// Sends one call with `grpc-timeout: timeout` through the layer over a source whose
    /// renewal takes `renewal`; returns the response's grpc-status, what the channel saw, the
    /// source and the credential.
    async fn call_with_deadline(
        timeout: &'static str,
        renewal: std::time::Duration,
    ) -> (String, Seen, Arc<Slow>, Arc<OriginCredential>) {
        use tower_service::Service as _;
        let source = Arc::new(Slow {
            calls: std::sync::atomic::AtomicUsize::new(0),
            purges: std::sync::atomic::AtomicUsize::new(0),
            later: renewal,
        });
        let credential = OriginCredential::managed_for_test(
            crate::origin::Origin::parse("https://jj.example").unwrap(),
            Arc::clone(&source) as Arc<dyn crate::source::TokenSource>,
        );
        credential.prepare().await.unwrap();
        let token = credential.authorization().unwrap().unwrap();
        let seen = Seen::default();
        let mut layer = AuthStatus::new(
            RefuseFirst {
                seen: Arc::clone(&seen),
            },
            Arc::clone(&credential),
        );
        let mut req = http::Request::new(tonic::body::empty_body());
        req.headers_mut().insert(
            http::header::AUTHORIZATION,
            http::HeaderValue::from_bytes(token.as_bytes()).unwrap(),
        );
        req.headers_mut()
            .insert("grpc-timeout", http::HeaderValue::from_static(timeout));
        let response = layer.call(req).await.unwrap();
        let code = response.headers()["grpc-status"]
            .to_str()
            .unwrap()
            .to_string();
        (code, seen, source, credential)
    }

    /// Refuses the first call with `UNAUTHENTICATED` and every later one as `not-admitted`.
    #[derive(Clone)]
    struct NeverAdmits {
        calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl tower_service::Service<http::Request<BoxBody>> for NeverAdmits {
        type Response = http::Response<BoxBody>;
        type Error = std::convert::Infallible;
        type Future = std::future::Ready<Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _: http::Request<BoxBody>) -> Self::Future {
            let first = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0;
            let mut response = http::Response::new(tonic::body::empty_body());
            let headers = response.headers_mut();
            if first {
                headers.insert("grpc-status", http::HeaderValue::from_static("16"));
            } else {
                headers.insert("grpc-status", http::HeaderValue::from_static("7"));
                headers.insert(
                    AUTH_REASON_HEADER,
                    http::HeaderValue::from_static(AUTH_REASON_NOT_ADMITTED),
                );
            }
            std::future::ready(Ok(response))
        }
    }

    /// `not-admitted` on the retry fetches one more token, for a user who was just admitted, and
    /// then none for 30 s, however many calls are refused.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn not_admitted_on_the_retry_fetches_once_more_and_then_stops() {
        use std::sync::atomic::Ordering;

        use tower_service::Service as _;
        let source = Arc::new(Slow {
            calls: std::sync::atomic::AtomicUsize::new(0),
            purges: std::sync::atomic::AtomicUsize::new(0),
            later: std::time::Duration::ZERO,
        });
        let credential = OriginCredential::managed_for_test(
            crate::origin::Origin::parse("https://jj.example").unwrap(),
            Arc::clone(&source) as Arc<dyn crate::source::TokenSource>,
        );
        credential.prepare().await.unwrap();
        let mut layer = AuthStatus::new(
            NeverAdmits {
                calls: Arc::default(),
            },
            Arc::clone(&credential),
        );
        let request = || {
            let token = credential.authorization().unwrap().unwrap();
            let mut req = http::Request::new(tonic::body::empty_body());
            req.headers_mut().insert(
                http::header::AUTHORIZATION,
                http::HeaderValue::from_bytes(token.as_bytes()).unwrap(),
            );
            req
        };
        let response = layer.call(request()).await.unwrap();
        assert_eq!(response.headers()["grpc-status"], "7");
        assert_eq!(source.calls.load(Ordering::SeqCst), 2);
        assert!(credential.refetch_blocked(), "fetching goes on");
        // The refused token is marked, so the next `prepare` replaces it.
        credential.prepare().await.unwrap();
        assert_eq!(source.calls.load(Ordering::SeqCst), 3);
        for _ in 0..3 {
            layer.call(request()).await.unwrap();
            credential.prepare().await.unwrap();
        }
        assert_eq!(source.calls.load(Ordering::SeqCst), 3, "fetched again");
        // Only the `UNAUTHENTICATED` of the first call deleted the stored copy: a token refused
        // as `not-admitted` is still good for the user's other servers.
        assert_eq!(source.purges.load(Ordering::SeqCst), 1);
    }

    /// Answers with the `grpc-status` it is told, as `not-admitted` for 7, or with none.
    #[derive(Clone)]
    struct Answers(Arc<std::sync::Mutex<Option<&'static str>>>);

    impl tower_service::Service<http::Request<BoxBody>> for Answers {
        type Response = http::Response<BoxBody>;
        type Error = tonic::transport::Error;
        type Future = std::future::Ready<Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _: http::Request<BoxBody>) -> Self::Future {
            let mut response = http::Response::new(tonic::body::empty_body());
            let status = *self.0.lock().unwrap();
            if status == Some("proxy") {
                *response.status_mut() = http::StatusCode::BAD_GATEWAY;
            } else if let Some(status) = status {
                let headers = response.headers_mut();
                headers.insert("grpc-status", http::HeaderValue::from_static(status));
                if status == "7" {
                    headers.insert(
                        AUTH_REASON_HEADER,
                        http::HeaderValue::from_static(AUTH_REASON_NOT_ADMITTED),
                    );
                }
            }
            std::future::ready(Ok(response))
        }
    }

    /// Only an answered call ends the growing wait: an outage in between says nothing about
    /// whether the user is admitted.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_answered_call_ends_the_wait_after_not_admitted_and_an_error_does_not() {
        use tower_service::Service as _;
        let (_, credential, _) = prepared(std::time::Duration::ZERO).await;
        let answer = Arc::new(std::sync::Mutex::new(Some("7")));
        let mut layer = AuthStatus::new(Answers(Arc::clone(&answer)), Arc::clone(&credential));
        for (status, waiting) in [
            (Some("7"), true),
            (Some("14"), true),
            (Some("proxy"), true),
            (None, false),
        ] {
            *answer.lock().unwrap() = status;
            layer.call(request_with(&credential, false)).await.unwrap();
            assert_eq!(credential.waits_after_not_admitted(), waiting, "{status:?}");
        }
    }

    /// `not-admitted` on a first call fetches one fresh token for this process and leaves the
    /// stored one for the user's other servers.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn not_admitted_fetches_afresh_and_keeps_the_stored_token() {
        use std::sync::atomic::Ordering;

        use tower_service::Service as _;
        let (source, credential, fetches) = prepared(std::time::Duration::ZERO).await;
        let refused = credential.authorization().unwrap().unwrap();
        let mut layer = AuthStatus::new(
            NeverAdmits {
                calls: Arc::new(std::sync::atomic::AtomicUsize::new(1)),
            },
            Arc::clone(&credential),
        );
        let response = layer.call(request_with(&credential, false)).await.unwrap();
        assert_eq!(response.headers()["grpc-status"], "7");
        credential.prepare().await.unwrap();
        assert_eq!(fetches(), 2);
        assert_ne!(credential.authorization().unwrap().unwrap(), refused);
        assert_eq!(source.purges.load(Ordering::SeqCst), 0);
    }

    /// Refuses calls with `UNAUTHENTICATED`: those that carry `only`, or all when it is `None`.
    #[derive(Clone)]
    struct Refuses {
        only: Option<String>,
    }

    impl tower_service::Service<http::Request<BoxBody>> for Refuses {
        type Response = http::Response<BoxBody>;
        type Error = std::convert::Infallible;
        type Future = std::future::Ready<Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, req: http::Request<BoxBody>) -> Self::Future {
            let sent = req.headers()[http::header::AUTHORIZATION].to_str().unwrap();
            let accepted = self.only.as_ref().is_some_and(|only| only != sent);
            let mut response = http::Response::new(tonic::body::empty_body());
            response.headers_mut().insert(
                "grpc-status",
                http::HeaderValue::from_static(if accepted { "0" } else { "16" }),
            );
            std::future::ready(Ok(response))
        }
    }

    /// A request with the current token; a `large` one cannot be sent again.
    fn request_with(credential: &OriginCredential, large: bool) -> http::Request<BoxBody> {
        let body = if large {
            body_of(vec![Ok(Frame::data(Bytes::from(vec![
                0;
                REPLAY_LIMIT + 1
            ])))])
        } else {
            tonic::body::empty_body()
        };
        let mut req = http::Request::new(body);
        let token = credential.authorization().unwrap().unwrap();
        req.headers_mut().insert(
            http::header::AUTHORIZATION,
            http::HeaderValue::from_bytes(token.as_bytes()).unwrap(),
        );
        req
    }

    async fn prepared(
        later: std::time::Duration,
    ) -> (Arc<Slow>, Arc<OriginCredential>, impl Fn() -> usize) {
        let source = Arc::new(Slow {
            calls: std::sync::atomic::AtomicUsize::new(0),
            purges: std::sync::atomic::AtomicUsize::new(0),
            later,
        });
        let credential = OriginCredential::managed_for_test(
            crate::origin::Origin::parse("https://jj.example").unwrap(),
            Arc::clone(&source) as Arc<dyn crate::source::TokenSource>,
        );
        credential.prepare().await.unwrap();
        let counted = Arc::clone(&source);
        (source, credential, move || {
            counted.calls.load(std::sync::atomic::Ordering::SeqCst)
        })
    }

    /// Requests too large to send again start one fetch between them, not one each, when the
    /// server refuses every token.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn refused_large_requests_fetch_once() {
        use tower_service::Service as _;
        let (_source, credential, fetches) = prepared(std::time::Duration::ZERO).await;
        let mut layer = AuthStatus::new(Refuses { only: None }, Arc::clone(&credential));
        for _ in 0..5 {
            let response = layer.call(request_with(&credential, true)).await.unwrap();
            assert_eq!(response.headers()["grpc-status"], "16");
            // What the refresh task does when a rejection wakes it.
            credential.prepare().await.unwrap();
        }
        assert_eq!(fetches(), 2, "the first token and one replacement");
    }

    /// The 30 s stop that a large refused request starts does not fail a small one that carries
    /// the same token: it waits for the replacement on the way and succeeds with it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_small_request_after_a_refused_large_one_gets_the_replacement() {
        use tower_service::Service as _;
        let (_source, credential, fetches) = prepared(std::time::Duration::from_millis(100)).await;
        let old = credential.authorization().unwrap().unwrap();
        let mut layer = AuthStatus::new(
            Refuses {
                only: Some(old.to_str().unwrap().to_string()),
            },
            Arc::clone(&credential),
        );
        let small = [
            request_with(&credential, false),
            request_with(&credential, false),
        ];
        let response = layer.call(request_with(&credential, true)).await.unwrap();
        assert_eq!(response.headers()["grpc-status"], "16");
        // The first waits for the replacement, the second finds it there.
        for req in small {
            let response = layer.call(req).await.unwrap();
            assert_eq!(response.headers()["grpc-status"], "0");
        }
        assert_eq!(fetches(), 2);
    }

    /// The retry gets what is left of the call's deadline, not a fresh window.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_retry_carries_the_time_left_of_the_deadline() {
        let (code, seen, ..) =
            call_with_deadline("10S", std::time::Duration::from_millis(200)).await;
        assert_eq!(code, "0");
        let seen = seen.lock().unwrap().clone();
        assert_eq!(seen.len(), 2, "{seen:?}");
        assert_ne!(seen[0].0, seen[1].0, "the retry uses the fresh token");
        let mut retry = http::HeaderMap::new();
        retry.insert(
            "grpc-timeout",
            seen[1].1.as_deref().unwrap().parse().unwrap(),
        );
        let left = grpc_timeout(&retry).unwrap();
        assert!(
            left <= std::time::Duration::from_millis(9_800),
            "the retry got {left:?} of a 10 s deadline after a 200 ms renewal"
        );
        assert!(left > std::time::Duration::from_secs(5), "{left:?}");
    }

    /// A renewal that outlasts the call's deadline ends the call at the deadline, without a
    /// retry, with the rejection and a hint. The renewal goes on, and the next one waits for it
    /// instead of running the source again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_renewal_past_the_deadline_skips_the_retry() {
        let started = std::time::Instant::now();
        let (code, seen, source, credential) =
            call_with_deadline("300m", std::time::Duration::from_secs(3)).await;
        assert_eq!(code, "16");
        assert_eq!(seen.lock().unwrap().len(), 1, "no retry after the deadline");
        assert!(
            started.elapsed() < std::time::Duration::from_secs(2),
            "{:?}",
            started.elapsed()
        );
        credential.prepare_replacement().await.unwrap();
        assert_eq!(
            source.calls.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "the abandoned renewal was run again"
        );
    }
}
