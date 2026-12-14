// Copyright 2026 the Spiral authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The HTTP side of the sync stream: one `GET /api/v1/sync`, read chunk by
//! chunk into frames.
//!
//! It goes through the app's own HTTP client (its TLS roots, proxy and
//! certificates). That client cuts every request after 30 seconds, body
//! included, so each stream sets a request timeout of its own; the silence
//! between two bytes is what tells a dead connection.
//!
//! Nothing here logs a token, a URL or a position.

use std::{
    collections::VecDeque, error::Error as StdError, future::Future, io, pin::Pin, sync::Arc,
};

use reqwest::{
    Response, StatusCode,
    header::{
        ACCEPT, ACCEPT_ENCODING, ACCEPT_LANGUAGE, CACHE_CONTROL, CONTENT_TYPE, HeaderValue,
        RETRY_AFTER, USER_AGENT,
    },
};
use tokio::time::{Duration, Instant, timeout};
use url::Url;

use crate::{
    error::{SyncError, parse_retry_after},
    sse::{SseEvent, SseParser},
    wire::SyncFrame,
};

/// A token that [`TokenSource::newer_than`] answers with, later.
pub type TokenFuture<'a> = Pin<Box<dyn Future<Output = Option<String>> + Send + 'a>>;

/// The session's access token.
pub trait TokenSource: Send + Sync {
    /// The token the session holds now, if it holds one.
    fn current(&self) -> Option<String>;

    /// A token that differs from `rejected`, refreshing at most once at a time
    /// for every caller; `None` when there is no newer one. It never ends the
    /// session.
    fn newer_than<'a>(&'a self, rejected: &'a str) -> TokenFuture<'a>;
}

/// Where the platform is, and how the app names itself.
#[derive(Clone, Debug)]
pub struct PlatformConfig {
    /// The platform's base URL; the stream is `{base_url}/api/v1/sync`.
    pub base_url: Url,
    /// The `User-Agent`, when the app's client doesn't set its own.
    pub user_agent: Option<String>,
}

/// How long the transport waits for what.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Timings {
    /// The whole request, the stream included: above the server's 30 minutes.
    pub request: Duration,
    /// From the request to the answer's headers.
    pub headers: Duration,
    /// Between two chunks of the body. The server sends a keepalive every
    /// 15 seconds, so a minute of silence is a dead connection.
    pub idle: Duration,
    /// Before the second whole attempt after a `401`.
    pub unauthorized_retry: Duration,
    /// How often an open stream looks whether its session is still there.
    pub session_check: Duration,
}

impl Default for Timings {
    fn default() -> Self {
        Self {
            request: Duration::from_secs(35 * 60),
            headers: Duration::from_secs(30),
            idle: Duration::from_secs(60),
            unauthorized_retry: Duration::from_millis(700),
            session_check: Duration::from_secs(1),
        }
    }
}

/// The most of an error's body that is read, for its problem type.
const MAX_PROBLEM_BYTES: usize = 64 * 1024;

/// Opens sync streams.
#[derive(Clone)]
pub struct Transport {
    http: reqwest::Client,
    config: PlatformConfig,
    tokens: Arc<dyn TokenSource>,
    timings: Timings,
}

impl std::fmt::Debug for Transport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // No URL: it names the server, which stays out of the logs.
        f.debug_struct("Transport").field("timings", &self.timings).finish_non_exhaustive()
    }
}

impl Transport {
    /// A transport over the app's HTTP client.
    pub fn new(
        http: reqwest::Client,
        config: PlatformConfig,
        tokens: Arc<dyn TokenSource>,
    ) -> Self {
        Self::with_timings(http, config, tokens, Timings::default())
    }

    /// The same with other waits.
    pub fn with_timings(
        http: reqwest::Client,
        config: PlatformConfig,
        tokens: Arc<dyn TokenSource>,
        timings: Timings,
    ) -> Self {
        Self { http, config, tokens, timings }
    }

    /// Opens a stream from `since`, in the app's `language`.
    ///
    /// A `401` is tried again once with a newer token, then once more, whole,
    /// after a short wait. Without a session (no token, or its client gone)
    /// nothing is sent: [`SyncError::NoSession`]. A position with a control
    /// character is [`SyncError::InvalidPosition`], as the server's `400`
    /// would be.
    ///
    /// The position goes in `since` only. The server prefers `Last-Event-ID`
    /// when both come, but a header follows a redirect to another host, and
    /// the client follows redirects; `since` is in the URL the platform gave.
    pub async fn open(
        &self,
        since: Option<&str>,
        language: Option<&str>,
    ) -> Result<SyncStream, SyncError> {
        if since.is_some_and(|since| since.chars().any(char::is_control)) {
            return Err(SyncError::InvalidPosition);
        }
        // A language that can't be a header is sent as none: English.
        let language = language.and_then(|language| HeaderValue::from_str(language).ok());
        let request = Request { since, language };

        match self.open_with_newer_token(&request).await {
            Err(SyncError::Unauthorized) => {}
            other => return other,
        }
        tokio::time::sleep(self.timings.unauthorized_retry).await;
        self.open_with_newer_token(&request).await
    }

    async fn open_with_newer_token(&self, request: &Request<'_>) -> Result<SyncStream, SyncError> {
        let rejected = self.tokens.current().ok_or(SyncError::NoSession)?;
        let response = self.send(request, &rejected).await?;
        // Only the platform's 401 says anything of the token.
        self.check_origin(&response)?;
        if response.status() != StatusCode::UNAUTHORIZED {
            return self.answer(response).await;
        }
        drop(response);
        match self.tokens.newer_than(&rejected).await {
            Some(newer) if newer != rejected => {
                let response = self.send(request, &newer).await?;
                self.answer(response).await
            }
            _ => Err(SyncError::Unauthorized),
        }
    }

    /// The client follows redirects; an answer from another server is a
    /// proxy's, not the platform's.
    fn check_origin(&self, response: &Response) -> Result<(), SyncError> {
        if response.url().origin() == self.config.base_url.origin() {
            Ok(())
        } else {
            Err(SyncError::BadResponse)
        }
    }

    fn url(&self, since: Option<&str>) -> Result<Url, SyncError> {
        let mut url = self.config.base_url.clone();
        url.path_segments_mut()
            .map_err(|()| SyncError::BadResponse)?
            .pop_if_empty()
            .extend(["api", "v1", "sync"]);
        if let Some(since) = since {
            url.query_pairs_mut().append_pair("since", since);
        }
        Ok(url)
    }

    async fn send(&self, request: &Request<'_>, token: &str) -> Result<Response, SyncError> {
        let mut builder = self
            .http
            .get(self.url(request.since)?)
            .timeout(self.timings.request)
            .header(ACCEPT, "text/event-stream")
            // No decoder between the network and the frames.
            .header(ACCEPT_ENCODING, "identity")
            .header(CACHE_CONTROL, "no-store");
        if let Some(language) = &request.language {
            builder = builder.header(ACCEPT_LANGUAGE, language.clone());
        }
        if let Some(user_agent) = &self.config.user_agent {
            builder = builder.header(USER_AGENT, user_agent);
        }
        // Marked sensitive, so it never shows in a debug print.
        builder = builder.bearer_auth(token);
        match timeout(self.timings.headers, builder.send()).await {
            Err(_) => Err(SyncError::Transport),
            Ok(Err(error)) => Err(classify(&error)),
            Ok(Ok(response)) => Ok(response),
        }
    }

    async fn answer(&self, mut response: Response) -> Result<SyncStream, SyncError> {
        self.check_origin(&response)?;
        let status = response.status();
        if status == StatusCode::OK {
            if !is_event_stream(&response) {
                // A captive portal's page.
                return Err(SyncError::BadResponse);
            }
            return Ok(SyncStream::new(response, self.tokens.clone(), self.timings));
        }
        let retry_after = response
            .headers()
            .get(RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .and_then(parse_retry_after);
        let body = read_capped(&mut response, MAX_PROBLEM_BYTES, self.timings.headers).await;
        let problem_type = serde_json::from_slice::<serde_json::Value>(&body)
            .ok()
            .and_then(|problem| problem.get("type")?.as_str().map(ToOwned::to_owned));
        tracing::debug!(status = status.as_u16(), "the sync stream was not opened");
        Err(SyncError::from_status(status.as_u16(), problem_type.as_deref(), retry_after))
    }
}

/// What every attempt of one open sends.
struct Request<'a> {
    since: Option<&'a str>,
    language: Option<HeaderValue>,
}

fn is_event_stream(response: &Response) -> bool {
    response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("text/event-stream"))
}

/// At most `cap` bytes of the body; what came before a failure or the wait's
/// end.
async fn read_capped(response: &mut Response, cap: usize, wait: Duration) -> Vec<u8> {
    let mut body = Vec::new();
    let read = async {
        while body.len() < cap {
            match response.chunk().await {
                Ok(Some(chunk)) => {
                    let room = cap - body.len();
                    body.extend_from_slice(chunk.get(..room).unwrap_or(&chunk));
                }
                Ok(None) | Err(_) => break,
            }
        }
    };
    let _ = timeout(wait, read).await;
    body
}

/// An open stream.
pub struct SyncStream {
    response: Response,
    parser: SseParser,
    events: VecDeque<SseEvent>,
    /// An event too long: the stream ends with it, after the events before it.
    failure: Option<SyncError>,
    tokens: Arc<dyn TokenSource>,
    timings: Timings,
    last_byte: Instant,
    /// When the session is looked at next, however often bytes come.
    next_session_check: Instant,
}

impl std::fmt::Debug for SyncStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SyncStream").field("events", &self.events.len()).finish_non_exhaustive()
    }
}

impl SyncStream {
    fn new(response: Response, tokens: Arc<dyn TokenSource>, timings: Timings) -> Self {
        Self {
            response,
            parser: SseParser::new(),
            events: VecDeque::new(),
            failure: None,
            tokens,
            timings,
            last_byte: Instant::now(),
            next_session_check: Instant::now() + timings.session_check,
        }
    }

    /// The next frame; `None` when the server ended the stream. An event that
    /// isn't a frame is skipped. A stream whose session is gone ends with
    /// [`SyncError::NoSession`] within [`Timings::session_check`]: it must
    /// not go on telling a signed-out person's changes.
    pub async fn next_frame(&mut self) -> Result<Option<SyncFrame>, SyncError> {
        loop {
            if let Some(event) = self.events.pop_front() {
                if let Some(frame) = SyncFrame::decode(&event.event, &event.data) {
                    return Ok(Some(frame));
                }
                continue;
            }
            if let Some(failure) = self.failure.take() {
                return Err(failure);
            }
            let silent_until = self.last_byte + self.timings.idle;
            // A chunk read that is dropped for the other branches loses
            // nothing: a body frame is taken only when it is ready.
            let chunk = tokio::select! {
                read = self.response.chunk() => match read {
                    Err(error) => return Err(classify(&error)),
                    Ok(None) => return Ok(None),
                    Ok(Some(chunk)) => chunk,
                },
                () = tokio::time::sleep_until(silent_until) => return Err(SyncError::Transport),
                () = tokio::time::sleep_until(self.next_session_check) => {
                    if self.tokens.current().is_none() {
                        return Err(SyncError::NoSession);
                    }
                    self.next_session_check = Instant::now() + self.timings.session_check;
                    continue;
                }
            };
            self.last_byte = Instant::now();
            let mut events = Vec::new();
            if let Err(too_long) = self.parser.push(&chunk, &mut events) {
                self.failure = Some(too_long.into());
            }
            self.events.extend(events);
        }
    }
}

/// What a failed request means: no network, a certificate, or an answer that
/// can't be read.
pub fn classify(error: &reqwest::Error) -> SyncError {
    // A certificate is told first: a handshake that failed on one is also a
    // failed connect.
    if let Some(tls) = causes(error).find_map(|cause| cause.downcast_ref::<rustls::Error>()) {
        return if is_certificate(tls) {
            SyncError::UntrustedServer
        } else {
            SyncError::BadResponse
        };
    }
    if error.is_timeout() || error.is_connect() {
        return SyncError::Transport;
    }
    if causes(error).any(is_lost_connection) {
        return SyncError::Transport;
    }
    SyncError::BadResponse
}

fn is_certificate(error: &rustls::Error) -> bool {
    use rustls::AlertDescription as Alert;
    match error {
        rustls::Error::InvalidCertificate(_) => true,
        // The server refused ours.
        rustls::Error::AlertReceived(alert) => matches!(
            alert,
            Alert::BadCertificate
                | Alert::UnsupportedCertificate
                | Alert::CertificateRevoked
                | Alert::CertificateExpired
                | Alert::CertificateUnknown
                | Alert::UnknownCA
                | Alert::CertificateRequired
        ),
        _ => false,
    }
}

fn is_lost_connection(cause: &(dyn StdError + 'static)) -> bool {
    use io::ErrorKind as Kind;
    if let Some(io) = cause.downcast_ref::<io::Error>() {
        return matches!(
            io.kind(),
            Kind::NotFound
                | Kind::ConnectionRefused
                | Kind::ConnectionReset
                | Kind::ConnectionAborted
                | Kind::HostUnreachable
                | Kind::NetworkUnreachable
                | Kind::NetworkDown
                | Kind::TimedOut
                | Kind::BrokenPipe
                | Kind::UnexpectedEof
                | Kind::NotConnected
        );
    }
    // hyper's own: the connection closed before the answer or its body ended.
    cause
        .downcast_ref::<hyper::Error>()
        .is_some_and(|hyper| hyper.is_incomplete_message() || hyper.is_closed())
}

/// The error and everything under it. An `io::Error` hides what it wraps from
/// `source()`, so that is looked into too: tokio-rustls puts the TLS error
/// there.
fn causes<'a>(
    error: &'a (dyn StdError + 'static),
) -> impl Iterator<Item = &'a (dyn StdError + 'static)> {
    let mut next = Some(error);
    std::iter::from_fn(move || {
        let current = next?;
        next = current
            .downcast_ref::<io::Error>()
            .and_then(|io| io.get_ref())
            .map(|inner| -> &(dyn StdError + 'static) { inner })
            .or_else(|| current.source());
        Some(current)
    })
}
