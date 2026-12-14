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

//! The transport against servers on localhost: wiremock for whole answers, a
//! raw TCP server where the bytes and their timing matter.

#![cfg(not(target_family = "wasm"))]

use std::{
    future::Future,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use spiral_platform::{
    SyncError,
    transport::{PlatformConfig, SyncStream, Timings, TokenFuture, TokenSource, Transport},
    wire::SyncFrame,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};
use url::Url;
use wiremock::{
    Mock, MockServer, Request, ResponseTemplate,
    matchers::{header, method, path},
};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// A session whose token is `current`, and whose refresh gives `newer`.
struct Tokens {
    current: Mutex<Option<String>>,
    newer: Option<String>,
    asked: AtomicUsize,
}

impl Tokens {
    fn new(current: Option<&str>, newer: Option<&str>) -> Arc<Self> {
        Arc::new(Self {
            current: Mutex::new(current.map(ToOwned::to_owned)),
            newer: newer.map(ToOwned::to_owned),
            asked: AtomicUsize::new(0),
        })
    }
}

impl TokenSource for Tokens {
    fn current(&self) -> Option<String> {
        self.current.lock().unwrap().clone()
    }

    fn newer_than<'a>(&'a self, _rejected: &'a str) -> TokenFuture<'a> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move { self.newer.clone() })
    }
}

fn quick() -> Timings {
    Timings {
        request: Duration::from_secs(30),
        headers: Duration::from_millis(400),
        idle: Duration::from_millis(400),
        unauthorized_retry: Duration::from_millis(50),
        session_check: Duration::from_millis(50),
    }
}

fn transport_with(base: &str, tokens: Arc<Tokens>, http: reqwest::Client) -> Transport {
    let config = PlatformConfig { base_url: Url::parse(base).unwrap(), user_agent: None };
    Transport::with_timings(http, config, tokens, quick())
}

fn transport(base: &str, tokens: Arc<Tokens>) -> Transport {
    transport_with(base, tokens, reqwest::Client::new())
}

const READY: &str = "event: ready\ndata: {\"position\": \"1-0\", \"fresh\": true}\n\n";
const CHANGES: &str = "event: changes\ndata: {\"position\": \"2-0\", \"changes\": [{\"kind\": \"notification.seen\"}]}\n\n";

fn stream_answer(body: &str) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_raw(body.to_owned(), "text/event-stream")
}

async fn frames(stream: &mut SyncStream) -> Result<Vec<SyncFrame>, SyncError> {
    let mut frames = Vec::new();
    while let Some(frame) = stream.next_frame().await? {
        frames.push(frame);
    }
    Ok(frames)
}

async fn sync_requests(server: &MockServer) -> Vec<Request> {
    server
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .filter(|request| request.url.path() == "/api/v1/sync")
        .collect()
}

/// A TCP server on localhost that reads one request's head and then runs
/// `script` on the connection.
async fn raw_server<F, Fut>(script: F) -> (String, JoinHandle<()>)
where
    F: FnOnce(TcpStream) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        read_head(&mut socket).await;
        script(socket).await;
    });
    (base, task)
}

async fn read_head(socket: &mut TcpStream) {
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        if socket.read(&mut byte).await.unwrap() == 0 {
            return;
        }
        head.push(byte[0]);
    }
}

const STREAM_HEAD: &[u8] =
    b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n";
const CHUNKED_HEAD: &[u8] =
    b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n";

fn chunk(data: &str) -> Vec<u8> {
    format!("{:x}\r\n{data}\r\n", data.len()).into_bytes()
}

// ---------------------------------------------------------------------------
// The request
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_a_fresh_start_sends_the_headers_and_no_position() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/v1/sync"))
        .and(header("accept", "text/event-stream"))
        .and(header("accept-encoding", "identity"))
        .and(header("cache-control", "no-store"))
        .and(header("accept-language", "uk"))
        .and(header("authorization", "Bearer t1"))
        .respond_with(stream_answer(READY))
        .mount(&server)
        .await;

    let transport = transport(&server.uri(), Tokens::new(Some("t1"), None));
    let mut stream = transport.open(None, Some("uk")).await.unwrap();

    assert!(matches!(
        frames(&mut stream).await.unwrap().as_slice(),
        [SyncFrame::Ready { fresh: true, .. }]
    ));
    let requests = sync_requests(&server).await;
    assert_eq!(requests.len(), 1);
    assert!(requests[0].url.query().is_none(), "a fresh start sends no `since`");
    assert!(!requests[0].headers.contains_key("last-event-id"));
}

#[tokio::test]
async fn test_a_resume_sends_the_position_in_since_only() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/v1/sync"))
        .respond_with(stream_answer(READY))
        .mount(&server)
        .await;

    let base = format!("{}/", server.uri());
    let transport = transport(&base, Tokens::new(Some("t1"), None));
    transport.open(Some("8123-0"), None).await.unwrap();

    let requests = sync_requests(&server).await;
    assert_eq!(requests.len(), 1, "a trailing slash in the base makes no other path");
    assert_eq!(requests[0].url.query(), Some("since=8123-0"));
    assert!(
        !requests[0].headers.contains_key("last-event-id"),
        "a header would follow a redirect to another host"
    );
    assert!(!requests[0].headers.contains_key("accept-language"), "no language: none sent");
}

#[tokio::test]
async fn test_a_position_beyond_ascii_is_sent_encoded() {
    let server = MockServer::start().await;
    Mock::given(method("GET")).respond_with(stream_answer(READY)).mount(&server).await;

    let transport = transport(&server.uri(), Tokens::new(Some("t1"), None));
    transport.open(Some("p\u{e9}"), None).await.unwrap();

    let requests = sync_requests(&server).await;
    assert_eq!(requests[0].url.query(), Some("since=p%C3%A9"));
}

#[tokio::test]
async fn test_a_position_with_a_control_character_is_an_invalid_position_and_sends_nothing() {
    let server = MockServer::start().await;
    Mock::given(method("GET")).respond_with(stream_answer(READY)).mount(&server).await;

    let transport = transport(&server.uri(), Tokens::new(Some("t1"), None));
    let error = transport.open(Some("1-0\nx"), None).await.unwrap_err();

    assert_eq!(error, SyncError::InvalidPosition);
    assert!(sync_requests(&server).await.is_empty());
}

#[tokio::test]
async fn test_without_a_session_nothing_is_sent() {
    let server = MockServer::start().await;
    Mock::given(method("GET")).respond_with(stream_answer(READY)).mount(&server).await;

    let transport = transport(&server.uri(), Tokens::new(None, Some("t2")));

    assert_eq!(transport.open(None, None).await.unwrap_err(), SyncError::NoSession);
    assert!(sync_requests(&server).await.is_empty(), "no request without a token");
}

// ---------------------------------------------------------------------------
// Answers
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_each_answer_is_its_error() {
    let problem = |kind: &str| format!("{{\"type\": \"{kind}\", \"title\": \"x\", \"status\": 0}}");
    let cases: Vec<(u16, Option<String>, Option<&str>, SyncError)> = vec![
        (400, Some(problem("/errors/validation-failed")), None, SyncError::InvalidPosition),
        (403, None, None, SyncError::Server { status: 403 }),
        (404, Some(problem("/errors/not-found")), None, SyncError::Unavailable),
        (404, Some("<html>proxy</html>".to_owned()), None, SyncError::Server { status: 404 }),
        (408, None, None, SyncError::Server { status: 408 }),
        (500, None, None, SyncError::Server { status: 500 }),
        (502, None, None, SyncError::Server { status: 502 }),
        (
            429,
            Some(problem("/errors/too-many-requests")),
            Some("30"),
            SyncError::RateLimited { retry_after: Some(Duration::from_secs(30)) },
        ),
        (
            429,
            None,
            Some("Wed, 21 Oct 2026 07:28:00 GMT"),
            SyncError::RateLimited { retry_after: None },
        ),
        (503, None, None, SyncError::TemporarilyUnavailable { retry_after: None }),
    ];
    for (status, body, retry_after, expected) in cases {
        let server = MockServer::start().await;
        let mut answer = ResponseTemplate::new(status);
        if let Some(body) = body {
            answer = answer.set_body_raw(body, "application/problem+json");
        }
        if let Some(retry_after) = retry_after {
            answer = answer.insert_header("retry-after", retry_after);
        }
        Mock::given(method("GET")).respond_with(answer).mount(&server).await;

        let transport = transport(&server.uri(), Tokens::new(Some("t1"), None));
        let error = transport.open(None, None).await.unwrap_err();

        assert_eq!(error, expected, "status {status}");
    }
}

#[tokio::test]
async fn test_a_page_that_is_not_an_event_stream_is_a_bad_response() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_raw("<html>Wi-Fi</html>", "text/html"))
        .mount(&server)
        .await;

    let transport = transport(&server.uri(), Tokens::new(Some("t1"), None));

    assert_eq!(transport.open(None, None).await.unwrap_err(), SyncError::BadResponse);
}

#[tokio::test]
async fn test_a_redirect_to_another_server_is_a_bad_response_and_takes_no_token_there() {
    let elsewhere = MockServer::start().await;
    Mock::given(method("GET")).respond_with(stream_answer(READY)).mount(&elsewhere).await;
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(
            ResponseTemplate::new(307)
                .insert_header("location", format!("{}/api/v1/sync", elsewhere.uri())),
        )
        .mount(&server)
        .await;

    let transport = transport(&server.uri(), Tokens::new(Some("t1"), None));

    assert_eq!(transport.open(Some("8123-0"), None).await.unwrap_err(), SyncError::BadResponse);
    let followed = sync_requests(&elsewhere).await;
    assert_eq!(followed.len(), 1, "the client followed it");
    assert!(!followed[0].headers.contains_key("authorization"));
    assert!(!followed[0].headers.contains_key("last-event-id"), "no position goes there");
    assert_eq!(followed[0].url.query(), None);
}

#[tokio::test]
async fn test_a_401_from_another_server_is_a_bad_response_and_asks_no_newer_token() {
    let elsewhere = MockServer::start().await;
    Mock::given(method("GET")).respond_with(ResponseTemplate::new(401)).mount(&elsewhere).await;
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(
            ResponseTemplate::new(307)
                .insert_header("location", format!("{}/api/v1/sync", elsewhere.uri())),
        )
        .mount(&server)
        .await;
    let tokens = Tokens::new(Some("t1"), Some("t2"));

    let transport = transport(&server.uri(), tokens.clone());

    assert_eq!(transport.open(None, None).await.unwrap_err(), SyncError::BadResponse);
    assert_eq!(tokens.asked.load(Ordering::SeqCst), 0);
}

// ---------------------------------------------------------------------------
// A 401
// ---------------------------------------------------------------------------

fn by_token(token: &'static str, status: u16) -> Mock {
    let answer = if status == 200 { stream_answer(READY) } else { ResponseTemplate::new(status) };
    Mock::given(method("GET"))
        .and(header("authorization", format!("Bearer {token}").as_str()))
        .respond_with(answer)
}

#[tokio::test]
async fn test_a_401_is_tried_again_once_with_a_newer_token() {
    let server = MockServer::start().await;
    by_token("t1", 401).mount(&server).await;
    by_token("t2", 200).mount(&server).await;
    let tokens = Tokens::new(Some("t1"), Some("t2"));

    let transport = transport(&server.uri(), tokens.clone());

    assert!(transport.open(None, None).await.is_ok());
    assert_eq!(sync_requests(&server).await.len(), 2);
    assert_eq!(tokens.asked.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn test_a_401_that_a_newer_token_does_not_mend_is_tried_whole_once_more() {
    let server = MockServer::start().await;
    by_token("t1", 401).mount(&server).await;
    by_token("t2", 401).mount(&server).await;
    let tokens = Tokens::new(Some("t1"), Some("t2"));

    let transport = transport(&server.uri(), tokens.clone());

    assert_eq!(transport.open(None, None).await.unwrap_err(), SyncError::Unauthorized);
    let sent: Vec<_> = sync_requests(&server)
        .await
        .iter()
        .map(|request| request.headers["authorization"].to_str().unwrap().to_owned())
        .collect();
    assert_eq!(sent, ["Bearer t1", "Bearer t2", "Bearer t1", "Bearer t2"]);
    assert_eq!(tokens.asked.load(Ordering::SeqCst), 2);
}

/// A session that signs out while its token is refreshed.
struct SignsOut(Mutex<Option<String>>);

impl TokenSource for SignsOut {
    fn current(&self) -> Option<String> {
        self.0.lock().unwrap().clone()
    }

    fn newer_than<'a>(&'a self, _rejected: &'a str) -> TokenFuture<'a> {
        *self.0.lock().unwrap() = None;
        Box::pin(async { None })
    }
}

#[tokio::test]
async fn test_a_401_after_which_the_session_is_gone_is_no_session() {
    let server = MockServer::start().await;
    by_token("t1", 401).mount(&server).await;
    let config = PlatformConfig { base_url: Url::parse(&server.uri()).unwrap(), user_agent: None };
    let tokens = Arc::new(SignsOut(Mutex::new(Some("t1".to_owned()))));
    let transport = Transport::with_timings(reqwest::Client::new(), config, tokens, quick());

    assert_eq!(transport.open(None, None).await.unwrap_err(), SyncError::NoSession);
    assert_eq!(sync_requests(&server).await.len(), 1, "no second attempt without a session");
}

#[tokio::test]
async fn test_a_401_without_a_newer_token_is_not_sent_twice_with_the_same_one() {
    let server = MockServer::start().await;
    by_token("t1", 401).mount(&server).await;
    let tokens = Tokens::new(Some("t1"), Some("t1"));

    let transport = transport(&server.uri(), tokens);

    assert_eq!(transport.open(None, None).await.unwrap_err(), SyncError::Unauthorized);
    assert_eq!(sync_requests(&server).await.len(), 2, "one per whole attempt");
}

// ---------------------------------------------------------------------------
// The stream
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_the_clients_total_timeout_does_not_cut_a_stream() {
    let (base, _server) = raw_server(|mut socket| async move {
        socket.write_all(STREAM_HEAD).await.unwrap();
        socket.write_all(READY.as_bytes()).await.unwrap();
        for _ in 0..12 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            socket.write_all(b":\n\n").await.unwrap();
        }
        socket.write_all(CHANGES.as_bytes()).await.unwrap();
    })
    .await;
    // The app's client cuts every request after 300 ms here, as it does after
    // 30 s.
    let http = reqwest::Client::builder().timeout(Duration::from_millis(300)).build().unwrap();
    let transport = transport_with(&base, Tokens::new(Some("t1"), None), http);

    let mut stream = transport.open(None, None).await.unwrap();

    assert!(matches!(
        frames(&mut stream).await.unwrap().as_slice(),
        [SyncFrame::Ready { .. }, SyncFrame::Changes { .. }]
    ));
}

#[tokio::test]
async fn test_a_stream_ends_when_its_session_goes() {
    let (base, _server) = raw_server(|mut socket| async move {
        socket.write_all(STREAM_HEAD).await.unwrap();
        socket.write_all(READY.as_bytes()).await.unwrap();
        // Keepalives, as the server sends them, so the stream stays healthy.
        for _ in 0..50 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if socket.write_all(b":\n\n").await.is_err() {
                return;
            }
        }
    })
    .await;
    let tokens = Tokens::new(Some("t1"), None);
    let transport = transport(&base, tokens.clone());
    let mut stream = transport.open(None, None).await.unwrap();
    assert!(matches!(stream.next_frame().await, Ok(Some(SyncFrame::Ready { .. }))));

    *tokens.current.lock().unwrap() = None;

    let ended = tokio::time::timeout(Duration::from_secs(1), stream.next_frame()).await;
    assert_eq!(ended.expect("within the session check").unwrap_err(), SyncError::NoSession);
}

#[tokio::test]
async fn test_a_busy_stream_still_ends_when_its_session_goes() {
    let (base, _server) = raw_server(|mut socket| async move {
        socket.write_all(STREAM_HEAD).await.unwrap();
        socket.write_all(READY.as_bytes()).await.unwrap();
        // Bytes far more often than the session is checked.
        for _ in 0..200 {
            tokio::time::sleep(Duration::from_millis(10)).await;
            if socket.write_all(b":\n\n").await.is_err() {
                return;
            }
        }
    })
    .await;
    let tokens = Tokens::new(Some("t1"), None);
    let transport = transport(&base, tokens.clone());
    let mut stream = transport.open(None, None).await.unwrap();
    assert!(matches!(stream.next_frame().await, Ok(Some(SyncFrame::Ready { .. }))));

    *tokens.current.lock().unwrap() = None;

    let ended = tokio::time::timeout(Duration::from_secs(1), stream.next_frame()).await;
    assert_eq!(
        ended.expect("the check is not put off by the bytes").unwrap_err(),
        SyncError::NoSession
    );
}

#[tokio::test]
async fn test_a_silent_stream_is_a_lost_network() {
    let (base, _server) = raw_server(|mut socket| async move {
        socket.write_all(STREAM_HEAD).await.unwrap();
        socket.write_all(READY.as_bytes()).await.unwrap();
        tokio::time::sleep(Duration::from_secs(5)).await;
    })
    .await;
    let transport = transport(&base, Tokens::new(Some("t1"), None));

    let mut stream = transport.open(None, None).await.unwrap();

    assert!(matches!(stream.next_frame().await, Ok(Some(SyncFrame::Ready { .. }))));
    assert_eq!(stream.next_frame().await.unwrap_err(), SyncError::Transport);
}

#[tokio::test]
async fn test_an_answer_that_never_comes_is_a_lost_network() {
    let (base, _server) = raw_server(|socket| async move {
        // Held open, silent.
        let _socket = socket;
        tokio::time::sleep(Duration::from_secs(5)).await;
    })
    .await;
    let transport = transport(&base, Tokens::new(Some("t1"), None));

    assert_eq!(transport.open(None, None).await.unwrap_err(), SyncError::Transport);
}

#[tokio::test]
async fn test_frames_cut_at_any_byte_and_keepalives_are_read() {
    let (base, _server) = raw_server(|mut socket| async move {
        socket.write_all(STREAM_HEAD).await.unwrap();
        let body = format!(":\n\n{READY}: keepalive\r\n\r\n{CHANGES}");
        for byte in body.as_bytes() {
            socket.write_all(&[*byte]).await.unwrap();
            socket.flush().await.unwrap();
        }
    })
    .await;
    let transport = transport(&base, Tokens::new(Some("t1"), None));

    let mut stream = transport.open(None, None).await.unwrap();

    assert!(matches!(
        frames(&mut stream).await.unwrap().as_slice(),
        [SyncFrame::Ready { .. }, SyncFrame::Changes { .. }]
    ));
}

#[tokio::test]
async fn test_a_clean_end_mid_event_drops_that_event() {
    let (base, _server) = raw_server(|mut socket| async move {
        socket.write_all(STREAM_HEAD).await.unwrap();
        socket.write_all(READY.as_bytes()).await.unwrap();
        socket.write_all(&CHANGES.as_bytes()[..30]).await.unwrap();
    })
    .await;
    let transport = transport(&base, Tokens::new(Some("t1"), None));

    let mut stream = transport.open(None, None).await.unwrap();

    assert!(matches!(frames(&mut stream).await.unwrap().as_slice(), [SyncFrame::Ready { .. }]));
}

#[tokio::test]
async fn test_a_body_cut_inside_a_chunk_is_a_lost_network() {
    let (base, _server) = raw_server(|mut socket| async move {
        socket.write_all(CHUNKED_HEAD).await.unwrap();
        socket.write_all(&chunk(READY)).await.unwrap();
        socket.write_all(b"40\r\nevent: chan").await.unwrap();
    })
    .await;
    let transport = transport(&base, Tokens::new(Some("t1"), None));

    let mut stream = transport.open(None, None).await.unwrap();

    assert!(matches!(stream.next_frame().await, Ok(Some(SyncFrame::Ready { .. }))));
    assert_eq!(stream.next_frame().await.unwrap_err(), SyncError::Transport);
}

#[tokio::test]
async fn test_a_reset_connection_is_a_lost_network() {
    let (base, _server) = raw_server(|mut socket| async move {
        socket.write_all(CHUNKED_HEAD).await.unwrap();
        socket.write_all(&chunk(READY)).await.unwrap();
        socket.flush().await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        // A zero linger makes the close a reset.
        socket.set_zero_linger().unwrap();
        drop(socket);
    })
    .await;
    let transport = transport(&base, Tokens::new(Some("t1"), None));

    let mut stream = transport.open(None, None).await.unwrap();

    assert!(matches!(stream.next_frame().await, Ok(Some(SyncFrame::Ready { .. }))));
    assert_eq!(stream.next_frame().await.unwrap_err(), SyncError::Transport);
}

#[tokio::test]
async fn test_an_event_too_long_ends_the_stream_after_the_frames_before_it() {
    let (base, _server) = raw_server(|mut socket| async move {
        socket.write_all(STREAM_HEAD).await.unwrap();
        socket.write_all(READY.as_bytes()).await.unwrap();
        let long = format!("event: changes\ndata: {}", "x".repeat(1024 * 1024 + 1));
        let _ = socket.write_all(long.as_bytes()).await;
    })
    .await;
    let transport = transport(&base, Tokens::new(Some("t1"), None));

    let mut stream = transport.open(None, None).await.unwrap();

    assert!(matches!(stream.next_frame().await, Ok(Some(SyncFrame::Ready { .. }))));
    assert_eq!(stream.next_frame().await.unwrap_err(), SyncError::EventTooLong);
}

// ---------------------------------------------------------------------------
// Failures of the network and of TLS
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_a_refused_port_is_a_lost_network() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    let transport = transport(&base, Tokens::new(Some("t1"), None));

    assert_eq!(transport.open(None, None).await.unwrap_err(), SyncError::Transport);
}

#[tokio::test]
async fn test_a_socket_closed_before_the_answer_is_a_lost_network() {
    let (base, _server) = raw_server(|socket| async move {
        drop(socket);
    })
    .await;
    let transport = transport(&base, Tokens::new(Some("t1"), None));

    assert_eq!(transport.open(None, None).await.unwrap_err(), SyncError::Transport);
}

#[tokio::test]
async fn test_a_self_signed_certificate_is_an_untrusted_server() {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let certified = rcgen::generate_simple_self_signed(["localhost".to_owned()]).unwrap();
    let cert = certified.cert.der().clone();
    let key =
        rustls::pki_types::PrivateKeyDer::try_from(certified.signing_key.serialize_der()).unwrap();
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert], key)
        .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let _server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        // The handshake fails on the client's side.
        let _ = acceptor.accept(socket).await;
    });
    let transport = transport(&format!("https://localhost:{port}"), Tokens::new(Some("t1"), None));

    assert_eq!(transport.open(None, None).await.unwrap_err(), SyncError::UntrustedServer);
}

#[tokio::test]
async fn test_tls_to_a_port_that_speaks_none_is_a_bad_response() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let _server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut hello = [0u8; 64];
        let _ = socket.read(&mut hello).await;
        let _ = socket.write_all(b"HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\n\r\n").await;
        tokio::time::sleep(Duration::from_millis(200)).await;
    });
    let transport = transport(&format!("https://localhost:{port}"), Tokens::new(Some("t1"), None));

    assert_eq!(transport.open(None, None).await.unwrap_err(), SyncError::BadResponse);
}
