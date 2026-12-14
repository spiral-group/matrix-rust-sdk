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

//! What the driver's and the logs' tests share: a server on localhost, a
//! session and its sink.

#![allow(dead_code, unreachable_pub)]

use std::{
    future::Future,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use futures_util::future::BoxFuture;
use spiral_platform::{
    agents::{AgentsCore, AgentsEffect},
    connection::{Connection, ConnectionState, Jitter},
    driver::{EffectSink, PlatformSync},
    feed::{FeedCore, FeedEffect, PostValues},
    transport::{PlatformConfig, Timings, TokenFuture, TokenSource, Transport},
    wire::{Counts, PostState},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::mpsc,
    time::timeout,
};
use url::Url;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

pub const ME: &str = "@me:spiral.md";
pub const WAIT: Duration = Duration::from_secs(5);
/// Longer than any test waits: a stream held this long never ends by itself
/// in one.
pub const HOLD: Duration = Duration::from_secs(60);

pub type Script = Box<dyn FnOnce(TcpStream) -> BoxFuture<'static, ()> + Send>;

pub fn script<F, Fut>(f: F) -> Script
where
    F: FnOnce(TcpStream) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    Box::new(move |socket| Box::pin(f(socket)))
}

/// A server that answers its connections by `scripts`, in turn, and tells the
/// head of each request as it comes.
pub async fn server(scripts: Vec<Script>) -> (String, mpsc::UnboundedReceiver<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (heads, heads_rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        for script in scripts {
            let (mut socket, _) = listener.accept().await.unwrap();
            let head = read_head(&mut socket).await;
            let _ = heads.send(head.to_lowercase());
            tokio::spawn(script(socket));
        }
        // Any more: closed at once.
        loop {
            let _ = listener.accept().await;
        }
    });
    (base, heads_rx)
}

pub async fn read_head(socket: &mut TcpStream) -> String {
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        if socket.read(&mut byte).await.unwrap_or(0) == 0 {
            break;
        }
        head.push(byte[0]);
    }
    String::from_utf8_lossy(&head).into_owned()
}

pub const HEAD: &[u8] =
    b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n";

pub fn ready(position: &str) -> String {
    format!("event: ready\ndata: {{\"position\": \"{position}\", \"fresh\": true}}\n\n")
}

pub fn counts(position: &str, post: &str, likes: u32) -> String {
    format!(
        "event: changes\ndata: {{\"position\": \"{position}\", \"changes\": [{{\"kind\": \"feed.counts\", \"post\": \"{post}\", \"likes\": {likes}, \"comments\": 0, \"shares\": 0}}]}}\n\n"
    )
}

pub fn viewer_like(position: &str, post: &str, liked: bool) -> String {
    format!(
        "event: changes\ndata: {{\"position\": \"{position}\", \"changes\": [{{\"kind\": \"feed.viewer_like\", \"post\": \"{post}\", \"liked\": {liked}}}]}}\n\n"
    )
}

/// Sends `body` as a stream, then holds it open for `hold`.
pub fn stream(body: String, hold: Duration) -> Script {
    script(move |mut socket| async move {
        socket.write_all(HEAD).await.unwrap();
        socket.write_all(body.as_bytes()).await.unwrap();
        tokio::time::sleep(hold).await;
    })
}

pub fn status(code: u16) -> Script {
    script(move |mut socket| async move {
        let answer = format!("HTTP/1.1 {code} X\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
        socket.write_all(answer.as_bytes()).await.unwrap();
    })
}

pub fn dropped() -> Script {
    script(|socket| async move { drop(socket) })
}

pub struct Tokens {
    pub token: Mutex<Option<String>>,
    pub panics: AtomicUsize,
}

impl TokenSource for Tokens {
    fn current(&self) -> Option<String> {
        if self.panics.fetch_sub(1, Ordering::SeqCst) > 0 {
            panic!("a token source that panics");
        }
        self.panics.store(0, Ordering::SeqCst);
        self.token.lock().unwrap().clone()
    }

    fn newer_than<'a>(&'a self, _rejected: &'a str) -> TokenFuture<'a> {
        Box::pin(async { None })
    }
}

pub fn tokens(token: &str, panics: usize) -> Arc<Tokens> {
    Arc::new(Tokens { token: Mutex::new(Some(token.to_owned())), panics: AtomicUsize::new(panics) })
}

#[derive(Debug)]
pub enum Batch {
    Feed(Vec<FeedEffect>),
    Agents(#[allow(dead_code)] Vec<AgentsEffect>),
}

/// Tells each batch; panics on the first `panics` feed batches; holds the
/// first one until `gate` lets it go, when there is one.
pub struct Sink {
    batches: mpsc::UnboundedSender<Batch>,
    panics: AtomicUsize,
    gate: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
}

impl EffectSink for Sink {
    fn feed_effects(&self, effects: Vec<FeedEffect>) {
        if let Some(gate) = self.gate.lock().unwrap().take() {
            let _ = self.batches.send(Batch::Feed(effects));
            gate.recv().unwrap();
            return;
        }
        if self.panics.load(Ordering::SeqCst) > 0 {
            self.panics.fetch_sub(1, Ordering::SeqCst);
            panic!("a sink that panics");
        }
        let _ = self.batches.send(Batch::Feed(effects));
    }

    fn agents_effects(&self, effects: Vec<AgentsEffect>) {
        let _ = self.batches.send(Batch::Agents(effects));
    }
}

pub struct Session {
    pub sync: PlatformSync,
    pub batches: mpsc::UnboundedReceiver<Batch>,
}

pub fn timings() -> Timings {
    Timings {
        request: Duration::from_secs(30),
        headers: Duration::from_secs(2),
        // Longer than any test waits: a silent stream never breaks by itself
        // in one, and so never reopens by itself.
        idle: Duration::from_secs(30),
        unauthorized_retry: Duration::from_millis(20),
        session_check: Duration::from_millis(50),
    }
}

pub fn session_with(
    base: &str,
    tokens: Arc<Tokens>,
    sink_panics: usize,
    gate: Option<std::sync::mpsc::Receiver<()>>,
) -> Session {
    let (batches, batches_rx) = mpsc::unbounded_channel();
    let sink =
        Arc::new(Sink { batches, panics: AtomicUsize::new(sink_panics), gate: Mutex::new(gate) });
    let config = PlatformConfig { base_url: Url::parse(base).unwrap(), user_agent: None };
    let transport = Transport::with_timings(reqwest::Client::new(), config, tokens, timings());
    // No random part in the waits: a test's timings stay what they were.
    let connection = Connection::with_jitter(Jitter::fixed(Duration::ZERO));
    let sync = PlatformSync::with_machines(
        transport,
        connection,
        FeedCore::new(ME),
        AgentsCore::new(),
        None,
        sink,
        &tokio::runtime::Handle::current(),
    );
    Session { sync, batches: batches_rx }
}

pub fn session(base: &str) -> Session {
    session_with(base, tokens("t1", 0), 0, None)
}

impl Session {
    pub async fn feed_batch(&mut self) -> Vec<FeedEffect> {
        loop {
            match timeout(WAIT, self.batches.recv()).await.expect("a batch").unwrap() {
                Batch::Feed(effects) => return effects,
                Batch::Agents(_) => {}
            }
        }
    }

    pub async fn state(&self, wanted: impl Fn(ConnectionState) -> bool) {
        let (mut state, mut subscriber) = self.sync.subscribe_state();
        timeout(WAIT, async {
            while !wanted(state) {
                state = subscriber.next().await.unwrap();
            }
        })
        .await
        .unwrap_or_else(|_| panic!("the state stayed {state:?}"));
    }
}

pub fn post(id: &str) -> PostValues {
    PostValues {
        id: id.to_owned(),
        author_id: "@ann:spiral.md".to_owned(),
        is_author: false,
        state: PostState::Visible,
        counts: Counts::default(),
        liked: false,
        hidden: false,
    }
}

pub const P1: &str = "01933f2a-7c2e-7b44-9a51-3f1e2d4c5b01";

pub fn likes(session: &Session) -> i64 {
    session.sync.feed(|core| (core.post(P1).map_or(-1, |post| post.counts.likes), vec![])).unwrap()
}

pub async fn next_head(heads: &mut mpsc::UnboundedReceiver<String>) -> String {
    timeout(WAIT, heads.recv()).await.expect("a request").unwrap()
}
