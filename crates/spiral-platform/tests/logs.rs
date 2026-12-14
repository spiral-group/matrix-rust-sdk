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

//! What the driver logs, in a binary of its own: tracing caches whether a
//! line is wanted per call site, which a subscriber of one test thread does
//! not get right while other tests log beside it.

#![cfg(not(target_family = "wasm"))]

mod support;

use std::{
    io::Write,
    sync::{Arc, Mutex},
    time::Duration,
};

use spiral_platform::connection::ConnectionState;
use support::*;
use tokio::io::AsyncWriteExt;

#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl Write for Logs {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn test_no_token_server_or_position_is_logged() {
    let logs = Logs::default();
    let writer = logs.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let broken = script(|mut socket| async move {
        socket.write_all(HEAD).await.unwrap();
        socket.write_all(ready("777-1").as_bytes()).await.unwrap();
        let unknown = "event: changes\ndata: {\"position\": \"778-1\", \"changes\": [{\"kind\": \"x.newer\", \"post\": \"secret-post\"}]}\n\n";
        socket.write_all(unknown.as_bytes()).await.unwrap();
        // Read before the reset, which drops what the client hasn't read.
        tokio::time::sleep(Duration::from_millis(100)).await;
        socket.set_zero_linger().unwrap();
    });
    let (base, mut heads) = server(vec![broken, status(401), status(401)]).await;
    let session = session_with(&base, tokens("tok-SECRET", 0), 0, None);

    session.sync.start(false).unwrap();
    next_head(&mut heads).await;
    session.state(|state| state == ConnectionState::Refused).await;

    let logs = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    let ours: Vec<_> = logs.lines().filter(|line| line.contains("spiral_platform")).collect();
    assert!(ours.iter().any(|line| line.contains("broke off")), "the logs are captured: {logs}");
    assert!(
        ours.iter().any(|line| line.contains("x.newer") && line.contains("does not know")),
        "an unknown kind is told by its name: {logs}"
    );
    let port = base.rsplit(':').next().unwrap();
    let secrets = ["tok-SECRET", "127.0.0.1", port, "777-1", "778-1", "secret-post"];
    // Ours, at every level.
    for line in &ours {
        for secret in secrets {
            assert!(!line.contains(secret), "{secret} is in {line}");
        }
    }
    // Every crate's, from info up. The apps' filter (matrix-sdk-ffi
    // `build_tracing_filter`) names its targets and sets no global level:
    // hyper logs at warn, spiral_platform at info, and a target it doesn't
    // name, such as reqwest or hyper_util, logs nothing. Their debug and
    // trace lines do name the host; the filter keeps them out.
    let shown = logs
        .lines()
        .filter(|line| [" INFO ", " WARN ", " ERROR "].iter().any(|level| line.contains(level)));
    for line in shown {
        for secret in secrets {
            assert!(!line.contains(secret), "{secret} is in {line}");
        }
    }
    assert!(
        logs.lines().any(|line| !line.contains("spiral_platform") && line.contains(port)),
        "the capture includes the HTTP stack's own lines: {logs}"
    );
}
