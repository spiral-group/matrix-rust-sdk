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

//! The vectors of the connection.

use std::time::{Duration, Instant};

use serde_json::Value;
use spiral_platform::{
    connection::{ConnEffect, ConnInput, Connection, ConnectionState, Epoch, Jitter, SyncStatus},
    wire::SyncFrame,
};

use crate::{check, sorted, wire::error};

pub fn run(vector: &Value) -> Result<(), String> {
    // The random part of each wait before a reconnect, fixed: none unless the
    // vector gives one.
    let jitter = Duration::from_millis(vector["given"]["jitter_ms"].as_u64().unwrap_or(0));
    let mut connection = Connection::with_jitter(Jitter::fixed(jitter));
    let mut now = Instant::now();
    let mut ready_at = now;
    let mut effects = Vec::new();
    let mut epoch = Epoch::default();

    for (index, step) in vector["steps"].as_array().unwrap().iter().enumerate() {
        let op = &step["do"];
        if let Some(life) = op["after_ready_ms"].as_u64() {
            now = ready_at + Duration::from_millis(life);
        }
        if let Some(input) = input(op, epoch) {
            if matches!(input, ConnInput::Frame { frame: SyncFrame::Ready { .. }, .. }) {
                ready_at = now;
            }
            let new = connection.step(input, now);
            for effect in &new {
                if let ConnEffect::Open { epoch: new, .. } | ConnEffect::Sleep { epoch: new, .. } =
                    effect
                {
                    epoch = *new;
                }
            }
            effects.extend(new.iter().filter_map(effect));
        }

        let Some(expect) = step["expect"].as_object() else { continue };
        for (key, expected) in expect {
            let what = format!("step {index}, {key}");
            match key.as_str() {
                "effects" => {
                    let got = std::mem::take(&mut effects).into();
                    check(&what, &sorted(&got), &sorted(expected))?;
                }
                "state" => check(&what, &state(connection.state()).into(), expected)?,
                "position" => check(&what, &connection.position().into(), expected)?,
                "status" => {
                    check(&what, &status(connection.state().status(false)), expected)?;
                }
                other => panic!("no such check: {other}"),
            }
        }
    }
    Ok(())
}

/// `None` for a frame that is skipped. `epoch` is what runs.
fn input(op: &Value, epoch: Epoch) -> Option<ConnInput> {
    Some(match op["op"].as_str().unwrap() {
        "start" => ConnInput::Start { background: op["background"].as_bool().unwrap_or(false) },
        "stop" => ConnInput::Stop,
        "background" => ConnInput::Background,
        "foreground" => ConnInput::Foreground,
        "frame" => {
            let event = op["event"].as_str().unwrap();
            let frame = SyncFrame::decode(event, &op["data"].to_string())?;
            ConnInput::Frame { epoch, frame }
        }
        "ended" => ConnInput::Ended { epoch },
        "broke" => ConnInput::Broke { epoch, error: error(&op["error"]) },
        "open_failed" => ConnInput::OpenFailed { epoch, error: error(&op["error"]) },
        "timer" => ConnInput::WaitElapsed { epoch },
        other => panic!("no such op: {other}"),
    })
}

/// `None` for the state, which the vectors check on its own.
fn effect(effect: &ConnEffect) -> Option<String> {
    Some(match effect {
        ConnEffect::State(_) => return None,
        ConnEffect::Open { since, .. } => format!("open:{}", since.as_deref().unwrap_or("null")),
        ConnEffect::Close => "close".to_owned(),
        ConnEffect::Sleep { duration, .. } => format!("sleep:{}", duration.as_millis()),
        ConnEffect::FeedStale => "feed.mark_everything_stale".to_owned(),
        ConnEffect::AgentsStale => "agents.mark_everything_stale".to_owned(),
        ConnEffect::FeedRereadStaleShown => "feed.reread_stale_shown".to_owned(),
        ConnEffect::AgentsRereadStaleShown => "agents.reread_stale_shown".to_owned(),
        ConnEffect::FeedApply(changes) => {
            let kinds: Vec<_> = changes.iter().map(|change| change.kind()).collect();
            format!("feed.apply:{}", kinds.join(","))
        }
        ConnEffect::AgentsApply(changes) => {
            let kinds: Vec<_> = changes.iter().map(|change| change.kind()).collect();
            format!("agents.apply:{}", kinds.join(","))
        }
    })
}

fn state(state: ConnectionState) -> String {
    match state {
        ConnectionState::Idle => "idle".to_owned(),
        ConnectionState::Connecting => "connecting".to_owned(),
        ConnectionState::Live => "live".to_owned(),
        ConnectionState::Refused => "refused".to_owned(),
        ConnectionState::Waiting { attempt, offline } => {
            format!("waiting:{attempt}:{}", if offline { "offline" } else { "online" })
        }
    }
}

/// The line as the vectors write it.
pub fn status(status: Option<SyncStatus>) -> Value {
    match status {
        None => Value::Null,
        Some(SyncStatus::Updating) => "updating".into(),
        Some(SyncStatus::NoConnection) => "no_connection".into(),
    }
}

/// A state as the vectors write it.
pub fn parse_state(state: &str) -> ConnectionState {
    match state.split(':').collect::<Vec<_>>()[..] {
        ["idle"] => ConnectionState::Idle,
        ["connecting"] => ConnectionState::Connecting,
        ["live"] => ConnectionState::Live,
        ["refused"] => ConnectionState::Refused,
        ["waiting", attempt, network] => ConnectionState::Waiting {
            attempt: attempt.parse().unwrap(),
            offline: network == "offline",
        },
        _ => panic!("no such state: {state}"),
    }
}
