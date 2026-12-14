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

//! The vectors of the wire: the stream's format, its frames, its errors.

use std::time::Duration;

use serde_json::{Value, json};
use spiral_platform::{
    SyncError,
    connection::{backoff, refusal_backoff},
    sse::SseParser,
    wire::{AgentsChange, FeedChange, PostState, SyncChange, SyncFrame},
};

use crate::check;

pub fn run_sse(vector: &Value) -> Result<(), String> {
    let mut parser = SseParser::new();
    let mut events = Vec::new();
    for chunk in vector["chunks"].as_array().unwrap() {
        parser.push(chunk.as_str().unwrap().as_bytes(), &mut events).unwrap();
    }
    let got: Vec<_> =
        events.iter().map(|event| json!({ "event": event.event, "data": event.data })).collect();
    check("events", &Value::from(got), &vector["expect"])
}

pub fn run_wire(vector: &Value) -> Result<(), String> {
    // An event without data is never dispatched, so nothing decodes it.
    let frame = vector["data"]
        .as_str()
        .and_then(|data| SyncFrame::decode(vector["event"].as_str().unwrap(), data));
    let got = match &frame {
        None => Value::Null,
        Some(SyncFrame::Ready { position, fresh }) => {
            json!({ "ready": position, "fresh": fresh })
        }
        Some(SyncFrame::Limited { position }) => json!({ "limited": position }),
        Some(SyncFrame::Changes { position, changes }) => {
            let list: Vec<_> = changes.iter().map(change).collect();
            json!({ "changes": position, "list": list })
        }
    };
    check("frame", &got, &vector["expect"])
}

/// A change as the vectors write it: its kind and the fields it uses.
fn change(change: &SyncChange) -> Value {
    let mut fields = match change {
        SyncChange::Other { kind } => return json!({ "other": kind }),
        SyncChange::Feed(change) => match change {
            FeedChange::PostPublished { post, author } => json!({ "post": post, "author": author }),
            FeedChange::PostState { post, state } => {
                json!({ "post": post, "state": post_state(state) })
            }
            FeedChange::Counts { post, counts } => json!({
                "post": post,
                "likes": counts.likes,
                "comments": counts.comments,
                "shares": counts.shares,
            }),
            FeedChange::CommentAdded { post, comment }
            | FeedChange::CommentRemoved { post, comment } => {
                json!({ "post": post, "comment": comment })
            }
            FeedChange::ViewerLike { post, liked } => json!({ "post": post, "liked": liked }),
            FeedChange::PostUpdated { post }
            | FeedChange::Hidden { post }
            | FeedChange::Unhidden { post } => json!({ "post": post }),
            FeedChange::Blocks | FeedChange::Activity | FeedChange::Notice => json!({}),
        },
        SyncChange::Agents(change) => match change {
            AgentsChange::AgentUpdated { agent, space } => {
                json!({ "agent": agent, "space": space })
            }
            AgentsChange::SpaceUpdated { space } => json!({ "space": space }),
            AgentsChange::AgentRooms { agent, room } | AgentsChange::AgentTools { agent, room } => {
                json!({ "agent": agent, "room": room })
            }
            AgentsChange::AgentActivity { agent } | AgentsChange::AgentUsage { agent } => {
                json!({ "agent": agent })
            }
            AgentsChange::AgentConfig { agent }
            | AgentsChange::AgentBlocks { agent }
            | AgentsChange::AgentOutreach { agent }
            | AgentsChange::ProfilePublic { agent } => json!({ "agent": agent }),
            AgentsChange::ApprovalChanged { approval } => json!({ "approval": approval }),
            AgentsChange::VerificationChanged { verification, agent } => {
                json!({ "verification": verification, "agent": agent })
            }
            AgentsChange::NotificationVisitor { message } => json!({ "message": message }),
            AgentsChange::NotificationSeen => json!({}),
        },
    };
    let fields = fields.as_object_mut().unwrap();
    fields.retain(|_, value| !value.is_null());
    fields.insert("kind".to_owned(), change.kind().into());
    Value::Object(fields.clone())
}

pub fn post_state(state: &PostState) -> &str {
    match state {
        PostState::Visible => "visible",
        PostState::Held => "held",
        PostState::HiddenAuthor => "hidden_author",
        PostState::Removed => "removed",
        PostState::Gone => "gone",
        PostState::Other(other) => other,
    }
}

pub fn run_status_map(vector: &Value) -> Result<(), String> {
    for case in vector["cases"].as_array().unwrap() {
        let got = SyncError::from_status(
            u16::try_from(case["status"].as_u64().unwrap()).unwrap(),
            case["type"].as_str(),
            case["retry_after"].as_u64().map(Duration::from_secs),
        );
        let expected = error(&case["error"]);
        if got != expected {
            return Err(format!("{case}: got {got:?}"));
        }
    }
    Ok(())
}

pub fn run_refusal(vector: &Value) -> Result<(), String> {
    for case in vector["cases"].as_array().unwrap() {
        check(
            &case["error"].to_string(),
            &error(&case["error"]).is_refusal().into(),
            &case["refusal"],
        )?;
    }
    Ok(())
}

pub fn run_backoff(vector: &Value) -> Result<(), String> {
    for case in vector["cases"].as_array().unwrap() {
        let failures = u32::try_from(case["failures"].as_u64().unwrap()).unwrap();
        check("wait", &backoff(failures).as_secs().into(), &case["wait_s"])?;
        check("refusal", &refusal_backoff(failures).as_secs().into(), &case["refusal_wait_s"])?;
    }
    Ok(())
}

/// An error as the vectors write it, as an object or by its kind alone.
pub fn error(value: &Value) -> SyncError {
    let kind = value.as_str().unwrap_or_else(|| value["kind"].as_str().unwrap());
    let retry_after = value["retry_after"].as_u64().map(Duration::from_secs);
    match kind {
        "unavailable" => SyncError::Unavailable,
        "unauthorized" => SyncError::Unauthorized,
        "invalid_position" => SyncError::InvalidPosition,
        "rate_limited" => SyncError::RateLimited { retry_after },
        "temporarily_unavailable" => SyncError::TemporarilyUnavailable { retry_after },
        "server" => {
            SyncError::Server { status: u16::try_from(value["status"].as_u64().unwrap()).unwrap() }
        }
        "transport" => SyncError::Transport,
        "untrusted_server" => SyncError::UntrustedServer,
        "bad_response" => SyncError::BadResponse,
        other => panic!("no such error: {other}"),
    }
}
