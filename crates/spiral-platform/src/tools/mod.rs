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

//! The rules of room tools (ADR-0048, ADR-0088; W6), shared by both apps.
//!
//! A tool is one agent's standing rule in one room: WHAT ([`ToolParams`]) and
//! WHEN ([`TriggerKind`]). The backend is the contract; this module reads and
//! writes its shapes and decides what the screens show, and nothing more:
//!
//! - [`model`]: the wire model, the room's read, `applies_to_viewer`;
//! - [`catalog`]: the agent's catalogue and the kinds a screen offers;
//! - [`write`]: a write's body and how its answer reads, refusals included;
//! - [`form`]: the arm form's checks, what it sends, and editing;
//! - [`event`]: `com.spiral.tools` and its `.changed` fallback;
//! - [`banner`]: the banner over the timeline;
//! - [`row`]: the gray row a tools event leaves in the timeline;
//! - [`list`]: a tool's row in the chat's tools, and what a tap opens;
//! - [`call_translation`]: storing the chat's call translation.
//!
//! The words, the screens, the HTTP and its retries, the language names and
//! the consent sheet stay in the apps. No function here reads a clock: a time
//! the rules need is the server's, given by the caller, except the banner's
//! seed time, the phone's ([`banner::items`]).
//!
//! The operator's rules where the apps differed (`DECISIONS.md`, 2026-12-06):
//! a scope that can't be read is unknown, never anyone, and isn't edited
//! (A1); a refusal is its problem type and status together (A3); an event
//! whose tools can't be read says nothing to the banner and «updated» in its
//! row (A8a, A11); a target language must look like a catalogue code (A8b);
//! an event whose content nests deeper than [`MAX_JSON_DEPTH`] isn't read,
//! while what others wrote into it (`unsigned`'s bundled relations, all of
//! `prev_content` but its membership) is passed over unread (A8c); two
//! membership events in one millisecond are told apart by timeline order
//! (A9a); and the banner's seed is read again for a re-join told by its event
//! id and the server's time (A9b).

use serde::Deserialize;
use serde_json::{Map, Value, value::RawValue};

pub mod banner;
pub mod call_translation;
pub mod catalog;
pub mod event;
pub mod form;
pub mod list;
pub mod model;
pub mod row;
pub mod write;

pub use model::{AppliesToViewer, AudienceScope, ToolKind, ToolMoment, ToolParams, TriggerKind};

/// The most levels of `[` and `{` a JSON document read here may nest (A8c).
/// Anyone in a room may send an event nested tens of thousands deep; nothing
/// Spiral reads nests more than a few levels.
pub const MAX_JSON_DEPTH: usize = 64;

/// The starts of an agent's localpart: the platform's application service
/// namespaces (ADR-0082).
pub const AGENT_LOCALPART_PREFIXES: [&str; 2] = ["assistant-", "agent-"];

/// Whether `user_id` is an agent of the server `own_user_id` lives on: its
/// localpart starts with one of [`AGENT_LOCALPART_PREFIXES`], and its server,
/// everything after the first `:`, equals `own_user_id`'s exactly. Another
/// server's agent is a stranger.
pub fn is_local_agent(user_id: &str, own_user_id: &str) -> bool {
    let Some((localpart, server)) = split_user_id(user_id) else { return false };
    let Some((_, own_server)) = split_user_id(own_user_id) else { return false };
    AGENT_LOCALPART_PREFIXES.iter().any(|prefix| localpart.starts_with(prefix))
        && server == own_server
}

/// `@localpart:server`, with a server that isn't empty.
fn split_user_id(user_id: &str) -> Option<(&str, &str)> {
    let (localpart, server) = user_id.strip_prefix('@')?.split_once(':')?;
    (!server.is_empty()).then_some((localpart, server))
}

/// Whether `json` nests `[` and `{` deeper than `limit`. Strings are skipped,
/// escapes included; the text need not be valid JSON.
fn nests_deeper_than(json: &str, limit: usize) -> bool {
    let mut depth = 0usize;
    let mut in_string = false;
    let mut escaped = false;
    for byte in json.bytes() {
        if escaped {
            escaped = false;
        } else if in_string {
            match byte {
                b'\\' => escaped = true,
                b'"' => in_string = false,
                _ => {}
            }
        } else {
            match byte {
                b'"' => in_string = true,
                b'[' | b'{' => {
                    depth += 1;
                    if depth > limit {
                        return true;
                    }
                }
                b']' | b'}' => depth = depth.saturating_sub(1),
                _ => {}
            }
        }
    }
    false
}

/// A JSON object read from text: `None` if it isn't one, or nests deeper than
/// [`MAX_JSON_DEPTH`]. For the bodies of our own server; a timeline event is
/// [`parse_event`].
fn parse_object(json: &str) -> Option<Map<String, Value>> {
    if nests_deeper_than(json, MAX_JSON_DEPTH) {
        return None;
    }
    match serde_json::from_str(json).ok()? {
        Value::Object(object) => Some(object),
        _ => None,
    }
}

/// What the rules read of a timeline event. Every other field is passed over
/// without being read, at any depth and without recursion: `unsigned` carries
/// relations the server bundles in (a thread's latest reply, an edit),
/// `prev_content` the content an earlier event's sender wrote (an invite's,
/// say), and a membership's `content` what its sender wrote (a kick's
/// reason, say); others write those, and they must not hide an agent's word
/// or its leaving. `content` stays text until the type is known.
#[derive(Deserialize)]
struct EventParts {
    #[serde(rename = "type", default)]
    kind: Value,
    #[serde(default)]
    sender: Value,
    #[serde(default)]
    state_key: Value,
    #[serde(default)]
    event_id: Value,
    #[serde(default)]
    origin_server_ts: Value,
    #[serde(default)]
    content: Option<Box<RawValue>>,
    #[serde(default)]
    prev_content: Option<PreviousParts>,
    #[serde(default)]
    unsigned: Option<UnsignedParts>,
}

#[derive(Deserialize)]
struct UnsignedParts {
    #[serde(default)]
    prev_content: Option<PreviousParts>,
}

/// Of a membership's content, and of the content before, only the membership
/// is read.
#[derive(Deserialize)]
struct PreviousParts {
    #[serde(default)]
    membership: Value,
}

impl PreviousParts {
    /// `{"membership": "…"}`, or `None` when it has none to say.
    fn into_value(self) -> Option<Value> {
        let Value::String(membership) = self.membership else { return None };
        let mut previous = Map::new();
        previous.insert("membership".to_owned(), Value::String(membership));
        Some(Value::Object(previous))
    }
}

/// A timeline event's raw JSON as an object of the parts the rules read
/// ([`EventParts`]); `None` if it isn't an event, or (any type but a
/// membership) its `content` nests deeper than [`MAX_JSON_DEPTH`] counted
/// from the event (A8c). Of a membership's `content`, and of `prev_content`,
/// top-level or in `unsigned`, only the membership is kept, at any depth.
fn parse_event(json: &str) -> Option<Map<String, Value>> {
    let parts: EventParts = serde_json::from_str(json).ok()?;
    let content = match &parts.content {
        None => Value::Null,
        Some(raw) if parts.kind.as_str() == Some(event::MEMBER_TYPE) => {
            serde_json::from_str::<PreviousParts>(raw.get())
                .ok()
                .and_then(PreviousParts::into_value)
                .unwrap_or_default()
        }
        // `content` sits one level in.
        Some(raw) if nests_deeper_than(raw.get(), MAX_JSON_DEPTH - 1) => return None,
        Some(raw) => serde_json::from_str(raw.get()).ok()?,
    };
    let mut event = Map::new();
    for (key, value) in [
        ("type", parts.kind),
        ("sender", parts.sender),
        ("state_key", parts.state_key),
        ("event_id", parts.event_id),
        ("origin_server_ts", parts.origin_server_ts),
        ("content", content),
        (
            "prev_content",
            parts.prev_content.and_then(PreviousParts::into_value).unwrap_or_default(),
        ),
    ] {
        if !value.is_null() {
            event.insert(key.to_owned(), value);
        }
    }
    let unsigned_previous = parts
        .unsigned
        .and_then(|unsigned| unsigned.prev_content)
        .and_then(PreviousParts::into_value);
    if let Some(previous) = unsigned_previous {
        let mut unsigned = Map::new();
        unsigned.insert("prev_content".to_owned(), previous);
        event.insert("unsigned".to_owned(), Value::Object(unsigned));
    }
    Some(event)
}

/// A string field.
fn string<'a>(object: &'a Map<String, Value>, key: &str) -> Option<&'a str> {
    object.get(key).and_then(Value::as_str)
}

/// A whole number of milliseconds: a JSON number from 0 to 2^53 - 1. A
/// fraction is cut.
fn milliseconds(object: &Map<String, Value>, key: &str) -> Option<i64> {
    const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;
    let number = object.get(key)?.as_f64()?;
    #[allow(clippy::cast_possible_truncation)]
    (0.0..=MAX_SAFE_INTEGER).contains(&number).then_some(number as i64)
}

/// A list of which every element is an object, or `None`: one element of
/// another kind makes the list unreadable.
fn objects<'a>(object: &'a Map<String, Value>, key: &str) -> Option<Vec<&'a Map<String, Value>>> {
    object.get(key)?.as_array()?.iter().map(Value::as_object).collect()
}

/// A list of which every element is a string, or `None`.
fn strings(value: &Value) -> Option<Vec<String>> {
    value.as_array()?.iter().map(|element| element.as_str().map(str::to_owned)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_nesting() {
        let nested = |depth: usize| format!("{}{}", "[".repeat(depth), "]".repeat(depth));
        assert!(!nests_deeper_than(&nested(64), 64));
        assert!(nests_deeper_than(&nested(65), 64));
        assert!(!nests_deeper_than(r#"{"a":"[[[[[[\"[["}"#, 1));
        assert!(parse_object(&format!("{{\"a\":{}}}", nested(63))).is_some());
        assert!(parse_object(&format!("{{\"a\":{}}}", nested(64))).is_none());
    }

    #[test]
    fn test_milliseconds() {
        let object = |value: Value| Map::from_iter([("t".to_owned(), value)]);
        assert_eq!(milliseconds(&object(1000.into()), "t"), Some(1000));
        assert_eq!(milliseconds(&object(1.5.into()), "t"), Some(1));
        assert_eq!(milliseconds(&object((-1).into()), "t"), None);
        assert_eq!(milliseconds(&object("1".into()), "t"), None);
    }
}
