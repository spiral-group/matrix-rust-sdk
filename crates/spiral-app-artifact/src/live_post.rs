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

//! The live-post marker: which published post a generation thread now
//! edits.

use spiral_json::{Json, Members, Numbers, Style};

use crate::MAX_EVENT_BYTES;

/// The content key of a live-post marker.
pub const LIVE_POST_KEY: &str = "com.spiral.live_post";

/// What a marker's `body` starts with, so a timeline asks only for the raw
/// JSON of texts that can be one.
pub const LIVE_POST_BODY_PREFIX: &str = "📌 ";

/// What a client did to the post a marker names, as it says so in the
/// thread.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LivePostAction {
    /// The thread's draft went out as a new post.
    Published,
    /// The post was replaced in place by a newer draft.
    Updated,
    /// The post was reopened for changes: its thread edits it again.
    Editing,
}

impl LivePostAction {
    /// The word a marker carries: `published`, `updated` or `editing`, as
    /// the iOS client writes them.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Published => "published",
            Self::Updated => "updated",
            Self::Editing => "editing",
        }
    }
}

/// The post a generation thread now edits, as a client writes it into the
/// thread when it publishes, updates or reopens one. The thread's drafts
/// then offer to update that post in place.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LivePost {
    /// The room the post is in.
    pub room_id: String,
    /// The post's event.
    pub event_id: String,
    /// The room's name when the marker was written, for the thread's words;
    /// empty when the marker names none.
    pub room_name: String,
}

impl LivePost {
    /// The marker in a raw event, as JSON text, when the event is
    /// `own_user_id`'s own: its `sender` is that string, byte for byte. A
    /// marker sent by anyone else, the agent of the thread included, is
    /// none: it would aim the owner's next update at a post of their
    /// choosing. Then the content's [`LIVE_POST_KEY`] object, whose
    /// `room_id` and `event_id` are strings that are not empty; its
    /// `room_name` when that is a string, else empty. The rest of the event
    /// is not looked at. Text past [`MAX_EVENT_BYTES`] bytes, or not JSON
    /// as `spiral-json` reads it (no member named twice, at most 127
    /// levels), is no marker.
    #[must_use]
    pub fn from_event(raw_event: &str, own_user_id: &str) -> Option<Self> {
        if raw_event.len() > MAX_EVENT_BYTES {
            return None;
        }
        let event = Json::parse(raw_event, Numbers::AsWritten)?;
        Self::from_event_object(event.as_object()?, own_user_id)
    }

    /// [`Self::from_event`] of an event already read as a JSON object.
    pub(crate) fn from_event_object(event: &Members, own_user_id: &str) -> Option<Self> {
        if event.get("sender").and_then(Json::as_str) != Some(own_user_id) {
            return None;
        }
        let marker = event.get("content")?.as_object()?.get(LIVE_POST_KEY)?.as_object()?;
        let text = |key: &str| marker.get(key).and_then(Json::as_str);
        let filled = |key: &str| text(key).filter(|value| !value.is_empty()).map(ToOwned::to_owned);
        Some(Self {
            room_id: filled("room_id")?,
            event_id: filled("event_id")?,
            room_name: text("room_name").unwrap_or_default().to_owned(),
        })
    }

    /// The `m.text` content that says so, as JSON text: in the thread whose
    /// root is `thread_root`, its body [`LIVE_POST_BODY_PREFIX`] then `body`,
    /// carrying this marker and `action`'s word. Compact, keys sorted, `/`
    /// written `\/`.
    #[must_use]
    pub fn marker_content(&self, action: LivePostAction, body: &str, thread_root: &str) -> String {
        let text = |value: &str| Json::String(value.to_owned());
        let object = |members: &[(&str, Json)]| {
            Json::Object(
                members
                    .iter()
                    .map(|(name, value)| ((*name).to_owned(), value.clone()))
                    .collect::<Members>(),
            )
        };
        let content = object(&[
            ("msgtype", text("m.text")),
            ("body", text(&format!("{LIVE_POST_BODY_PREFIX}{body}"))),
            (
                "m.relates_to",
                object(&[
                    ("rel_type", text("m.thread")),
                    ("event_id", text(thread_root)),
                    ("is_falling_back", Json::Bool(true)),
                    ("m.in_reply_to", object(&[("event_id", text(thread_root))])),
                ]),
            ),
            (
                LIVE_POST_KEY,
                object(&[
                    ("room_id", text(&self.room_id)),
                    ("event_id", text(&self.event_id)),
                    ("room_name", text(&self.room_name)),
                    ("action", text(action.as_str())),
                ]),
            ),
        ]);
        content.encode(Style::Content)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const OWN: &str = "@owner:spiral.md";

    fn live() -> LivePost {
        LivePost {
            room_id: "!group:spiral.md".to_owned(),
            event_id: "$post".to_owned(),
            room_name: "Група".to_owned(),
        }
    }

    fn event(sender: &str, content: &str) -> String {
        format!(r#"{{"type":"m.room.message","sender":{sender},"content":{content}}}"#)
    }

    #[test]
    fn a_marker_survives_the_round_trip() {
        let content = live().marker_content(LivePostAction::Editing, "Changing «Табло»", "$root");
        assert_eq!(
            LivePost::from_event(&event(r#""@owner:spiral.md""#, &content), OWN),
            Some(live())
        );
        assert!(content.contains(r#""body":"📌 Changing «Табло»""#));
        assert!(content.contains(r#""action":"editing""#));
    }

    #[test]
    fn only_ones_own_marker_counts() {
        let content = live().marker_content(LivePostAction::Published, "x", "$root");
        for sender in [r#""@agent-1:spiral.md""#, r#""@Owner:spiral.md""#, "null", "7", r#""""#] {
            assert_eq!(LivePost::from_event(&event(sender, &content), OWN), None, "{sender}");
        }
        let unsent = format!(r#"{{"type":"m.room.message","content":{content}}}"#);
        assert_eq!(LivePost::from_event(&unsent, OWN), None);
    }

    #[test]
    fn a_marker_names_its_room_and_its_post() {
        for marker in [
            r#"{"event_id":"$post"}"#,
            r#"{"room_id":"","event_id":"$post"}"#,
            r#"{"room_id":"!r:x","event_id":""}"#,
            r#"{"room_id":1,"event_id":"$post"}"#,
            r#""!r:x""#,
        ] {
            let content = format!(r#"{{"com.spiral.live_post":{marker}}}"#);
            let event = event(r#""@owner:spiral.md""#, &content);
            assert_eq!(LivePost::from_event(&event, OWN), None, "{marker}");
        }
        let unnamed = event(
            r#""@owner:spiral.md""#,
            r#"{"com.spiral.live_post":{"room_id":"!r:x","event_id":"$p","room_name":4}}"#,
        );
        assert_eq!(
            LivePost::from_event(&unnamed, OWN).map(|live| live.room_name),
            Some(String::new())
        );
        assert_eq!(LivePost::from_event("not json", OWN), None);
    }
}
