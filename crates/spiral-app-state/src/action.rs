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

//! Reading one `com.spiral.app.action`.

use crate::{
    json::{Json, Members, Numbers, Style},
    limits::{
        MAX_CONTENT_BYTES, MAX_MENTION_BYTES, MAX_MENTIONS, MAX_SEQ, MAX_TRANSACTION_ID_BYTES,
    },
    operation::{Operation, Packed},
    summary::{Summary, is_summary},
};

/// The type of an action. Never a timeline row: the SDK's filter drops it, and
/// a client reads it through relations.
pub const EVENT_TYPE: &str = "com.spiral.app.action";

/// The type an action has in an encrypted room on a phone that never
/// decrypted it, and keeps for good there once it is redacted.
pub const ENCRYPTED_EVENT_TYPE: &str = "m.room.encrypted";

const RELATION_TYPE: &str = "m.reference";

/// One action of one post.
#[derive(Clone, Debug, PartialEq)]
pub struct Action {
    event_id: Box<str>,
    sender: Box<str>,
    timestamp: u64,
    seq: u32,
    operation: Option<Operation>,
    state: Option<Packed>,
    /// Kept as text: one of them is shown, and any action may hold one as
    /// large as itself.
    summary: Option<Box<str>>,
    mentions: Box<[Box<str>]>,
    /// The transaction ID it was sent under, as the server shows it to the
    /// device that sent it, and to no other.
    transaction_id: Option<Box<str>>,
}

impl Action {
    /// The event's ID.
    #[must_use]
    pub fn event_id(&self) -> &str {
        &self.event_id
    }

    /// Who sent it.
    #[must_use]
    pub fn sender(&self) -> &str {
        &self.sender
    }

    /// `origin_server_ts`, in milliseconds.
    #[must_use]
    pub fn timestamp(&self) -> u64 {
        self.timestamp
    }

    /// The sender's number for it, in `1..=MAX_SEQ`. Says what is missing;
    /// orders nothing.
    #[must_use]
    pub fn seq(&self) -> u32 {
        self.seq
    }

    /// What it does, if that can be read.
    #[must_use]
    pub fn operation(&self) -> Option<&Operation> {
        self.operation.as_ref()
    }

    /// Whether it carries a state within the bounds.
    #[must_use]
    pub fn has_state(&self) -> bool {
        self.state.is_some()
    }

    /// What a native card shows for it.
    #[must_use]
    pub fn summary(&self) -> Option<Summary> {
        let json = Json::parse(self.summary.as_deref()?, Numbers::AsWritten)?;
        Some(Summary::read(json.as_object()?, &self.sender))
    }

    /// Its summary as it came, compact JSON.
    pub(crate) fn summary_text(&self) -> Option<&str> {
        self.summary.as_deref()
    }

    /// Whom it pinged: its `m.mentions`.
    #[must_use]
    pub fn mentions(&self) -> &[Box<str>] {
        &self.mentions
    }

    /// The transaction ID it was sent under (`unsigned.transaction_id`): only
    /// on this device's own events, and only from a server that says it. At
    /// most [`MAX_TRANSACTION_ID_BYTES`]; a longer one is none.
    #[must_use]
    pub fn transaction_id(&self) -> Option<&str> {
        self.transaction_id.as_deref()
    }

    /// The same action read from a copy that doesn't say its transaction ID
    /// keeps the one known: a relations read and the live feed may disagree
    /// on `unsigned`, and the ID is the same event's.
    pub(crate) fn keeping_transaction_id_of(mut self, known: &Self) -> Self {
        if self.transaction_id.is_none() {
            self.transaction_id.clone_from(&known.transaction_id);
        }
        self
    }

    /// A checkpoint: a state that stands for everything before it.
    pub(crate) fn checkpoint(&self) -> Option<&Packed> {
        self.state.as_ref().filter(|_| self.operation.is_none())
    }

    /// Where the action stands in the room.
    pub(crate) fn position(&self) -> (u64, &str) {
        (self.timestamp, &self.event_id)
    }
}

/// Read a raw, decrypted event as an action of the post `post_id`.
///
/// `None` if it isn't one, or breaks a bound no client of ours would: among
/// them the number rule, a `content` that holds a number other than an integer
/// within ±(2^53 - 1) (W9 § 6.8; `unsigned` is the server's and is held only
/// to D11, a number a double holds). An action whose `op` cannot be read is
/// still an action: its `seq`, summary and mentions count. A `summary` that is
/// not an object, or nests deeper than
/// [`MAX_VALUE_DEPTH`](crate::limits::MAX_VALUE_DEPTH), is none (6(a)).
#[must_use]
pub fn parse_action(raw_event: &str, post_id: &str) -> Option<Action> {
    let event = Json::parse(raw_event, Numbers::AsWritten)?;
    action_of(action_members(&event)?, post_id)
}

pub(crate) fn action_of(event: &Members, post_id: &str) -> Option<Action> {
    let content_json = event.get("content")?;
    let content = content_json.as_object()?;
    if !content_json.holds_only_safe_integers() {
        return None;
    }

    let relation = content.get("m.relates_to")?.as_object()?;
    let related = text(relation, "event_id")?;
    // An empty ID names no post, whatever post a caller asks about.
    if text(relation, "rel_type")? != RELATION_TYPE || related.is_empty() || related != post_id {
        return None;
    }

    // Literals, not values: `true`, `1.0` and `"7"` are not numbers of
    // anything, and neither is `-0` (`u64` reads no sign).
    let timestamp = event.get("origin_server_ts")?.as_integer()?.parse().ok()?;
    let seq = content.get("seq")?.as_integer()?.parse().ok()?;
    if !(1..=MAX_SEQ).contains(&seq) || weight(content_json) > MAX_CONTENT_BYTES {
        return None;
    }

    let mentions = mentions_of(content);

    Some(Action {
        event_id: text(event, "event_id")?.into(),
        sender: text(event, "sender")?.into(),
        timestamp,
        seq,
        operation: content.get("op").and_then(Operation::from_json),
        state: content.get("state").and_then(Packed::bounded),
        summary: content
            .get("summary")
            .filter(|summary| is_summary(summary))
            .map(|summary| summary.encode(Style::Content).into()),
        mentions: mentions.into_iter().map(String::into_boxed_str).collect(),
        transaction_id: transaction_id_of(event),
    })
}

/// The event's `unsigned.transaction_id`, if it is a string within
/// [`MAX_TRANSACTION_ID_BYTES`].
fn transaction_id_of(event: &Members) -> Option<Box<str>> {
    let unsigned = event.get("unsigned")?.as_object()?;
    let transaction_id = text(unsigned, "transaction_id")?;
    (!transaction_id.is_empty() && transaction_id.len() <= MAX_TRANSACTION_ID_BYTES)
        .then(|| transaction_id.into())
}

/// Whom an action's content mentions: its `m.mentions.user_ids` if every item
/// is a string, at most [`MAX_MENTIONS`] of them and none longer than
/// [`MAX_MENTION_BYTES`]; else nobody (D16).
fn mentions_of(content: &Members) -> Vec<String> {
    content
        .get("m.mentions")
        .and_then(Json::as_object)
        .and_then(|mentions| mentions.get("user_ids"))
        .and_then(Json::as_strings)
        .filter(|users| {
            users.len() <= MAX_MENTIONS && users.iter().all(|user| user.len() <= MAX_MENTION_BYTES)
        })
        .unwrap_or_default()
}

/// How many bytes an action's `content` weighs against
/// [`MAX_CONTENT_BYTES`]. `None` if it isn't JSON within the crate's bounds.
#[must_use]
pub fn content_bytes(content_json: &str) -> Option<usize> {
    Json::parse(content_json, Numbers::AsWritten).map(|content| weight(&content))
}

fn weight(content: &Json) -> usize {
    content.encode(Style::Content).len()
}

/// The ID of an action that has been redacted, of whatever post: the relation
/// was in the content, and the content is gone.
///
/// Only an event still typed [`EVENT_TYPE`]: see [`redaction`] for the other
/// kind.
#[must_use]
pub fn redacted_action_id(raw_event: &str) -> Option<String> {
    let event = Json::parse(raw_event, Numbers::AsWritten)?;
    redacted_of(action_members(&event)?)
}

fn redacted_of(event: &Members) -> Option<String> {
    let unsigned = event.get("unsigned")?.as_object()?;
    unsigned.get("redacted_because")?;
    text(event, "event_id").map(ToOwned::to_owned)
}

/// A redacted event that is, or may have been, an action.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Redaction {
    /// The redacted event's ID.
    pub event_id: String,
    /// Still typed [`EVENT_TYPE`]: an action of some post of the room, which
    /// every post counts. Otherwise [`ENCRYPTED_EVENT_TYPE`], which any
    /// deleted message is on a phone that never decrypted it: it counts only
    /// against an action a reader knows by that ID ([`crate::PostReader`]).
    pub is_action: bool,
}

/// The redaction this event is, if it is a redacted action or a redacted
/// [`ENCRYPTED_EVENT_TYPE`] that may have been one.
///
/// `/relations` lists a redacted action in no room, and its relation went with
/// its content, so a client hears of one only from the room's live events, and
/// cannot tell which post it was of: it hands it to every post.
#[must_use]
pub fn redaction(raw_event: &str) -> Option<Redaction> {
    let event = Json::parse(raw_event, Numbers::AsWritten)?;
    let event = event.as_object()?;
    let is_action = match text(event, "type")? {
        EVENT_TYPE => true,
        ENCRYPTED_EVENT_TYPE => false,
        _ => return None,
    };
    Some(Redaction { event_id: redacted_of(event)?, is_action })
}

/// The post an action is of, read from its relation: where a client routes it.
/// `None` for anything [`parse_action`] would not read as an action of that
/// post.
#[must_use]
pub fn action_post_id(raw_event: &str) -> Option<String> {
    let event = Json::parse(raw_event, Numbers::AsWritten)?;
    action_and_post(action_members(&event)?).map(|(_, post_id)| post_id.to_owned())
}

/// An event read as an action of the post its relation names, and that post.
pub(crate) fn action_and_post(event: &Members) -> Option<(Action, &str)> {
    let content = event.get("content")?.as_object()?;
    let post_id = text(content.get("m.relates_to")?.as_object()?, "event_id")?;
    Some((action_of(event, post_id)?, post_id))
}

/// An event that concerns a post.
pub(crate) enum Event {
    Action(Action),
    /// A redaction, of an action or of what may have been one.
    Redacted(Redaction),
}

/// [`parse_action`], or else [`redaction`], in one reading.
pub(crate) fn read_event(raw_event: &str, post_id: &str) -> Option<Event> {
    let event = Json::parse(raw_event, Numbers::AsWritten)?;
    let members = event.as_object()?;
    match text(members, "type")? {
        EVENT_TYPE => action_of(members, post_id).map(Event::Action).or_else(|| {
            redacted_of(members)
                .map(|event_id| Event::Redacted(Redaction { event_id, is_action: true }))
        }),
        ENCRYPTED_EVENT_TYPE => redacted_of(members)
            .map(|event_id| Event::Redacted(Redaction { event_id, is_action: false })),
        _ => None,
    }
}

pub(crate) fn action_members(event: &Json) -> Option<&Members> {
    event.as_object().filter(|members| text(members, "type") == Some(EVENT_TYPE))
}

pub(crate) fn text<'a>(members: &'a Members, name: &str) -> Option<&'a str> {
    members.get(name)?.as_str()
}
