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

//! A generation thread: the messages a phone writes into it, and where the
//! draft it gets back is published.
//!
//! The thread's root asks for a post ([`request_content`]); a seed starts it
//! from code the phone already has ([`seed_content`]); the person's words go
//! in as an ordinary text ([`thread_text`]). The backend reads the first two
//! by their keys, outside the text, and a thread by its `m.thread` relation,
//! so each is written here once, as the backend's reader takes it. A draft
//! the agent writes back is published where [`publish_destination`] says.
//!
//! What a person typed is trimmed, and an id counts as blank, by the white
//! space iOS trims (`CharacterSet.whitespacesAndNewlines`): Unicode
//! `White_Space` and U+200B ZERO WIDTH SPACE (measured 2026-12-07). Words of
//! only a zero-width space send nothing on iOS, so they send nothing here.

use spiral_json::{Json, Members, Numbers, Style};

use crate::{LivePost, MAX_EVENT_BYTES, MAX_POST_CONTENT_BYTES, Origin, send_budget::MAX_ID_BYTES};

/// The content key of a generation thread's root: the request for a post.
pub const REQUEST_KEY: &str = "com.spiral.interactive";

/// The request's version, the one the backend honours.
pub const REQUEST_VERSION: u32 = 1;

/// The most people a request names: the requester and the 99 first of the
/// rest by MXID, as agreed with Android (2026-12-10). A room of several
/// hundred would otherwise write a root past what a homeserver takes once
/// encrypted, and the person would see the send fail. Fewer when the root
/// would pass [`MAX_POST_CONTENT_BYTES`] first ([`request_content`]).
pub const MAX_REQUEST_MEMBERS: usize = 100;

/// The content key of a seed: code a thread starts from.
pub const SEED_KEY: &str = "com.spiral.seed";

/// What a seed's `body` starts with.
pub const SEED_BODY_PREFIX: &str = "📦 ";

/// The starts of an agent's localpart: the platform's application service
/// namespaces (ADR-0082). `spiral-platform` keeps the same list.
const AGENT_LOCALPART_PREFIXES: [&str; 2] = ["assistant-", "agent-"];

/// The holes a request body's format string may name the room with: iOS's
/// and Android's.
const ROOM_NAME_HOLES: [&str; 2] = ["%1$@", "%1$s"];

/// White space as iOS trims a person's text: Unicode `White_Space` (what
/// [`char::is_whitespace`] holds) and U+200B ZERO WIDTH SPACE, the set of
/// `CharacterSet.whitespacesAndNewlines`. U+FEFF and U+2060 are not in it.
fn is_white_space(c: char) -> bool {
    c.is_whitespace() || c == '\u{200B}'
}

/// `text` without iOS's white space at either end.
fn trimmed(text: &str) -> &str {
    text.trim_matches(is_white_space)
}

/// Whether nothing is left of `text` once trimmed as iOS trims it.
fn is_blank(text: &str) -> bool {
    trimmed(text).is_empty()
}

/// Whether `user_id` is an agent of the server `own_user_id` lives on: its
/// localpart starts with `assistant-` or `agent-`, and its server, everything
/// after the first `:` and not empty, equals `own_user_id`'s exactly.
/// Another server's agent is a stranger. The same rule as `spiral-platform`'s
/// `is_local_agent`, held to its vectors.
#[must_use]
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

/// Where a thread's draft goes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishDestination {
    /// The published post «Update the post» replaces in place; `None` when
    /// there is none to update.
    pub update: Option<LivePost>,
    /// The room a new post goes into: «Send», or «Publish as new».
    pub publish_room_id: String,
}

/// Where a draft in a generation thread is published.
///
/// `update` is `live_post`, the thread's newest marker as
/// [`LivePostRead`] gives it, unless `publish_room_id` names a room other
/// than that post's, byte for byte: a thread the catalogue opened to publish
/// elsewhere makes a new post there.
///
/// `publish_room_id` is the first of: `publish_room_id`; the draft's
/// `draft_target_room_id`, only when `draft_sender` is this server's agent
/// ([`is_local_agent`] against `own_user_id`), so nobody else can aim the
/// person's one tap at a room; `here_room_id`. A blank room id (empty, or
/// only iOS's white space) counts as none. Whether the person is in that room
/// is the app's to check: one they are not in is a failure, never here.
#[must_use]
pub fn publish_destination(
    here_room_id: &str,
    live_post: Option<&LivePost>,
    publish_room_id: Option<&str>,
    draft_target_room_id: Option<&str>,
    draft_sender: &str,
    own_user_id: &str,
) -> PublishDestination {
    fn named(room: Option<&str>) -> Option<&str> {
        room.filter(|room| !is_blank(room))
    }
    let publish_room = named(publish_room_id);
    let update =
        live_post.filter(|live| publish_room.is_none_or(|room| room == live.room_id)).cloned();
    let draft_target =
        named(draft_target_room_id).filter(|_| is_local_agent(draft_sender, own_user_id));
    let publish_room_id = publish_room.or(draft_target).unwrap_or(here_room_id).to_owned();
    PublishDestination { update, publish_room_id }
}

/// Whether a published post's manifest `origin` is that post's generation
/// thread: [`origin_check`]'s answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OriginCheck {
    /// The origin is the person's own generation thread with their agent:
    /// «Change» opens it with an Editing marker.
    Thread,
    /// The origin is not one: a room that is no DM with one of the person's
    /// agents, or a root that is not the person's request there.
    NotThread,
    /// The origin's room is a DM with one of the person's agents, but no
    /// root was at hand to tell the rest: no marker is sent.
    RootNotAtHand,
}

/// One of the person's agents and the DM the backend made with them for the
/// person, as the backend's agent list gives them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentDm {
    /// The agent.
    pub agent_user_id: String,
    /// The room of the agent's DM with the person.
    pub owner_dm_room_id: String,
}

/// Whether a published post's manifest `origin` is that post's generation
/// thread: what «Change» asks before it opens the origin with an Editing
/// marker. A manifest is written by whoever made the post, so its origin
/// alone could aim the marker, a message in the person's name, at any room
/// they are in.
///
/// Decided from facts the app already holds, with no read of its own:
/// - `agent_dms`: the person's agents and the DM the backend made with each for
///   them, as the backend's agent list gives them.
/// - `root_event`: the SDK's raw event read from the origin's room by its
///   `thread_root`, decrypted when this device could; `None` when the app holds
///   none. Never one assembled from a timeline item and the manifest's fields.
///
/// First the DM: the origin's room is the DM of one of the person's agents
/// when its `room_id` is, byte for byte, the `owner_dm_room_id` of a pair
/// whose agent is this server's agent ([`is_local_agent`] against
/// `own_user_id`); a blank room id names none. That pair's agent is the one
/// the request was made to. A room that is merely direct with an agent (made
/// direct by someone's invite, the agent joined later, the inviter left) is
/// not its DM. When it isn't one, [`OriginCheck::NotThread`], whatever the
/// root: with no root at hand either, a crafted origin must not open another
/// room as the person's thread with their agent.
///
/// Then the root: none at hand is [`OriginCheck::RootNotAtHand`].
/// [`OriginCheck::Thread`] only when all of these hold, else
/// [`OriginCheck::NotThread`]:
/// - It is at most [`MAX_EVENT_BYTES`], one JSON object as `spiral-json` reads
///   it (no member named twice), of type `m.room.message`, not redacted
///   (`unsigned.redacted_because`).
/// - It is the origin's root, the person's own: its `event_id` is the origin's
///   `thread_root`, its `sender` is `own_user_id`, and its `room_id`, when
///   present, is the origin's `room_id` as a string.
/// - It is a request: its content's [`REQUEST_KEY`] is an object the backend
///   reads as one, `v` absent or the integer [`REQUEST_VERSION`] written as
///   such.
///
/// The request's `target_room_id` is not read, by design: the catalogue's
/// «Yours» publishes a thread's draft into the room the person is in, so an
/// own request root for another room is a [`OriginCheck::Thread`] too.
#[must_use]
pub fn origin_check(
    origin: &Origin,
    agent_dms: &[AgentDm],
    root_event: Option<&str>,
    own_user_id: &str,
) -> OriginCheck {
    let is_agent_dm = !is_blank(&origin.room_id)
        && agent_dms.iter().any(|dm| {
            dm.owner_dm_room_id == origin.room_id && is_local_agent(&dm.agent_user_id, own_user_id)
        });
    if !is_agent_dm {
        return OriginCheck::NotThread;
    }
    match root_event {
        None => OriginCheck::RootNotAtHand,
        Some(root) if is_request_root(root, &origin.room_id, &origin.thread_root, own_user_id) => {
            OriginCheck::Thread
        }
        Some(_) => OriginCheck::NotThread,
    }
}

/// Whether `raw_event` is `own_user_id`'s generation thread root
/// `thread_root` in `room_id`: the root half of [`origin_check`].
fn is_request_root(raw_event: &str, room_id: &str, thread_root: &str, own_user_id: &str) -> bool {
    if raw_event.len() > MAX_EVENT_BYTES {
        return false;
    }
    let Some(json) = Json::parse(raw_event, Numbers::AsWritten) else { return false };
    let Some(event) = json.as_object() else { return false };
    let text = |key: &str| event.get(key).and_then(Json::as_str);
    let redacted = event
        .get("unsigned")
        .and_then(Json::as_object)
        .is_some_and(|unsigned| unsigned.contains_key("redacted_because"));
    let is_root = text("type") == Some("m.room.message")
        && !redacted
        && text("event_id") == Some(thread_root)
        && text("sender") == Some(own_user_id)
        && event.get("room_id").is_none_or(|id| id.as_str() == Some(room_id));
    let request = event
        .get("content")
        .and_then(Json::as_object)
        .and_then(|content| content.get(REQUEST_KEY))
        .and_then(Json::as_object);
    let version = REQUEST_VERSION.to_string();
    is_root
        && request.is_some_and(|request| {
            request.get("v").is_none_or(|v| v.as_integer() == Some(version.as_str()))
        })
}

/// How many events a page of a thread's read asks the server for.
pub const LIVE_POST_PAGE_SIZE: u32 = 100;

/// The most pages a thread's read takes: a server that answers with a next
/// page forever can't hold it. The network's read fails past it.
pub const LIVE_POST_MAX_PAGES: u32 = 50;

/// The type of an event this device couldn't decrypt: it keeps the type it
/// came with.
const ENCRYPTED_TYPE: &str = "m.room.encrypted";

/// Why a thread's read gave no answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LivePostReadError {
    /// One of the person's own events, newer than any marker read, couldn't
    /// be decrypted on this device: it may be the newest marker. Which post
    /// the thread edits can't be known, so no update is offered; publishing
    /// as new still is.
    Undecryptable,
    /// The read ended without the draft the person tapped: the server's
    /// answer is behind what the timeline showed, and can't say what isn't
    /// there.
    Incomplete,
}

/// The newest live-post marker of a generation thread in the room
/// `room_id`, read from the server's answer to
/// `/relations/{thread_root}/m.thread` read backwards (the server's default,
/// `b`; no `dir` sent), one event at a time in the order it gives them: the
/// newest first, in the room's (topological) order. That order is the one
/// rule; no timestamp is read.
///
/// Each event is raw JSON text, decrypted when this device could decrypt it.
/// In turn, until the answer and the draft are both met:
/// - The draft is the event whose `event_id` is `draft_event_id`, of any kind;
///   none is needed when the draft is the thread's root. When the events end
///   before it, [`LivePostReadError::Incomplete`].
/// - Until the answer, an event is skipped when its `sender` is someone else's,
///   its `room_id` (when it has one) another room's, or it is redacted
///   (`unsigned.redacted_because`, whatever content it kept).
/// - Until the answer, one that may be one's own but can't be read fails the
///   read with [`LivePostReadError::Undecryptable`]: one this device couldn't
///   decrypt (it keeps its type, `m.room.encrypted`), one past
///   [`MAX_EVENT_BYTES`], or one `spiral-json` can't read as an object (whose
///   sender can't be told). It may be the newest marker.
/// - Until the answer, an event the caller says can't be trusted as a marker
///   (it came in the clear in an encrypted room, so it is the server's word) is
///   never the answer, and the read goes on past it.
/// - The first other one [`LivePost::from_event`] reads (one's own, by `sender`
///   byte for byte) is the answer; every event after it is older and changes
///   nothing.
///
/// A known limit: a marker is trusted by its sender and room, not by its
/// `m.relates_to`. The server picks which events are the thread's, so in an
/// encrypted room it could replay one of the person's own genuine markers
/// from another thread of the same room (the relation it reads is the
/// cleartext one; the decrypted content names no thread of its own).
///
/// Feed it with [`Self::read`] until [`Self::is_done`] or the server's last
/// page, then [`Self::finish`]. A failure is final: `finish` is not called
/// after one.
#[derive(Clone, Debug)]
pub struct LivePostRead {
    room_id: String,
    own_user_id: String,
    draft_event_id: String,
    draft_seen: bool,
    newest: Option<LivePost>,
}

impl LivePostRead {
    /// A read of the thread whose root is `thread_root` in the room
    /// `room_id`, for the draft `draft_event_id`, of `own_user_id`'s markers.
    #[must_use]
    pub fn new(room_id: &str, thread_root: &str, draft_event_id: &str, own_user_id: &str) -> Self {
        Self {
            room_id: room_id.to_owned(),
            own_user_id: own_user_id.to_owned(),
            draft_event_id: draft_event_id.to_owned(),
            draft_seen: draft_event_id == thread_root,
            newest: None,
        }
    }

    /// Reads the next event, older than every one before it. `may_be_marker`
    /// is whether it can be trusted as a marker: decrypted by this device, or
    /// in a room that isn't encrypted.
    ///
    /// # Errors
    ///
    /// [`LivePostReadError::Undecryptable`], before any marker, for an event
    /// that may be one's own marker but can't be read as one: not decrypted,
    /// past [`MAX_EVENT_BYTES`], or not JSON `spiral-json` reads (whose
    /// sender can't be told).
    pub fn read(&mut self, raw_event: &str, may_be_marker: bool) -> Result<(), LivePostReadError> {
        let json = Json::parse(raw_event, Numbers::AsWritten);
        let Some(event) = json.as_ref().and_then(Json::as_object) else {
            return self.unknown();
        };
        let text = |key: &str| event.get(key).and_then(Json::as_str);
        if text("event_id") == Some(self.draft_event_id.as_str()) {
            self.draft_seen = true;
        }
        if self.newest.is_some() {
            return Ok(());
        }
        if text("sender").is_some_and(|sender| sender != self.own_user_id) {
            return Ok(());
        }
        if text("room_id").is_some_and(|room_id| room_id != self.room_id) {
            return Ok(());
        }
        let redacted = event
            .get("unsigned")
            .and_then(Json::as_object)
            .is_some_and(|unsigned| unsigned.contains_key("redacted_because"));
        if redacted {
            return Ok(());
        }
        if raw_event.len() > MAX_EVENT_BYTES || text("type") == Some(ENCRYPTED_TYPE) {
            return self.unknown();
        }
        if may_be_marker {
            self.newest = LivePost::from_event_object(event, &self.own_user_id);
        }
        Ok(())
    }

    /// An event that may be one's own marker but can't be read as one: a
    /// failure before the answer, nothing after it.
    fn unknown(&self) -> Result<(), LivePostReadError> {
        if self.newest.is_some() { Ok(()) } else { Err(LivePostReadError::Undecryptable) }
    }

    /// Whether the answer is known: the newest marker and the draft are both
    /// read, so older pages can change nothing.
    #[must_use]
    pub fn is_done(&self) -> bool {
        self.newest.is_some() && self.draft_seen
    }

    /// The answer once the events have ended: the newest marker, `None` when
    /// the thread holds none.
    ///
    /// # Errors
    ///
    /// [`LivePostReadError::Incomplete`] when the draft was never met.
    pub fn finish(self) -> Result<Option<LivePost>, LivePostReadError> {
        if self.draft_seen { Ok(self.newest) } else { Err(LivePostReadError::Incomplete) }
    }
}

/// [`LivePostRead`] over all of a thread's events at once, newest first.
///
/// # Errors
///
/// As [`LivePostRead::read`], where every event may be a marker, and
/// [`LivePostRead::finish`].
pub fn newest_live_post<'a>(
    room_id: &str,
    thread_root: &str,
    draft_event_id: &str,
    own_user_id: &str,
    events_newest_first: impl IntoIterator<Item = &'a str>,
) -> Result<Option<LivePost>, LivePostReadError> {
    let mut read = LivePostRead::new(room_id, thread_root, draft_event_id, own_user_id);
    for event in events_newest_first {
        if read.is_done() {
            break;
        }
        read.read(event, true)?;
    }
    read.finish()
}

/// A person of the room a post is for, as the request names them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RequestMember {
    /// Their Matrix ID.
    pub user_id: String,
    /// The name the app shows for them.
    pub name: String,
}

/// The root of a generation thread, as `m.room.message` content in JSON
/// text: an `m.text` whose `body` is `body` (the app's «Interactive post for
/// «…»»), carrying [`REQUEST_KEY`] `{v: 1, target_room_id, target_room_name,
/// members: [{user_id, name}], language}`.
///
/// The members are the room's people, each as given, less this server's
/// agents ([`is_local_agent`] against `own_user_id`): the post is for the
/// people. Another server's agent is a person here. Rust decides the list,
/// so both apps' roots are alike whatever order each passes:
///
/// - the requester first (`own_user_id`, the person whose phone writes the
///   root), when they are among `members`;
/// - then the rest by MXID, in byte order (a name breaks a tie);
/// - at most [`MAX_REQUEST_MEMBERS`];
/// - and no further than the last member that keeps the whole content, as the
///   text this returns, within [`MAX_POST_CONTENT_BYTES`]: the list stops at
///   the first member whose entry would take it past.
///
/// A root past the budget with no members at all (a room name of tens of
/// kilobytes) is still written, with none: the send fails as it did before
/// the budget, and the app says so.
///
/// `None` when `target_room_id` is blank: the backend reads that as no
/// request, and the person's words in the thread would go to the assistant
/// instead of the generator.
#[must_use]
pub fn request_content(
    body: &str,
    target_room_id: &str,
    target_room_name: &str,
    members: &[RequestMember],
    language: &str,
    own_user_id: &str,
) -> Option<String> {
    if is_blank(target_room_id) {
        return None;
    }
    let mut people: Vec<&RequestMember> =
        members.iter().filter(|member| !is_local_agent(&member.user_id, own_user_id)).collect();
    // `str` orders by its UTF-8 bytes.
    people.sort_by_key(|member| {
        (member.user_id != own_user_id, member.user_id.as_str(), member.name.as_str())
    });

    let root = |members: Vec<Json>| {
        let request = object([
            ("v", Json::Integer(REQUEST_VERSION.to_string().into())),
            ("target_room_id", text(target_room_id)),
            ("target_room_name", text(target_room_name)),
            ("members", Json::Array(members)),
            ("language", text(language)),
        ]);
        object([("msgtype", text("m.text")), ("body", text(body)), (REQUEST_KEY, request)])
    };
    // The text is compact, so each entry adds its own text and, after the
    // first, a comma: the length is known without writing the root again.
    let mut length = root(Vec::new()).encode(Style::Content).len();
    let mut written = Vec::new();
    for member in people.into_iter().take(MAX_REQUEST_MEMBERS) {
        let entry = object([("user_id", text(&member.user_id)), ("name", text(&member.name))]);
        let grown = length + usize::from(!written.is_empty()) + entry.encode(Style::Content).len();
        if grown > MAX_POST_CONTENT_BYTES {
            break;
        }
        length = grown;
        written.push(entry);
    }
    let content = root(written).encode(Style::Content);
    debug_assert_eq!(content.len(), length, "a root's length is its parts'");
    Some(content)
}

/// A seed in the thread whose root is `thread_root`, as `m.room.message`
/// content in JSON text: an `m.text` whose `body` is [`SEED_BODY_PREFIX`]
/// then `body`, in the thread as a reply to `in_reply_to` for clients
/// without threads (both apps pass the thread root, as iOS does today),
/// carrying [`SEED_KEY`] `{title, aspect, source}` and `asks` when given.
/// The agent answers it with that code as Draft v1.
///
/// `None` when `source`, `thread_root` or `in_reply_to` is blank: the
/// backend reads no seed without code, and a message in no thread starts
/// none. `None` too when the text is past [`MAX_POST_CONTENT_BYTES`], the
/// most that still fits a homeserver's event once encrypted. [`seed_check`]
/// says so before the thread's root is sent; a seed it passed is never
/// refused here for its size.
#[must_use]
pub fn seed_content(
    thread_root: &str,
    in_reply_to: &str,
    body: &str,
    title: &str,
    aspect: &str,
    source: &str,
    asks: Option<&str>,
) -> Option<String> {
    let text = seed_text(thread_root, in_reply_to, body, title, aspect, source, asks)?;
    (text.len() <= MAX_POST_CONTENT_BYTES).then_some(text)
}

/// Why [`seed_check`] refuses a seed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SeedRefusal {
    /// The source is blank: the backend reads no seed without code.
    NoCode,
    /// The seed would be past [`MAX_POST_CONTENT_BYTES`] in its thread: it
    /// would not fit a homeserver's event once encrypted.
    TooLarge,
}

/// Whether [`seed_content`] will write this seed in a thread not begun yet,
/// asked before the thread's root is sent, so that a seed that can't go
/// leaves no root behind.
///
/// The seed is measured in a thread whose root, and the event it replies
/// to, have the longest event ID there is (255 bytes, as
/// written): `Ok` here means `seed_content` writes it for every root whose
/// ID is written in at most that many bytes, and every room version from 3
/// on has 44 (`$` and 43 characters; version 3's `/` written `\/` stays
/// under 88). Refused when `source` is blank (`NoCode`), or the seed would
/// be past [`MAX_POST_CONTENT_BYTES`] (`TooLarge`).
pub fn seed_check(
    body: &str,
    title: &str,
    aspect: &str,
    source: &str,
    asks: Option<&str>,
) -> Result<(), SeedRefusal> {
    if is_blank(source) {
        return Err(SeedRefusal::NoCode);
    }
    let root = format!("${}", "x".repeat(MAX_ID_BYTES - 1));
    match seed_content(&root, &root, body, title, aspect, source, asks) {
        Some(_) => Ok(()),
        None => Err(SeedRefusal::TooLarge),
    }
}

/// [`seed_content`]'s text, whatever its size.
fn seed_text(
    thread_root: &str,
    in_reply_to: &str,
    body: &str,
    title: &str,
    aspect: &str,
    source: &str,
    asks: Option<&str>,
) -> Option<String> {
    if is_blank(source) {
        return None;
    }
    let relation = thread_relation(thread_root, in_reply_to)?;
    let mut seed: Members =
        [("title", text(title)), ("aspect", text(aspect)), ("source", text(source))]
            .into_iter()
            .map(|(name, value)| (name.to_owned(), value))
            .collect();
    if let Some(asks) = asks {
        seed.insert("asks".to_owned(), text(asks));
    }
    let content = object([
        ("msgtype", text("m.text")),
        ("body", text(&format!("{SEED_BODY_PREFIX}{body}"))),
        ("m.relates_to", relation),
        (SEED_KEY, Json::Object(seed)),
    ]);
    Some(content.encode(Style::Content))
}

/// The person's own words in the thread whose root is `thread_root`, as if
/// typed there: an `m.text` whose `body` is `words` trimmed at both ends of
/// the white space iOS trims (Unicode `White_Space` and U+200B), in the
/// thread as a reply to `in_reply_to` (both apps pass the thread root, as
/// iOS does today).
///
/// `None` when nothing is left of the words, or `thread_root` or
/// `in_reply_to` is blank.
#[must_use]
pub fn thread_text(thread_root: &str, in_reply_to: &str, words: &str) -> Option<String> {
    let words = trimmed(words);
    if words.is_empty() {
        return None;
    }
    let relation = thread_relation(thread_root, in_reply_to)?;
    let content =
        object([("msgtype", text("m.text")), ("body", text(words)), ("m.relates_to", relation)]);
    Some(content.encode(Style::Content))
}

/// The room's name in a generation thread root's text, by the app's format
/// strings of its body, one per language it ships: the root is written in
/// the language the app had when the thread began, which may since have
/// changed.
///
/// The rule is an exact round trip: a root an app wrote by putting a name
/// into one of these formats reads back as that name, whatever the name
/// holds (combining marks, joiners, flags, bidi marks, another language's
/// quotes, `%@`), for every format both apps ship, but for the one limit
/// below. Text is matched exactly, at any character, with no grapheme or
/// normalisation rule.
///
/// A format's hole is its first `%1$@` or `%1$s`. A format without one,
/// with nothing before it, or given twice, is skipped; the rest are tried
/// longest prefix first (in characters; ties in the order given), so a
/// shipped prefix found inside a longer one (`«` is Uzbek's and Urdu's
/// whole prefix) never shadows it. The first whose prefix the text holds,
/// and its suffix after that prefix's first occurrence, decides: the name
/// is what lies between the prefix and the suffix's last occurrence (all
/// the rest when the suffix is empty), and `None` when that is empty. A
/// format whose prefix is found but not its suffix gives way to the next.
/// `None` when no format matches.
///
/// A deliberate difference from iOS's Swift before this function: Swift's
/// `range(of:)` matched only between grapheme clusters, so a name starting
/// with a combining mark (or a variation selector, a skin tone, a virama)
/// read as nothing and its thread left «Yours». Here it reads back.
///
/// The round trip's limit: a name that holds another format's prefix and
/// then its suffix, where that format's prefix is longer, or the same
/// length and earlier in the list, reads as that format's name, since that
/// format is tried first. A Turkish root `“a ‘b’용 인터랙티브 게시물 c” için…`
/// reads `b`: Korean's `‘` ties with Turkish's `“` at one character and
/// comes first. A name holding only a longer prefix, without that format's
/// suffix after it, reads back as itself.
#[must_use]
pub fn request_room_name(root_text: &str, formats: &[String]) -> Option<String> {
    let mut templates: Vec<(&str, &str)> = Vec::new();
    for format in formats {
        let hole = ROOM_NAME_HOLES
            .iter()
            .filter_map(|hole| format.find(hole).map(|at| (at, at + hole.len())))
            .min_by_key(|(at, _)| *at);
        let Some((prefix, suffix)) =
            hole.and_then(|(at, end)| Some((format.get(..at)?, format.get(end..)?)))
        else {
            continue;
        };
        if prefix.is_empty() || templates.contains(&(prefix, suffix)) {
            continue;
        }
        templates.push((prefix, suffix));
    }
    templates.sort_by_key(|(prefix, _)| std::cmp::Reverse(prefix.chars().count()));

    for (prefix, suffix) in templates {
        let Some(start) = root_text.find(prefix) else {
            continue;
        };
        let rest = &root_text[start + prefix.len()..];
        let name = if suffix.is_empty() {
            rest
        } else {
            let Some(end) = rest.rfind(suffix) else {
                continue;
            };
            &rest[..end]
        };
        return (!name.is_empty()).then(|| name.to_owned());
    }
    None
}

/// A thread relation on `thread_root`, falling back to a reply to
/// `in_reply_to`; `None` when either is blank.
fn thread_relation(thread_root: &str, in_reply_to: &str) -> Option<Json> {
    if is_blank(thread_root) || is_blank(in_reply_to) {
        return None;
    }
    Some(object([
        ("rel_type", text("m.thread")),
        ("event_id", text(thread_root)),
        ("is_falling_back", Json::Bool(true)),
        ("m.in_reply_to", object([("event_id", text(in_reply_to))])),
    ]))
}

fn text(value: &str) -> Json {
    Json::String(value.to_owned())
}

fn object<const N: usize>(members: [(&str, Json); N]) -> Json {
    Json::Object(members.into_iter().map(|(name, value)| (name.to_owned(), value)).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::LivePostAction;

    const OWN: &str = "@owner:spiral.md";
    const AGENT: &str = "@assistant-owner:spiral.md";

    fn live(room: &str, event: &str) -> LivePost {
        LivePost { room_id: room.to_owned(), event_id: event.to_owned(), room_name: String::new() }
    }

    #[test]
    fn the_live_post_is_the_post_a_draft_updates() {
        let live_post = live("!b:x", "$2");
        let destination = publish_destination("!dm:x", Some(&live_post), None, None, AGENT, OWN);
        assert_eq!(destination.update, Some(live("!b:x", "$2")));
        assert_eq!(destination.publish_room_id, "!dm:x");
    }

    #[test]
    fn a_publish_room_elsewhere_makes_a_new_post_there() {
        let markers = Some(live("!b:x", "$2"));
        let marker = markers.as_ref();
        let elsewhere =
            publish_destination("!dm:x", marker, Some("!c:x"), Some("!t:x"), AGENT, OWN);
        assert_eq!(elsewhere, PublishDestination { update: None, publish_room_id: "!c:x".into() });
        let same = publish_destination("!dm:x", marker, Some("!b:x"), None, AGENT, OWN);
        assert_eq!(same.update, Some(live("!b:x", "$2")));
        assert_eq!(same.publish_room_id, "!b:x");
    }

    #[test]
    fn only_this_servers_agent_aims_a_draft() {
        let target = Some("!t:spiral.md");
        let aimed = |sender: &str| publish_destination("!dm:x", None, None, target, sender, OWN);
        assert_eq!(aimed(AGENT).publish_room_id, "!t:spiral.md");
        assert_eq!(aimed("@agent-acme-1:spiral.md").publish_room_id, "!t:spiral.md");
        for stranger in ["@assistant-owner:elsewhere.org", "@mallory:spiral.md", OWN, ""] {
            assert_eq!(aimed(stranger).publish_room_id, "!dm:x", "{stranger}");
        }
    }

    #[test]
    fn a_blank_room_is_no_room() {
        let live_post = live("!b:x", "$2");
        let destination =
            publish_destination("!dm:x", Some(&live_post), Some(" "), Some(""), AGENT, OWN);
        assert_eq!(destination.update, Some(live("!b:x", "$2")));
        assert_eq!(destination.publish_room_id, "!dm:x");
    }

    fn own_marker(event_id: &str, post: &str) -> String {
        let content = live("!g:x", post).marker_content(LivePostAction::Published, "", "$root");
        format!(
            r#"{{"type":"m.room.message","event_id":"{event_id}","sender":"{OWN}","content":{content}}}"#
        )
    }

    #[test]
    fn a_read_is_done_once_it_has_the_newest_marker_and_the_draft() {
        let draft =
            format!(r#"{{"type":"m.room.message","event_id":"$draft","sender":"{AGENT}"}}"#);
        let mut read = LivePostRead::new("!dm:x", "$root", "$draft", OWN);
        read.read(&own_marker("$m2", "$2"), true).unwrap();
        assert!(!read.is_done(), "the draft is still to be met");
        read.read(&draft, true).unwrap();
        assert!(read.is_done());
        // Older events change nothing, an undecryptable one of one's own
        // included.
        let older = format!(r#"{{"type":"m.room.encrypted","event_id":"$u","sender":"{OWN}"}}"#);
        read.read(&older, true).unwrap();
        read.read(&own_marker("$m1", "$1"), true).unwrap();
        assert_eq!(read.finish(), Ok(Some(live("!g:x", "$2"))));
    }

    #[test]
    fn a_read_that_never_met_the_draft_is_incomplete() {
        let mut read = LivePostRead::new("!dm:x", "$root", "$draft", OWN);
        read.read(&own_marker("$m1", "$1"), true).unwrap();
        assert!(!read.is_done());
        assert_eq!(read.finish(), Err(LivePostReadError::Incomplete));
        assert!(LivePostRead::new("!dm:x", "$root", "$root", OWN).finish().is_ok());
    }

    #[test]
    fn an_event_that_cannot_be_trusted_is_never_the_answer() {
        let mut read = LivePostRead::new("!dm:x", "$root", "$root", OWN);
        read.read(&own_marker("$m2", "$forged"), false).unwrap();
        read.read(&own_marker("$m1", "$1"), true).unwrap();
        assert_eq!(read.finish().unwrap().unwrap().event_id, "$1");
    }

    #[test]
    fn a_request_names_its_room_and_people() {
        let member = |user_id: &str| RequestMember { user_id: user_id.into(), name: "A/B".into() };
        let members = [member("@assistant-o:x"), member("@a:x"), member("@agent-c-1:y")];
        let content = request_content("Post for «R»", "!r:x", "R", &members, "uk", "@o:x").unwrap();
        assert_eq!(
            content,
            r#"{"body":"Post for «R»","com.spiral.interactive":{"language":"uk","members":[{"name":"A\/B","user_id":"@a:x"},{"name":"A\/B","user_id":"@agent-c-1:y"}],"target_room_id":"!r:x","target_room_name":"R","v":1},"msgtype":"m.text"}"#
        );
        assert_eq!(request_content("x", " ", "R", &members, "uk", "@o:x"), None);
    }

    fn written(content: &str) -> Vec<String> {
        let content: serde_json::Value = serde_json::from_str(content).unwrap();
        content[REQUEST_KEY]["members"]
            .as_array()
            .unwrap()
            .iter()
            .map(|member| member["user_id"].as_str().unwrap().to_owned())
            .collect()
    }

    #[test]
    fn a_request_names_at_most_its_cap_the_requester_first() {
        let mut members: Vec<RequestMember> = (0..=MAX_REQUEST_MEMBERS)
            .map(|i| RequestMember { user_id: format!("@p{i:03}:x"), name: String::new() })
            .collect();
        members.push(RequestMember { user_id: "@zz:x".into(), name: String::new() });
        members.reverse();
        let content = request_content("", "!r:x", "", &members, "uk", "@zz:x").unwrap();
        let ids = written(&content);
        assert_eq!(ids.len(), MAX_REQUEST_MEMBERS);
        assert_eq!(ids[0], "@zz:x");
        assert_eq!(ids[1], "@p000:x");
        assert_eq!(ids.last().unwrap(), &format!("@p{:03}:x", MAX_REQUEST_MEMBERS - 2));
    }

    #[test]
    fn a_request_stops_at_the_first_member_past_the_budget() {
        let member = |user_id: &str, name: String| RequestMember { user_id: user_id.into(), name };
        let empty = request_content("", "!r:x", "", &[], "uk", "@o:x").unwrap().len();
        let entry = |name_bytes: usize| r#"{"name":"","user_id":"@a:x"}"#.len() + name_bytes;
        // @a fills the budget to its last byte; @b would pass it, @c of no
        // name would not, and is still left out.
        let fill = MAX_POST_CONTENT_BYTES - empty - entry(0);
        let members = [
            member("@c:x", String::new()),
            member("@b:x", "b".into()),
            member("@a:x", "a".repeat(fill)),
        ];
        let content = request_content("", "!r:x", "", &members, "uk", "@o:x").unwrap();
        assert_eq!(content.len(), MAX_POST_CONTENT_BYTES);
        assert_eq!(written(&content), ["@a:x"]);

        // A root past the budget on its own is written, with nobody.
        let room = "r".repeat(MAX_POST_CONTENT_BYTES);
        let content = request_content("", "!r:x", &room, &members, "uk", "@o:x").unwrap();
        assert!(content.len() > MAX_POST_CONTENT_BYTES);
        assert!(written(&content).is_empty());
    }

    #[test]
    fn a_seed_and_words_go_into_the_thread() {
        let seed = seed_content("$root", "$root", "«T»", "T", "1:1", "x", Some("Q?")).unwrap();
        assert_eq!(
            seed,
            r#"{"body":"📦 «T»","com.spiral.seed":{"asks":"Q?","aspect":"1:1","source":"x","title":"T"},"m.relates_to":{"event_id":"$root","is_falling_back":true,"m.in_reply_to":{"event_id":"$root"},"rel_type":"m.thread"},"msgtype":"m.text"}"#
        );
        assert!(!seed_content("$r", "$r", "", "", "", "x", None).unwrap().contains("asks"));
        assert_eq!(seed_content("$r", "$r", "", "", "", " \n", None), None);
        assert_eq!(seed_content("", "$r", "", "", "", "x", None), None);

        let empty = seed_content("$r", "$r", "", "", "", "-", None).unwrap().len();
        let filled = |extra: usize| "-".repeat(1 + extra);
        let at_ceiling = filled(MAX_POST_CONTENT_BYTES - empty);
        assert_eq!(
            seed_content("$r", "$r", "", "", "", &at_ceiling, None).map(|text| text.len()),
            Some(MAX_POST_CONTENT_BYTES)
        );
        let past = filled(MAX_POST_CONTENT_BYTES - empty + 1);
        assert_eq!(seed_content("$r", "$r", "", "", "", &past, None), None);
        let escaped = "\n".repeat(MAX_POST_CONTENT_BYTES / 2);
        assert!(escaped.len() < MAX_POST_CONTENT_BYTES);
        assert_eq!(seed_content("$r", "$r", "", "", "", &escaped, None), None);

        let words = thread_text("$root", "$last", "  hi\n").unwrap();
        assert_eq!(
            words,
            r#"{"body":"hi","m.relates_to":{"event_id":"$root","is_falling_back":true,"m.in_reply_to":{"event_id":"$last"},"rel_type":"m.thread"},"msgtype":"m.text"}"#
        );
        assert_eq!(thread_text("$root", "$root", "\u{3000}\u{a0}"), None);
        assert_eq!(thread_text("$root", " ", "hi"), None);
    }

    #[test]
    fn a_seed_is_checked_before_its_root_as_in_the_longest_thread() {
        let longest = format!("${}", "x".repeat(MAX_ID_BYTES - 1));
        let empty = seed_content(&longest, &longest, "", "", "", "-", None).unwrap().len();
        let at_budget = "-".repeat(1 + MAX_POST_CONTENT_BYTES - empty);
        assert_eq!(seed_check("", "", "", &at_budget, None), Ok(()));
        assert_eq!(
            seed_content(&longest, &longest, "", "", "", &at_budget, None).map(|text| text.len()),
            Some(MAX_POST_CONTENT_BYTES)
        );
        // Every shorter root: the seed is written after the root is sent.
        assert!(seed_content("$root", "$root", "", "", "", &at_budget, None).is_some());

        let past = format!("{at_budget}-");
        assert_eq!(seed_check("", "", "", &past, None), Err(SeedRefusal::TooLarge));
        assert_eq!(seed_check("", "", "", "  \n", None), Err(SeedRefusal::NoCode));
        // Blank is checked before size.
        assert_eq!(seed_check(&past, "", "", "", None), Err(SeedRefusal::NoCode));
    }

    #[test]
    fn a_roots_room_name_is_read_in_any_shipped_language() {
        let formats = [
            "Interactive post for «%1$@»".to_owned(),
            "Інтерактивний допис для «%1$s»".to_owned(),
            "%1$@ only".to_owned(),
            "no hole".to_owned(),
        ];
        let name = |text: &str| request_room_name(text, &formats);
        assert_eq!(name("Interactive post for «Група»").as_deref(), Some("Група"));
        assert_eq!(name("Інтерактивний допис для «A «B»»").as_deref(), Some("A «B»"));
        assert_eq!(name("Interactive post for «»"), None);
        assert_eq!(name("hello"), None);
        // The first format the text holds decides, even with no name.
        assert_eq!(name("Interactive post for «» only"), None);
        // A format with nothing before its hole would match any text.
        assert_eq!(name("Room only"), None);
    }
}
