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

//! The timeline's word on tools (W6 § 6.1, § 8): `com.spiral.tools`, its
//! message-like fallback `com.spiral.tools.changed`, and the membership events
//! the banner reads beside them, from the raw JSON of a timeline item.
//!
//! The input is hostile: anyone in a room may send either type once the room
//! lets agents keep their state, and anyone may send a fallback. Only one of
//! this server's agents speaking for itself is read.

use serde_json::{Map, Value};

use super::{ToolKind, ToolMoment, is_local_agent, milliseconds, objects, parse_event, string};

/// The state event's type.
pub const STATE_TYPE: &str = "com.spiral.tools";
/// The fallback's type: the same content in a message, when the room refused
/// the state.
pub const FALLBACK_TYPE: &str = "com.spiral.tools.changed";
pub(super) const MEMBER_TYPE: &str = "m.room.member";

/// A tool as everyone in the room sees it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublicTool {
    /// `tool_id`, if the entry has one.
    pub id: Option<String>,
    /// The kind's tag, a newer one's included.
    pub kind: String,
    /// The trigger's tag; `on_message` when missing.
    pub trigger: String,
    /// The language, only when it looks like a catalogue code (A8b).
    pub target_language: Option<String>,
}

/// Who changed a tool.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ToolChangeActor {
    /// The owner, through the app.
    Owner,
    /// Not them: a GDPR erase, the agent removed from the room, an expiry.
    System,
}

/// What happened to a tool.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ToolChangeAction {
    /// Turned on.
    Armed,
    /// Turned off.
    Disabled,
    /// Changed; with the same language it changed something the event
    /// doesn't carry, such as the scope.
    Edited {
        /// What it was.
        previous: PublicTool,
    },
}

/// One entry of `changes`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolChange {
    /// What happened.
    pub action: ToolChangeAction,
    /// The tool as it is now.
    pub tool: PublicTool,
    /// Who did it.
    pub actor: ToolChangeActor,
}

/// An agent's tools, from its state event or its fallback.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolsEvent {
    /// The agent: the state's key, which is its sender, or the fallback's
    /// sender.
    pub agent_user_id: String,
    /// `by`, the owner who changed them; empty when missing.
    pub owner_user_id: String,
    /// `at`, when the platform wrote it (ms); 0 when missing.
    pub at: i64,
    /// The server's time (ms), else `at`.
    pub origin_server_ts: i64,
    /// Every tool that is on now. Empty is the agent's word that all of it is
    /// off, never an event to skip.
    pub tools: Vec<PublicTool>,
    /// What it changed: empty when nothing; `None` when it doesn't say, or
    /// says it in a way this build can't read: one entry this build can't
    /// read makes the list unreadable, since a row that told part of the
    /// story would read as all of it.
    pub changes: Option<Vec<ToolChange>>,
    /// Whether it is the fallback message rather than the state event.
    pub is_fallback: bool,
}

/// A membership event of the window.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MembershipEvent {
    /// The state key: whose membership.
    pub user_id: String,
    /// The raw membership: a declined invite or a taken-back knock is a
    /// `leave` too.
    pub membership: String,
    /// The server's time (ms); 0 when missing.
    pub origin_server_ts: i64,
    /// The event's id, if the JSON has one.
    pub event_id: Option<String>,
    /// The membership before, from `unsigned.prev_content` or a top-level
    /// `prev_content`.
    pub previous_membership: Option<String>,
}

impl MembershipEvent {
    /// `leave` or `ban`.
    pub fn is_removal(&self) -> bool {
        matches!(self.membership.as_str(), "leave" | "ban")
    }
}

/// A membership event of the window whose JSON the timeline no longer holds
/// and the room's state no longer has: a redaction the timeline applied live,
/// for a member whose membership has moved on since
/// ([`TimelineEntry::redacted_membership`]). The banner counts it as the
/// membership it was by what the member's next membership in the window
/// says came before it, and as a leave before a join that doesn't say.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RedactedMembership {
    /// Whose membership.
    pub user_id: String,
    /// The event's id.
    pub event_id: String,
    /// The server's time (ms).
    pub origin_server_ts: i64,
}

/// What the tools rules read of one timeline event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ToolsTimelineEvent {
    /// An agent's tools.
    Tools(ToolsEvent),
    /// A membership.
    Membership(MembershipEvent),
    /// A redacted membership the room's state can't tell.
    RedactedMembership(RedactedMembership),
}

impl ToolsTimelineEvent {
    /// Read a timeline event's raw JSON for `own_user_id`. `None` for any
    /// other event, for a `content` nested deeper than
    /// [`super::MAX_JSON_DEPTH`] counted from the event (A8c; what others
    /// wrote into the event, the relations the server bundles under
    /// `unsigned` and all of `prev_content` but its membership, isn't read, so
    /// another member's thread reply or invite can't hide it), and for a tools
    /// event that:
    ///
    /// - isn't one of this server's agents speaking for itself: a state event
    ///   whose sender isn't its state key or isn't a local agent, a fallback
    ///   whose sender isn't a local agent;
    /// - has no readable list of tools, as a redacted event (A8a): only an
    ///   explicit empty list says all of it is off.
    pub fn parse(raw_json: &str, own_user_id: &str) -> Option<Self> {
        Self::of(&parse_event(raw_json)?, own_user_id)
    }

    fn of(event: &Map<String, Value>, own_user_id: &str) -> Option<Self> {
        let content = event.get("content")?.as_object()?;
        match string(event, "type")? {
            STATE_TYPE => {
                let sender = string(event, "sender")?;
                is_own_word(sender, string(event, "state_key"), own_user_id)
                    .then(|| tools(sender, event, content, false))?
                    .map(Self::Tools)
            }
            FALLBACK_TYPE => {
                let sender = string(event, "sender")?;
                is_local_agent(sender, own_user_id)
                    .then(|| tools(sender, event, content, true))?
                    .map(Self::Tools)
            }
            MEMBER_TYPE => membership(event, content).map(Self::Membership),
            _ => None,
        }
    }
}

/// One event of the loaded timeline as the tools rules see it. Read it once
/// per event ([`TimelineEntry::parse`]) and keep it: the banner, the seed's
/// re-read and its floor all take these, so a window isn't read again on every
/// change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TimelineEntry {
    /// The server's time of the event, if it says one.
    pub origin_server_ts: Option<i64>,
    /// What the rules read of it; `None` for an event they don't read.
    pub event: Option<ToolsTimelineEvent>,
}

impl TimelineEntry {
    /// Read a timeline event's raw JSON for `own_user_id`, as
    /// [`ToolsTimelineEvent::parse`]; an entry read for one account is not
    /// valid for another.
    pub fn parse(raw_json: &str, own_user_id: &str) -> Self {
        let Some(event) = parse_event(raw_json) else {
            return Self { origin_server_ts: None, event: None };
        };
        Self {
            origin_server_ts: milliseconds(&event, "origin_server_ts"),
            event: ToolsTimelineEvent::of(&event, own_user_id),
        }
    }

    /// A membership event of the window the timeline holds no JSON of: the
    /// timeline drops an event's JSON when it redacts it live, but a redaction
    /// keeps the membership and doesn't change the room's state.
    ///
    /// `member_state_json` is the room's current `m.room.member` state event
    /// for `user_id`. When it is this event (the same event id), its
    /// membership is the one this event was: a leave or kick redacted live
    /// still removes the agent. When the member's membership has moved on (or
    /// the state can't be read), the event is a [`RedactedMembership`], which
    /// the banner reads by the member's next membership in the window.
    pub fn redacted_membership(
        event_id: &str,
        user_id: &str,
        origin_server_ts: i64,
        member_state_json: Option<&str>,
        own_user_id: &str,
    ) -> Self {
        let from_state = member_state_json
            .and_then(parse_event)
            .filter(|state| string(state, "event_id") == Some(event_id))
            .and_then(|state| match ToolsTimelineEvent::of(&state, own_user_id)? {
                ToolsTimelineEvent::Membership(membership) if membership.user_id == user_id => {
                    // The timeline's time of the event, as for any other.
                    Some(ToolsTimelineEvent::Membership(MembershipEvent {
                        origin_server_ts,
                        ..membership
                    }))
                }
                _ => None,
            });
        Self {
            origin_server_ts: Some(origin_server_ts),
            event: Some(from_state.unwrap_or_else(|| {
                ToolsTimelineEvent::RedactedMembership(RedactedMembership {
                    user_id: user_id.to_owned(),
                    event_id: event_id.to_owned(),
                    origin_server_ts,
                })
            })),
        }
    }
}

/// Whether a tools state event is one of this server's agents speaking for
/// itself, as the platform always sends it: its sender is its state key.
pub fn is_own_word(sender: &str, state_key: Option<&str>, own_user_id: &str) -> bool {
    state_key == Some(sender) && is_local_agent(sender, own_user_id)
}

fn tools(
    agent_user_id: &str,
    event: &Map<String, Value>,
    content: &Map<String, Value>,
    is_fallback: bool,
) -> Option<ToolsEvent> {
    let entries = objects(content, "tools")?;
    let at = milliseconds(content, "at").unwrap_or(0);
    let changes = objects(content, "changes")
        .and_then(|entries| entries.into_iter().map(change).collect::<Option<Vec<_>>>());
    Some(ToolsEvent {
        agent_user_id: agent_user_id.to_owned(),
        owner_user_id: string(content, "by").unwrap_or_default().to_owned(),
        at,
        origin_server_ts: milliseconds(event, "origin_server_ts").unwrap_or(at),
        tools: entries
            .into_iter()
            .filter(|entry| entry.get("enabled").and_then(Value::as_bool) != Some(false))
            .filter_map(tool)
            .collect(),
        changes,
        is_fallback,
    })
}

fn tool(entry: &Map<String, Value>) -> Option<PublicTool> {
    Some(PublicTool {
        id: string(entry, "tool_id").map(str::to_owned),
        kind: string(entry, "tool")?.to_owned(),
        trigger: string(entry, "trigger").unwrap_or(ToolMoment::Messages.wire()).to_owned(),
        target_language: string(entry, "target_language")
            .filter(|code| is_catalogue_code(code))
            .map(str::to_owned),
    })
}

/// A language shaped like a catalogue code (A8b, as iOS): 1 to 35 ASCII
/// letters, digits, `-` or `_`. The banner and the row show it, and a code
/// the phone can't name is shown raw, so anything else is dropped: the tool
/// stays, without a language, and reads as its kind's name.
pub fn is_catalogue_code(code: &str) -> bool {
    (1..=35).contains(&code.len())
        && code.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

fn change(entry: &Map<String, Value>) -> Option<ToolChange> {
    let tool = tool(entry)?;
    let actor = match string(entry, "actor")? {
        "owner" => ToolChangeActor::Owner,
        "system" => ToolChangeActor::System,
        _ => return None,
    };
    let action = match string(entry, "action")? {
        "armed" => ToolChangeAction::Armed,
        "disabled" => ToolChangeAction::Disabled,
        "edited" => ToolChangeAction::Edited { previous: tool_of(entry.get("previous"))? },
        _ => return None,
    };
    Some(ToolChange { action, tool, actor })
}

fn tool_of(value: Option<&Value>) -> Option<PublicTool> {
    tool(value?.as_object()?)
}

fn membership(event: &Map<String, Value>, content: &Map<String, Value>) -> Option<MembershipEvent> {
    let user_id = string(event, "state_key").filter(|key| !key.is_empty())?;
    let previous = event
        .get("unsigned")
        .and_then(Value::as_object)
        .and_then(|unsigned| unsigned.get("prev_content"))
        .or_else(|| event.get("prev_content"))
        .and_then(Value::as_object)
        .and_then(|previous| string(previous, "membership"))
        .map(str::to_owned);
    Some(MembershipEvent {
        user_id: user_id.to_owned(),
        membership: string(content, "membership")?.to_owned(),
        origin_server_ts: milliseconds(event, "origin_server_ts").unwrap_or(0),
        event_id: string(event, "event_id").map(str::to_owned),
        previous_membership: previous,
    })
}

/// A tool's name before it is words: its kind and, for a kind that takes one,
/// its language, or a rephrase's instruction in its owner's list.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolLabel {
    /// The kind's tag, a newer one's included.
    pub kind: String,
    /// The language of `translate` and `live_translate`.
    pub language: Option<String>,
    /// `rephrase`'s instruction, in its owner's list only.
    pub instruction: Option<String>,
}

impl ToolLabel {
    /// The name everyone sees: the banner, the gray rows, others' agents.
    pub fn public(kind: &str, target_language: Option<&str>) -> Self {
        let takes_language = ToolKind::from_wire(kind).is_some_and(ToolKind::needs_language);
        Self {
            kind: kind.to_owned(),
            language: target_language.filter(|_| takes_language).map(str::to_owned),
            instruction: None,
        }
    }
}

impl PublicTool {
    /// Its name.
    pub fn label(&self) -> ToolLabel {
        ToolLabel::public(&self.kind, self.target_language.as_deref())
    }
}
