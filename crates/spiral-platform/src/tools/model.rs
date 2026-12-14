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

//! The wire model (W6 § 2): what a tool does, when, for whom, and the room's
//! read, `GET /rooms/{room}/tools`.
//!
//! Every value newer than this build is kept as `Unknown`, never dropped and
//! never an error (decision 96): a tool of a newer kind can still be listed
//! and turned off.

use serde_json::{Map, Value, json};

use super::{parse_object, string, strings};

/// A tool kind this build knows, in the order of the catalogue and of every
/// list (`BE/domain/tool/mod.rs` `ToolKind::ALL`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum ToolKind {
    /// Translates each message into one language.
    Translate,
    /// Rewrites each message in plain words.
    Simplify,
    /// Fixes spelling and grammar.
    Correct,
    /// Rewords each message as an instruction says.
    Rephrase,
    /// Summarises long messages.
    Summarize,
    /// Any rewrite an instruction says.
    Custom,
    /// The person's own call translation (ADR-0094 D9).
    LiveTranslate,
    /// A summary after each call.
    CallSummary,
    /// A recording of each call.
    CallRecording,
}

impl ToolKind {
    /// Every kind, in order.
    pub const ALL: [Self; 9] = [
        Self::Translate,
        Self::Simplify,
        Self::Correct,
        Self::Rephrase,
        Self::Summarize,
        Self::Custom,
        Self::LiveTranslate,
        Self::CallSummary,
        Self::CallRecording,
    ];

    /// The tag on the wire.
    pub fn wire(self) -> &'static str {
        match self {
            Self::Translate => "translate",
            Self::Simplify => "simplify",
            Self::Correct => "correct",
            Self::Rephrase => "rephrase",
            Self::Summarize => "summarize",
            Self::Custom => "custom",
            Self::LiveTranslate => "live_translate",
            Self::CallSummary => "call_summary",
            Self::CallRecording => "call_recording",
        }
    }

    /// `None` for a kind newer than this build.
    pub fn from_wire(wire: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.wire() == wire)
    }

    /// When a tool of this kind runs.
    pub fn moment(self) -> ToolMoment {
        match self {
            Self::LiveTranslate | Self::CallSummary | Self::CallRecording => ToolMoment::Calls,
            Self::Translate
            | Self::Simplify
            | Self::Correct
            | Self::Rephrase
            | Self::Summarize
            | Self::Custom => ToolMoment::Messages,
        }
    }

    /// Whether its form asks for a language.
    pub fn needs_language(self) -> bool {
        matches!(self, Self::Translate | Self::LiveTranslate)
    }

    /// Whether its form asks for an instruction.
    pub fn needs_instruction(self) -> bool {
        matches!(self, Self::Rephrase | Self::Custom)
    }
}

/// When a tool runs: the trigger's kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ToolMoment {
    /// `on_message`.
    Messages,
    /// `on_voice_call`.
    Calls,
}

impl ToolMoment {
    /// The trigger's tag on the wire.
    pub fn wire(self) -> &'static str {
        match self {
            Self::Messages => "on_message",
            Self::Calls => "on_voice_call",
        }
    }

    /// `None` for a trigger newer than this build.
    pub fn from_wire(wire: &str) -> Option<Self> {
        match wire {
            "on_message" => Some(Self::Messages),
            "on_voice_call" => Some(Self::Calls),
            _ => None,
        }
    }
}

/// What a tool does (`ToolParams`, tagged by `kind`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ToolParams {
    /// Into `target_language`, a catalogue code sent back byte for byte.
    Translate {
        /// The text catalogue's code.
        target_language: String,
    },
    /// No parameters.
    Simplify,
    /// No parameters.
    Correct,
    /// As `instruction` says.
    Rephrase {
        /// Private to the owner.
        instruction: String,
    },
    /// No parameters.
    Summarize,
    /// As `instruction` says.
    Custom {
        /// Private to the owner.
        instruction: String,
    },
    /// The listening language, a voice catalogue code.
    LiveTranslate {
        /// The voice catalogue's code.
        language: String,
    },
    /// No parameters.
    CallSummary,
    /// No parameters.
    CallRecording,
    /// A kind newer than this build: it can only be turned off.
    Unknown {
        /// Its tag.
        kind: String,
    },
}

impl ToolParams {
    /// `None` for [`ToolParams::Unknown`].
    pub fn kind(&self) -> Option<ToolKind> {
        Some(match self {
            Self::Translate { .. } => ToolKind::Translate,
            Self::Simplify => ToolKind::Simplify,
            Self::Correct => ToolKind::Correct,
            Self::Rephrase { .. } => ToolKind::Rephrase,
            Self::Summarize => ToolKind::Summarize,
            Self::Custom { .. } => ToolKind::Custom,
            Self::LiveTranslate { .. } => ToolKind::LiveTranslate,
            Self::CallSummary => ToolKind::CallSummary,
            Self::CallRecording => ToolKind::CallRecording,
            Self::Unknown { .. } => return None,
        })
    }

    /// The `kind` tag, a newer one's included.
    pub fn wire_kind(&self) -> &str {
        match self {
            Self::Unknown { kind } => kind,
            known => known.kind().map_or("", ToolKind::wire),
        }
    }

    /// The tagged wire object.
    pub fn to_json(&self) -> Value {
        let mut object = Map::new();
        object.insert("kind".to_owned(), self.wire_kind().into());
        match self {
            Self::Translate { target_language } => {
                object.insert("target_language".to_owned(), target_language.as_str().into());
            }
            Self::Rephrase { instruction } | Self::Custom { instruction } => {
                object.insert("instruction".to_owned(), instruction.as_str().into());
            }
            Self::LiveTranslate { language } => {
                object.insert("language".to_owned(), language.as_str().into());
            }
            Self::Simplify
            | Self::Correct
            | Self::Summarize
            | Self::CallSummary
            | Self::CallRecording
            | Self::Unknown { .. } => {}
        }
        Value::Object(object)
    }

    /// The params of a room read. `None` when it carries none: absent, `null`,
    /// `{}`, or not an object. A field that isn't a string reads as empty.
    pub fn from_json(value: Option<&Value>) -> Option<Self> {
        let object = value?.as_object().filter(|object| !object.is_empty())?;
        let field = |key| string(object, key).unwrap_or_default().to_owned();
        let kind = string(object, "kind").unwrap_or_default();
        Some(match ToolKind::from_wire(kind) {
            Some(ToolKind::Translate) => {
                Self::Translate { target_language: field("target_language") }
            }
            Some(ToolKind::Simplify) => Self::Simplify,
            Some(ToolKind::Correct) => Self::Correct,
            Some(ToolKind::Rephrase) => Self::Rephrase { instruction: field("instruction") },
            Some(ToolKind::Summarize) => Self::Summarize,
            Some(ToolKind::Custom) => Self::Custom { instruction: field("instruction") },
            Some(ToolKind::LiveTranslate) => Self::LiveTranslate { language: field("language") },
            Some(ToolKind::CallSummary) => Self::CallSummary,
            Some(ToolKind::CallRecording) => Self::CallRecording,
            None => Self::Unknown { kind: kind.to_owned() },
        })
    }
}

/// Whom a tool applies to: the senders of `on_message`, the speakers of
/// `on_voice_call`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AudienceScope {
    /// Everyone in the room.
    Anyone,
    /// The owner only.
    OwnerOnly,
    /// Everyone but the owner.
    NonSelfNonOwner,
    /// Only these people.
    SpecificSenders {
        /// MXIDs, in the order chosen.
        members: Vec<String>,
    },
    /// Everyone but these people.
    EveryoneExcept {
        /// MXIDs, in the order chosen.
        members: Vec<String>,
    },
    /// A scope this build can't read in full (A1): a newer tag, or a shape it
    /// doesn't know. It is never read as anyone, and a tool that has it isn't
    /// edited here: an edit would widen whom the person chose. `tag` is empty
    /// when the shape names none.
    Unknown {
        /// The tag, if the shape names one.
        tag: String,
        /// The members, if the shape carries a readable list.
        members: Vec<String>,
    },
}

impl AudienceScope {
    /// The tag.
    pub fn tag(&self) -> &str {
        match self {
            Self::Anyone => "anyone",
            Self::OwnerOnly => "owner_only",
            Self::NonSelfNonOwner => "non_self_non_owner",
            Self::SpecificSenders { .. } => "specific_senders",
            Self::EveryoneExcept { .. } => "everyone_except",
            Self::Unknown { tag, .. } => tag,
        }
    }

    /// The members; empty for a scope without.
    pub fn members(&self) -> &[String] {
        match self {
            Self::Anyone | Self::OwnerOnly | Self::NonSelfNonOwner => &[],
            Self::SpecificSenders { members }
            | Self::EveryoneExcept { members }
            | Self::Unknown { members, .. } => members,
        }
    }

    /// Whether this build knows it.
    pub fn is_known(&self) -> bool {
        !matches!(self, Self::Unknown { .. })
    }

    /// The scope of a tag and its members.
    pub fn of(tag: &str, members: Vec<String>) -> Self {
        match tag {
            "anyone" => Self::Anyone,
            "owner_only" => Self::OwnerOnly,
            "non_self_non_owner" => Self::NonSelfNonOwner,
            "specific_senders" => Self::SpecificSenders { members },
            "everyone_except" => Self::EveryoneExcept { members },
            _ => Self::Unknown { tag: tag.to_owned(), members },
        }
    }

    /// The wire value: the bare tag without members, else
    /// `{tag: {members: […]}}`.
    pub fn to_json(&self) -> Value {
        let members = self.members();
        if members.is_empty() {
            Value::from(self.tag())
        } else {
            json!({ self.tag(): { "members": members } })
        }
    }

    /// Read a scope (A1, as Android): absent or `null` is anyone; a string is
    /// its tag; an object of one key is that tag with its `members`, which
    /// may be missing (none) but not unreadable. Anything else, a number, an
    /// object of two keys, a member-less tag carrying an object, a list that
    /// isn't of strings, reads as [`AudienceScope::Unknown`].
    pub fn from_json(value: Option<&Value>) -> Self {
        let unknown = |tag: &str| Self::Unknown { tag: tag.to_owned(), members: Vec::new() };
        match value {
            None | Some(Value::Null) => Self::Anyone,
            Some(Value::String(tag)) => Self::of(tag, Vec::new()),
            Some(Value::Object(object)) if object.len() == 1 => {
                let Some((tag, inner)) = object.iter().next() else { return unknown("") };
                let members = inner.as_object().and_then(|inner| match inner.get("members") {
                    None => Some(Vec::new()),
                    Some(list) => strings(list),
                });
                match (Self::of(tag, Vec::new()), members) {
                    (Self::SpecificSenders { .. } | Self::EveryoneExcept { .. }, Some(members)) => {
                        Self::of(tag, members)
                    }
                    (_, members) => {
                        Self::Unknown { tag: tag.clone(), members: members.unwrap_or_default() }
                    }
                }
            }
            Some(_) => unknown(""),
        }
    }
}

/// When a tool runs (`TriggerKind`, tagged by `kind`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TriggerKind {
    /// On each message from `sender_scope`.
    OnMessage {
        /// Whose messages.
        sender_scope: AudienceScope,
    },
    /// In each call; `speaker_scope` is always anyone today.
    OnVoiceCall {
        /// Whose speech.
        speaker_scope: AudienceScope,
    },
    /// A trigger newer than this build.
    Unknown {
        /// Its tag.
        kind: String,
    },
}

impl TriggerKind {
    /// The `kind` tag, a newer one's included.
    pub fn wire_kind(&self) -> &str {
        match self {
            Self::OnMessage { .. } => ToolMoment::Messages.wire(),
            Self::OnVoiceCall { .. } => ToolMoment::Calls.wire(),
            Self::Unknown { kind } => kind,
        }
    }

    /// `None` for a trigger newer than this build.
    pub fn moment(&self) -> Option<ToolMoment> {
        ToolMoment::from_wire(self.wire_kind())
    }

    /// The scope; `None` for a trigger this build doesn't know.
    pub fn scope(&self) -> Option<&AudienceScope> {
        match self {
            Self::OnMessage { sender_scope: scope }
            | Self::OnVoiceCall { speaker_scope: scope } => Some(scope),
            Self::Unknown { .. } => None,
        }
    }

    /// The tagged wire object.
    pub fn to_json(&self) -> Value {
        match self {
            Self::OnMessage { sender_scope } => {
                json!({ "kind": self.wire_kind(), "sender_scope": sender_scope.to_json() })
            }
            Self::OnVoiceCall { speaker_scope } => {
                json!({ "kind": self.wire_kind(), "speaker_scope": speaker_scope.to_json() })
            }
            Self::Unknown { kind } => json!({ "kind": kind }),
        }
    }

    /// The trigger of a room read. `None` when it carries none, as for
    /// [`ToolParams::from_json`].
    pub fn from_json(value: Option<&Value>) -> Option<Self> {
        let object = value?.as_object().filter(|object| !object.is_empty())?;
        let kind = string(object, "kind").unwrap_or_default();
        Some(match ToolMoment::from_wire(kind) {
            Some(ToolMoment::Messages) => Self::OnMessage {
                sender_scope: AudienceScope::from_json(object.get("sender_scope")),
            },
            Some(ToolMoment::Calls) => Self::OnVoiceCall {
                speaker_scope: AudienceScope::from_json(object.get("speaker_scope")),
            },
            None => Self::Unknown { kind: kind.to_owned() },
        })
    }
}

/// `applies_to_viewer`: whether a tool touches the reader's own messages.
/// The owner's chosen audience stays private.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AppliesToViewer {
    /// A plain message of theirs fires it.
    Yes,
    /// It never does.
    No,
    /// A call tool: it has no sender.
    NotApplicable,
    /// The server couldn't tell, or says it in a word newer than this build:
    /// never a no.
    Unknown,
}

impl AppliesToViewer {
    /// Any other word, or none, is [`AppliesToViewer::Unknown`].
    pub fn from_wire(wire: Option<&str>) -> Self {
        match wire {
            Some("yes") => Self::Yes,
            Some("no") => Self::No,
            Some("not_applicable") => Self::NotApplicable,
            _ => Self::Unknown,
        }
    }
}

/// One tool of the room's read. `id`, `params` and `trigger` come only for
/// the reader's own agents.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoomTool {
    /// What a list keys the row by: the `id`, else
    /// `"<kind>.<trigger>.<agent's place>.<tool's place>"` in the read.
    pub row_id: String,
    /// Only for the reader's own agents.
    pub id: Option<String>,
    /// `tool_kind`, a newer one's included.
    pub kind: String,
    /// `trigger_kind`, a newer one's included.
    pub trigger_kind: String,
    /// Public for every agent: `translate`'s and `live_translate`'s language.
    pub target_language: Option<String>,
    /// Only for the reader's own agents.
    pub params: Option<ToolParams>,
    /// Only for the reader's own agents.
    pub trigger: Option<TriggerKind>,
    /// Whether it touches the reader's own messages.
    pub applies_to_viewer: AppliesToViewer,
}

/// One agent joined to the room, with its tools in the read's order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoomToolsAgent {
    /// The platform's id.
    pub agent_id: String,
    /// Its MXID.
    pub matrix_user_id: String,
    /// Its name.
    pub display_name: String,
    /// Its owner's MXID; none for a company's agent.
    pub owner_user_id: Option<String>,
    /// Whether the reader owns its space: the only test of who may change
    /// its tools. Never the owner's MXID: a company's agent has none.
    pub is_mine: bool,
    /// Its tools.
    pub tools: Vec<RoomTool>,
}

/// The room's read: its joined agents, in the read's order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoomTools {
    /// The room.
    pub room_id: String,
    /// Its agents.
    pub agents: Vec<RoomToolsAgent>,
}

impl RoomTools {
    /// Read the body of `GET /rooms/{room}/tools`. `None` if it isn't the
    /// read: a field every read has is missing or of another type.
    pub fn parse(body: &str) -> Option<Self> {
        let root = parse_object(body)?;
        let agents = root.get("agents")?.as_array()?;
        let agents = agents
            .iter()
            .enumerate()
            .map(|(index, agent)| RoomToolsAgent::parse(agent.as_object()?, index))
            .collect::<Option<_>>()?;
        Some(Self { room_id: string(&root, "room_id")?.to_owned(), agents })
    }

    /// The agent of `agent_id`.
    pub fn agent(&self, agent_id: &str) -> Option<&RoomToolsAgent> {
        self.agents.iter().find(|agent| agent.agent_id == agent_id)
    }
}

impl RoomToolsAgent {
    fn parse(object: &Map<String, Value>, agent_index: usize) -> Option<Self> {
        let tools = object.get("tools")?.as_array()?;
        let tools = tools
            .iter()
            .enumerate()
            .map(|(tool_index, tool)| RoomTool::parse(tool.as_object()?, agent_index, tool_index))
            .collect::<Option<_>>()?;
        Some(Self {
            agent_id: string(object, "agent_id")?.to_owned(),
            matrix_user_id: string(object, "matrix_user_id")?.to_owned(),
            display_name: string(object, "display_name")?.to_owned(),
            owner_user_id: string(object, "owner_user_id").map(str::to_owned),
            is_mine: object.get("is_mine")?.as_bool()?,
            tools,
        })
    }
}

impl RoomTool {
    fn parse(object: &Map<String, Value>, agent_index: usize, tool_index: usize) -> Option<Self> {
        let id = string(object, "id").map(str::to_owned);
        let kind = string(object, "tool_kind")?.to_owned();
        let trigger_kind = string(object, "trigger_kind")?.to_owned();
        Some(Self {
            row_id: id
                .clone()
                .unwrap_or_else(|| format!("{kind}.{trigger_kind}.{agent_index}.{tool_index}")),
            id,
            kind,
            trigger_kind,
            target_language: string(object, "target_language").map(str::to_owned),
            params: ToolParams::from_json(object.get("params")),
            trigger: TriggerKind::from_json(object.get("trigger")),
            applies_to_viewer: AppliesToViewer::from_wire(string(object, "applies_to_viewer")),
        })
    }
}
