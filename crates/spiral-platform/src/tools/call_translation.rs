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

//! The chat's call translation (ADR-0094 D9, W6 § 4.8): «in calls here I
//! listen in X; if nobody translates, my assistant does». The listening
//! language is on the device; the server's `live_translate` tool is armed
//! only while the second switch is on.
//!
//! [`CallTranslationWrite`] plans one store as iOS does it: read the room,
//! arm, edit or turn off, then the device. The app performs each step, its
//! AI consent included, and answers.

use super::{
    ToolParams, form,
    model::{RoomTools, RoomToolsAgent},
    write::{ToolWriteError, ToolWriteStatus, write_result},
};

/// The chat's call translation, as read or as wanted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CallTranslationTool {
    /// The person listens in `language` in this chat's calls.
    pub is_enabled: bool,
    /// A voice catalogue code.
    pub language: String,
    /// When nobody translates, their assistant does: the server's tool.
    pub translates_if_nobody_does: bool,
    /// The armed tool, if one is.
    pub tool_id: Option<String>,
    /// The own agent it is armed for, or would be.
    pub agent_id: Option<String>,
    /// Whether this screen may change the armed tool: not when it is set for
    /// some speakers only, or its trigger can't be read, since the screen
    /// arms for everyone. Such a tool only turns off. Always true without an
    /// armed tool; ignored in what is wanted.
    pub is_editable: bool,
}

impl CallTranslationTool {
    /// What the room and the device say. The agent comes first and apart
    /// from the language, and an armed own tool is never hidden from this
    /// screen. The agent is, in order: `agent_id` when it is one of the
    /// room's own agents and has a `live_translate` armed; else an own agent
    /// in the room that has one (an agent whose tool this screen can change
    /// first, then the first in the read); else `agent_id` when it is one of
    /// the room's own agents; else the first own agent in the room. A pick
    /// that left the chat, or none, counts as none.
    ///
    /// Languages are read trimmed, and a blank one is none: a tool armed with
    /// a blank language counts as no tool, a blank listening language as no
    /// language.
    ///
    /// With a tool armed it is on with that tool's language and the fallback
    /// (of two on one agent, the first this screen can change); else the
    /// device's listening language is on without; else it is off, `is_enabled`
    /// false with an empty language, and still says the agent, so a store
    /// can arm for it.
    pub fn read(room: &RoomTools, agent_id: Option<&str>, listen_language: Option<&str>) -> Self {
        let own: Vec<&RoomToolsAgent> = room.agents.iter().filter(|agent| agent.is_mine).collect();
        let named = agent_id
            .and_then(|agent_id| own.iter().copied().find(|agent| agent.agent_id == agent_id));
        let armed = |agent: &RoomToolsAgent| armed_live_translate(agent);
        let with_tool = named.and_then(|agent| Some((agent, armed(agent)?))).or_else(|| {
            let mut armed_own = own.iter().filter_map(|agent| Some((*agent, armed(agent)?)));
            armed_own
                .clone()
                .find(|(_, (_, _, is_editable))| *is_editable)
                .or_else(|| armed_own.next())
        });
        if let Some((agent, (tool_id, language, is_editable))) = with_tool {
            return Self {
                is_enabled: true,
                language,
                translates_if_nobody_does: true,
                tool_id,
                agent_id: Some(agent.agent_id.clone()),
                is_editable,
            };
        }
        let agent = named.or_else(|| own.first().copied());
        let listen_language =
            listen_language.map(str::trim).filter(|language| !language.is_empty());
        Self {
            is_enabled: listen_language.is_some(),
            language: listen_language.unwrap_or_default().to_owned(),
            translates_if_nobody_does: false,
            tool_id: None,
            agent_id: agent.map(|agent| agent.agent_id.clone()),
            is_editable: true,
        }
    }
}

/// The `live_translate` armed for `agent` with a language, as its id, its
/// language (trimmed) and whether the screen may change it. An API-made one for
/// some speakers may sit beside the screen's own: the one the screen can change
/// comes first, so a language change and «Turn off» act on it.
fn armed_live_translate(agent: &RoomToolsAgent) -> Option<(Option<String>, String, bool)> {
    let mut live = agent.tools.iter().filter_map(|tool| match &tool.params {
        Some(params @ ToolParams::LiveTranslate { language }) if !language.trim().is_empty() => {
            let is_editable =
                tool.trigger.as_ref().is_some_and(|trigger| form::is_editable(params, trigger));
            Some((tool.id.clone(), language.trim().to_owned(), is_editable))
        }
        _ => None,
    });
    live.clone().find(|(_, _, is_editable)| *is_editable).or_else(|| live.next())
}

/// Every own agent's `live_translate` in the room, as (agent, tool), in room
/// order: only those with a blank language when `blank_only`.
fn own_live_translate(room: &RoomTools, blank_only: bool) -> Vec<(String, String)> {
    room.agents
        .iter()
        .filter(|agent| agent.is_mine)
        .flat_map(|agent| {
            agent.tools.iter().filter_map(move |tool| match (&tool.params, &tool.id) {
                (Some(ToolParams::LiveTranslate { language }), Some(id))
                    if !blank_only || language.trim().is_empty() =>
                {
                    Some((agent.agent_id.clone(), id.clone()))
                }
                _ => None,
            })
        })
        .collect()
}

/// Whether an own agent holds a `live_translate` that can't be turned off
/// from here: one with no `id`, or with `params` this build couldn't read.
/// [`own_live_translate`] skips it, so it would run unseen.
fn own_live_translate_out_of_reach(room: &RoomTools) -> bool {
    room.agents.iter().filter(|agent| agent.is_mine).flat_map(|agent| &agent.tools).any(|tool| {
        let live = tool.kind == "live_translate"
            || matches!(tool.params, Some(ToolParams::LiveTranslate { .. }));
        live && !matches!(
            (&tool.params, &tool.id),
            (Some(ToolParams::LiveTranslate { .. }), Some(_))
        )
    })
}

/// What the app does next.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CallTranslationStep {
    /// Read the room's tools (`GET /rooms/{room}/tools`), and answer with
    /// [`CallTranslationWrite::room_read`]: first, again after a duplicate
    /// arm, and again before storing translation off.
    ReadRoom,
    /// Arm `live_translate` in `language` for `agent_id`, replacing
    /// `replaces_tool_id` when it is set, and answer with
    /// [`CallTranslationWrite::armed`]. On `409 ai-consent-required` the app
    /// asks for AI consent its own way, at most once per store, and arms
    /// again if allowed; a refusal is [`CallTranslationArm::AiNotAllowed`].
    Arm {
        /// The own agent.
        agent_id: String,
        /// The voice catalogue code.
        language: String,
        /// An edit of this tool.
        replaces_tool_id: Option<String>,
    },
    /// Turn `tool_id` off and answer with [`CallTranslationWrite::disabled`].
    /// Off means off: a store without a server tool turns off every own
    /// agent's `live_translate` in the room, one step each. A store that
    /// turns it on first turns off every own one with a blank language.
    Disable {
        /// The own agent.
        agent_id: String,
        /// The tool.
        tool_id: String,
    },
    /// The server says what is wanted: keep `listen_language` on the device,
    /// or clear it when `None`. Stored.
    Store {
        /// The device's listening language for the chat.
        listen_language: Option<String>,
    },
    /// The person didn't allow AI: the tool stays off, nothing is written to
    /// the device, and nothing is said.
    AiNotAllowed,
    /// Failed: nothing is written to the device.
    Failed,
}

/// How an arm went.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallTranslationArm {
    /// Armed or edited.
    Armed,
    /// The person was asked to allow AI and said «Not now».
    AiNotAllowed,
    /// Refused or failed.
    Failed(ToolWriteError),
}

/// How turning a tool off went, read from the answer by
/// [`CallTranslationDisable::of`]: the app decides nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallTranslationDisable {
    /// Off.
    Done,
    /// Not known to be off ([`CallTranslationWrite::disabled`]).
    Failed,
}

impl CallTranslationDisable {
    /// The answer to `DELETE …/tools/{tool_id}`: `status` is the HTTP status,
    /// `0` when none came, and `body` what came with it.
    ///
    /// Only `{"status": "applied", "action_log_id": …}` is [`Self::Done`]. The
    /// backend's turn-off is idempotent: a tool already off, unknown, or
    /// another agent's answers `200 applied` as well, so «already gone» needs
    /// no answer of its own. Everything else is [`Self::Failed`]: a `202
    /// awaiting_consent` (not off yet), a status word newer than this build,
    /// any `404` (the backend's is `/errors/not-found` for the agent, never
    /// the tool; a bare one may be a proxy's), a `403`, a `422`, a `5xx`, a
    /// body that can't be read, no answer.
    #[must_use]
    pub fn of(status: u16, body: &str) -> Self {
        match write_result(status, body, None) {
            Ok(ToolWriteStatus::Applied) => Self::Done,
            Ok(ToolWriteStatus::AwaitingConsent | ToolWriteStatus::Other(_)) | Err(_) => {
                Self::Failed
            }
        }
    }
}

/// What a store does once its tools are off.
#[derive(Clone, Debug, PartialEq, Eq)]
enum AfterDisabling {
    Store,
    Arm {
        replaces_tool_id: Option<String>,
    },
    /// Read the room again before storing translation off; `last` on the
    /// second pass.
    CheckOff {
        last: bool,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Phase {
    FirstRead,
    Arming {
        replaces_tool_id: Option<String>,
    },
    /// The arm of a new tool was a duplicate: armed elsewhere meanwhile.
    ReadForDuplicate,
    /// Turning tools off: these are left, as (agent, tool), last first; then
    /// `then`. A failure skips the tool when `best_effort`.
    Disabling {
        left: Vec<(String, String)>,
        then: AfterDisabling,
        best_effort: bool,
    },
    /// Translation off: the room read again, to see that no own tool is
    /// left on. `last` on the second pass.
    ReadToCheckOff {
        last: bool,
    },
    Finished,
}

/// One store of the chat's call translation, step by step.
///
/// Arm answered `tool-duplicate` for a new tool: it was armed elsewhere
/// meanwhile, so the room is read again and that one is edited. Answered
/// `tool-replaced-gone`: the edited one went meanwhile, so a new one is
/// armed. At most [`CallTranslationWrite::MAX_ARMS`] arms per store. The
/// wanted language is trimmed; a blank one with translation on fails.
///
/// Translation off reads the room again once its tools are off, before the
/// store: another device of the person may have armed or edited one
/// meanwhile, and the backend's turn-off answers `200 applied` for the tool
/// it replaced. Any own `live_translate` that read shows is turned off too,
/// and one more read must show none, or the store fails: the device never
/// says off while a tool runs. Two passes at most, never a loop. A failed
/// read, a failed turn-off, or an own `live_translate` these reads show
/// that can't be turned off (no `id`, or `params` this build can't read)
/// fails the store as well.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CallTranslationWrite {
    wanted: CallTranslationTool,
    agent_id: Option<String>,
    phase: Phase,
    arms: u8,
}

impl CallTranslationWrite {
    /// A store's arms at most: the first and two after a duplicate or a gone
    /// tool. iOS has no bound; two refusals in a row mean the room changes
    /// under the person, and a failure says so.
    pub const MAX_ARMS: u8 = 3;

    /// A store of `wanted`. The first step is
    /// [`CallTranslationStep::ReadRoom`]: a failed read is no answer, never
    /// «no tool». `wanted.agent_id` is the own agent the screen is for, if
    /// one was picked; the room's read decides, as
    /// [`CallTranslationTool::read`] says: a pick that isn't one of the
    /// room's own agents, or none, is the first own agent in the room.
    pub fn new(mut wanted: CallTranslationTool) -> (Self, CallTranslationStep) {
        wanted.language = wanted.language.trim().to_owned();
        let write =
            Self { agent_id: wanted.agent_id.clone(), wanted, phase: Phase::FirstRead, arms: 0 };
        (write, CallTranslationStep::ReadRoom)
    }

    /// The room's read, `None` when it failed, and the device's listening
    /// language for the chat.
    pub fn room_read(
        &mut self,
        room: Option<&RoomTools>,
        listen_language: Option<&str>,
    ) -> CallTranslationStep {
        let Some(room) = room else { return self.finish(CallTranslationStep::Failed) };
        match self.phase {
            Phase::FirstRead => {
                let current = CallTranslationTool::read(
                    room,
                    self.wanted.agent_id.as_deref(),
                    listen_language,
                );
                // The read's agent: the named one if it is in the room, else
                // the first own one there.
                self.agent_id.clone_from(&current.agent_id);
                self.first_step(current, room)
            }
            Phase::ReadForDuplicate => {
                // Only the agent this store is for, never another own agent's
                // tool: no fallback here.
                let existing = self
                    .agent_id
                    .as_deref()
                    .and_then(|agent_id| room.agent(agent_id))
                    .filter(|agent| agent.is_mine)
                    .and_then(armed_live_translate);
                match existing {
                    Some((Some(id), _, true)) => self.arm(Some(id)),
                    _ => self.finish(CallTranslationStep::Failed),
                }
            }
            Phase::ReadToCheckOff { last } => {
                if own_live_translate_out_of_reach(room) {
                    // One that can't be turned off may be running.
                    return self.finish(CallTranslationStep::Failed);
                }
                let left = own_live_translate(room, false);
                if left.is_empty() {
                    self.store()
                } else if last {
                    self.finish(CallTranslationStep::Failed)
                } else {
                    self.disable(left, AfterDisabling::CheckOff { last: true }, false)
                }
            }
            Phase::Arming { .. } | Phase::Disabling { .. } | Phase::Finished => {
                self.finish(CallTranslationStep::Failed)
            }
        }
    }

    /// How the arm went.
    pub fn armed(&mut self, arm: CallTranslationArm) -> CallTranslationStep {
        let Phase::Arming { replaces_tool_id } = &self.phase else {
            return self.finish(CallTranslationStep::Failed);
        };
        match arm {
            CallTranslationArm::Armed => self.store(),
            CallTranslationArm::AiNotAllowed => self.finish(CallTranslationStep::AiNotAllowed),
            CallTranslationArm::Failed(ToolWriteError::Duplicate) if replaces_tool_id.is_none() => {
                self.phase = Phase::ReadForDuplicate;
                CallTranslationStep::ReadRoom
            }
            CallTranslationArm::Failed(ToolWriteError::ReplacedGone) => self.arm(None),
            CallTranslationArm::Failed(_) => self.finish(CallTranslationStep::Failed),
        }
    }

    /// How turning the tool off went ([`CallTranslationDisable::of`]): the
    /// next tool to turn off, then what the store does after.
    ///
    /// On [`CallTranslationDisable::Failed`] turning translation off fails
    /// the store and nothing is written to the device: the tools turned off
    /// before stay off, the rest stay armed, so the next read shows the first
    /// of them left on (or translation off if none is left). A retry reads
    /// the room again and turns off what is still armed.
    ///
    /// Turning it on first turns off the own tools with a blank language,
    /// best effort: such a tool can't be seen or removed by the person, so a
    /// failure skips it and the arm or the store goes ahead.
    pub fn disabled(&mut self, result: CallTranslationDisable) -> CallTranslationStep {
        let Phase::Disabling { left, then, best_effort } = &mut self.phase else {
            return self.finish(CallTranslationStep::Failed);
        };
        if result == CallTranslationDisable::Failed && !*best_effort {
            return self.finish(CallTranslationStep::Failed);
        }
        if let Some((agent_id, tool_id)) = left.pop() {
            return CallTranslationStep::Disable { agent_id, tool_id };
        }
        let then = then.clone();
        self.then(then)
    }

    fn first_step(
        &mut self,
        current: CallTranslationTool,
        room: &RoomTools,
    ) -> CallTranslationStep {
        if self.wanted.is_enabled && self.wanted.language.is_empty() {
            // No language to listen in: nothing to arm or keep.
            return self.finish(CallTranslationStep::Failed);
        }
        let wants_tool = self.wanted.is_enabled && self.wanted.translates_if_nobody_does;
        if wants_tool {
            if self.agent_id.is_none() {
                // No own assistant in this chat to arm it for.
                return self.finish(CallTranslationStep::Failed);
            }
            let differs =
                !current.translates_if_nobody_does || current.language != self.wanted.language;
            if differs && !current.is_editable {
                // Re-arming it for everyone would widen whom it is for.
                return self.finish(CallTranslationStep::Failed);
            }
            // An own tool with a blank language translates into nothing, yet
            // would count toward the cap: it goes in the same store, first,
            // best effort. The backend refuses to arm one today (the voice
            // language allow-list); this cleans up any it ever holds.
            let then = if differs {
                AfterDisabling::Arm { replaces_tool_id: current.tool_id }
            } else {
                AfterDisabling::Store
            };
            return self.disable(own_live_translate(room, true), then, true);
        }
        // Off means off: every own agent's `live_translate` in the room goes,
        // a blank one included, in room order; then the room is read again.
        self.disable(
            own_live_translate(room, false),
            AfterDisabling::CheckOff { last: false },
            false,
        )
    }

    /// Turn off `tools`, in order, then do `then`; a failure skips the tool
    /// when `best_effort`.
    fn disable(
        &mut self,
        mut tools: Vec<(String, String)>,
        then: AfterDisabling,
        best_effort: bool,
    ) -> CallTranslationStep {
        tools.reverse();
        match tools.pop() {
            Some((agent_id, tool_id)) => {
                self.phase = Phase::Disabling { left: tools, then, best_effort };
                CallTranslationStep::Disable { agent_id, tool_id }
            }
            None => self.then(then),
        }
    }

    /// What follows once the tools are off.
    fn then(&mut self, then: AfterDisabling) -> CallTranslationStep {
        match then {
            AfterDisabling::Store => self.store(),
            AfterDisabling::Arm { replaces_tool_id } => self.arm(replaces_tool_id),
            AfterDisabling::CheckOff { last } => {
                self.phase = Phase::ReadToCheckOff { last };
                CallTranslationStep::ReadRoom
            }
        }
    }

    fn arm(&mut self, replaces_tool_id: Option<String>) -> CallTranslationStep {
        let Some(agent_id) = self.agent_id.clone() else {
            return self.finish(CallTranslationStep::Failed);
        };
        if self.arms >= Self::MAX_ARMS {
            return self.finish(CallTranslationStep::Failed);
        }
        self.arms += 1;
        self.phase = Phase::Arming { replaces_tool_id: replaces_tool_id.clone() };
        CallTranslationStep::Arm {
            agent_id,
            language: self.wanted.language.clone(),
            replaces_tool_id,
        }
    }

    fn store(&mut self) -> CallTranslationStep {
        let listen_language = self.wanted.is_enabled.then(|| self.wanted.language.clone());
        self.finish(CallTranslationStep::Store { listen_language })
    }

    fn finish(&mut self, step: CallTranslationStep) -> CallTranslationStep {
        self.phase = Phase::Finished;
        step
    }
}
