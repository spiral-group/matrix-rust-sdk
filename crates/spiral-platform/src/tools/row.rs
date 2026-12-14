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

//! The gray row a tools event leaves in the timeline (W6 § 8.1), before it is
//! words: the kinds of line, never their text. It comes from what the event
//! says it changed; snapshots are never compared.
//!
//! The agent's name is the app's: the sender's disambiguated name. A line
//! that is the reader's own doing says «You» and names no agent.

use super::event::{
    ToolChange, ToolChangeAction, ToolChangeActor, ToolLabel, ToolsEvent, ToolsTimelineEvent,
    is_own_word,
};

/// One line of a row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ToolsRowLine {
    /// «turned on».
    TurnedOn {
        /// «You turned on …».
        by_you: bool,
        /// The tool.
        tool: ToolLabel,
    },
    /// «turned off», by the owner.
    TurnedOff {
        /// «You turned off …».
        by_you: bool,
        /// The tool.
        tool: ToolLabel,
    },
    /// «turned off» by the system: never «You».
    TurnedOffBySystem {
        /// The tool.
        tool: ToolLabel,
    },
    /// An edit from one known language to another.
    LanguageChanged {
        /// «You changed …».
        by_you: bool,
        /// The language before.
        from: String,
        /// The language now.
        to: String,
    },
    /// Any other edit.
    Changed {
        /// «You changed …».
        by_you: bool,
        /// The tool.
        tool: ToolLabel,
    },
    /// An event that doesn't say what it changed: all the agent's tools now;
    /// none is «turned all tools off».
    Snapshot {
        /// The tools on now.
        tools: Vec<ToolLabel>,
    },
    /// A state event that can't be read (A11): «updated its tools».
    Updated,
}

/// A gray row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolsRow {
    /// Drawn one under the other.
    pub lines: Vec<ToolsRowLine>,
    /// All of it is the reader's own doing, echoed by their agent: it isn't
    /// news from someone else, so it opens no «New» and isn't counted.
    pub is_by_you: bool,
}

impl ToolsRow {
    /// The row of a `com.spiral.tools` state event. `None` when it changed
    /// nothing, and when it isn't one of this server's agents speaking for
    /// itself: a forged «turned on Record calls» would mislead people about
    /// being recorded.
    ///
    /// A state event of such an agent that can't be read, the raw JSON
    /// missing, redacted, without a readable list of tools, or nested too
    /// deep, is [`ToolsRowLine::Updated`] (A11).
    ///
    /// `sender` and `state_key` are the timeline item's; `raw_json` its
    /// original JSON, if at hand.
    pub fn of_state(
        raw_json: Option<&str>,
        sender: &str,
        state_key: &str,
        own_user_id: &str,
    ) -> Option<Self> {
        if !is_own_word(sender, Some(state_key), own_user_id) {
            return None;
        }
        match tools_event(raw_json, false, own_user_id) {
            Some(event) => row(&event, sender, own_user_id),
            None => Some(Self { lines: vec![ToolsRowLine::Updated], is_by_you: false }),
        }
    }

    /// The row of the `com.spiral.tools.changed` fallback. `None` when it
    /// isn't one from an agent of this server, when it can't be read, and
    /// when it changed nothing.
    pub fn of_fallback(raw_json: Option<&str>, sender: &str, own_user_id: &str) -> Option<Self> {
        let event = tools_event(raw_json, true, own_user_id)?;
        row(&event, sender, own_user_id)
    }
}

/// The tools event `raw_json` is, if it is the state event or the fallback
/// as `is_fallback` says.
fn tools_event(raw_json: Option<&str>, is_fallback: bool, own_user_id: &str) -> Option<ToolsEvent> {
    match ToolsTimelineEvent::parse(raw_json?, own_user_id)? {
        ToolsTimelineEvent::Tools(event) if event.is_fallback == is_fallback => Some(event),
        _ => None,
    }
}

fn row(event: &ToolsEvent, sender: &str, own_user_id: &str) -> Option<ToolsRow> {
    let Some(changes) = &event.changes else {
        let tools = event.tools.iter().map(|tool| tool.label()).collect();
        return Some(ToolsRow { lines: vec![ToolsRowLine::Snapshot { tools }], is_by_you: false });
    };
    if changes.is_empty() {
        return None;
    }
    // `by` counts only from the agent that sent the event: the parse let in
    // only this server's agents speaking for themselves.
    let is_own_agent = event.owner_user_id == own_user_id && event.agent_user_id == sender;
    let is_owners = |change: &ToolChange| change.actor == ToolChangeActor::Owner;
    Some(ToolsRow {
        lines: changes
            .iter()
            .map(|change| line(change, is_own_agent && is_owners(change)))
            .collect(),
        is_by_you: is_own_agent && changes.iter().all(is_owners),
    })
}

fn line(change: &ToolChange, by_you: bool) -> ToolsRowLine {
    let tool = change.tool.label();
    match (&change.action, change.actor) {
        (ToolChangeAction::Armed, _) => ToolsRowLine::TurnedOn { by_you, tool },
        (ToolChangeAction::Disabled, ToolChangeActor::Owner) => {
            ToolsRowLine::TurnedOff { by_you, tool }
        }
        (ToolChangeAction::Disabled, ToolChangeActor::System) => {
            ToolsRowLine::TurnedOffBySystem { tool }
        }
        (ToolChangeAction::Edited { previous }, _) => {
            match (&previous.target_language, &change.tool.target_language) {
                (Some(from), Some(to)) if from != to => {
                    ToolsRowLine::LanguageChanged { by_you, from: from.clone(), to: to.clone() }
                }
                _ => ToolsRowLine::Changed { by_you, tool },
            }
        }
    }
}
