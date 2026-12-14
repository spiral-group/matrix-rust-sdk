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

//! A tool's row in the chat's tools (W6 § 4.1), before it is words, and what
//! a tap on it opens.

use super::{
    AudienceScope, ToolKind, ToolMoment, ToolParams,
    event::ToolLabel,
    form::{NotEditable, not_editable},
    model::RoomTool,
};

/// The line under a tool's title.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ToolRowSubtitle {
    /// «Every message · for everyone»; a half this build doesn't know, or may
    /// not say, is left out.
    Runs {
        /// When it runs, by the kind on an own row, by the trigger on
        /// another's.
        moment: Option<ToolMoment>,
        /// Whom for; only on an own row: another's audience is private.
        audience: Option<AudienceScope>,
    },
    /// What it does, as `Runs`, and that it can't be changed here: the form
    /// can't say it (a trigger of the other moment, a call tool for some
    /// speakers only), so it only turns off. `moment` is the trigger's: what
    /// the tool really does.
    RunsNotEditable {
        /// When it runs, by its trigger.
        moment: Option<ToolMoment>,
        /// Whom for.
        audience: AudienceScope,
    },
    /// «Update Spiral»: the trigger or the scope is newer than this build or
    /// can't be read.
    NeedsUpdate,
    /// The tool is on but can't fire for this agent here.
    Unavailable,
}

/// A tool's row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolRow {
    /// Its title.
    pub title: ToolLabel,
    /// Its subtitle; none for another's tool of a trigger newer than this
    /// build.
    pub subtitle: Option<ToolRowSubtitle>,
}

impl ToolRow {
    /// The row of a tool of one of the person's own agents. `available` is
    /// the agent's catalogue's `available_tool_kinds`, `None` while it isn't
    /// read: a catalogue not read never makes a row unavailable. A tool
    /// without its id, params or trigger reads as another's.
    pub fn own(tool: &RoomTool, available: Option<&[String]>) -> Self {
        let (Some(_), Some(params), Some(trigger)) = (&tool.id, &tool.params, &tool.trigger) else {
            return Self::others(tool);
        };
        let subtitle = match trigger.scope() {
            _ if !can_fire(&tool.kind, available) => ToolRowSubtitle::Unavailable,
            Some(scope) if not_editable(params, trigger) == Some(NotEditable::NotHere) => {
                ToolRowSubtitle::RunsNotEditable {
                    moment: trigger.moment(),
                    audience: scope.clone(),
                }
            }
            Some(scope) if scope.is_known() => ToolRowSubtitle::Runs {
                moment: params.kind().map(ToolKind::moment),
                audience: Some(scope.clone()),
            },
            _ => ToolRowSubtitle::NeedsUpdate,
        };
        Self { title: own_label(params), subtitle: Some(subtitle) }
    }

    /// The row of somebody else's tool, by the public fields only.
    pub fn others(tool: &RoomTool) -> Self {
        Self {
            title: ToolLabel::public(&tool.kind, tool.target_language.as_deref()),
            subtitle: ToolMoment::from_wire(&tool.trigger_kind)
                .map(|moment| ToolRowSubtitle::Runs { moment: Some(moment), audience: None }),
        }
    }
}

/// The title in the owner's list: `translate` and `live_translate` with the
/// language, `rephrase` with its instruction; `custom`'s isn't shown.
pub fn own_label(params: &ToolParams) -> ToolLabel {
    let label = |language: Option<&String>, instruction: Option<&String>| ToolLabel {
        kind: params.wire_kind().to_owned(),
        language: language.cloned(),
        instruction: instruction.cloned(),
    };
    match params {
        ToolParams::Translate { target_language: language }
        | ToolParams::LiveTranslate { language } => label(Some(language), None),
        ToolParams::Rephrase { instruction } => label(None, Some(instruction)),
        _ => label(None, None),
    }
}

/// What a tap on a tool's row opens.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ToolTap {
    /// The arm form, to edit.
    EditForm {
        /// The tool's kind.
        kind: ToolKind,
    },
    /// The call translation's own screen.
    CallTranslation,
    /// Editing would arm it again, which the server refuses: only off.
    UnavailableDialog,
    /// An edit would overwrite what the person never saw: «Update Spiral»,
    /// Cancel or Turn off.
    NeedsUpdateDialog,
    /// The form can't say this tool (a trigger of the other moment, a call
    /// tool for some speakers only) and no update would: «Can't be changed
    /// here», Cancel or Turn off.
    NotEditableHereDialog,
    /// The read-only page, from the public fields.
    Detail,
}

impl ToolTap {
    /// What a tap on `tool`'s row opens. `is_mine` is the read's word, which
    /// alone decides, never the owner's MXID: a company's agent has none.
    /// `available` as for [`ToolRow::own`]. Unavailable wins over needs
    /// update, which wins over not editable here.
    pub fn of(tool: &RoomTool, is_mine: bool, available: Option<&[String]>) -> Self {
        let (true, Some(_), Some(params), Some(trigger)) =
            (is_mine, &tool.id, &tool.params, &tool.trigger)
        else {
            return Self::Detail;
        };
        if !can_fire(&tool.kind, available) {
            return Self::UnavailableDialog;
        }
        match (ToolKind::from_wire(&tool.kind), not_editable(params, trigger)) {
            (None, _) | (_, Some(NotEditable::NeedsUpdate)) => Self::NeedsUpdateDialog,
            (_, Some(NotEditable::NotHere)) => Self::NotEditableHereDialog,
            (Some(ToolKind::LiveTranslate), None) => Self::CallTranslation,
            (Some(kind), None) => Self::EditForm { kind },
        }
    }
}

fn can_fire(kind: &str, available: Option<&[String]>) -> bool {
    available.is_none_or(|available| available.iter().any(|wire| wire == kind))
}
