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

//! The arm form (W6 § 4.4): what it holds, when it may be sent, what it sends,
//! and the form of a tool being edited.

use unicode_segmentation::UnicodeSegmentation;

use super::{AudienceScope, ToolKind, ToolMoment, ToolParams, TriggerKind};

/// The choices of «Who», in display order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FormScope {
    /// Everyone.
    Anyone,
    /// Everyone but me.
    NonSelfNonOwner,
    /// Only me.
    OwnerOnly,
    /// Chosen people.
    SpecificSenders,
    /// Everyone but chosen people.
    EveryoneExcept,
}

impl FormScope {
    /// Every choice, in order.
    pub const ALL: [Self; 5] = [
        Self::Anyone,
        Self::NonSelfNonOwner,
        Self::OwnerOnly,
        Self::SpecificSenders,
        Self::EveryoneExcept,
    ];

    /// Whether it takes people.
    pub fn needs_members(self) -> bool {
        matches!(self, Self::SpecificSenders | Self::EveryoneExcept)
    }

    /// The choices offered while `current` is chosen: «Everyone except» only
    /// while it is the chosen one, so that editing a tool that has it can keep
    /// it.
    pub fn offered(current: Self) -> Vec<Self> {
        Self::ALL
            .into_iter()
            .filter(|scope| *scope != Self::EveryoneExcept || current == Self::EveryoneExcept)
            .collect()
    }
}

/// What the arm form holds. The members outlive a change of scope.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolForm {
    /// The tool's kind.
    pub kind: ToolKind,
    /// `translate`'s and `live_translate`'s catalogue code, as chosen.
    pub language: String,
    /// `rephrase`'s and `custom`'s, as typed.
    pub instruction: String,
    /// «Who».
    pub scope: FormScope,
    /// The people of a member scope, in the order chosen.
    pub members: Vec<String>,
}

impl ToolForm {
    /// The fewest characters an instruction may have, as a person counts
    /// them: one emoji is one.
    pub const MIN_INSTRUCTION_CHARACTERS: usize = 2;

    /// A new tool's form: no language, no instruction, everyone.
    pub fn new(kind: ToolKind) -> Self {
        Self {
            kind,
            language: String::new(),
            instruction: String::new(),
            scope: FormScope::Anyone,
            members: Vec::new(),
        }
    }

    /// The form of an armed tool, seeded from its params and trigger. `None`
    /// when its kind, trigger or scope is newer than this build or can't be
    /// read (A1), or the form can't say it: a trigger of the other moment, or
    /// a call tool for some speakers only (the form sends a call tool for
    /// everyone). Saving would write what the person never saw, widened, so
    /// such a tool is not editable: it only turns off.
    pub fn for_edit(params: &ToolParams, trigger: &TriggerKind) -> Option<Self> {
        let kind = params.kind()?;
        if trigger.moment() != Some(kind.moment()) {
            return None;
        }
        let scope = match trigger.scope()? {
            AudienceScope::Anyone => FormScope::Anyone,
            AudienceScope::NonSelfNonOwner => FormScope::NonSelfNonOwner,
            AudienceScope::OwnerOnly => FormScope::OwnerOnly,
            AudienceScope::SpecificSenders { .. } => FormScope::SpecificSenders,
            AudienceScope::EveryoneExcept { .. } => FormScope::EveryoneExcept,
            AudienceScope::Unknown { .. } => return None,
        };
        let language = match params {
            ToolParams::Translate { target_language: language }
            | ToolParams::LiveTranslate { language } => language.clone(),
            _ => String::new(),
        };
        let instruction = match params {
            ToolParams::Rephrase { instruction } | ToolParams::Custom { instruction } => {
                instruction.clone()
            }
            _ => String::new(),
        };
        let members = trigger.scope().map(|scope| scope.members().to_vec()).unwrap_or_default();
        let form = Self { kind, language, instruction, scope, members };
        (form.chooses_scope() || form.scope == FormScope::Anyone).then_some(form)
    }

    /// Whether «Who» is asked: a call tool takes every call.
    pub fn chooses_scope(&self) -> bool {
        self.kind.moment() == ToolMoment::Messages
    }

    /// Whether «Turn on» or «Save» is enabled: not while a write is out; a
    /// member scope with people; a language that isn't blank; an instruction
    /// of at least two characters once trimmed. No maximum: the server's.
    pub fn can_submit(&self, is_submitting: bool) -> bool {
        let has_members =
            !self.chooses_scope() || !self.scope.needs_members() || !self.members.is_empty();
        let has_text = if self.kind.needs_language() {
            !self.language.trim().is_empty()
        } else if self.kind.needs_instruction() {
            self.instruction.trim().graphemes(true).take(Self::MIN_INSTRUCTION_CHARACTERS).count()
                == Self::MIN_INSTRUCTION_CHARACTERS
        } else {
            true
        };
        !is_submitting && has_members && has_text
    }

    /// What it sends as `params`: language and instruction trimmed.
    pub fn params(&self) -> ToolParams {
        let language = self.language.trim().to_owned();
        let instruction = self.instruction.trim().to_owned();
        match self.kind {
            ToolKind::Translate => ToolParams::Translate { target_language: language },
            ToolKind::Simplify => ToolParams::Simplify,
            ToolKind::Correct => ToolParams::Correct,
            ToolKind::Rephrase => ToolParams::Rephrase { instruction },
            ToolKind::Summarize => ToolParams::Summarize,
            ToolKind::Custom => ToolParams::Custom { instruction },
            ToolKind::LiveTranslate => ToolParams::LiveTranslate { language },
            ToolKind::CallSummary => ToolParams::CallSummary,
            ToolKind::CallRecording => ToolParams::CallRecording,
        }
    }

    /// What it sends as `trigger`: a call tool's is `anyone`, whatever the
    /// form holds.
    pub fn trigger(&self) -> TriggerKind {
        if !self.chooses_scope() {
            return TriggerKind::OnVoiceCall { speaker_scope: AudienceScope::Anyone };
        }
        let members = self.members.clone();
        TriggerKind::OnMessage {
            sender_scope: match self.scope {
                FormScope::Anyone => AudienceScope::Anyone,
                FormScope::NonSelfNonOwner => AudienceScope::NonSelfNonOwner,
                FormScope::OwnerOnly => AudienceScope::OwnerOnly,
                FormScope::SpecificSenders => AudienceScope::SpecificSenders { members },
                FormScope::EveryoneExcept => AudienceScope::EveryoneExcept { members },
            },
        }
    }
}

/// Whether an armed tool may be edited here: its form can be seeded
/// ([`ToolForm::for_edit`]).
pub fn is_editable(params: &ToolParams, trigger: &TriggerKind) -> bool {
    ToolForm::for_edit(params, trigger).is_some()
}

/// Why an armed tool can't be edited here.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NotEditable {
    /// Its kind, trigger or scope is newer than this build or can't be read:
    /// «Update Spiral».
    NeedsUpdate,
    /// All of it is known, but the form can't say it: a trigger of the other
    /// moment, or a call tool for some speakers only. No update helps; only
    /// the API makes such a tool.
    NotHere,
}

/// Why an armed tool can't be edited here; `None` when it can.
pub fn not_editable(params: &ToolParams, trigger: &TriggerKind) -> Option<NotEditable> {
    if is_editable(params, trigger) {
        return None;
    }
    let known = params.kind().is_some()
        && trigger.moment().is_some()
        && trigger.scope().is_some_and(AudienceScope::is_known);
    Some(if known { NotEditable::NotHere } else { NotEditable::NeedsUpdate })
}
