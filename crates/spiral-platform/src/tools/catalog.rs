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

//! An agent's catalogue in a room, `GET
//! /agents/{id}/rooms/{room}/tools/catalog` (W6 § 2.3), and the kinds a screen
//! offers from it.
//!
//! The app never works out where a tool can fire: it reads
//! `available_tool_kinds`. The forms are typed by hand, so the schemas aren't
//! read.

use serde_json::Value;

use super::{ToolKind, ToolMoment, parse_object, string};

/// A language a translation may take.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogLanguage {
    /// Sent back byte for byte (`zh-Hans`, `pt-BR`).
    pub code: String,
    /// English, for a phone that has no name for the code.
    pub display_name: String,
}

/// The catalogue.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolsCatalog {
    /// What `available_tool_kinds` says, as the wire has it: a kind newer
    /// than this build is offered to nobody, but a tool of it can be on.
    pub available_tool_kinds: Vec<String>,
    /// What `translate` may translate into.
    pub text_languages: Vec<CatalogLanguage>,
    /// What `live_translate` may.
    pub voice_languages: Vec<CatalogLanguage>,
    /// The kinds whose arm needs the person's AI consent
    /// (`tool_kinds[].needs_ai_consent`; every kind today), as the wire has
    /// them.
    pub ai_consent_kinds: Vec<String>,
}

impl ToolsCatalog {
    /// Read the catalogue's body. `None` if it isn't one. A language or a
    /// kind entry that can't be read is left out.
    pub fn parse(body: &str) -> Option<Self> {
        let root = parse_object(body)?;
        let languages = |key| -> Option<Vec<CatalogLanguage>> {
            let list = root.get(key)?.as_array()?;
            Some(
                list.iter()
                    .filter_map(Value::as_object)
                    .filter_map(|language| {
                        Some(CatalogLanguage {
                            code: string(language, "code")?.to_owned(),
                            display_name: string(language, "display_name")
                                .unwrap_or_default()
                                .to_owned(),
                        })
                    })
                    .collect(),
            )
        };
        let available_tool_kinds = root
            .get("available_tool_kinds")?
            .as_array()?
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect();
        let ai_consent_kinds = root
            .get("tool_kinds")
            .and_then(Value::as_array)
            .map(|kinds| {
                kinds
                    .iter()
                    .filter_map(Value::as_object)
                    .filter(|kind| {
                        kind.get("needs_ai_consent").and_then(Value::as_bool) == Some(true)
                    })
                    .filter_map(|kind| string(kind, "kind").map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();
        Some(Self {
            available_tool_kinds,
            text_languages: languages("text_translation_languages")?,
            voice_languages: languages("voice_translation_languages")?,
            ai_consent_kinds,
        })
    }

    /// Whether a tool of this kind can fire for this agent here.
    pub fn can_fire(&self, wire_kind: &str) -> bool {
        self.available_tool_kinds.iter().any(|kind| kind == wire_kind)
    }

    /// Whether arming `kind` asks for the person's AI consent first, while it
    /// is off. A kind the catalogue doesn't name is decided by the arm's own
    /// `409 /errors/ai-consent-required`.
    pub fn needs_ai_consent(&self, kind: ToolKind) -> bool {
        self.ai_consent_kinds.iter().any(|wire| wire == kind.wire())
    }

    /// The languages a form of `kind` chooses from; empty for a kind without.
    pub fn languages(&self, kind: ToolKind) -> &[CatalogLanguage] {
        match kind {
            ToolKind::Translate => &self.text_languages,
            ToolKind::LiveTranslate => &self.voice_languages,
            _ => &[],
        }
    }

    /// What the app offers.
    pub fn offer(&self) -> ToolOffer {
        ToolOffer::of(&self.available_tool_kinds)
    }
}

/// The kinds offered, in this build's order, not the response's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolOffer {
    /// Every kind offered.
    pub kinds: Vec<ToolKind>,
}

impl ToolOffer {
    /// The rows under an own agent without tools.
    pub const QUICK_COUNT: usize = 2;

    /// The kinds of `available_tool_kinds` this build knows, in its order.
    pub fn of(available_tool_kinds: &[String]) -> Self {
        let kinds = ToolKind::ALL
            .into_iter()
            .filter(|kind| available_tool_kinds.iter().any(|wire| wire == kind.wire()))
            .collect();
        Self { kinds }
    }

    /// The section of the kinds that act on messages.
    pub fn text(&self) -> Vec<ToolKind> {
        self.of_moment(ToolMoment::Messages)
    }

    /// The section of the call kinds.
    pub fn calls(&self) -> Vec<ToolKind> {
        self.of_moment(ToolMoment::Calls)
    }

    /// The quick rows: translation, the reason most people come, and a
    /// call's summary lead when offered; the rest follow in order; two at
    /// most.
    pub fn quick(&self) -> Vec<ToolKind> {
        let leading: Vec<_> = [ToolKind::Translate, ToolKind::CallSummary]
            .into_iter()
            .filter(|kind| self.kinds.contains(kind))
            .collect();
        let rest = self.kinds.iter().copied().filter(|kind| !leading.contains(kind));
        leading.iter().copied().chain(rest).take(Self::QUICK_COUNT).collect()
    }

    /// Whether «All tools» follows the quick rows.
    pub fn has_more_than_quick(&self) -> bool {
        self.kinds.len() > self.quick().len()
    }

    fn of_moment(&self, moment: ToolMoment) -> Vec<ToolKind> {
        self.kinds.iter().copied().filter(|kind| kind.moment() == moment).collect()
    }
}
