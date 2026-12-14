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

//! Whom a write pushes: «your move» (W9 § 3.3 step 7, § 3.5; D16; decision
//! 235), decided once for both apps.
//!
//! The post suggests (`summary.notify_users`); the client decides. An
//! action's `m.mentions` is what pushes, and it pushes in the reader's name,
//! so a name is mentioned only when it is one of the room's joined people (as
//! the app gives them), not the writer, not already pinged and silent since
//! (the fold's `awaiting`, and the writer's own writes still on the way), at
//! most [`MAX_MENTION_BYTES`] long, once, and among the first
//! [`MAX_MENTIONS`]: past either bound every reader takes the mentions as
//! none (D16).
//!
//! A write made with no recent touch ([`crate::Touches::is_recent`]) still
//! goes: a game answers for the reader, and «your move» must still reach the
//! mover. Its `notify_users` keeps only the senders of the moves it answers,
//! and a `ping` left naming nobody goes as a `badge` (`none`, any other value
//! and no `notify` stay as they are). With no move of the writer's known,
//! every move so far is answered (decision 235).
//!
//! Mentions do not depend on `notify`: a `badge` or `none` that names people
//! in `notify_users` still mentions them, as the iOS app has always done.
//!
//! The summary goes out equal to the one given, as JSON; its keys are
//! sorted.

use std::collections::HashSet;

use crate::{
    action::Action,
    json::{Json, Members, Numbers, Style},
    limits::{MAX_MENTION_BYTES, MAX_MENTIONS},
    reader::PostReader,
    summary::is_summary,
    write::WriteRefusal,
};

/// What a write of the client's own claims while it is on its way: whom it
/// mentioned and which moves it answered. The app keeps it with the write
/// until the write's own event is back, and hands it back to every
/// [`PostReader::write_summary`] meanwhile.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WriteClaims {
    /// Whom the write's action mentions.
    pub mentions: Vec<String>,
    /// The event IDs of the moves the write answers: every action of
    /// somebody else's the fold kept after the writer's newest one that no
    /// write on the way answered, when the write was made. Each move is
    /// claimed by one write at most, so all the writes on the way together
    /// claim no more than the post keeps.
    pub answers: Vec<String>,
}

/// A write's summary as it goes out, and what the write claims.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriteSummary {
    /// The summary, compact JSON, as the action carries it: the one given,
    /// equal as JSON with its keys sorted, unless an untouched write narrowed
    /// it. `None` without one.
    pub summary_json: Option<String>,
    /// Whom the action mentions, and the moves it answers.
    pub claims: WriteClaims,
}

impl PostReader {
    /// Whom a write by `own_user` pushes, and its summary as it goes out.
    ///
    /// `summary_json` is the post's suggestion as it wrote it; `touched`
    /// whether the reader touched the post just now
    /// ([`crate::Touches::is_recent`]); `joined` the room's joined people as
    /// the app counts them; `pending` the claims of `own_user`'s writes still
    /// on the way.
    ///
    /// Refused as [`crate::build_action`] refuses it: a summary that is not
    /// a JSON object, nests deeper than a reader keeps, or breaks the number
    /// rule.
    pub fn write_summary(
        &mut self,
        own_user: &str,
        summary_json: Option<&str>,
        touched: bool,
        joined: &[String],
        pending: &[WriteClaims],
    ) -> Result<WriteSummary, WriteRefusal> {
        let mut summary = match summary_json {
            None => None,
            Some(text) => Some(
                Json::parse(text, Numbers::AsWritten)
                    .filter(|summary| summary.holds_only_safe_integers() && is_summary(summary))
                    .ok_or(WriteRefusal::NotASummary)?,
            ),
        };

        // The moves after this user's newest that no write on the way
        // answers yet: what this write answers, and, untouched, whose
        // senders it may ping. Each write claims only its own, so all the
        // writes on the way together claim no more than the post keeps.
        let answered: HashSet<&str> =
            pending.iter().flat_map(|claims| &claims.answers).map(String::as_str).collect();
        let unanswered: Vec<&Action> = self
            .actions_after(own_user)
            .into_iter()
            .filter(|action| !answered.contains(action.event_id()))
            .collect();
        let answers: Vec<String> =
            unanswered.iter().map(|action| action.event_id().to_owned()).collect();
        if !touched && let Some(Json::Object(members)) = &mut summary {
            let movers: HashSet<&str> = unanswered.iter().map(|action| action.sender()).collect();
            narrow_to_movers(members, &movers);
        }

        let named = summary.as_ref().map_or_else(Vec::new, notify_users);
        let joined: HashSet<&str> = joined.iter().map(String::as_str).collect();
        let awaiting = &self.outcome().awaiting;
        let pinged: HashSet<&str> =
            pending.iter().flat_map(|claims| &claims.mentions).map(String::as_str).collect();
        let mut seen = HashSet::new();
        let mentions: Vec<String> = named
            .into_iter()
            .filter(|user| {
                joined.contains(user.as_str())
                    && user != own_user
                    && !awaiting.contains(user)
                    && !pinged.contains(user.as_str())
                    && user.len() <= MAX_MENTION_BYTES
                    && seen.insert(user.clone())
            })
            .take(MAX_MENTIONS)
            .collect();

        Ok(WriteSummary {
            summary_json: summary.map(|summary| summary.encode(Style::Content)),
            claims: WriteClaims { mentions, answers },
        })
    }
}

/// A summary's `notify_users` as every reader reads it: a list of strings,
/// else nobody.
fn notify_users(summary: &Json) -> Vec<String> {
    summary
        .as_object()
        .and_then(|members| members.get("notify_users"))
        .and_then(Json::as_strings)
        .unwrap_or_default()
}

/// Keep in `notify_users` only the movers, in order; left with nobody, the
/// member goes and a `ping` becomes a `badge`.
fn narrow_to_movers(summary: &mut Members, movers: &HashSet<&str>) {
    let kept: Vec<Json> = summary
        .get("notify_users")
        .and_then(Json::as_strings)
        .unwrap_or_default()
        .into_iter()
        .filter(|user| movers.contains(user.as_str()))
        .map(Json::String)
        .collect();
    if kept.is_empty() {
        summary.remove("notify_users");
        if summary.get("notify").and_then(Json::as_str) == Some("ping") {
            summary.insert("notify".to_owned(), Json::String("badge".to_owned()));
        }
    } else {
        summary.insert("notify_users".to_owned(), Json::Array(kept));
    }
}
