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

//! «Your move»: the push an action that mentions its receiver makes (W9
//! § 4.9), and the room list's line of an action.

use crate::{
    action::{action_and_post, action_members},
    json::{Json, Numbers},
    summary::Summary,
};

/// Why an action pings: its `summary.notify_kind`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NotifyKind {
    /// It is the receiver's turn. Also what an unknown or missing kind is.
    Turn,
    /// The receiver was challenged.
    Challenge,
    /// A record was set.
    Record,
    /// A game ended.
    Result,
    /// The receiver was mentioned: the line alone says why.
    Mention,
}

impl NotifyKind {
    fn read(kind: Option<&str>) -> Self {
        match kind {
            Some("challenge") => Self::Challenge,
            Some("record") => Self::Record,
            Some("result") => Self::Result,
            Some("mention") => Self::Mention,
            _ => Self::Turn,
        }
    }
}

/// What a push for an action shows, and where its tap leads.
#[derive(Clone, Debug, PartialEq)]
pub struct ActionNotification {
    /// Why it pings.
    pub kind: NotifyKind,
    /// The post the action is of: what a tap opens.
    pub post_event_id: String,
    summary: Option<Summary>,
}

impl ActionNotification {
    /// The summary's line for a reader of `language`, cleaned and cut as a
    /// card shows it, but a line written for the empty language first (W9
    /// § 4.9), trimmed before it is cut; `None` if there is none, or only
    /// white space.
    #[must_use]
    pub fn line(&self, language: &str) -> Option<String> {
        self.summary.as_ref()?.push_line(language)
    }
}

/// The push of an action for `receiver_id`: only an event every reader takes
/// as an action of the post it names ([`crate::parse_action`]: a reference,
/// a `seq` in bounds, the number rule, the size), and only one whose
/// `m.mentions` names the receiver (D16 bounds it). An event the post would
/// show nothing of pings nobody (decided with iOS 2026-12-03).
///
/// Known limit: it reads one event and nothing else, so it can't tell an
/// action the fold drops (D18: an earlier action claimed its `seq`), which
/// takes the other actions, and a notification service holds none. A
/// same-`seq` action that loses can still raise one «your move» push. Both
/// apps push this way, so the rule is the same on both phones.
#[must_use]
pub fn action_notification(raw_event: &str, receiver_id: &str) -> Option<ActionNotification> {
    let event = Json::parse(raw_event, Numbers::AsWritten)?;
    let (action, post_event_id) = action_and_post(action_members(&event)?)?;
    if !action.mentions().iter().any(|user| user.as_ref() == receiver_id) {
        return None;
    }
    let summary = action.summary();
    Some(ActionNotification {
        kind: NotifyKind::read(summary.as_ref().and_then(|summary| summary.notify_kind.as_deref())),
        post_event_id: post_event_id.to_owned(),
        summary,
    })
}

/// The room list's line for `raw_event` when it is an action every reader
/// takes as one ([`crate::parse_action`]'s rules: a reference, a `seq` in
/// bounds, the number rule, the size) whose `summary.line` has a non-blank
/// line: the push's pick (a line for the empty language first, then the
/// reader's primary subtag, `en`, the smallest key), skipping blank entries,
/// trimmed, cleaned and cut by [`crate::capped_line`], trimmed again.
///
/// `None` otherwise: the action is then no latest event, and the room keeps
/// its line. Because blank entries are skipped, whether it is `None` doesn't
/// depend on `language`, so the SDK decides the latest event once for every
/// reader. The line is complete as it is, usually naming the mover: it is
/// shown with no sender prefix.
#[must_use]
pub fn room_list_line(raw_event: &str, language: &str) -> Option<String> {
    let event = Json::parse(raw_event, Numbers::AsWritten)?;
    let (action, _) = action_and_post(action_members(&event)?)?;
    action.summary()?.room_list_line(language)
}
