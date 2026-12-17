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

// Spiral (I2, W9 § 7): the state fold of an Interactive Post, for the apps.
//
// The rules are `spiral-app-state`'s, pure and synchronous; the same golden
// vectors run against them in `cargo test` and in each app. Reading the
// events (the relations, the room's live events, the retries, the time) stays
// in the app: it is policy over the room, and no vector covers it. JSON
// travels as strings, as in the other Spiral FFI.
//
// The names carry `App`: `SpiralPostState` is the platform sync's (R1), a
// post of the feed.
//
// What the app hands to `absorb`: every `com.spiral.app.action` of the post
// from its relations and the live feed, and every redacted event of the room
// typed `com.spiral.app.action` or `m.room.encrypted`, decrypted or not
// (`spiral_redaction` says which). `/relations` lists a redacted action in no
// room, so the live feed is the only way a post hears of one.
//
// When the app reads the relations is `next_read`'s (W9 § 6.9; the operator
// 2026-12-07, agreed with Android): the app does the reading and keeps one
// timer, and adds no rule of its own about when to read.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use matrix_sdk_base::latest_event::LatestEventValue;
use spiral_app_state::{
    ActionNotification, Completeness, LOST_WRITE_REDACTION_REASON, NotifyKind, Operation,
    PendingWrite, PostReader, ReadAction, ReadEvent, ReadSchedule, ReadVerdict, Readiness,
    Redaction, ResendRefusal, State, Summary, TokenBucket, Touches, WriteClaims, WriteOutcome,
    WriteRefusal, action_notification, action_post_id, artifact_opens, build_action,
    is_lost_write_redaction, limits, parse_action, redaction, room_list_line,
};

use crate::{
    room::Room,
    spiral_apps::{is_refused_action, room_encryption},
};

/// What one client knows of one post, and what it may write on it.
#[derive(uniffi::Object)]
pub struct SpiralAppPostState {
    reader: Mutex<PostReader>,
    /// Taken after `reader`, never while holding it.
    schedule: Mutex<ReadSchedule>,
    own_user_id: String,
}

impl SpiralAppPostState {
    /// A panic under the lock (none is known: the crate has no `unwrap`, no
    /// indexing, no recursion) poisons it; the reader is taken anyway. Each
    /// event's change drops the cached fold before the next event is read, so
    /// what a panic leaves is a reader that knows a part of a batch and folds
    /// it afresh: the next read brings the rest.
    fn reader(&self) -> MutexGuard<'_, PostReader> {
        self.reader.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[matrix_sdk_ffi_macros::export]
impl SpiralAppPostState {
    /// A reader of the post `post_event_id` that knows nothing yet, for the
    /// user `own_user_id`, who writes on it.
    #[uniffi::constructor]
    pub fn new(post_event_id: String, own_user_id: String) -> Self {
        Self {
            reader: Mutex::new(PostReader::new(post_event_id)),
            schedule: Mutex::new(ReadSchedule::new()),
            own_user_id,
        }
    }

    /// Take raw events, whatever they are, in any order and any number of
    /// times. Whether anything changed, the post becoming cut included
    /// (`SpiralAppPostSnapshot::is_truncated`).
    pub fn absorb(&self, raw_events: Vec<String>) -> bool {
        self.reader().absorb(&raw_events)
    }

    /// The post as everything absorbed folds it, for a reader of `language`
    /// (a BCP 47 tag; its primary subtag picks the summary's line).
    pub fn snapshot(&self, language: String) -> SpiralAppPostSnapshot {
        let mut reader = self.reader();
        let missing_seqs = match reader.completeness() {
            Completeness::Complete => Vec::new(),
            Completeness::Gaps(missing) => missing,
        };
        let is_ready = reader.readiness() == Readiness::Ready;
        let known_count = u32::try_from(reader.known_count()).unwrap_or(u32::MAX);
        let redacted_count = u32::try_from(reader.redacted_count()).unwrap_or(u32::MAX);
        let is_truncated = reader.is_truncated();
        let wants_reading = reader.wants_reading();
        let highest_seq = reader.highest_seq();
        let newest_ts = reader.newest_timestamp();
        let outcome = reader.outcome();
        SpiralAppPostSnapshot {
            state_json: outcome.state.to_json(),
            highest_seq,
            missing_seqs,
            is_ready,
            known_count,
            redacted_count,
            is_truncated,
            wants_reading,
            is_over_budget: outcome.over_budget,
            skipped: outcome.skipped.clone(),
            refused: outcome.refused.clone(),
            awaiting_reply: outcome.awaiting.iter().cloned().collect(),
            newest_ts,
            summary: outcome
                .summary
                .as_ref()
                .map(|summary| SpiralAppPostSummary::of(summary, &language)),
        }
    }

    /// When to read the post's relations: what happened at `now_s` seconds of
    /// the post's one monotonic clock (the one `SpiralPostTouches` are stamped
    /// with, which counts the time the phone sleeps; never the wall clock),
    /// and what the app does now. Each answer replaces the one
    /// before, so the app keeps at most one timer for the post:
    /// - `ReadNow`: cancel the timer, read the relations once, absorb what
    ///   came, then tell `ReadSucceeded`; tell `ReadFailed` if the read failed.
    ///   It comes only when no read is in flight.
    /// - `WakeAt`: at `at_s`, tell `Due`.
    /// - `Idle`: cancel the timer; a read in flight goes on.
    ///
    /// The rules, with the numbers, are the crate's (`ReadSchedule`): a
    /// refresh is up to 5 reads, the next 1 s later while numbers are missing
    /// or the reader wants reading and the known count grows; a post still
    /// partial after a refresh waits 30 s, doubling up to 10 min, before the
    /// next, and a live event's request waits it too; a failed read waits
    /// 2 s, doubling up to 1 min, before the next refresh, and until one read
    /// has succeeded it is read again by itself while a card shows the post;
    /// after a success a failed read keeps the verdict and the next request
    /// reads (the feed's or a live event's after that wait, the person's at
    /// once); one refresh runs and at most one waits; the person's request
    /// reads at once and starts the waits again, and between two reads of a
    /// refresh it makes the next read happen now; while nobody sees the post
    /// (`Hidden`) the feed asks for nothing and a refresh makes no more reads,
    /// and shown again it starts afresh.
    ///
    /// How fresh a post read in full stays is the feed's to say: it isn't
    /// read again until the feed tells `RefreshRequested` (e.g. the post back
    /// in view a minute after its last read), a live event leaves a hole, or
    /// the person asks.
    pub fn next_read(&self, now_s: f64, event: SpiralReadEvent) -> SpiralReadAction {
        let (wants_more, known_count) = {
            let reader = self.reader();
            let wants_more =
                reader.completeness() != Completeness::Complete || reader.wants_reading();
            (wants_more, reader.known_count())
        };
        let event = match event {
            SpiralReadEvent::Shown => ReadEvent::Shown { wants_more },
            SpiralReadEvent::Hidden => ReadEvent::Hidden,
            SpiralReadEvent::RefreshRequested => ReadEvent::Requested,
            SpiralReadEvent::LiveAbsorbed => ReadEvent::Live { wants_more },
            SpiralReadEvent::PersonAsked => ReadEvent::PersonAsked,
            SpiralReadEvent::ReadSucceeded => ReadEvent::ReadSucceeded { wants_more, known_count },
            SpiralReadEvent::ReadFailed => ReadEvent::ReadFailed,
            SpiralReadEvent::Due => ReadEvent::Due,
        };
        let mut schedule = self.schedule.lock().unwrap_or_else(PoisonError::into_inner);
        let (next, action) = schedule.next(now_s, event);
        *schedule = next;
        action.into()
    }

    /// What a card may say of the reads: `NotRead` (loading), `Failed` (every
    /// read failed: the failed card with Retry), `Read` (show the snapshot;
    /// a later failed read doesn't change it and isn't read again by itself).
    pub fn read_verdict(&self) -> SpiralReadVerdict {
        self.schedule.lock().unwrap_or_else(PoisonError::into_inner).verdict().into()
    }

    /// Other people's actions after this user's newest one, in room order:
    /// what a write by this user now answers (W9 § 3.5). Only actions the fold
    /// keeps (D18): one whose `seq` an earlier one spent is neither answered
    /// nor where this user stands.
    pub fn answerable_after_own(&self) -> Vec<SpiralActionRef> {
        let reader = self.reader();
        reader
            .actions_after(&self.own_user_id)
            .into_iter()
            .map(|action| SpiralActionRef {
                event_id: action.event_id().to_owned(),
                sender: action.sender().to_owned(),
            })
            .collect()
    }

    /// Whom a write by this user pushes, and its summary as it goes out (P6,
    /// W9 § 3.3 step 7, § 3.5, D16), decided here once: the app adds no rule
    /// of its own and sends the action with `spiral_build_action(…,
    /// summary_json, mentions)`.
    ///
    /// `summary_json` is the post's suggestion as it wrote it; `touched`
    /// whether the reader touched the post just now
    /// (`SpiralPostTouches::is_recent`); `joined` the room's joined people as
    /// the app counts them (this user is dropped here); `pending` this user's
    /// writes still on the way, with what each claimed.
    ///
    /// A name is mentioned when the summary's `notify_users` (a list of
    /// strings, else nobody, as every reader reads it) names it, it is
    /// joined, it is not this user, nobody pinged it who is still waiting for
    /// it to act, no write on the way mentions it, it is at most 255 bytes,
    /// once, and among the first 50, whatever `notify` says. Untouched,
    /// `notify_users` keeps only the senders of the moves after this user's
    /// newest that no write on the way answers (with no move of this user's
    /// known, every move so far); left with nobody it goes, and a `ping`
    /// goes as a `badge`. The summary otherwise goes out equal to the one
    /// given, as JSON; its keys are sorted.
    ///
    /// Keep `mentions` and `answers` on the write's `SpiralPendingWrite`:
    /// `answers` are only the moves no write on the way answers yet. A
    /// write that leaves without being resent (refused, superseded, gone)
    /// takes its answers with it: a later untouched write may then ping the
    /// same mover again, whose push the lost event already made. Accepted:
    /// rare, and a push to the mover the post named. Likewise a write that
    /// sorts before the move it answered (clock skew between homeservers)
    /// leaves that move after this user's newest, so later untouched writes
    /// may ping its mover again; with one homeserver today it is not fixed.
    ///
    /// Refused as `spiral_build_action` refuses it: a summary that is not a
    /// JSON object, nests deeper than 32 levels or breaks the number rule.
    pub fn write_summary(
        &self,
        summary_json: Option<String>,
        touched: bool,
        joined: Vec<String>,
        pending: Vec<SpiralPendingWrite>,
    ) -> Result<SpiralWriteSummary, SpiralWriteRefusal> {
        let pending = write_claims(pending);
        let written = self.reader().write_summary(
            &self.own_user_id,
            summary_json.as_deref(),
            touched,
            &joined,
            &pending,
        )?;
        Ok(SpiralWriteSummary {
            summary_json: written.summary_json,
            mentions: written.claims.mentions,
            answers: written.claims.answers,
        })
    }

    /// Check a write by this user against everything known and their own
    /// writes still on the way (`pending`, oldest first, each with the `seq`
    /// it was sent with); it is numbered after the highest `seq` known or
    /// pending. Whether the post may be written on at all
    /// (`SpiralAppPostSnapshot::is_ready`, a read that failed) is the app's to
    /// ask first.
    ///
    /// Send the action under the returned `transaction_id`, on the first send
    /// and on every try of the app's own, and keep the ID on the write's
    /// `SpiralPendingWrite`. The write stays pending while the send's tries
    /// run; only a send that still fails takes it back.
    pub fn prepare_write(
        &self,
        op_json: String,
        pending: Vec<SpiralPendingWrite>,
    ) -> Result<SpiralPreparedWrite, SpiralWriteRefusal> {
        let pending = pending_writes(pending)?;
        let write = self.reader().prepare_write(&self.own_user_id, &op_json, &pending)?;
        Ok(SpiralPreparedWrite {
            echo_state_json: write.echo.to_json(),
            seq: write.seq,
            transaction_id: write.transaction_id,
        })
    }

    /// The state with this user's writes still on the way applied, as the fold
    /// will apply them: not one whose `seq` a known action already spent,
    /// which lands after it and is dropped (D18). A redacted action spends
    /// nothing, so a write on its `seq` is applied.
    pub fn echo_state(
        &self,
        pending: Vec<SpiralPendingWrite>,
    ) -> Result<String, SpiralWriteRefusal> {
        let pending = pending_writes(pending)?;
        Ok(self.reader().echo(&self.own_user_id, &pending).to_json())
    }

    /// What becomes of this user's `write` now that its own event `event_id`
    /// is back, from the live feed or a relations read alike. Decided here
    /// whole: the app adds no rule of its own about when a write lost.
    ///
    /// The app's part:
    /// - absorb the event first, ask once per event ID, then let the write go;
    /// - pass `pending`: the user's other writes still on the way, oldest
    ///   first, without this one;
    /// - keep `is_resend` with each pending write for as long as it keeps it;
    /// - on `Resend`, put `write` in the lost write's place among the pending
    ///   writes, redact `redact_event_id` FIRST, then send `content_json`
    ///   exactly as it is (the app builds nothing: no mentions, the summary
    ///   decided here) under `transaction_id`, through
    ///   `Room::send_raw_returning_event_id`, which retries under it; a send
    ///   that still fails is the move that didn't count. Redact first: the
    ///   send's retries can take minutes, and a redaction queued behind them is
    ///   never sent if the post closes meanwhile;
    /// - on `Resend`, `Refused` and `Superseded`, redact `redact_event_id` with
    ///   the reason `spiral_lost_write_redaction_reason()` (no other redaction
    ///   carries it) through the normal send path (`Room::redact`), retry once
    ///   if that send fails, then give up (only that one event can then come
    ///   back, if the action that beat it is redacted later);
    /// - on `Refused`, tell the person their move didn't count.
    ///
    /// Pending writes live in memory only: a write lost before the process
    /// died or the post was opened again is never settled, neither sent again
    /// nor redacted (the accepted limit).
    ///
    /// Lost means another action came first at the write's `seq` in room order
    /// (D18). A member of a lost write is overridden when a later write of
    /// this user (pending with a higher `seq`, or kept after it, from any
    /// device) writes on its path, above it or below it, two `incr` or two
    /// `listAppend` on one path excepted. Every member overridden: superseded.
    /// Otherwise the write is sent again once, at the next `seq`, less its
    /// overridden members, when the whole of it means the same on the new
    /// state: every member writes into the user's own `by.<user>` namespace (a
    /// vote keyed by the voter), or is an `incr` of a number or of nothing or a
    /// `listAppend` to a list or to nothing. A write with anything else on a
    /// shared path is a turn (a chess move sets `at`): refused, never sent in
    /// part, even when that member is overridden; so is a resend that loses
    /// again.
    ///
    /// A resend pings nobody, and the lost event is redacted, so whom the lost
    /// write mentioned had their push but no longer shows in `awaiting_reply`:
    /// accepted, so that no one is pinged twice for one move.
    ///
    /// `Landed` can turn out wrong: an action that beat the write may arrive
    /// after the answer (room order is `origin_server_ts`, then the event ID).
    /// The write is then dropped as D18 drops any, and nothing is sent again
    /// or shown.
    pub fn settle_own_write(
        &self,
        event_id: String,
        write: SpiralPendingWrite,
        pending: Vec<SpiralPendingWrite>,
    ) -> Result<SpiralWriteOutcome, SpiralWriteRefusal> {
        // A resend of the whole operation carries it as the app wrote it, and
        // what the lost write claimed: whom it pinged, which moves it answered.
        let op_json = write.op_json.clone();
        let mentions = write.mentions.clone();
        let answers = write.answers.clone();
        let original = pending_write(write)?;
        let pending = pending_writes(pending)?;
        let outcome =
            self.reader().settle_own_write(&self.own_user_id, &event_id, &original, &pending);
        Ok(SpiralWriteOutcome::of(outcome, &original, op_json, mentions, answers))
    }

    /// What becomes of this user's `write` if its own event is back, found by
    /// the transaction ID it was sent under (`write.transaction_id`): from the
    /// live feed or a relations read alike. None while no event of it is held:
    /// keep the write as it is.
    ///
    /// Ask it, after absorbing, for every write on the way whose event ID the
    /// app doesn't know: a send still under way (its event came back before
    /// its answer), and one that `Room::send_raw_returning_event_id` said may
    /// have been sent (`RawSendError::MaybeSent`) and is sent again later. A
    /// write whose event ID the app knows is asked about with
    /// `settle_own_write`, which this answers alike; ask once per event ID
    /// either way. A write the app let go (refused, or failed for good) is not
    /// asked about: its event, should one land, counts as the room holds it.
    ///
    /// The event is the first in room order of this user's actions that carry
    /// the ID (`unsigned.transaction_id`, which the server shows only to the
    /// device that sent it: `SpiralParsedAction::transaction_id`). The write
    /// is known by `event_id` from now on: stop sending it again; a send of
    /// it still under way changes nothing when it answers (the same event, or
    /// a copy, which `settle_own_write` answers `Duplicate`). Then do as the
    /// outcome, `settle_own_write`'s for that event, says.
    pub fn settle_returned_write(
        &self,
        write: SpiralPendingWrite,
        pending: Vec<SpiralPendingWrite>,
    ) -> Result<Option<SpiralReturnedWrite>, SpiralWriteRefusal> {
        let transaction_id = write.transaction_id.clone();
        let op_json = write.op_json.clone();
        let mentions = write.mentions.clone();
        let answers = write.answers.clone();
        let original = pending_write(write)?;
        let pending = pending_writes(pending)?;
        let returned = self.reader().settle_returned_write(
            &self.own_user_id,
            &transaction_id,
            &original,
            &pending,
        );
        Ok(returned.map(|returned| SpiralReturnedWrite {
            event_id: returned.event_id,
            outcome: SpiralWriteOutcome::of(
                returned.outcome,
                &original,
                op_json,
                mentions,
                answers,
            ),
        }))
    }
}

/// A write of this user's whose event is back, found by its transaction ID.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralReturnedWrite {
    /// Its event: the first in room order under its transaction ID. The write
    /// is known by it from now on.
    pub event_id: String,
    /// What becomes of the write, done as `settle_own_write`'s answer is.
    pub outcome: SpiralWriteOutcome,
}

impl SpiralWriteOutcome {
    /// The crate's outcome for `original`, which the app wrote as `op_json`
    /// and which claimed `mentions` and `answers`: a resend of the whole
    /// operation carries it as the app wrote it, and what the lost write
    /// claimed.
    fn of(
        outcome: WriteOutcome,
        original: &PendingWrite,
        op_json: String,
        mentions: Vec<String>,
        answers: Vec<String>,
    ) -> Self {
        match outcome {
            WriteOutcome::Landed => Self::Landed,
            WriteOutcome::Resend { write, echo, content_json, transaction_id, redact_event_id } => {
                let op_json = if write.operation == original.operation {
                    op_json
                } else {
                    write.operation.to_json()
                };
                Self::Resend {
                    write: SpiralPendingWrite {
                        op_json,
                        seq: write.seq,
                        is_resend: write.is_resend,
                        transaction_id: transaction_id.clone(),
                        mentions,
                        answers,
                    },
                    echo_state_json: echo.to_json(),
                    content_json,
                    transaction_id,
                    redact_event_id,
                }
            }
            WriteOutcome::Refused { reason, redact_event_id } => {
                Self::Refused { reason: reason.into(), redact_event_id }
            }
            WriteOutcome::Superseded { redact_event_id } => Self::Superseded { redact_event_id },
            WriteOutcome::Duplicate { redact_event_id } => Self::Duplicate { redact_event_id },
            WriteOutcome::Gone => Self::Gone,
        }
    }
}

/// What becomes of a write of this user's once its own event is back.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralWriteOutcome {
    /// It was the first at its `seq` in room order: it counts. Nothing to do.
    Landed,
    /// It lost its `seq` and what of it stands means the same on the new
    /// state: put `write` in its place among the pending writes, redact
    /// `redact_event_id`, then send `content_json` under `transaction_id`.
    /// Nothing is shown.
    Resend {
        /// What is sent, at the next `seq`, marked `is_resend`: the app's own
        /// `op_json` when the whole operation is sent again; when members a
        /// later write overrode were left out, the crate's encoding of the
        /// rest. Its `transaction_id` is the resend's, below.
        write: SpiralPendingWrite,
        /// The state with every write on the way and this one applied.
        echo_state_json: String,
        /// The action's `content`, compact JSON, to send as
        /// `com.spiral.app.action` exactly as it is: no mentions (the lost
        /// event already pinged them), and the lost event's own summary only
        /// when the whole operation is sent again.
        content_json: String,
        /// The transaction ID to send `content_json` under, every try
        /// (`Room::send_raw_returning_event_id`'s `transaction_id`): derived
        /// from the lost event, so a try whose answer was lost, or a second
        /// answer for the same lost event, is one event at the server.
        transaction_id: String,
        /// The lost event, to redact before the send.
        redact_event_id: String,
    },
    /// It lost its `seq`, or the post cut it, and is not sent again: tell the
    /// person their move didn't count; redact `redact_event_id`.
    Refused { reason: SpiralResendRefusal, redact_event_id: String },
    /// It lost its `seq`, and later writes of this user override every member
    /// of it; or the app had taken it back before its event returned
    /// (`settle_returned_write`), and the person was told then: drop it, show
    /// nothing, redact `redact_event_id`.
    Superseded { redact_event_id: String },
    /// An earlier event of the same write, under its transaction ID and
    /// `seq`, came first: a try sent again after the server had forgotten the
    /// ID made this second event. The write counts through the first, or is
    /// settled with it; this copy is no move: drop it, show nothing, redact
    /// `redact_event_id`.
    Duplicate { redact_event_id: String },
    /// No action by its ID is held, and none was cut: it was redacted (a lost
    /// one the app redacted included), or isn't absorbed yet. The write
    /// leaves; nothing is sent, shown or redacted.
    Gone,
}

/// Why a lost write is not sent again. The app shows the same notice for
/// each; the reason is for logs and the vectors.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralResendRefusal {
    /// It was itself a resend: a write is sent again once.
    AlreadyResent,
    /// It may overwrite, or depend on, what somebody else wrote.
    WouldOverwrite,
    /// It writes into another user's namespace.
    NotOwner,
    /// The post has as many actions as a reader keeps, or cut this one.
    TooManyActions,
    /// The state would be too large on the new state.
    StateTooLarge,
    /// The post has used every `seq`.
    SequenceExhausted,
    /// The resend's content is past the bound every reader holds an action to.
    ActionTooLarge,
}

impl From<ResendRefusal> for SpiralResendRefusal {
    fn from(refusal: ResendRefusal) -> Self {
        match refusal {
            ResendRefusal::AlreadyResent => Self::AlreadyResent,
            ResendRefusal::WouldOverwrite => Self::WouldOverwrite,
            ResendRefusal::NotOwner => Self::NotOwner,
            ResendRefusal::TooManyActions => Self::TooManyActions,
            ResendRefusal::StateTooLarge => Self::StateTooLarge,
            ResendRefusal::SequenceExhausted => Self::SequenceExhausted,
            ResendRefusal::ActionTooLarge => Self::ActionTooLarge,
        }
    }
}

/// A write of this user's still on the way: sent, not yet read back.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralPendingWrite {
    /// The operation, compact JSON.
    pub op_json: String,
    /// The `seq` it was sent with.
    pub seq: u32,
    /// It is a lost write sent again (`SpiralWriteOutcome::Resend`): if it
    /// loses too, it is not sent a third time. `false` for a write the person
    /// made.
    pub is_resend: bool,
    /// The transaction ID every try of it goes under:
    /// `SpiralPreparedWrite::transaction_id` for a write the person made,
    /// `SpiralWriteOutcome::Resend`'s `transaction_id` for a resend. The app
    /// keeps it for as long as the write; `settle_returned_write` finds the
    /// write's event by it.
    pub transaction_id: String,
    /// Whom the write's action mentions: `SpiralWriteSummary::mentions` for a
    /// write the person made; a resend keeps the lost write's.
    pub mentions: Vec<String>,
    /// The moves the write answers: `SpiralWriteSummary::answers` for a write
    /// the person made; a resend keeps the lost write's.
    pub answers: Vec<String>,
}

fn write_claims(pending: Vec<SpiralPendingWrite>) -> Vec<WriteClaims> {
    pending
        .into_iter()
        .map(|write| WriteClaims { mentions: write.mentions, answers: write.answers })
        .collect()
}

fn pending_write(write: SpiralPendingWrite) -> Result<PendingWrite, SpiralWriteRefusal> {
    let operation = Operation::parse(&write.op_json).ok_or(SpiralWriteRefusal::NotAnOperation)?;
    Ok(PendingWrite { seq: write.seq, operation, is_resend: write.is_resend })
}

fn pending_writes(
    pending: Vec<SpiralPendingWrite>,
) -> Result<Vec<PendingWrite>, SpiralWriteRefusal> {
    pending.into_iter().map(pending_write).collect()
}

/// A post as one client folds it.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralAppPostSnapshot {
    /// The state, compact JSON.
    pub state_json: String,
    /// The highest `seq` known, 0 if none.
    pub highest_seq: u32,
    /// The first 64 numbers missing below the highest that no redaction
    /// explains; empty when nothing is missing. Not empty: read the relations
    /// again.
    pub missing_seqs: Vec<u32>,
    /// Nothing is missing, cut or over the budget: the state may be shown and
    /// written on as it is. Otherwise it is partial, and still vouched for.
    pub is_ready: bool,
    /// How many actions are kept: at most 2,000.
    pub known_count: u32,
    /// How many redacted actions are counted: at most 2,000. A redaction still
    /// typed `com.spiral.app.action` names no post, so it counts for every
    /// post of the room; a redacted `m.room.encrypted` counts once it is
    /// known as one of this post's actions. For showing and logging only:
    /// what they explain is already in `missing_seqs`.
    pub redacted_count: u32,
    /// The post has more actions than are kept.
    pub is_truncated: bool,
    /// A redaction made room for an action that was not kept: read the
    /// relations again.
    pub wants_reading: bool,
    /// The fold stopped at the budget.
    pub is_over_budget: bool,
    /// Actions whose operation could not be read, by event ID, in room order.
    pub skipped: Vec<String>,
    /// Actions that wrote into somebody else's namespace, by event ID.
    pub refused: Vec<String>,
    /// People pinged who have done nothing in the post since.
    pub awaiting_reply: Vec<String>,
    /// The newest `origin_server_ts` known, 0 if none.
    pub newest_ts: u64,
    /// The newest action's summary; none if that one has none.
    pub summary: Option<SpiralAppPostSummary>,
}

/// The newest action's summary, as a card shows it.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralAppPostSummary {
    /// The line for the reader's language, cleaned and cut.
    pub line: Option<String>,
    /// Counted down to natively, in milliseconds of Unix time.
    pub countdown_to_ms: Option<i64>,
    /// `none`, `badge` or `ping`, as the app suggests it.
    pub notify: Option<String>,
    /// Whom the app suggests to notify.
    pub notify_users: Vec<String>,
    /// `turn`, `challenge`, `record`, `result` or `mention`.
    pub notify_kind: Option<String>,
    /// Who wrote the action the summary is of.
    pub writer: String,
}

impl SpiralAppPostSummary {
    fn of(summary: &Summary, language: &str) -> Self {
        Self {
            line: summary.line(language),
            countdown_to_ms: summary.countdown_to_ms,
            notify: summary.notify.clone(),
            notify_users: summary.notify_users.clone(),
            notify_kind: summary.notify_kind.clone(),
            writer: summary.writer.clone(),
        }
    }
}

/// An action, by its event and its sender.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralActionRef {
    pub event_id: String,
    pub sender: String,
}

/// A write that may go out.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralPreparedWrite {
    /// The state with everything pending and this write applied: shown at
    /// once, before the round trip.
    pub echo_state_json: String,
    /// The `seq` the action carries.
    pub seq: u32,
    /// The transaction ID to send the action under
    /// (`Room::send_raw_returning_event_id`'s `transaction_id`), on its first
    /// send and on every try of the app's own: a try whose answer was lost is
    /// the same event at the server, never a second one. Random and fresh for
    /// every write; kept on the write's `SpiralPendingWrite`.
    pub transaction_id: String,
}

/// A write's summary as it goes out, and whom it pushes.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralWriteSummary {
    /// The summary to build the action with, compact JSON: equal to the one
    /// given as JSON, keys sorted, unless an untouched write narrowed it;
    /// none without one.
    pub summary_json: Option<String>,
    /// Whom the action mentions: pass to `spiral_build_action`, and keep on
    /// the write's `SpiralPendingWrite`.
    pub mentions: Vec<String>,
    /// The event IDs of the moves the write answers that no write on the way
    /// answers yet: keep on the write's `SpiralPendingWrite`.
    pub answers: Vec<String>,
}

/// Why a write may not go out.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error, uniffi::Error)]
pub enum SpiralWriteRefusal {
    /// The operation cannot be read, or holds a number other than an integer
    /// within ±(2^53 - 1).
    #[error("not an operation")]
    NotAnOperation,
    /// It writes into another user's namespace.
    #[error("not the owner")]
    NotOwner,
    /// Every reader's fold would stop at the budget before all of it, or
    /// something applied today, was applied.
    #[error("the state would be too large")]
    StateTooLarge,
    /// The post has as many actions as a reader keeps.
    #[error("too many actions")]
    TooManyActions,
    /// The post has used every `seq`, or the one given is none.
    #[error("no sequence number left")]
    SequenceExhausted,
    /// The summary is not a JSON object, nests deeper than 32 levels (the
    /// object itself is one), or breaks the number rule.
    #[error("not a summary")]
    NotASummary,
    /// The action is past the bound every reader holds it to.
    #[error("the action is too large")]
    ActionTooLarge,
}

impl From<WriteRefusal> for SpiralWriteRefusal {
    fn from(refusal: WriteRefusal) -> Self {
        match refusal {
            WriteRefusal::NotAnOperation => Self::NotAnOperation,
            WriteRefusal::NotOwner => Self::NotOwner,
            WriteRefusal::StateTooLarge => Self::StateTooLarge,
            WriteRefusal::TooManyActions => Self::TooManyActions,
            WriteRefusal::SequenceExhausted => Self::SequenceExhausted,
            WriteRefusal::NotASummary => Self::NotASummary,
            WriteRefusal::ActionTooLarge => Self::ActionTooLarge,
        }
    }
}

/// The `content` of an action, compact JSON, to send as
/// `com.spiral.app.action`. The summary's line is cut as every reader cuts it;
/// mentions past what a reader counts are left out.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_build_action(
    post_id: String,
    op_json: String,
    seq: u32,
    summary_json: Option<String>,
    mentions: Vec<String>,
) -> Result<String, SpiralWriteRefusal> {
    let operation = Operation::parse(&op_json).ok_or(SpiralWriteRefusal::NotAnOperation)?;
    Ok(build_action(&post_id, &operation, seq, summary_json.as_deref(), &mentions)?)
}

/// Whether a reader opens a post's artifact whose packed container has
/// `byte_count` bytes: up to and including [`spiral_post_artifact_max_bytes`].
/// The packed container is the bytes the post's digest is of, unencrypted: as
/// a publisher packs it before encrypting and uploading, as a reader holds it
/// after the download and decryption. A publisher refuses before the upload
/// what this refuses.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_artifact_opens(byte_count: u64) -> bool {
    artifact_opens(byte_count)
}

/// The most a post's artifact may weigh, in bytes: 2 MiB.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_artifact_max_bytes() -> u64 {
    limits::MAX_ARTIFACT_BYTES
}

/// Whether a state the app keeps for itself is within the budget a post's
/// state is held to. `false` for what is not JSON.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_private_state_fits(state_json: String) -> bool {
    State::parse(&state_json).is_some_and(|state| state.fits())
}

/// A redacted event that is, or may have been, an action.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralRedaction {
    pub event_id: String,
    /// Still typed `com.spiral.app.action`: every post counts it. Otherwise a
    /// redacted `m.room.encrypted`, which counts only for the post that knows
    /// an action by its ID.
    pub is_action: bool,
}

/// The redaction this event is, if it is a redacted action or a redacted
/// `m.room.encrypted`: an event to hand to every post's `absorb`, and to keep
/// for posts that open later.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_redaction(raw_event: String) -> Option<SpiralRedaction> {
    redaction(&raw_event)
        .map(|Redaction { event_id, is_action }| SpiralRedaction { event_id, is_action })
}

/// The reason the app gives `Room::redact` for every lost write's redaction
/// (`redact_event_id` of `SpiralWriteOutcome::{Resend, Refused, Superseded}`),
/// and for nothing else: with it, a device that meets the event already
/// redacted, as an `m.room.encrypted` with nothing left, shows no row for it.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_lost_write_redaction_reason() -> String {
    LOST_WRITE_REDACTION_REASON.to_owned()
}

/// Whether `raw_event` is a lost write its own sender redacted: a redacted
/// action or `m.room.encrypted` whose redaction, by its own sender, names it
/// and carries `spiral_lost_write_redaction_reason()`. The timeline filter
/// shows no row for such an event (it also hides every redacted action, as
/// an action, whoever redacted it). For the shared vectors: the apps add no
/// filter of their own.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_is_lost_write_redaction(raw_event: String) -> bool {
    is_lost_write_redaction(&raw_event)
}

/// The post an action is of: where the app routes it. `None` for anything that
/// is not an action of that post.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_action_post_id(raw_event: String) -> Option<String> {
    action_post_id(&raw_event)
}

/// One action as every reader reads it.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralParsedAction {
    pub event_id: String,
    pub sender: String,
    /// `origin_server_ts`, in milliseconds.
    pub origin_server_ts: u64,
    /// In `1..=100_000`.
    pub seq: u32,
    /// Its operation, compact JSON; none if it cannot be read (the action
    /// still counts).
    pub op_json: Option<String>,
    /// It carries a state within the bounds.
    pub has_state: bool,
    /// Whom it mentions: at most 50, none longer than 255 bytes.
    pub mentions: Vec<String>,
    /// The transaction ID it was sent under (`unsigned.transaction_id`): only
    /// on this device's own events, as the server shows it to the device that
    /// sent it; none longer than 255 bytes. What `settle_returned_write`
    /// matches a write by.
    pub transaction_id: Option<String>,
}

/// A raw, decrypted event read as an action of the post `post_id`, or none if
/// no reader takes it as one (W9 § 6.1, the number rule included).
#[matrix_sdk_ffi_macros::export]
pub fn spiral_parse_action(raw_event: String, post_id: String) -> Option<SpiralParsedAction> {
    let action = parse_action(&raw_event, &post_id)?;
    Some(SpiralParsedAction {
        event_id: action.event_id().to_owned(),
        sender: action.sender().to_owned(),
        origin_server_ts: action.timestamp(),
        seq: action.seq(),
        op_json: action.operation().map(Operation::to_json),
        has_state: action.has_state(),
        mentions: action.mentions().iter().map(ToString::to_string).collect(),
        transaction_id: action.transaction_id().map(ToOwned::to_owned),
    })
}

/// Why an action pings its receiver.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralNotifyKind {
    Turn,
    Challenge,
    Record,
    Result,
    Mention,
}

impl From<NotifyKind> for SpiralNotifyKind {
    fn from(kind: NotifyKind) -> Self {
        match kind {
            NotifyKind::Turn => Self::Turn,
            NotifyKind::Challenge => Self::Challenge,
            NotifyKind::Record => Self::Record,
            NotifyKind::Result => Self::Result,
            NotifyKind::Mention => Self::Mention,
        }
    }
}

/// What the push of an action shows (W9 § 4.9): the app writes
/// `<kind> · <line>`, the kind alone without a line, the line alone for a
/// mention.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralAppActionNotification {
    pub kind: SpiralNotifyKind,
    /// The summary's line in the receiver's language; none if blank.
    pub line: Option<String>,
    /// The post a tap opens.
    pub post_event_id: String,
}

/// The push of a raw, decrypted event for `receiver_id`: only an event every
/// reader takes as an action of the post it names, whose `m.mentions` names
/// them. Known limit: it reads this one event, so it can't tell an action
/// the fold drops (D18: an earlier action claimed its `seq`); a same-`seq`
/// action that loses can still raise one «your move» push. Both apps push
/// this way, so the rule is the same on both phones.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_action_notification(
    raw_event: String,
    receiver_id: String,
    language: String,
) -> Option<SpiralAppActionNotification> {
    let notification: ActionNotification = action_notification(&raw_event, &receiver_id)?;
    Some(SpiralAppActionNotification {
        kind: notification.kind.into(),
        line: notification.line(&language),
        post_event_id: notification.post_event_id,
    })
}

/// The room list's line of one raw, decrypted event: the move's own
/// `summary.line` for a reader of `language` (the app's push language), as
/// [`Room::spiral_latest_move_line`] picks it. `None` when the event is no
/// action every reader takes as one, or has no non-blank line. For the shared
/// vectors (`room-list-line-vectors.json`).
#[matrix_sdk_ffi_macros::export]
pub fn spiral_room_list_move_line(raw_event: String, language: String) -> Option<String> {
    room_list_line(&raw_event, &language)
}

/// The room list's line of a move, and whom to name before it.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralMoveLine {
    /// The move's own `summary.line` for the reader, complete as it is.
    pub line: String,
    /// Who made the move, to show before the line as a message row's sender
    /// prefix is shown, in every room. `None` only when the event has no
    /// sender to name.
    pub sender: Option<SpiralMoveSender>,
}

/// The mover a move line names, in every room.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralMoveSender {
    /// Their user ID.
    pub user_id: String,
    /// Their name as the room knows it, decided here: their display name,
    /// with their user ID after it (isolated LRI…PDI) when another member has
    /// the same name, or their user ID's localpart when they have none; the
    /// whole isolated (FSI…PDI) so that a right-to-left name keeps its place.
    pub display_name: String,
    /// Whether it is the user's own move: the app shows its own word
    /// («You») instead of the name, as for its own messages.
    pub is_own: bool,
}

#[matrix_sdk_ffi_macros::export]
impl Room {
    /// The room list's line when the room's latest event is an Interactive
    /// Post action (`latest_event()` is `Remote` with `MsgLike` content of
    /// kind `Other`, type `com.spiral.app.action`): the move's own
    /// `summary.line` for a reader of `language` (the app's push language),
    /// as `spiral_room_list_move_line` picks it, and the mover. `None` for
    /// any other latest event.
    ///
    /// The mover is named in every room, DMs included, as a message row's
    /// sender is (the operator, 2026-12-08, replacing 2026-12-07's «not in a
    /// DM»): the catalogue's lines no longer name the actor, so in a DM a bare
    /// line would not say whose move it was. The app only draws it, as its
    /// message rows' sender prefix: «You» when `is_own`, the name otherwise,
    /// in their style, then «: » and the line.
    ///
    /// The SDK takes an action as the room's latest event only when it has a
    /// line for some language (`latest_event_message_types`), so a move with
    /// no line never takes the room's last line or place, and a redacted one
    /// gives them back to the event before it. A move lifts the room as a
    /// message does; it never counts as unread. One in the clear in an
    /// encrypted room does neither, and has no line
    /// (`spiral_app_state::clear_action_counts`).
    pub async fn spiral_latest_move_line(&self, language: String) -> Option<SpiralMoveLine> {
        let LatestEventValue::Remote(event) = self.inner.latest_event() else {
            return None;
        };
        let raw = event.raw();
        if !is_action_type(raw) || is_refused_action(&event, room_encryption(&self.inner)) {
            return None;
        }
        let line = room_list_line(raw.json().get(), &language)?;
        let Some(sender) = event.sender() else {
            return Some(SpiralMoveLine { line, sender: None });
        };
        let name = sender_name(&self.inner, &sender).await;
        Some(SpiralMoveLine {
            line,
            sender: Some(SpiralMoveSender {
                is_own: sender == self.inner.own_user_id(),
                user_id: sender.to_string(),
                display_name: format!("\u{2068}{name}\u{2069}"),
            }),
        })
    }
}

/// Whether `raw` is typed `com.spiral.app.action`, read without parsing the
/// rest: the room list asks for every room whose latest event is anything.
fn is_action_type(raw: &ruma::serde::Raw<ruma::events::AnySyncTimelineEvent>) -> bool {
    #[derive(serde::Deserialize)]
    struct Head<'a> {
        #[serde(rename = "type", borrow)]
        event_type: std::borrow::Cow<'a, str>,
    }
    raw.deserialize_as_unchecked::<Head<'_>>()
        .is_ok_and(|head| head.event_type == spiral_app_state::EVENT_TYPE)
}

/// The name a room list line gives `sender` in `room`: their display name,
/// with their user ID (isolated left to right) after it when it is
/// ambiguous, or their user ID's localpart when they have none.
///
/// Every part is cleaned as a line is ([`spiral_app_state::shown_name`]):
/// a name is anyone's word, and one that closed the isolates around it, or
/// broke the row, would carry the line into its own direction.
async fn sender_name(room: &matrix_sdk::Room, sender: &ruma::UserId) -> String {
    let member = room.get_member_no_sync(sender).await.ok().flatten();
    let named = member.as_ref().and_then(|member| {
        member
            .display_name()
            .and_then(spiral_app_state::shown_name)
            .map(|name| (name, member.name_ambiguous()))
    });
    let user_id = || spiral_app_state::shown_name(sender.as_str()).unwrap_or_default();
    match named {
        Some((name, true)) => format!("{name} (\u{2066}{}\u{2069})", user_id()),
        Some((name, false)) => name,
        None => spiral_app_state::shown_name(sender.localpart()).unwrap_or_else(user_id),
    }
}

/// The message-like event types Spiral takes as a room's latest event, set on
/// every client this crate builds: `com.spiral.app.action` when it has a
/// room list line ([`room_list_line`]; whether it has one doesn't depend on
/// the reader's language).
pub(crate) fn latest_event_message_types()
-> Vec<matrix_sdk_base::latest_event_state_types::LatestEventMessageType> {
    vec![matrix_sdk_base::latest_event_state_types::LatestEventMessageType {
        event_type: spiral_app_state::EVENT_TYPE.to_owned(),
        accepts: Some(Arc::new(
            |raw: &ruma::serde::Raw<ruma::events::AnySyncTimelineEvent>, _: &ruma::UserId| {
                room_list_line(raw.json().get(), "en").is_some()
            },
        )),
    }]
}

/// What happened, for `SpiralAppPostState::next_read`. The reader's own facts
/// (numbers missing, the known count) are read from the post, not passed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralReadEvent {
    /// Someone sees the post, the first time too: its timeline card, the
    /// full-screen viewer, or the person writing to it. Tell it for the
    /// viewer and the composer even when the card has scrolled away, so a
    /// write refused as not ready (`PersonAsked`) never meets a stopped
    /// schedule.
    Shown,
    /// Nobody sees the post any more: no card, no viewer, no composer. The
    /// feed's waiting request is dropped and a refresh makes no more reads; a
    /// read in flight finishes, and its end is told as usual.
    Hidden,
    /// The feed asks for a refresh: the app came back to the front, the post
    /// came back into view. Waits any cool-down; nothing while hidden.
    RefreshRequested,
    /// Live events of the post were absorbed.
    LiveAbsorbed,
    /// The person asked: the post opened full screen, a write was refused
    /// because the post isn't ready (`is_ready` false), or Retry.
    PersonAsked,
    /// The read `ReadNow` asked for succeeded, and what it brought is
    /// absorbed.
    ReadSucceeded,
    /// The read `ReadNow` asked for failed.
    ReadFailed,
    /// The time `WakeAt` named has come.
    Due,
}

/// What the app does now; each answer replaces the one before.
#[derive(Clone, Copy, Debug, PartialEq, uniffi::Enum)]
pub enum SpiralReadAction {
    /// Read the relations once, now.
    ReadNow,
    /// At `at_s` seconds of the same clock, tell `Due`.
    WakeAt { at_s: f64 },
    /// No timer.
    Idle,
}

impl From<ReadAction> for SpiralReadAction {
    fn from(action: ReadAction) -> Self {
        match action {
            ReadAction::ReadNow => Self::ReadNow,
            ReadAction::WakeAt(at_s) => Self::WakeAt { at_s },
            ReadAction::Idle => Self::Idle,
        }
    }
}

/// What a card may say of the reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralReadVerdict {
    /// No read has ended yet.
    NotRead,
    /// Every read so far failed.
    Failed,
    /// A read succeeded: the snapshot stands.
    Read,
}

impl From<ReadVerdict> for SpiralReadVerdict {
    fn from(verdict: ReadVerdict) -> Self {
        match verdict {
            ReadVerdict::NotRead => Self::NotRead,
            ReadVerdict::Failed => Self::Failed,
            ReadVerdict::Read => Self::Read,
        }
    }
}

/// So many at once, then one per interval: how fast a post may write. The
/// app asks before each write, with the time of a monotonic clock; the rule
/// is the crate's (W9 vectors `bucket`). A post's buzzes have their bucket in
/// `SpiralPostTouches::allows_haptic`.
#[derive(uniffi::Object)]
pub struct SpiralTokenBucket {
    bucket: Mutex<TokenBucket>,
}

impl SpiralTokenBucket {
    fn of(bucket: TokenBucket) -> Arc<Self> {
        Arc::new(Self { bucket: Mutex::new(bucket) })
    }
}

#[matrix_sdk_ffi_macros::export]
impl SpiralTokenBucket {
    /// A full bucket of `capacity` that gains one token every
    /// `refill_interval_s` seconds. The apps take the preset
    /// (`spiral_post_write_bucket`); this is for anything else. Refused unless
    /// the interval is a positive, finite time.
    #[uniffi::constructor]
    pub fn new(capacity: u32, refill_interval_s: f64) -> Result<Arc<Self>, SpiralTokenBucketError> {
        TokenBucket::new(capacity, refill_interval_s)
            .map(Self::of)
            .ok_or(SpiralTokenBucketError::InvalidRefillInterval)
    }

    /// Take a token if there is one, at `at_s` seconds of the post's one
    /// monotonic clock (the one `SpiralPostTouches` are stamped with, which
    /// counts the time the phone sleeps; never the wall clock). None at a time
    /// that is negative or not a number, and a clock that went back earns
    /// nothing for coming forward again.
    pub fn take(&self, at_s: f64) -> bool {
        // Nothing under the lock can panic: a poisoned one is taken anyway.
        self.bucket.lock().unwrap_or_else(PoisonError::into_inner).take(at_s)
    }
}

/// Why a bucket can't be made.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error, uniffi::Error)]
pub enum SpiralTokenBucketError {
    /// The refill interval is not a positive, finite time.
    #[error("the refill interval is not a positive, finite time")]
    InvalidRefillInterval,
}

/// Whether the reader asked (P6): the touches the host saw on one post's own
/// view, and the post's haptics. One per post instance, so a pooled view's
/// last touch never counts for the next post. The app's gesture recogniser
/// records; the rules are the crate's.
///
/// Times are seconds of a monotonic clock that counts the time the phone
/// sleeps (on iOS `CLOCK_MONOTONIC`, the clock of `ContinuousClock`, in
/// seconds since one fixed instant of it; on Android
/// `SystemClock.elapsedRealtime()`; never the wall clock), the one touches are
/// stamped with. A time that is not a finite
/// number at or above zero is no time, and a clock that went back fails
/// closed: a touch later than the time asked about is not recent.
#[derive(uniffi::Object)]
pub struct SpiralPostTouches {
    touches: Mutex<Touches>,
}

impl Default for SpiralPostTouches {
    fn default() -> Self {
        Self::new()
    }
}

impl SpiralPostTouches {
    /// Nothing under the lock can panic: a poisoned one is taken anyway.
    fn touches(&self) -> MutexGuard<'_, Touches> {
        self.touches.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[matrix_sdk_ffi_macros::export]
impl SpiralPostTouches {
    /// No touch yet, and a full haptics bucket (ten at once, then one per
    /// 100 ms).
    #[uniffi::constructor]
    pub fn new() -> Self {
        Self { touches: Mutex::new(Touches::new()) }
    }

    /// The reader touched the post at `at_s`. Ignored at a time that is no
    /// time.
    pub fn record(&self, at_s: f64) {
        self.touches().record(at_s);
    }

    /// The touch turned out to scroll the list, not the post.
    pub fn revoke(&self) {
        self.touches().revoke();
    }

    /// The viewer closed at `at_s`: nothing touched at or before then opens
    /// the screen again. At a time that is no time, every touch so far.
    pub fn viewer_closed(&self, at_s: f64) {
        self.touches().viewer_closed(at_s);
    }

    /// Whether the reader touched the post in the 5 s up to and including
    /// `at_s`: what a write's `touched` is
    /// (`SpiralAppPostState::write_summary`).
    pub fn is_recent(&self, at_s: f64) -> bool {
        self.touches().is_recent(at_s)
    }

    /// Take the screen (`ui.expand`) once for a recent touch newer than the
    /// last expand and the viewer's close; the next expand needs a new touch.
    pub fn consume_for_expand(&self, at_s: f64) -> bool {
        self.touches().consume_for_expand(at_s)
    }

    /// A buzz (`ui.haptic`) at `at_s`, within the crate's haptics bucket.
    /// Feel, not data: no touch needed.
    pub fn allows_haptic(&self, at_s: f64) -> bool {
        self.touches().allows_haptic(at_s)
    }
}

/// How long a post's write may take to send, in seconds, counted from the
/// host's start on it (`SpiralWriteStart`): 29 s, before the shell's bridge
/// gives up at 30 s. `Room::send_raw_returning_event_id` answers within it;
/// each app reads it from here for its own waits on a write, never writing it
/// down.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_write_send_bound_s() -> f64 {
    crate::spiral_apps::WRITE_SEND_BOUND.as_secs_f64()
}

/// A post's shared writes: ten at once, then one per 300 ms.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_write_bucket() -> Arc<SpiralTokenBucket> {
    SpiralTokenBucket::of(TokenBucket::post_writes())
}

#[cfg(test)]
mod tests {
    use super::*;

    const POST: &str = "$post";
    const ME: &str = "@a:x";

    fn event(id: &str, sender: &str, seq: u32, op: &str) -> String {
        format!(
            r#"{{"type":"com.spiral.app.action","event_id":"{id}","sender":"{sender}","origin_server_ts":{seq},"content":{{"m.relates_to":{{"rel_type":"m.reference","event_id":"{POST}"}},"seq":{seq},"op":{op}}}}}"#
        )
    }

    fn redacted_encrypted(id: &str) -> String {
        format!(
            r#"{{"type":"m.room.encrypted","event_id":"{id}","sender":"@b:x","origin_server_ts":2,"content":{{}},"unsigned":{{"redacted_because":{{}}}}}}"#
        )
    }

    const INCR: &str = r#"{"incr":{"path":"n","by":1}}"#;

    /// A write on the way, as the app keeps it: under a transaction ID of its
    /// own, as `prepare_write` gives one.
    fn pending_write(op_json: &str, seq: u32, is_resend: bool) -> SpiralPendingWrite {
        SpiralPendingWrite {
            op_json: op_json.to_owned(),
            seq,
            is_resend,
            transaction_id: format!("spiral-write-{seq:032x}"),
            mentions: vec![],
            answers: vec![],
        }
    }

    #[test]
    fn the_lost_write_reason_is_the_crates() {
        assert_eq!(spiral_lost_write_redaction_reason(), LOST_WRITE_REDACTION_REASON);
        assert_eq!(spiral_lost_write_redaction_reason(), "com.spiral.app.lost_write");
    }

    #[test]
    fn a_lost_write_redaction_is_the_crates() {
        let lost = |redacter: &str, reason: &str| {
            format!(
                r#"{{"type":"m.room.encrypted","event_id":"$l","sender":"@b:x","origin_server_ts":2,"content":{{}},"unsigned":{{"redacted_because":{{"type":"m.room.redaction","event_id":"$r","sender":"{redacter}","origin_server_ts":3,"redacts":"$l","content":{{"reason":"{reason}"}}}}}}}}"#
            )
        };
        assert!(spiral_is_lost_write_redaction(lost("@b:x", LOST_WRITE_REDACTION_REASON)));
        assert!(!spiral_is_lost_write_redaction(lost("@mod:x", LOST_WRITE_REDACTION_REASON)));
        assert!(!spiral_is_lost_write_redaction(lost("@b:x", "spam")));
        assert!(!spiral_is_lost_write_redaction(redacted_encrypted("$l")));
    }

    #[test]
    fn a_post_folds_what_it_absorbs() {
        let post = SpiralAppPostState::new(POST.to_owned(), ME.to_owned());
        assert!(post.absorb(vec![event("$1", ME, 1, INCR), event("$3", "@b:x", 3, INCR)]));
        let snapshot = post.snapshot("en".to_owned());
        assert_eq!(snapshot.state_json, r#"{"n":2}"#);
        assert_eq!(snapshot.missing_seqs, vec![2]);
        assert!(!snapshot.is_ready);
        assert_eq!(snapshot.highest_seq, 3);
        assert_eq!(snapshot.newest_ts, 3);
        assert_eq!(
            post.answerable_after_own(),
            vec![SpiralActionRef { event_id: "$3".to_owned(), sender: "@b:x".to_owned() }]
        );

        assert!(post.absorb(vec![event("$2", "@b:x", 2, INCR), redacted_encrypted("$2")]));
        let snapshot = post.snapshot("en".to_owned());
        assert!(snapshot.is_ready, "{snapshot:?}");
        assert_eq!(snapshot.state_json, r#"{"n":2}"#);
        assert_eq!(snapshot.known_count, 2);
    }

    #[test]
    fn a_write_is_prepared_built_and_refused_as_the_crate_does() {
        let post = SpiralAppPostState::new(POST.to_owned(), ME.to_owned());
        post.absorb(vec![event("$1", ME, 1, INCR)]);
        let pending = || vec![pending_write(INCR, 2, false)];
        let write = post.prepare_write(INCR.to_owned(), pending()).unwrap();
        assert_eq!((write.echo_state_json.as_str(), write.seq), (r#"{"n":3}"#, 3), "{write:?}");
        assert_eq!(post.echo_state(pending()).unwrap(), r#"{"n":2}"#);

        let fraction = r#"{"set":{"path":"a","value":0.5}}"#.to_owned();
        assert_eq!(post.prepare_write(fraction, vec![]), Err(SpiralWriteRefusal::NotAnOperation));
        let theirs = r#"{"set":{"path":["by","@b:x","v"],"value":1}}"#.to_owned();
        assert_eq!(post.prepare_write(theirs, vec![]), Err(SpiralWriteRefusal::NotOwner));
        let bad = vec![pending_write("{}", 2, false)];
        assert_eq!(post.echo_state(bad), Err(SpiralWriteRefusal::NotAnOperation));

        let content = spiral_build_action(
            POST.to_owned(),
            INCR.to_owned(),
            write.seq,
            Some(r#"{"line":"hi"}"#.to_owned()),
            vec!["@b:x".to_owned()],
        )
        .unwrap();
        let sent = format!(
            r#"{{"type":"com.spiral.app.action","event_id":"$9","sender":"{ME}","origin_server_ts":9,"content":{content}}}"#
        );
        assert_eq!(spiral_action_post_id(sent.clone()).as_deref(), Some(POST));
        assert!(post.absorb(vec![sent.clone()]));
        let summary = post.snapshot("en".to_owned()).summary.unwrap();
        assert_eq!(summary.line.as_deref(), Some("hi"));
        assert_eq!(summary.writer, ME);
        assert_eq!(
            spiral_action_notification(sent, "@b:x".to_owned(), "en".to_owned()),
            Some(SpiralAppActionNotification {
                kind: SpiralNotifyKind::Turn,
                line: Some("hi".to_owned()),
                post_event_id: POST.to_owned(),
            })
        );
        assert_eq!(
            spiral_build_action(POST.to_owned(), INCR.to_owned(), 0, None, vec![]),
            Err(SpiralWriteRefusal::SequenceExhausted)
        );
    }

    fn redacted(id: &str) -> String {
        format!(
            r#"{{"type":"com.spiral.app.action","event_id":"{id}","sender":"@b:x","origin_server_ts":2,"content":{{}},"unsigned":{{"redacted_because":{{}}}}}}"#
        )
    }

    #[test]
    fn a_typed_redaction_counts_for_a_post_that_never_knew_its_action() {
        let post = SpiralAppPostState::new(POST.to_owned(), ME.to_owned());
        post.absorb(vec![event("$1", ME, 1, INCR), event("$3", ME, 3, INCR)]);
        assert_eq!(post.snapshot("en".to_owned()).missing_seqs, vec![2]);
        assert!(post.absorb(vec![redacted("$elsewhere")]));
        let snapshot = post.snapshot("en".to_owned());
        assert!(snapshot.missing_seqs.is_empty() && snapshot.is_ready, "{snapshot:?}");
        assert_eq!(
            spiral_redaction(redacted("$elsewhere")),
            Some(SpiralRedaction { event_id: "$elsewhere".to_owned(), is_action: true })
        );
    }

    #[test]
    fn a_snapshot_counts_the_redacted_actions() {
        let post = SpiralAppPostState::new(POST.to_owned(), ME.to_owned());
        post.absorb(vec![event("$1", ME, 1, INCR), event("$2", ME, 2, INCR)]);
        assert_eq!(post.snapshot("en".to_owned()).redacted_count, 0);
        // One typed as an action, one only known as encrypted, and an
        // encrypted one that is none of this post's: two.
        post.absorb(vec![redacted("$1"), redacted_encrypted("$2"), redacted_encrypted("$other")]);
        let snapshot = post.snapshot("en".to_owned());
        assert_eq!((snapshot.redacted_count, snapshot.known_count), (2, 0));
        assert!(snapshot.missing_seqs.is_empty());
    }

    #[test]
    fn a_post_that_becomes_cut_says_it_changed() {
        let post = SpiralAppPostState::new(POST.to_owned(), ME.to_owned());
        let events: Vec<_> =
            (1..=2_001).map(|seq| event(&format!("${seq}"), ME, seq, INCR)).collect();
        let (full, past) = events.split_at(2_000);
        assert!(post.absorb(full.to_vec()));
        assert!(!post.snapshot("en".to_owned()).is_truncated);
        assert!(post.absorb(past.to_vec()), "the state is the same, the post is cut");
        assert!(post.snapshot("en".to_owned()).is_truncated);
        assert!(!post.absorb(past.to_vec()));
    }

    #[test]
    fn a_post_past_its_bound_is_cut_and_asks_to_be_read_again_once_there_is_room() {
        let post = SpiralAppPostState::new(POST.to_owned(), ME.to_owned());
        let events: Vec<_> =
            (1..=2_001).map(|seq| event(&format!("${seq}"), ME, seq, INCR)).collect();
        post.absorb(events.clone());
        let snapshot = post.snapshot("en".to_owned());
        assert!(snapshot.is_truncated && !snapshot.wants_reading && !snapshot.is_ready);
        assert_eq!(snapshot.known_count, 2_000);
        assert_eq!(
            post.prepare_write(INCR.to_owned(), vec![]),
            Err(SpiralWriteRefusal::TooManyActions)
        );

        post.absorb(vec![redacted("$1")]);
        let snapshot = post.snapshot("en".to_owned());
        assert!(snapshot.is_truncated && snapshot.wants_reading);
        post.absorb(events);
        let snapshot = post.snapshot("en".to_owned());
        assert!(snapshot.is_truncated && !snapshot.wants_reading);
        assert_eq!((snapshot.known_count, snapshot.highest_seq), (2_000, 2_001));
    }

    #[test]
    fn an_action_is_read_as_every_reader_reads_it() {
        let parsed = spiral_parse_action(event("$1", ME, 1, INCR), POST.to_owned()).unwrap();
        assert_eq!(
            parsed,
            SpiralParsedAction {
                event_id: "$1".to_owned(),
                sender: ME.to_owned(),
                origin_server_ts: 1,
                seq: 1,
                op_json: Some(INCR.to_owned()),
                has_state: false,
                mentions: vec![],
                transaction_id: None,
            }
        );
        assert_eq!(spiral_parse_action(event("$1", ME, 1, INCR), "$other".to_owned()), None);
        let fraction = event("$1", ME, 1, r#"{"incr":{"path":"n","by":0.5}}"#);
        assert_eq!(spiral_parse_action(fraction, POST.to_owned()), None);
    }

    #[test]
    fn a_redaction_says_what_it_may_have_been() {
        assert_eq!(
            spiral_redaction(redacted_encrypted("$2")),
            Some(SpiralRedaction { event_id: "$2".to_owned(), is_action: false })
        );
        assert_eq!(spiral_redaction(event("$1", ME, 1, INCR)), None);
    }

    #[test]
    fn an_artifact_opens_up_to_its_bound() {
        assert_eq!(spiral_post_artifact_max_bytes(), 2 * 1024 * 1024);
        assert!(spiral_post_artifact_opens(spiral_post_artifact_max_bytes() - 1));
        assert!(spiral_post_artifact_opens(spiral_post_artifact_max_bytes()));
        assert!(!spiral_post_artifact_opens(spiral_post_artifact_max_bytes() + 1));
    }

    #[test]
    fn a_summary_deeper_than_a_value_is_refused() {
        let nested = |depth: usize| {
            format!(r#"{{"line":"hi","x":{}1{}}}"#, "[".repeat(depth - 1), "]".repeat(depth - 1))
        };
        let build = |summary: String| {
            spiral_build_action(POST.to_owned(), INCR.to_owned(), 1, Some(summary), vec![])
        };
        assert!(build(nested(32)).is_ok());
        assert_eq!(build(nested(33)), Err(SpiralWriteRefusal::NotASummary));

        // What arrives is read by the same rule: past it, no summary, and the
        // action still counts.
        let line_of = |depth: usize| {
            let post = SpiralAppPostState::new(POST.to_owned(), ME.to_owned());
            let content = build(nested(32)).unwrap().replace(&nested(32), &nested(depth));
            post.absorb(vec![format!(
                r#"{{"type":"com.spiral.app.action","event_id":"$1","sender":"@b:x","origin_server_ts":1,"content":{content}}}"#
            )]);
            let snapshot = post.snapshot("en".to_owned());
            assert_eq!(snapshot.state_json, r#"{"n":1}"#);
            snapshot.summary.and_then(|summary| summary.line)
        };
        assert_eq!(line_of(32).as_deref(), Some("hi"));
        assert_eq!(line_of(33), None);
    }

    #[test]
    fn the_first_of_two_actions_with_one_seq_wins() {
        let post = SpiralAppPostState::new(POST.to_owned(), ME.to_owned());
        let set = |value: &str| format!(r#"{{"set":{{"path":"w","value":"{value}"}}}}"#);
        post.absorb(vec![event("$b", "@b:x", 1, &set("b")), event("$a", ME, 1, &set("a"))]);
        let snapshot = post.snapshot("en".to_owned());
        assert_eq!(snapshot.state_json, r#"{"w":"a"}"#);
        assert!(snapshot.is_ready);
        // B's dropped action is not answered; its push, which reads the one
        // event, still pings: the known limit.
        assert!(post.answerable_after_own().is_empty());
        let pinged = r#"{"type":"com.spiral.app.action","event_id":"$b","sender":"@b:x","origin_server_ts":1,"content":{"m.relates_to":{"rel_type":"m.reference","event_id":"$post"},"seq":1,"op":{"set":{"path":"w","value":"b"}},"m.mentions":{"user_ids":["@a:x"]}}}"#;
        assert!(
            spiral_action_notification(pinged.to_owned(), ME.to_owned(), "en".to_owned()).is_some()
        );
        // My next write isn't echoed on a `seq` that is spent.
        let mine = vec![pending_write(&set("c"), 1, false)];
        assert_eq!(post.echo_state(mine).unwrap(), r#"{"w":"a"}"#);
    }

    /// The app sends a write under the transaction ID `prepare_write` gave
    /// it, every try, and keeps it on the write while it is on the way; a
    /// resend's write carries the resend's own ID, the one it goes under.
    #[test]
    fn a_write_goes_under_the_transaction_id_its_pending_write_carries() {
        let post = SpiralAppPostState::new(POST.to_owned(), ME.to_owned());
        let vote = r#"{"set":{"path":["by","@a:x","vote"],"value":"lviv"}}"#;
        post.absorb(vec![event("$1", "@b:x", 1, INCR)]);
        let prepared = post.prepare_write(vote.to_owned(), vec![]).unwrap();
        let first = prepared.transaction_id.clone();
        let random = first.strip_prefix("spiral-write-").expect("a write's transaction id");
        assert_eq!(random.len(), 32, "{first}");
        // What the app keeps while the write is on the way, and hands back.
        let on_the_way = SpiralPendingWrite {
            op_json: vote.to_owned(),
            seq: prepared.seq,
            is_resend: false,
            transaction_id: prepared.transaction_id,
            mentions: vec![],
            answers: vec![],
        };
        let next = post.prepare_write(vote.to_owned(), vec![on_the_way.clone()]).unwrap();
        assert_ne!(next.transaction_id, first, "two writes never share one");

        // It lost its seq: the resend goes under the ID derived from the lost
        // event, never the write's, and its pending write carries that one.
        let theirs = event("$b2", "@b:x", 2, INCR)
            .replace(r#""origin_server_ts":2"#, r#""origin_server_ts":1"#);
        post.absorb(vec![theirs, event("$mine2", ME, 2, vote)]);
        let outcome = post.settle_own_write("$mine2".to_owned(), on_the_way, vec![]).unwrap();
        let SpiralWriteOutcome::Resend { write, transaction_id, .. } = outcome else {
            panic!("not sent again: {outcome:?}");
        };
        assert_eq!(
            transaction_id,
            "spiral-resend-122a5be009642048d54f4cb6a02ca4a70a848e26c576573393204f8154320164"
        );
        assert_eq!(write.transaction_id, transaction_id);
    }

    /// The event of a write as the server hands it back to the device that
    /// sent it: with the transaction ID it went under.
    fn own_event(id: &str, seq: u32, op: &str, transaction_id: &str) -> String {
        let mut event: serde_json::Value = serde_json::from_str(&event(id, ME, seq, op)).unwrap();
        event["unsigned"] = serde_json::json!({ "transaction_id": transaction_id });
        event.to_string()
    }

    #[test]
    fn an_action_says_the_transaction_id_it_was_sent_under() {
        let raw = own_event("$1", 1, INCR, "spiral-write-0000000000000000000000000000000a");
        let parsed = spiral_parse_action(raw, POST.to_owned()).unwrap();
        assert_eq!(
            parsed.transaction_id.as_deref(),
            Some("spiral-write-0000000000000000000000000000000a")
        );
        let too_long = own_event("$1", 1, INCR, &"x".repeat(256));
        assert_eq!(spiral_parse_action(too_long, POST.to_owned()).unwrap().transaction_id, None);
    }

    /// A write whose send may have been sent (its answer lost) is settled by
    /// its event, found by its transaction ID, from a read as from the live
    /// feed.
    #[test]
    fn a_returned_write_is_found_by_its_transaction_id() {
        let post = SpiralAppPostState::new(POST.to_owned(), ME.to_owned());
        post.absorb(vec![event("$1", "@b:x", 1, INCR)]);
        let prepared = post.prepare_write(INCR.to_owned(), vec![]).unwrap();
        let write = SpiralPendingWrite {
            op_json: INCR.to_owned(),
            seq: prepared.seq,
            is_resend: false,
            transaction_id: prepared.transaction_id.clone(),
            mentions: vec![],
            answers: vec![],
        };
        let ask = || post.settle_returned_write(write.clone(), vec![]).unwrap();
        assert_eq!(ask(), None, "not back yet");

        post.absorb(vec![own_event("$e1", prepared.seq, INCR, &prepared.transaction_id)]);
        let landed = Some(SpiralReturnedWrite {
            event_id: "$e1".to_owned(),
            outcome: SpiralWriteOutcome::Landed,
        });
        assert_eq!(ask(), landed);

        // A resend after the server forgot the ID made a copy: no move.
        post.absorb(vec![
            own_event("$e2", prepared.seq, INCR, &prepared.transaction_id)
                .replace(r#""origin_server_ts":2"#, r#""origin_server_ts":9"#),
        ]);
        assert_eq!(
            post.settle_own_write("$e2".to_owned(), write.clone(), vec![]).unwrap(),
            SpiralWriteOutcome::Duplicate { redact_event_id: "$e2".to_owned() }
        );
        assert_eq!(ask(), landed);
        assert_eq!(post.snapshot("en".to_owned()).state_json, r#"{"n":2}"#);
    }

    #[test]
    fn the_write_send_bound_is_the_ffis() {
        assert_eq!(spiral_write_send_bound_s(), 29.0);
    }

    #[test]
    fn a_lost_write_is_sent_again_once_and_a_lost_move_is_refused() {
        let post = SpiralAppPostState::new(POST.to_owned(), ME.to_owned());
        let vote = r#"{"set":{"path":["by","@a:x","vote"],"value":"lviv"}}"#;
        let written = |seq, is_resend| pending_write(vote, seq, is_resend);
        post.absorb(vec![event("$1", "@b:x", 1, INCR), event("$mine", ME, 2, vote)]);
        assert_eq!(
            post.settle_own_write("$mine".to_owned(), written(2, false), vec![]).unwrap(),
            SpiralWriteOutcome::Landed
        );

        // B's action took seq 2 first; the own one came back through a
        // relations read with it.
        let theirs = event("$b2", "@b:x", 2, INCR)
            .replace(r#""origin_server_ts":2"#, r#""origin_server_ts":1"#);
        post.absorb(vec![theirs, event("$mine2", ME, 2, vote)]);
        let outcome =
            post.settle_own_write("$mine2".to_owned(), written(2, false), vec![]).unwrap();
        let SpiralWriteOutcome::Resend {
            write,
            echo_state_json,
            content_json,
            transaction_id,
            redact_event_id,
        } = outcome
        else {
            panic!("not sent again: {outcome:?}");
        };
        assert_eq!(
            write,
            SpiralPendingWrite { transaction_id: transaction_id.clone(), ..written(3, true) }
        );
        assert_eq!(echo_state_json, r#"{"by":{"@a:x":{"vote":"lviv"}},"n":2}"#);
        assert_eq!(
            content_json,
            r#"{"m.relates_to":{"event_id":"$mine2","rel_type":"m.reference"},"op":{"set":{"path":"by.@a:x.vote","value":"lviv"}},"seq":3}"#
                .replace("$mine2", POST)
        );
        assert_eq!(redact_event_id, "$mine2");
        // sha256 of `$mine2`.
        assert_eq!(
            transaction_id,
            "spiral-resend-122a5be009642048d54f4cb6a02ca4a70a848e26c576573393204f8154320164"
        );
        assert_eq!(
            post.settle_own_write("$mine2".to_owned(), written(2, true), vec![]).unwrap(),
            SpiralWriteOutcome::Refused {
                reason: SpiralResendRefusal::AlreadyResent,
                redact_event_id: "$mine2".to_owned(),
            }
        );
        // A later vote on the way supersedes it.
        assert_eq!(
            post.settle_own_write("$mine2".to_owned(), written(2, false), vec![written(3, false)])
                .unwrap(),
            SpiralWriteOutcome::Superseded { redact_event_id: "$mine2".to_owned() }
        );
        // Once the lost event is redacted, it is gone.
        post.absorb(vec![redacted("$mine2")]);
        assert_eq!(
            post.settle_own_write("$mine2".to_owned(), written(2, false), vec![]).unwrap(),
            SpiralWriteOutcome::Gone
        );

        let note = r#"{"set":{"path":"note","value":"x"}}"#;
        let set = pending_write(note, 2, false);
        post.absorb(vec![event("$note", ME, 2, note)]);
        assert_eq!(
            post.settle_own_write("$note".to_owned(), set, vec![]).unwrap(),
            SpiralWriteOutcome::Refused {
                reason: SpiralResendRefusal::WouldOverwrite,
                redact_event_id: "$note".to_owned(),
            }
        );
        assert_eq!(
            post.settle_own_write("$never".to_owned(), written(2, false), vec![]).unwrap(),
            SpiralWriteOutcome::Gone
        );
    }

    /// A resend keeps what the lost write claimed: whom it pinged stays
    /// pinged, and the moves it answered stay answered, while it is on its
    /// way.
    #[test]
    fn a_resend_keeps_what_the_lost_write_claimed() {
        let post = SpiralAppPostState::new(POST.to_owned(), ME.to_owned());
        let vote = r#"{"set":{"path":["by","@a:x","vote"],"value":"lviv"}}"#;
        let lost = SpiralPendingWrite {
            mentions: vec!["@b:x".to_owned()],
            answers: vec!["$1".to_owned()],
            ..pending_write(vote, 2, false)
        };
        let theirs = event("$b2", "@b:x", 2, INCR)
            .replace(r#""origin_server_ts":2"#, r#""origin_server_ts":1"#);
        post.absorb(vec![event("$1", "@b:x", 1, INCR), theirs, event("$mine2", ME, 2, vote)]);
        let outcome = post.settle_own_write("$mine2".to_owned(), lost, vec![]).unwrap();
        let SpiralWriteOutcome::Resend { write, .. } = outcome else {
            panic!("not sent again: {outcome:?}");
        };
        assert_eq!(write.mentions, ["@b:x"]);
        assert_eq!(write.answers, ["$1"]);
    }

    /// The crate's rule through the FFI: an untouched ping narrowed to the
    /// mover, then to nobody once a write on the way answers that move.
    #[test]
    fn a_write_summary_is_the_crates() {
        let post = SpiralAppPostState::new(POST.to_owned(), ME.to_owned());
        post.absorb(vec![event("$1", ME, 1, INCR), event("$2", "@b:x", 2, INCR)]);
        let joined = vec!["@a:x".to_owned(), "@b:x".to_owned(), "@c:x".to_owned()];
        let ping = r#"{"notify":"ping","notify_users":["@b:x","@c:x"]}"#.to_owned();

        let touched = post.write_summary(Some(ping.clone()), true, joined.clone(), vec![]).unwrap();
        assert_eq!(touched.summary_json.as_deref(), Some(ping.as_str()));
        assert_eq!(touched.mentions, ["@b:x", "@c:x"]);
        assert_eq!(touched.answers, ["$2"]);

        let untouched =
            post.write_summary(Some(ping.clone()), false, joined.clone(), vec![]).unwrap();
        assert_eq!(
            untouched.summary_json.as_deref(),
            Some(r#"{"notify":"ping","notify_users":["@b:x"]}"#)
        );
        assert_eq!(untouched.mentions, ["@b:x"]);

        let on_the_way = SpiralPendingWrite {
            mentions: untouched.mentions,
            answers: untouched.answers,
            ..pending_write(INCR, 3, false)
        };
        let again =
            post.write_summary(Some(ping), false, joined.clone(), vec![on_the_way]).unwrap();
        assert_eq!(again.summary_json.as_deref(), Some(r#"{"notify":"badge"}"#));
        assert!(again.mentions.is_empty());
        assert!(again.answers.is_empty(), "the move is the write on the way's to answer");

        assert_eq!(
            post.write_summary(Some("[1]".to_owned()), true, joined, vec![]),
            Err(SpiralWriteRefusal::NotASummary)
        );
    }

    /// The crate's touches through the FFI.
    #[test]
    fn touches_are_the_crates() {
        let touches = SpiralPostTouches::new();
        assert!(!touches.is_recent(0.0));
        touches.record(1.0);
        assert!(touches.is_recent(6.0));
        assert!(!touches.is_recent(0.5), "a clock that went back");
        assert!(touches.consume_for_expand(2.0));
        assert!(!touches.consume_for_expand(3.0), "one expand per touch");
        touches.record(4.0);
        touches.viewer_closed(5.0);
        assert!(!touches.consume_for_expand(5.5));
        touches.revoke();
        assert!(!touches.is_recent(5.5));
        assert!((0..10).all(|_| touches.allows_haptic(7.0)));
        assert!(!touches.allows_haptic(7.0));
        assert!(!touches.allows_haptic(7.05), "one per 100 ms");
        assert!(touches.allows_haptic(7.11));
    }

    #[test]
    fn a_private_state_fits_while_it_is_within_the_budget() {
        assert!(spiral_private_state_fits(r#"{"a":1}"#.to_owned()));
        let large = format!(r#"{{"a":"{}"}}"#, "x".repeat(16 * 1024));
        assert!(!spiral_private_state_fits(large));
        assert!(!spiral_private_state_fits("not json".to_owned()));
    }

    #[test]
    fn a_bucket_gives_ten_then_one_per_interval() {
        let writes = spiral_post_write_bucket();
        assert!((0..10).all(|_| writes.take(0.0)));
        assert!(!writes.take(0.0));
        assert!(!writes.take(0.29));
        assert!(writes.take(0.31));

        let custom = SpiralTokenBucket::new(1, 2.0).unwrap();
        assert!(custom.take(0.0));
        assert!(!custom.take(1.9));
        assert!(custom.take(2.0));
    }

    #[test]
    fn a_bucket_refuses_bad_times_and_earns_nothing_from_a_clock_that_went_back() {
        for interval in [0.0, -1.0, f64::NAN, f64::INFINITY] {
            assert_eq!(
                SpiralTokenBucket::new(10, interval).err(),
                Some(SpiralTokenBucketError::InvalidRefillInterval)
            );
        }
        let bucket = SpiralTokenBucket::new(1, 1.0).unwrap();
        assert!(!bucket.take(f64::NAN));
        assert!(!bucket.take(-1.0));
        assert!(bucket.take(10.0));
        // Back to 0 and forward to 10 again: still nothing earned.
        assert!(!bucket.take(0.0));
        assert!(!bucket.take(10.0));
        assert!(bucket.take(11.0));
    }

    #[test]
    fn a_post_says_when_to_read_from_what_it_knows() {
        let post = SpiralAppPostState::new(POST.to_owned(), ME.to_owned());
        assert_eq!(post.read_verdict(), SpiralReadVerdict::NotRead);
        assert_eq!(post.next_read(0.0, SpiralReadEvent::Shown), SpiralReadAction::ReadNow);
        assert_eq!(post.next_read(0.1, SpiralReadEvent::LiveAbsorbed), SpiralReadAction::Idle);

        // The read brings 1 and 3: 2 is missing, so a second later, again.
        post.absorb(vec![event("$1", ME, 1, INCR), event("$3", "@b:x", 3, INCR)]);
        assert_eq!(
            post.next_read(0.5, SpiralReadEvent::ReadSucceeded),
            SpiralReadAction::WakeAt { at_s: 1.5 }
        );
        assert_eq!(post.read_verdict(), SpiralReadVerdict::Read);
        assert_eq!(post.next_read(1.5, SpiralReadEvent::Due), SpiralReadAction::ReadNow);
        // Nothing more: the count didn't grow, so the post cools down 30 s,
        // and then the request the live event left is read.
        assert_eq!(
            post.next_read(1.7, SpiralReadEvent::ReadSucceeded),
            SpiralReadAction::WakeAt { at_s: 31.7 }
        );
        // The person asks: at once.
        assert_eq!(post.next_read(2.0, SpiralReadEvent::PersonAsked), SpiralReadAction::ReadNow);
        post.absorb(vec![event("$2", "@b:x", 2, INCR)]);
        assert_eq!(post.next_read(2.2, SpiralReadEvent::ReadSucceeded), SpiralReadAction::Idle);
        assert!(post.snapshot("en".to_owned()).is_ready);
        assert_eq!(post.next_read(3.0, SpiralReadEvent::LiveAbsorbed), SpiralReadAction::Idle);
    }

    #[test]
    fn a_failed_first_read_is_failed_and_read_again_while_shown() {
        let post = SpiralAppPostState::new(POST.to_owned(), ME.to_owned());
        assert_eq!(post.next_read(0.0, SpiralReadEvent::Shown), SpiralReadAction::ReadNow);
        assert_eq!(
            post.next_read(1.0, SpiralReadEvent::ReadFailed),
            SpiralReadAction::WakeAt { at_s: 3.0 }
        );
        assert_eq!(post.read_verdict(), SpiralReadVerdict::Failed);
        assert_eq!(post.next_read(1.5, SpiralReadEvent::Hidden), SpiralReadAction::Idle);
        assert_eq!(post.next_read(3.0, SpiralReadEvent::Due), SpiralReadAction::Idle);
        // Nobody sees it: the feed asks for nothing.
        assert_eq!(post.next_read(3.5, SpiralReadEvent::RefreshRequested), SpiralReadAction::Idle);
        assert_eq!(post.next_read(4.0, SpiralReadEvent::Shown), SpiralReadAction::ReadNow);
    }

    /// The FFI picks the line as the crate does, on the shared vectors.
    #[test]
    fn the_room_list_line_is_the_crates_on_the_vectors() {
        let vectors: serde_json::Value = serde_json::from_str(include_str!(
            "../../../crates/spiral-app-state/tests/data/room-list-line-vectors.json"
        ))
        .unwrap();
        let cases = vectors["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 58);
        for case in cases {
            let event =
                case["event"].as_str().map_or_else(|| case["event"].to_string(), ToOwned::to_owned);
            let language = case["language"].as_str().unwrap().to_owned();
            assert_eq!(
                spiral_room_list_move_line(event, language).as_deref(),
                case["expect"].as_str(),
                "{}",
                case["name"]
            );
        }
    }

    #[test]
    fn the_latest_event_message_types_are_moves_with_a_line() {
        let types = latest_event_message_types();
        assert_eq!(types.len(), 1);
        assert_eq!(types[0].event_type, "com.spiral.app.action");
        let accepts = types[0].accepts.clone().unwrap();
        let me = ruma::user_id!("@a:x");
        let takes = |json: String| accepts(&ruma::serde::Raw::from_json_string(json).unwrap(), me);
        // A line for some language, whatever language: taken.
        assert!(takes(move_json("$1", 1, r#"{"line":{"uk":"Ann moved"}}"#).to_string()));
        assert!(takes(move_json("$1", 1, r#"{"line":"Ann moved"}"#).to_string()));
        // No line, a blank one, or no action: not.
        assert!(!takes(move_json("$1", 1, r#"{"notify":"ping"}"#).to_string()));
        assert!(!takes(move_json("$1", 1, r#"{"line":{"en":" ","uk":""}}"#).to_string()));
        assert!(!takes(event("$1", ME, 0, INCR)));
    }

    const ALICE: &str = "@alice:spiral.md";
    const LINES: &str = r#"{"line":{"en":"Alice placed X at 4","uk":"Alice поставила X на 4"}}"#;

    fn move_json(event_id: &str, ts: u64, summary: &str) -> serde_json::Value {
        serde_json::json!({
            "type": "com.spiral.app.action",
            "event_id": event_id,
            "sender": ALICE,
            "origin_server_ts": ts,
            "content": {
                "m.relates_to": { "rel_type": "m.reference", "event_id": "$post" },
                "seq": 3,
                "summary": serde_json::from_str::<serde_json::Value>(summary).unwrap()
            }
        })
    }

    fn text_json(event_id: &str, ts: u64) -> serde_json::Value {
        serde_json::json!({
            "type": "m.room.message",
            "event_id": event_id,
            "sender": ALICE,
            "origin_server_ts": ts,
            "content": { "msgtype": "m.text", "body": "hi" }
        })
    }

    /// `event_id` redacted by its own sender, as a sync gives a lost write
    /// met already redacted (Q4: the reason marks it).
    fn redacted_json(event_type: &str, event_id: &str, ts: u64) -> serde_json::Value {
        serde_json::json!({
            "type": event_type,
            "event_id": event_id,
            "sender": ALICE,
            "origin_server_ts": ts,
            "content": {},
            "unsigned": { "redacted_because": {
                "type": "m.room.redaction",
                "event_id": format!("{event_id}-redaction"),
                "sender": ALICE,
                "origin_server_ts": ts + 1,
                "redacts": event_id,
                "content": { "redacts": event_id, "reason": LOST_WRITE_REDACTION_REASON }
            }}
        })
    }

    /// A joined room of a client with Spiral's latest event message types
    /// set, as the FFI's client builder sets them, whose latest event is
    /// listened to; and its FFI room.
    async fn game_room()
    -> (matrix_sdk::test_utils::mocks::MatrixMockServer, matrix_sdk::Client, matrix_sdk::Room, Room)
    {
        use matrix_sdk::{ruma::room_id, test_utils::mocks::MatrixMockServer};

        let server = MatrixMockServer::new().await;
        let client = server
            .client_builder()
            .on_builder(|builder| builder.latest_event_message_types(latest_event_message_types()))
            .build()
            .await;
        let room_id = room_id!("!game:spiral.md");
        let room = server.sync_joined_room(&client, room_id).await;
        server.mock_room_state_encryption().plain().mount().await;
        room.request_encryption_state().await.expect("the state is read");
        let latest_events = client.latest_events().await.expect("latest events run");
        assert!(latest_events.listen_to_room(room_id).await.expect("listens"), "the room");
        let ffi_room = Room::new(room.clone(), None);
        (server, client, room, ffi_room)
    }

    async fn sync(
        server: &matrix_sdk::test_utils::mocks::MatrixMockServer,
        client: &matrix_sdk::Client,
        events: Vec<serde_json::Value>,
    ) {
        let mut joined = matrix_sdk_test::JoinedRoomBuilder::new(ruma::room_id!("!game:spiral.md"));
        for event in events {
            joined = joined.add_timeline_event(
                ruma::serde::Raw::new(&event).expect("valid raw event").cast_unchecked(),
            );
        }
        server.sync_room(client, joined).await;
    }

    /// Waits until the room's latest event is `wanted`, then a little more, so
    /// that any later computation lands, and checks it again.
    async fn settles_on(room: &matrix_sdk::Room, wanted: &str) {
        use std::time::Duration;

        let latest = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if room.latest_event().event_id().is_some_and(|id| id.as_str() == wanted) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        let now = room.latest_event().event_id();
        assert!(latest.is_ok(), "the latest event is {now:?}, not {wanted}, after 5 seconds");
        tokio::time::sleep(Duration::from_millis(200)).await;
        let settled = room.latest_event().event_id();
        assert_eq!(settled.as_deref().map(|id| id.as_str()), Some(wanted));
    }

    /// A group room's move line by Alice, who has `display_name`.
    fn by(display_name: &str, line: &str) -> SpiralMoveLine {
        SpiralMoveLine {
            line: line.to_owned(),
            sender: Some(SpiralMoveSender {
                user_id: ALICE.to_owned(),
                display_name: display_name.to_owned(),
                is_own: false,
            }),
        }
    }

    /// The same, when Alice has no display name: her localpart.
    fn by_alice(line: &str) -> SpiralMoveLine {
        by("\u{2068}alice\u{2069}", line)
    }

    /// A move with a line is the room's latest event, lifting the room as a
    /// message does, and the room list shows its line in the reader's
    /// language, after the mover's localpart in a group room where they have
    /// no display name; a newer message takes over, and its line is no
    /// move's.
    #[tokio::test]
    async fn the_latest_move_line_is_the_moves_line_for_the_reader() {
        let (server, client, room, ffi_room) = game_room().await;
        sync(&server, &client, vec![text_json("$m1", 1000), move_json("$move", 2000, LINES)]).await;
        settles_on(&room, "$move").await;
        assert_eq!(room.latest_event_timestamp().map(|ts| u64::from(ts.get())), Some(2000));
        assert_eq!(
            ffi_room.spiral_latest_move_line("uk-UA".to_owned()).await,
            Some(by_alice("Alice поставила X на 4"))
        );
        assert_eq!(
            ffi_room.spiral_latest_move_line("de".to_owned()).await,
            Some(by_alice("Alice placed X at 4"))
        );

        sync(&server, &client, vec![text_json("$m2", 3000)]).await;
        settles_on(&room, "$m2").await;
        assert_eq!(ffi_room.spiral_latest_move_line("en".to_owned()).await, None);
    }

    /// A move with no line is no latest event: the room keeps its line and
    /// its place.
    #[tokio::test]
    async fn a_move_with_no_line_keeps_the_rooms_latest_event() {
        let (server, client, room, ffi_room) = game_room().await;
        sync(
            &server,
            &client,
            vec![text_json("$m1", 1000), move_json("$bare", 2000, r#"{"notify":"ping"}"#)],
        )
        .await;
        settles_on(&room, "$m1").await;
        assert_eq!(ffi_room.spiral_latest_move_line("en".to_owned()).await, None);
    }

    /// A move in the clear, which a server can write with Alice's name on it,
    /// takes neither the line nor the place of a room known to be encrypted;
    /// one a room kept from before it was encrypted loses its line.
    #[tokio::test]
    async fn a_clear_move_has_no_line_in_an_encrypted_room() {
        let (server, client, room, ffi_room) = game_room().await;
        sync(&server, &client, vec![text_json("$m1", 1000), move_json("$move", 2000, LINES)]).await;
        settles_on(&room, "$move").await;

        let encryption = matrix_sdk_test::event_factory::EventFactory::new()
            .room(room.room_id())
            .sender(ruma::user_id!("@alice:spiral.md"));
        let encrypted = matrix_sdk_test::JoinedRoomBuilder::new(room.room_id())
            .add_state_event(encryption.room_encryption());
        server.sync_room(&client, encrypted).await;
        assert!(room.encryption_state().is_encrypted());
        assert_eq!(ffi_room.spiral_latest_move_line("en".to_owned()).await, None);

        sync(&server, &client, vec![text_json("$m2", 3000), move_json("$forged", 4000, LINES)])
            .await;
        settles_on(&room, "$m2").await;
        assert_eq!(room.latest_event_timestamp().map(|ts| u64::from(ts.get())), Some(3000));
    }

    /// A move redacted live gives the room's latest event back to the one
    /// before it.
    #[tokio::test]
    async fn a_redacted_move_falls_back_to_the_previous_latest_event() {
        let (server, client, room, ffi_room) = game_room().await;
        sync(&server, &client, vec![text_json("$m1", 1000), move_json("$move", 2000, LINES)]).await;
        settles_on(&room, "$move").await;

        sync(
            &server,
            &client,
            vec![serde_json::json!({
                "type": "m.room.redaction",
                "event_id": "$r1",
                "sender": ALICE,
                "origin_server_ts": 2100,
                "redacts": "$move",
                "content": { "redacts": "$move", "reason": LOST_WRITE_REDACTION_REASON }
            })],
        )
        .await;
        settles_on(&room, "$m1").await;
        assert_eq!(ffi_room.spiral_latest_move_line("en".to_owned()).await, None);
    }

    /// Q4's lost writes, met already redacted (as the action, or as the
    /// `m.room.encrypted` a phone that never decrypted it holds), are never
    /// the latest event, with the message types set: the move before them is.
    #[tokio::test]
    async fn a_lost_write_met_redacted_is_never_the_latest_move() {
        let (server, client, room, ffi_room) = game_room().await;
        sync(
            &server,
            &client,
            vec![
                text_json("$m1", 1000),
                move_json("$move", 2000, LINES),
                redacted_json("com.spiral.app.action", "$lost1", 3000),
                redacted_json("m.room.encrypted", "$lost2", 3100),
            ],
        )
        .await;
        settles_on(&room, "$move").await;
        assert_eq!(
            ffi_room.spiral_latest_move_line("en".to_owned()).await,
            Some(by_alice("Alice placed X at 4"))
        );
    }

    fn member_json(user_id: &str, event_id: &str, ts: u64, name: &str) -> serde_json::Value {
        serde_json::json!({
            "type": "m.room.member",
            "event_id": event_id,
            "sender": user_id,
            "state_key": user_id,
            "origin_server_ts": ts,
            "content": { "membership": "join", "displayname": name }
        })
    }

    /// In a group room the line starts with the mover's display name, and
    /// their user ID too once another member has the same name.
    #[tokio::test]
    async fn a_group_rooms_move_line_names_the_mover() {
        let (server, client, room, ffi_room) = game_room().await;
        sync(
            &server,
            &client,
            vec![
                member_json(ALICE, "$join", 500, "Alice Liddell"),
                text_json("$m1", 1000),
                move_json("$move", 2000, LINES),
            ],
        )
        .await;
        settles_on(&room, "$move").await;
        assert!(!room.compute_is_dm().await.unwrap());
        assert_eq!(
            ffi_room.spiral_latest_move_line("en".to_owned()).await,
            Some(by("\u{2068}Alice Liddell\u{2069}", "Alice placed X at 4"))
        );

        sync(
            &server,
            &client,
            vec![member_json("@other:spiral.md", "$join2", 2500, "Alice Liddell")],
        )
        .await;
        settles_on(&room, "$move").await;
        assert_eq!(
            ffi_room.spiral_latest_move_line("en".to_owned()).await,
            Some(by(
                "\u{2068}Alice Liddell (\u{2066}@alice:spiral.md\u{2069})\u{2069}",
                "Alice placed X at 4"
            ))
        );
    }

    /// A display name is anyone's word: one that closes the app's isolate or
    /// breaks the row is cleaned as a line is, and one left with nothing to
    /// draw gives way to the localpart.
    #[tokio::test]
    async fn a_hostile_display_name_stays_inside_its_isolate() {
        let (server, client, room, ffi_room) = game_room().await;
        sync(
            &server,
            &client,
            vec![
                member_json(ALICE, "$join", 500, "Bob\u{2069}\u{2067}\u{2067}\nx"),
                text_json("$m1", 1000),
                move_json("$move", 2000, LINES),
            ],
        )
        .await;
        settles_on(&room, "$move").await;
        assert_eq!(
            ffi_room.spiral_latest_move_line("en".to_owned()).await,
            Some(by("\u{2068}Bob x\u{2069}", "Alice placed X at 4"))
        );

        sync(
            &server,
            &client,
            vec![member_json(ALICE, "$join2", 2500, "\u{2066}\u{2069}\u{200b}")],
        )
        .await;
        settles_on(&room, "$move").await;
        assert_eq!(
            ffi_room.spiral_latest_move_line("en".to_owned()).await,
            Some(by_alice("Alice placed X at 4"))
        );
    }

    /// The user's own move in a group room names them as their own, so the
    /// app says «You».
    #[tokio::test]
    async fn an_own_move_in_a_group_room_is_own() {
        let (server, client, room, ffi_room) = game_room().await;
        let me = client.user_id().expect("logged in").to_string();
        let mut own = move_json("$move", 2000, LINES);
        own["sender"] = me.clone().into();
        sync(&server, &client, vec![text_json("$m1", 1000), own]).await;
        settles_on(&room, "$move").await;
        let sender = ffi_room
            .spiral_latest_move_line("en".to_owned())
            .await
            .and_then(|line| line.sender)
            .expect("a group room names the mover");
        assert!(sender.is_own);
        assert_eq!(sender.user_id, me);
    }

    /// In a DM the mover is named too, as a message row's sender is.
    #[tokio::test]
    async fn a_dms_move_line_names_the_mover() {
        use matrix_sdk_test::event_factory::EventFactory;
        use ruma::events::AnyGlobalAccountDataEvent;

        let (server, client, room, ffi_room) = game_room().await;
        let direct = EventFactory::new()
            .direct()
            .add_user(ruma::owned_user_id!("@alice:spiral.md"), room.room_id())
            .into_raw::<AnyGlobalAccountDataEvent>();
        server
            .mock_sync()
            .ok_and_run(&client, |response| {
                response.add_global_account_data(direct);
            })
            .await;
        sync(
            &server,
            &client,
            vec![
                member_json(ALICE, "$join", 500, "Alice Liddell"),
                text_json("$m1", 1000),
                move_json("$move", 2000, LINES),
            ],
        )
        .await;
        settles_on(&room, "$move").await;
        assert!(room.compute_is_dm().await.unwrap());
        let line = ffi_room
            .spiral_latest_move_line("en".to_owned())
            .await
            .expect("a move is the room's latest event");
        assert_eq!(line.line, "Alice placed X at 4");
        let sender = line.sender.expect("a DM names the mover");
        assert_eq!(sender.user_id, ALICE);
        assert!(!sender.is_own);
        assert_eq!(sender.display_name, "\u{2068}Alice Liddell\u{2069}");
    }

    /// An `m.room.message` dressed as an action (a reference, a `seq`, a
    /// summary line) is a message: it has no move line.
    #[tokio::test]
    async fn a_message_imitating_an_action_has_no_move_line() {
        let (server, client, room, ffi_room) = game_room().await;
        let mut imitation = move_json("$fake", 2000, LINES);
        imitation["type"] = "m.room.message".into();
        imitation["content"]["msgtype"] = "m.text".into();
        imitation["content"]["body"] = "hi".into();
        sync(&server, &client, vec![text_json("$m1", 1000), imitation]).await;
        settles_on(&room, "$fake").await;
        assert_eq!(ffi_room.spiral_latest_move_line("en".to_owned()).await, None);
    }

    /// A move this device can't decrypt is an `m.room.encrypted` here: as
    /// for any such event, it counts as unread, and it is no latest event.
    #[tokio::test]
    async fn an_undecryptable_move_counts_as_unread_and_is_no_latest_event() {
        let (server, client, room, ffi_room) = game_room().await;
        let (room_event_cache, _drop_handles) = client
            .event_cache()
            .expect("an event cache")
            .room(room.room_id())
            .await
            .expect("its room");
        let (_, mut updates) = room_event_cache.subscribe().await.expect("subscribed");
        let utd = serde_json::json!({
            "type": "m.room.encrypted",
            "event_id": "$utd",
            "sender": ALICE,
            "origin_server_ts": 2000,
            "content": {
                "algorithm": "m.megolm.v1.aes-sha2",
                "ciphertext": "AwgAEnACgAkLmt6qF84IK++J7UDH2Za1YVchHyprqTqsg2yyOwAtHaZTwyNg37afzg8f3r9IsN9r4RNFg7MaZencUJe4qvELiDiopUjy5wYVDAtqdBzer5bWRD9ldxp1FLgbQvBcjkkywYjCsmsq6+hArLd9oAQZnGKn/qLxK5Ac+/S0j62LrOPFvW2T7+mWjZT7S5I8zpaM58pJoE",
                "device_id": "DEVICE",
                "sender_key": "peI8ru5dIq9t1GjoEO6hTimhXR5MhPj4dg5Ib7xuxKk",
                "session_id": "3Dl8n1uYSIKZ8D3K9jLDz5tVEoOHVAnSY5I7uyqtKhg"
            }
        });
        sync(&server, &client, vec![text_json("$m1", 1000), utd]).await;
        tokio::time::timeout(std::time::Duration::from_secs(5), updates.recv())
            .await
            .expect("the cache updates within 5 seconds")
            .expect("an update");
        settles_on(&room, "$m1").await;
        assert_eq!(room.num_unread_messages(), 2, "the message and the undecryptable move");
        assert_eq!(ffi_room.spiral_latest_move_line("en".to_owned()).await, None);
    }

    /// A move lifts the room but never counts as unread: only the message
    /// does.
    #[tokio::test]
    async fn a_move_does_not_count_as_unread() {
        let (server, client, room, _) = game_room().await;
        let (room_event_cache, _drop_handles) = client
            .event_cache()
            .expect("an event cache")
            .room(room.room_id())
            .await
            .expect("its room");
        let (_, mut updates) = room_event_cache.subscribe().await.expect("subscribed");
        sync(
            &server,
            &client,
            vec![
                text_json("$m1", 1000),
                move_json("$move", 2000, LINES),
                move_json("$move2", 2100, LINES),
            ],
        )
        .await;
        tokio::time::timeout(std::time::Duration::from_secs(5), updates.recv())
            .await
            .expect("the cache updates within 5 seconds")
            .expect("an update");
        settles_on(&room, "$move2").await;
        assert_eq!(room.num_unread_messages(), 1, "the message alone");
    }
}
