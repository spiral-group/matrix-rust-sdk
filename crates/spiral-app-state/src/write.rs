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

//! What a client checks and builds before it writes an action, and what
//! becomes of the write once its own event is back.
//!
//! # A lost write
//!
//! Of two actions with one `seq` the first in room order is kept and the other
//! dropped (D18, «Перший виграє»). When the dropped one is the person's own,
//! the crate decides what follows (the operator, 2026-12-06, «Повтор, інакше
//! підказка»), in one call made when the write's own event is back, from the
//! live feed or a relations read alike ([`PostReader::settle_own_write`]).
//! The app adds no rule of its own about when a write lost.
//!
//! * The write is **lost** only when the reader holds another action that came
//!   first at its `seq` in room order. An action the read missed cannot make a
//!   held write lose in the reader's eyes, so a lost write is never claimed on
//!   a guess.
//! * A member of a lost write is **overridden** when a later write of the same
//!   person writes where it wrote: the same path, one above it or one below it
//!   (a vote then a change of it, a like then an unlike). Later means a write
//!   still on the way with a higher `seq`, or an action of theirs the fold
//!   keeps after the lost one in room order, from any of their devices; an
//!   older write still on the way overrides nothing. Two members that only add
//!   the same way to one path (two `incr`, two `listAppend`) count the same in
//!   any order and override nothing. When every member is overridden the write
//!   is **superseded**: dropped, nothing sent again, nothing shown.
//! * Otherwise a lost write is **sent again once**, at the next `seq`, when the
//!   whole of it, overridden members included, is safe to send again (the rule
//!   below) and the checks of [`PostReader::prepare_write`] accept it on the
//!   new state. What is sent is what stands: the overridden members are left
//!   out (`[incr a, set by.<me>.x]`, then a later write of the person's to
//!   `by.<me>.x`: `incr a` is sent again). The resend carries
//!   [`PendingWrite::is_resend`], and a resend that loses again is refused: no
//!   ping-pong between phones. The crate builds its content: no mentions, since
//!   the lost event already pinged them, and the lost event's own summary only
//!   when nothing was left out of the operation (a part of it is no longer what
//!   the summary says).
//! * Otherwise it is **refused**, and the app tells the person their move
//!   didn't count; they move again. So is a write the post cut past
//!   [`crate::limits::MAX_KNOWN_ACTIONS`]: no reader applies it.
//!
//! The crate does not run the post's code, so what a write means is judged by
//! its operation, member by member. A write is safe to send again when every
//! member either writes into the person's own namespace (`by.<own user>`,
//! which nobody else writes: a poll vote keyed by the voter) or only adds to
//! what stands at its path: an `incr` of a number or of nothing, a
//! `listAppend` to a list or to nothing, under parents that are objects or
//! nothing. It is judged on the state the resend would apply on, the writes
//! still on the way included, member by member as a batch applies them.
//! Everything else on a shared path (`set`, `setIfAbsent`, `del`,
//! `listRemove`, and an `incr` or `listAppend` that would replace what is
//! there) may overwrite or depend on what another member just wrote, so it
//! makes the whole write not resendable, even when a later write of the
//! person's overrides that member: a write that holds one is superseded when
//! every member is overridden, and refused otherwise, never sent in part.
//!
//! The convention a post follows: a shared `set` makes a write a turn, and a
//! turn is never sent again. A chess move sets `at` beside its `listAppend` of
//! the move, a word of a word chain sets `at` beside its word, a press of a
//! button sets `lastBy` beside its count: lost, each is refused and the person
//! moves again, never resent as a stale move. A tally, a list entry or a vote
//! keyed by the voter is sent again.
//!
//! # The lost event is redacted
//!
//! A lost write stays in the room, and a redacted action spends nothing: if
//! the action that beat it were redacted at any later time (moderation, an
//! account deleted, an undo), the lost write would be kept again, beside its
//! resend, or as a move the person was told didn't count. So every outcome
//! that lets a lost write go ([`WriteOutcome::Resend`],
//! [`WriteOutcome::Refused`], [`WriteOutcome::Superseded`]) names its event in
//! `redact_event_id`, and the app redacts it. A redacted action never comes
//! back, and asking about it again answers [`WriteOutcome::Gone`]. The app
//! sends the redaction through its normal send path, retries it once if that
//! send fails (offline, say), then gives up; giving up leaves only that one
//! event open to coming back if the action that beat it is redacted later.
//! A known limit: a write the app let go (a maybe-sent write that encryption
//! then refused) is never asked about again, so its event, should it land
//! and lose its `seq`, is not redacted.
//!
//! The redaction carries the reason [`LOST_WRITE_REDACTION_REASON`], and no
//! other redaction does. A device that meets the event already redacted (it
//! was offline, it is new, or a back pagination brings the event back) may
//! hold it as an `m.room.encrypted` with no content left, which says nothing
//! of a move: the reason is what tells it, and the timeline shows no row for
//! it, only when its own sender redacted it so ([`is_lost_write_redaction`]).
//! A moderator's removal, and every redaction made before this rule, still
//! show.
//!
//! The redaction is remembered (D14) and explains no hole on a reader that
//! held the lost event, since its `seq` is still held by the action that won
//! it: that reader gives it no credit, so collisions never make a short read
//! look complete. A reader that hears of the redaction before it knows the
//! lost event credits it: the known limit of [`crate::Completeness`].
//!
//! # What the app does
//!
//! * Send a write the person made under its [`PreparedWrite::transaction_id`],
//!   on the first send and on every try of its own, and keep the ID with the
//!   pending write for as long as it keeps the write. The write stays pending
//!   while the tries run; a send that still fails «not sent», or that
//!   encryption refuses, lets it go.
//! * Ask once per event ID, when the event is back, after absorbing it. A write
//!   whose event ID the app doesn't know (its send under way, one that may have
//!   been sent) is asked about by its transaction ID
//!   ([`PostReader::settle_returned_write`]), which finds the event from a read
//!   or the live feed and answers alike.
//! * Redact every lost write with the reason [`LOST_WRITE_REDACTION_REASON`],
//!   and nothing else with it.
//! * Keep `is_resend` with the pending write for as long as it keeps the write.
//! * On a resend, replace the lost write with the resend among the pending
//!   writes, redact the lost event, then send the resend's content under its
//!   `transaction_id`, and let the send retry under it; a send that still fails
//!   is the move that didn't count. Redact first: the retries can take minutes,
//!   and a redaction queued behind them is never sent if the post closes
//!   meanwhile. The lost write is out of the pending writes already, and its
//!   `seq` stays spent by the winner, so the redaction frees nothing.
//!
//! Pending writes live in the app's memory only. After the process dies, or
//! the post is opened again, they are gone, and a write lost before that is
//! never settled: neither sent again nor redacted, as before this rule.
//!
//! # Limits of the answer
//!
//! A read that came back short does not change the answer's truth. A write
//! the reader holds as lost did lose, whatever else is missing; a safe write
//! means the same on any state, so it is sent again on a partial one too and
//! lands, in room order, on the full state.
//!
//! [`WriteOutcome::Landed`] can turn out wrong, short read or not: room order
//! is `origin_server_ts`, then the event ID, so an action that beat the write
//! may still arrive after the answer (a read that missed it, or one delivered
//! late). The write is then dropped as D18 drops any, and nothing is sent
//! again or shown, since the app asked once and let the write go.
//!
//! A resend pings nobody, and the lost event is redacted: whom the lost write
//! mentioned had their push, but stops being awaited (`awaiting` counts the
//! mentions of actions that are still there). Accepted, so that no one is
//! pinged twice for one move.
//!
//! Between a resend and the redaction of the lost event, a redaction of the
//! action that beat it brings the lost write back beside its resend: a vote
//! keyed by the voter is the same twice, an `incr` or `listAppend` counts
//! twice. Redacting first, as the app does, leaves that window to the
//! redaction's own way to the server.
//!
//! A write whose tries all fail after the server took one of them: every try
//! goes under the same `transaction_id`, so the server keeps one event
//! however many reached it. How long the send tries is the FFI's
//! (`send_raw_returning_event_id`): a write's first send answers within 29 s
//! of the host's start on it, before the post's bridge gives up at 30 s, and
//! says the write may have been sent once any try may have reached the
//! server; a resend is tried until the client's own backoff gives up. The
//! event of a write that may have been sent is found by its transaction ID
//! when it returns, and settles the write: the move counts once. The server
//! keeps a transaction for a day, per device: a try after that is a new
//! event, a copy of the same `seq` that the fold drops and
//! [`WriteOutcome::Duplicate`] redacts; a try from another device is another
//! write.
//!
//! A write that may have been sent and that encryption then refuses is let
//! go, with nothing said: its sending stops, and the room decides. If its
//! event landed, it counts when it arrives, as any action the room holds; if
//! not, the move the post showed as sent is gone when the fold reads the
//! room, silently (the one known silent case). Its `seq` is free again for
//! the app; should its event land after a newer write reused that `seq`, the
//! landed event came first, and the newer write is lost, sent again once or
//! refused, as any lost write.
//!
//! A post closed during those retries: the app's scope for the post cancels
//! the send, the lost event is already redacted, and the move is gone without
//! a notice, unless an earlier try reached the server. The window is as long
//! as the network stays down, up to that cap. Whether a resend outlives the
//! post's session is each app's to decide at its swap.

use spiral_app_artifact::digest;
use uuid::Uuid;

use crate::{
    action::{ENCRYPTED_EVENT_TYPE, EVENT_TYPE, text},
    fold::{Replay, Step, replay},
    json::{Json, Members, Numbers, Style},
    limits::{MAX_CONTENT_BYTES, MAX_KNOWN_ACTIONS, MAX_MENTION_BYTES, MAX_MENTIONS, MAX_SEQ},
    operation::{Operation, Owner},
    reader::PostReader,
    state::State,
    summary::{capped_line, is_summary},
};

/// A write that may go out.
#[derive(Clone, Debug, PartialEq)]
pub struct PreparedWrite {
    /// The state with everything pending and this write applied: shown at
    /// once, before the round trip.
    pub echo: State,
    /// The number the action carries.
    pub seq: u32,
    /// The transaction ID the write goes under, on its first send and on
    /// every try the app makes of it: a try whose answer was lost is the same
    /// event at the server, never a second one. Random, `spiral-write-` and
    /// 32 lowercase hex digits, fresh for every write: a redacted action frees
    /// its `seq` for the next write, so the post and the `seq` name no write
    /// for good.
    pub transaction_id: String,
}

/// A write of the client's own still on the way: sent, not yet read back.
#[derive(Clone, Debug, PartialEq)]
pub struct PendingWrite {
    /// The `seq` it was sent with.
    pub seq: u32,
    /// What it does.
    pub operation: Operation,
    /// It is a lost write sent again ([`WriteOutcome::Resend`]): if it loses
    /// too, it is not sent a third time.
    pub is_resend: bool,
}

/// What becomes of a write of the client's own once its event is back
/// ([`PostReader::settle_own_write`]).
#[derive(Clone, Debug, PartialEq)]
pub enum WriteOutcome {
    /// Its event is the first at its `seq` in room order: the write counts.
    /// Nothing to do.
    Landed,
    /// Another action came first at its `seq`, and what of the write still
    /// stands means the same on the new state: put `write` in its place among
    /// the writes on the way, send `content_json`, and redact the lost event.
    /// Nothing is shown.
    Resend {
        /// What is sent again, at the next `seq`, marked as a resend: the
        /// write's operation, less the members a later write of the same
        /// person overrode.
        write: PendingWrite,
        /// The state with every write on the way and this one applied.
        echo: State,
        /// The action's `content`, ready to send as it is: no mentions (the
        /// lost event already pinged them), and the lost event's own summary
        /// only when the operation is the original unchanged.
        content_json: String,
        /// The transaction ID it goes under, every time it is tried: a try
        /// whose answer was lost is the same event at the server, never
        /// a second one.
        transaction_id: String,
        /// The lost event, to redact.
        redact_event_id: String,
    },
    /// The write lost its `seq`, or was cut, and is not sent again: tell the
    /// person their move didn't count, and redact the event.
    Refused {
        /// Why it is not sent again.
        reason: ResendRefusal,
        /// The lost event, to redact.
        redact_event_id: String,
    },
    /// Another action came first at its `seq`, and later writes of the same
    /// person override every member of it: it no longer says anything they
    /// want. Drop it, show nothing, and redact the event.
    Superseded {
        /// The lost event, to redact.
        redact_event_id: String,
    },
    /// An earlier event of the same write, under the same transaction ID and
    /// `seq`, came first: a try sent again after the server had forgotten the
    /// ID made a second event. The write counts through the first, or is
    /// settled with it; this copy is no move. Drop it, show nothing, and
    /// redact this event.
    Duplicate {
        /// The copy, to redact.
        redact_event_id: String,
    },
    /// The reader holds no action by its event ID and none was cut: it was
    /// redacted (a lost one the app redacted included), or isn't absorbed yet,
    /// which is the app's to do first. The write leaves; nothing is sent,
    /// shown or redacted.
    Gone,
}

/// A write of the client's own whose event is back, found by its transaction
/// ID ([`PostReader::settle_returned_write`]).
#[derive(Clone, Debug, PartialEq)]
pub struct ReturnedWrite {
    /// Its event: the first in room order under its transaction ID. The write
    /// is known by it from now on.
    pub event_id: String,
    /// What becomes of the write, done as [`PostReader::settle_own_write`]'s
    /// answer is.
    pub outcome: WriteOutcome,
}

/// Why a lost write is not sent again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResendRefusal {
    /// It was itself a resend: a write is sent again once.
    AlreadyResent,
    /// It may overwrite, or depend on, what somebody else wrote (the module's
    /// rule): a move made on a state that has changed.
    WouldOverwrite,
    /// It writes into another user's namespace.
    NotOwner,
    /// The post has as many actions as a reader keeps, or cut this one.
    TooManyActions,
    /// Every reader's fold would stop at the budget before all of it.
    StateTooLarge,
    /// The post has used every `seq`.
    SequenceExhausted,
    /// The resend's content is past the bound every reader holds an action to.
    ActionTooLarge,
}

/// Why a parsed operation may not be written on what is known: the checks
/// [`PostReader::prepare_write`] and a resend share.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Unwritable {
    NotOwner,
    TooManyActions,
    StateTooLarge,
    SequenceExhausted,
}

impl From<Unwritable> for WriteRefusal {
    fn from(refusal: Unwritable) -> Self {
        match refusal {
            Unwritable::NotOwner => Self::NotOwner,
            Unwritable::TooManyActions => Self::TooManyActions,
            Unwritable::StateTooLarge => Self::StateTooLarge,
            Unwritable::SequenceExhausted => Self::SequenceExhausted,
        }
    }
}

impl From<Unwritable> for ResendRefusal {
    fn from(refusal: Unwritable) -> Self {
        match refusal {
            Unwritable::NotOwner => Self::NotOwner,
            Unwritable::TooManyActions => Self::TooManyActions,
            Unwritable::StateTooLarge => Self::StateTooLarge,
            Unwritable::SequenceExhausted => Self::SequenceExhausted,
        }
    }
}

/// Why a write may not go out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteRefusal {
    /// The operation cannot be read, or holds a number other than an integer
    /// within ±(2^53 - 1) (the number rule).
    NotAnOperation,
    /// It writes into another user's namespace.
    NotOwner,
    /// Every reader's fold would stop at the budget before all of it was
    /// applied, or before something that is applied today.
    StateTooLarge,
    /// The post has as many actions as a reader keeps.
    TooManyActions,
    /// The post has used every `seq`, or it is none.
    SequenceExhausted,
    /// The summary is not a JSON object, nests deeper than
    /// [`MAX_VALUE_DEPTH`](crate::limits::MAX_VALUE_DEPTH) (the object itself
    /// is a level), or breaks the number rule: holds a number other than an
    /// integer within ±(2^53 - 1).
    NotASummary,
    /// The action is past the bound every reader holds it to.
    ActionTooLarge,
}

impl PostReader {
    /// Check a write of `own_user` against everything known and their own
    /// writes still on the way (`pending`, oldest first). It is numbered after
    /// the highest `seq` of the known actions, kept or dropped, and the pending
    /// writes; a redacted action spends nothing, so a write may take its `seq`.
    ///
    /// Decided by the fold itself, over everything known, the pending writes
    /// and this one as the newest in the room, so what is accepted here is what
    /// every reader applies. Other people's actions that arrive meanwhile can
    /// still change that.
    ///
    /// Whether the state may be written on at all ([`Self::readiness`], a read
    /// that failed) is asked before this.
    pub fn prepare_write(
        &self,
        own_user: &str,
        op_json: &str,
        pending: &[PendingWrite],
    ) -> Result<PreparedWrite, WriteRefusal> {
        let operation = Operation::parse(op_json).ok_or(WriteRefusal::NotAnOperation)?;
        Ok(self.prepare(own_user, &operation, pending)?)
    }

    /// What becomes of `write`, `own_user`'s, now that its event `event_id`
    /// is back: from the live feed or a relations read, the app absorbs it
    /// first, then asks once per event ID and lets the write go. `pending` is
    /// the user's other writes still on the way, oldest first, without this
    /// one: a resend is numbered after them, and a later one supersedes it.
    /// See the module's rule and the app's duties there.
    ///
    /// Asked whatever the reader's readiness: a lost write is certain from
    /// what is held, and a resend is safe on any state.
    #[must_use]
    pub fn settle_own_write(
        &self,
        own_user: &str,
        event_id: &str,
        write: &PendingWrite,
        pending: &[PendingWrite],
    ) -> WriteOutcome {
        let redact_event_id = event_id.to_owned();
        let kept = self.kept();
        if kept.iter().any(|action| action.event_id() == event_id) {
            return WriteOutcome::Landed;
        }
        let ordered = self.ordered();
        let Some(lost) = ordered.iter().copied().find(|action| action.event_id() == event_id)
        else {
            // A post cut past its bound keeps its first actions, so an action
            // not held may be one it cut: no reader applies it.
            return if self.is_truncated() && !self.is_redacted(event_id) {
                WriteOutcome::Refused { reason: ResendRefusal::TooManyActions, redact_event_id }
            } else {
                WriteOutcome::Gone
            };
        };
        // A copy of the same write under its transaction ID came first (the
        // server had forgotten the ID when a try was sent again): the write is
        // that one, and this copy is never a move of its own.
        let is_copy = lost.transaction_id().is_some_and(|transaction_id| {
            ordered.iter().take_while(|action| action.event_id() != event_id).any(|action| {
                action.sender() == lost.sender()
                    && action.seq() == lost.seq()
                    && action.transaction_id() == Some(transaction_id)
            })
        });
        if is_copy {
            return WriteOutcome::Duplicate { redact_event_id };
        }

        let later_actions = kept
            .iter()
            .filter(|action| action.sender() == own_user && action.position() > lost.position())
            .filter_map(|action| action.operation());
        let later_writes =
            pending.iter().filter(|newer| newer.seq > write.seq).map(|newer| &newer.operation);
        let later: Vec<&Operation> = later_actions.chain(later_writes).collect();
        let Some(operation) = write.operation.standing_after(&later) else {
            return WriteOutcome::Superseded { redact_event_id };
        };

        let refused = |reason| WriteOutcome::Refused { reason, redact_event_id: event_id.into() };
        if write.is_resend {
            return refused(ResendRefusal::AlreadyResent);
        }
        let base = self.replay_with(own_user, pending, None).state;
        if !means_the_same_on(base, own_user, &write.operation) {
            return refused(ResendRefusal::WouldOverwrite);
        }
        let PreparedWrite { echo, seq, .. } = match self.prepare(own_user, &operation, pending) {
            Ok(prepared) => prepared,
            Err(refusal) => return refused(refusal.into()),
        };
        // No mentions: the lost event already pinged them. Its summary only
        // while it still describes what is sent.
        let summary = lost.summary_text().filter(|_| operation == write.operation);
        let content_json = match resend_content(self.post_id(), &operation, seq, summary) {
            Ok(content) => content,
            Err(refusal) => return refused(refusal),
        };
        WriteOutcome::Resend {
            write: PendingWrite { seq, operation, is_resend: true },
            echo,
            content_json,
            transaction_id: resend_transaction_id(event_id),
            redact_event_id,
        }
    }

    /// What becomes of `write`, `own_user`'s, sent under `transaction_id`,
    /// if the reader holds its event, found by that ID: from the live feed or
    /// a relations read alike, whatever stage the app holds the write in
    /// (`stage`). None while no event of it is held: keep the write as it is.
    ///
    /// The app asks it, after absorbing, for every write of its own whose
    /// event ID it doesn't know: a send still under way (the event came back
    /// before the answer), and one that said it may have been sent and is sent
    /// again under its transaction ID. A write whose event ID it knows is
    /// asked about with [`Self::settle_own_write`], which this answers alike.
    /// A write the app no longer holds (refused, or failed for good) is not
    /// asked about: its event, should one land, counts as the room holds it.
    ///
    /// Its event is the first in room order of `own_user`'s actions that
    /// carry `transaction_id` (`unsigned.transaction_id`, which the server
    /// shows only to the device that sent it). The write is known by it from
    /// now on: it is not sent again, and a send of it still under way changes
    /// nothing when it answers (the same event, or a copy:
    /// [`WriteOutcome::Duplicate`]). The answer is
    /// [`Self::settle_own_write`]'s for that event. None while no event of it
    /// is held: the write stays as it is.
    #[must_use]
    pub fn settle_returned_write(
        &self,
        own_user: &str,
        transaction_id: &str,
        write: &PendingWrite,
        pending: &[PendingWrite],
    ) -> Option<ReturnedWrite> {
        let event_id = self
            .ordered()
            .into_iter()
            .find(|action| {
                action.sender() == own_user && action.transaction_id() == Some(transaction_id)
            })?
            .event_id()
            .to_owned();
        let outcome = self.settle_own_write(own_user, &event_id, write, pending);
        Some(ReturnedWrite { event_id, outcome })
    }

    fn prepare(
        &self,
        own_user: &str,
        operation: &Operation,
        pending: &[PendingWrite],
    ) -> Result<PreparedWrite, Unwritable> {
        let is_own = |owner| owner == Owner::Shared || owner == Owner::User(own_user);
        if !operation.owners().all(is_own) {
            return Err(Unwritable::NotOwner);
        }
        // A post that was cut keeps its first actions: a new one, the newest,
        // would be cut by every reader that holds them all.
        if self.is_truncated()
            || self.known_count().saturating_add(pending.len()) >= MAX_KNOWN_ACTIONS
        {
            return Err(Unwritable::TooManyActions);
        }

        let without = self.replay_with(own_user, pending, None);
        let with = self.replay_with(own_user, pending, Some(operation));
        // Past the budget nothing more is applied, and the write is the newest
        // of its pass: if any of it is dropped, more is dropped than without.
        let dropped = |replay: &Replay| replay.offered - replay.kept;
        if dropped(&with) > dropped(&without) || !fits_throughout(without.state, operation) {
            return Err(Unwritable::StateTooLarge);
        }

        let last_pending = pending.iter().map(|write| write.seq).max();
        let previous = self.highest_seq().max(last_pending.unwrap_or_default());
        if previous >= MAX_SEQ {
            return Err(Unwritable::SequenceExhausted);
        }
        Ok(PreparedWrite {
            echo: with.state,
            seq: previous + 1,
            transaction_id: write_transaction_id(),
        })
    }

    /// The state with `own_user`'s writes still on the way applied, as the fold
    /// will apply them: not one whose `seq` a known action already spent,
    /// since it lands after that one and is dropped (D18). A redacted action
    /// spends nothing, so a write on its `seq` is applied.
    #[must_use]
    pub fn echo(&self, own_user: &str, pending: &[PendingWrite]) -> State {
        self.replay_with(own_user, pending, None).state
    }

    fn replay_with(
        &self,
        own_user: &str,
        pending: &[PendingWrite],
        last: Option<&Operation>,
    ) -> Replay {
        // As the fold reads them: an action whose `seq` an earlier one spent
        // is not there, and neither is a pending write whose `seq` is spent.
        let known = self.kept().into_iter().map(Step::of);
        let pending = pending.iter().filter(|write| !self.is_spent(write.seq));
        let written = pending.map(|write| &write.operation).chain(last);
        let written = written.map(|operation| Step::written(own_user, operation));
        replay(&known.chain(written).collect::<Vec<_>>())
    }
}

/// The content of a resend, built as [`build_action`] builds any. A summary
/// it can't carry (a hand-made one past the bounds) is left out.
fn resend_content(
    post_id: &str,
    operation: &Operation,
    seq: u32,
    summary: Option<&str>,
) -> Result<String, ResendRefusal> {
    let built = match build_action(post_id, operation, seq, summary, &[]) {
        Err(WriteRefusal::NotASummary) => build_action(post_id, operation, seq, None, &[]),
        built => built,
    };
    built.map_err(|refusal| match refusal {
        WriteRefusal::SequenceExhausted => ResendRefusal::SequenceExhausted,
        // The only refusal left today: the seq was prepared within bounds,
        // the operation is the crate's own (it reads back), and there is no
        // summary left to refuse.
        WriteRefusal::ActionTooLarge
        | WriteRefusal::NotAnOperation
        | WriteRefusal::NotASummary
        | WriteRefusal::NotOwner
        | WriteRefusal::StateTooLarge
        | WriteRefusal::TooManyActions => {
            debug_assert_eq!(refusal, WriteRefusal::ActionTooLarge, "a resend is built");
            ResendRefusal::ActionTooLarge
        }
    })
}

/// The reason every lost write's redaction carries ([`WriteOutcome::Resend`],
/// [`WriteOutcome::Refused`], [`WriteOutcome::Superseded`]), and no other
/// redaction: what lets a device that meets the redacted event as an
/// `m.room.encrypted` with no content left know it was a lost move of its
/// sender, and show no row for it ([`is_lost_write_redaction`]). Cleartext in
/// every room, encrypted ones included (the operator, 2026-12-07, «Так,
/// маркер»). Compared exactly.
pub const LOST_WRITE_REDACTION_REASON: &str = "com.spiral.app.lost_write";

/// The type of the event a redacted event's `unsigned.redacted_because` holds.
const REDACTION_EVENT_TYPE: &str = "m.room.redaction";

/// Whether `raw_event`, as it reaches a device, is a lost write its own sender
/// redacted: a redacted [`ENCRYPTED_EVENT_TYPE`] or a redacted [`EVENT_TYPE`]
/// whose `unsigned.redacted_because` is an `m.room.redaction` of this very
/// event (`redacts`, at the top level or in `content`, names its ID) by the
/// event's own sender, with `content.reason` equal to
/// [`LOST_WRITE_REDACTION_REASON`].
///
/// Any other type, another sender's redaction (a moderator's), a redaction of
/// another event, another reason or none, an event that isn't redacted, or any
/// of it unreadable: `false`, and the event shows as it did. The timeline
/// filter asks the same question on the parts it holds
/// ([`is_lost_write_redaction_by`]).
#[must_use]
pub fn is_lost_write_redaction(raw_event: &str) -> bool {
    let Some(event) = Json::parse(raw_event, Numbers::AsWritten) else {
        return false;
    };
    let Some(event) = event.as_object() else {
        return false;
    };
    let because = event
        .get("unsigned")
        .and_then(Json::as_object)
        .and_then(|unsigned| unsigned.get("redacted_because"));
    match (text(event, "type"), text(event, "event_id"), text(event, "sender"), because) {
        (Some(event_type), Some(event_id), Some(sender), Some(because)) => {
            is_lost_write_redaction_of(event_type, event_id, sender, because)
        }
        _ => false,
    }
}

/// [`is_lost_write_redaction`] on the parts the timeline filter holds: the
/// redacted event's type, ID and sender, and its `unsigned.redacted_because`
/// as JSON. The type is asked here as there: only an [`EVENT_TYPE`] or an
/// [`ENCRYPTED_EVENT_TYPE`] can be a lost write.
#[must_use]
pub fn is_lost_write_redaction_by(
    event_type: &str,
    event_id: &str,
    event_sender: &str,
    redacted_because_json: &str,
) -> bool {
    Json::parse(redacted_because_json, Numbers::AsWritten).is_some_and(|because| {
        is_lost_write_redaction_of(event_type, event_id, event_sender, &because)
    })
}

/// The one rule behind both: the type is an action's or an encrypted event's,
/// and `because` is an `m.room.redaction` of `event_id` by `event_sender` with
/// the lost write's reason. The reason is read from `content`, where every room
/// version keeps it; `redacts` sits at the top level before v11 and in
/// `content` from v11 (a server may send both): at least one is there, and
/// every one there names `event_id`.
fn is_lost_write_redaction_of(
    event_type: &str,
    event_id: &str,
    event_sender: &str,
    because: &Json,
) -> bool {
    if !matches!(event_type, EVENT_TYPE | ENCRYPTED_EVENT_TYPE) {
        return false;
    }
    let Some(because) = because.as_object() else {
        return false;
    };
    let content = because.get("content").and_then(Json::as_object);
    let redacts = [because.get("redacts"), content.and_then(|content| content.get("redacts"))];
    let names_the_event = redacts.iter().any(Option::is_some)
        && redacts.iter().flatten().all(|redacts| redacts.as_str() == Some(event_id));
    text(because, "type") == Some(REDACTION_EVENT_TYPE)
        && text(because, "sender") == Some(event_sender)
        && content.and_then(|content| text(content, "reason")) == Some(LOST_WRITE_REDACTION_REASON)
        && names_the_event
}

/// The transaction ID of a lost event's resend: derived from the lost event
/// alone, which is sent again once, so every try and every answer for it name
/// the same ID and the server keeps one event (a retried PUT returns the
/// first).
fn resend_transaction_id(lost_event_id: &str) -> String {
    format!("spiral-resend-{}", digest(lost_event_id.as_bytes()))
}

/// The transaction ID of a write the person made: random, so no two writes
/// share one, and never a resend's ([`resend_transaction_id`]), whose prefix
/// it can't take.
fn write_transaction_id() -> String {
    format!("spiral-write-{}", Uuid::new_v4().simple())
}

/// Whether `operation`, sent again by `own_user` on `state`, means what it
/// meant: every member writes into their own namespace or only adds to what
/// stands at its path, judged member by member as a batch applies them.
fn means_the_same_on(mut state: State, own_user: &str, operation: &Operation) -> bool {
    operation.members().iter().all(|member| {
        let is_safe = member.owner() == Owner::User(own_user) || state.only_adds(member);
        state.apply_member(member);
        is_safe
    })
}

/// Whether the state fits after every member of `operation`, and not only after
/// the last. Where the fold measures moves with every action that arrives, so a
/// batch that overshoots and comes back may be cut in the middle.
fn fits_throughout(mut state: State, operation: &Operation) -> bool {
    operation.members().iter().all(|member| {
        state.apply_member(member);
        state.fits()
    })
}

/// The `content` of an action, as compact JSON.
///
/// `summary_json` is the app's own object; its line is cut as every reader
/// would cut it. A summary that breaks the number rule is refused: the action
/// would be no action on any phone. So is one nested deeper than a value may
/// be ([`MAX_VALUE_DEPTH`](crate::limits::MAX_VALUE_DEPTH)): every reader
/// would take the action as having no summary, and near the event's own bound
/// it would make an event no reader reads. `mentions` past what a reader
/// counts ([`MAX_MENTIONS`]) are left out, and there is no `m.mentions` when
/// there is nobody to mention.
pub fn build_action(
    post_id: &str,
    operation: &Operation,
    seq: u32,
    summary_json: Option<&str>,
    mentions: &[String],
) -> Result<String, WriteRefusal> {
    if !(1..=MAX_SEQ).contains(&seq) {
        return Err(WriteRefusal::SequenceExhausted);
    }
    let string = |text: &str| Json::String(text.to_owned());
    let object = |members: Vec<(&str, Json)>| {
        Json::Object(members.into_iter().map(|(name, value)| (name.to_owned(), value)).collect())
    };

    let op = Json::parse(&operation.to_json(), Numbers::AsWritten)
        .ok_or(WriteRefusal::NotAnOperation)?;
    let mut members = vec![
        (
            "m.relates_to",
            object(vec![("rel_type", string("m.reference")), ("event_id", string(post_id))]),
        ),
        ("op", op),
        ("seq", Json::Integer(seq.to_string().into())),
    ];
    if let Some(summary) = summary_json {
        let mut summary = Json::parse(summary, Numbers::AsWritten)
            .filter(|summary| summary.holds_only_safe_integers() && is_summary(summary))
            .ok_or(WriteRefusal::NotASummary)?;
        let Json::Object(summary_members) = &mut summary else {
            return Err(WriteRefusal::NotASummary);
        };
        cap_line(summary_members);
        members.push(("summary", summary));
    }
    let users = mentions.iter().filter(|user| user.len() <= MAX_MENTION_BYTES).take(MAX_MENTIONS);
    let users: Vec<Json> = users.map(|user| string(user)).collect();
    if !users.is_empty() {
        members.push(("m.mentions", object(vec![("user_ids", Json::Array(users))])));
    }

    let content = object(members).encode(Style::Content);
    if content.len() > MAX_CONTENT_BYTES { Err(WriteRefusal::ActionTooLarge) } else { Ok(content) }
}

/// Cut the line, or each of its lines.
fn cap_line(summary: &mut Members) {
    match summary.get_mut("line") {
        Some(Json::String(line)) => *line = capped_line(line),
        Some(Json::Object(lines)) => {
            for line in lines.values_mut() {
                if let Json::String(line) = line {
                    *line = capped_line(line);
                }
            }
        }
        _ => {}
    }
}
