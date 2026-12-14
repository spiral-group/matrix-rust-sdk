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

//! Turning a post's actions into its state.
//!
//! Shared state: the operation of every action, in room order, from empty.
//! Owned state, everything under `by.<user>`: the same, from that user's own
//! operations alone. A `state` beside a readable operation is one sender's
//! word for everyone's data and is never read; alone it is a checkpoint.
//!
//! Room order is `origin_server_ts`, then the event ID, so any two clients
//! that hold the same events agree.
//!
//! Two actions that claim one `seq` were made from the same base: the first in
//! room order wins, and the other is dropped, as if it weren't there (the
//! operator, 2026-12-07, «Перший виграє»); nothing reports it. What follows for
//! the sender's own write is decided once its event is back
//! (`PostReader::settle_own_write`): sent again once, or the sender moves
//! again. A redacted action spends nothing: its `seq` is free again, and the
//! next action with that `seq` in room order is kept. That is all every phone
//! can derive, since a redacted event no longer says its `seq`. Whatever reads,
//! answers or echoes applies the same rule ([`first_of_each_seq`]).

use std::collections::{BTreeSet, HashSet};

use crate::{
    action::Action,
    limits::BUDGET_STRIDE,
    operation::{Member, OWNED_NAMESPACE, Operation, Owner, Packed},
    state::State,
    summary::Summary,
};

/// What a post's actions add up to.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Outcome {
    /// The state.
    pub state: State,
    /// Actions whose operation cannot be read, by event ID, in room order.
    /// Only those replayed: one before a checkpoint says nothing.
    pub skipped: Vec<String>,
    /// Actions that wrote into somebody else's namespace, by event ID. What
    /// they wrote there was not applied.
    pub refused: Vec<String>,
    /// The newest action's summary; none if that one has none.
    pub summary: Option<Summary>,
    /// People pinged who have done nothing in the post since.
    pub awaiting: BTreeSet<String>,
    /// The actions would build a state past the budget, and the fold stopped
    /// where they would cross it.
    pub over_budget: bool,
}

/// Fold actions, in any order, into an [`Outcome`].
#[must_use]
pub fn fold<'a>(actions: impl IntoIterator<Item = &'a Action>) -> Outcome {
    let mut ordered: Vec<&Action> = actions.into_iter().collect();
    ordered.sort_by_key(|action| action.position());
    let ordered = first_of_each_seq(ordered);

    let steps: Vec<Step<'_>> = ordered.iter().map(|action| Step::of(action)).collect();
    let replay = replay(&steps);
    Outcome {
        state: replay.state,
        skipped: replay.skipped,
        refused: replay.refused,
        summary: ordered.last().and_then(|action| action.summary()),
        awaiting: awaiting(&ordered),
        over_budget: replay.is_over_budget,
    }
}

/// Actions in room order without those whose `seq` an earlier one claimed.
pub(crate) fn first_of_each_seq<'a>(
    ordered: impl IntoIterator<Item = &'a Action>,
) -> Vec<&'a Action> {
    let mut seqs = HashSet::new();
    ordered.into_iter().filter(|action| seqs.insert(action.seq())).collect()
}

/// What the fold needs of an action, or of a write that is not one yet.
pub(crate) struct Step<'a> {
    event_id: &'a str,
    sender: &'a str,
    operation: Option<&'a Operation>,
    checkpoint: Option<&'a Packed>,
}

impl<'a> Step<'a> {
    pub(crate) fn of(action: &'a Action) -> Self {
        Self {
            event_id: action.event_id(),
            sender: action.sender(),
            operation: action.operation(),
            checkpoint: action.checkpoint(),
        }
    }

    /// A write by `sender` that has no event yet.
    pub(crate) fn written(sender: &'a str, operation: &'a Operation) -> Self {
        Self { event_id: "", sender, operation: Some(operation), checkpoint: None }
    }

    fn members(&self) -> &'a [Member] {
        self.operation.map_or(&[], Operation::members)
    }
}

/// What steps in room order add up to.
pub(crate) struct Replay {
    pub(crate) state: State,
    skipped: Vec<String>,
    refused: Vec<String>,
    is_over_budget: bool,
    /// How many members of operations there were to apply,
    pub(crate) offered: usize,
    /// and how many, from the first on, were applied. Less than `offered` past
    /// the budget.
    pub(crate) kept: usize,
}

pub(crate) fn replay(steps: &[Step<'_>]) -> Replay {
    let base = steps.iter().rposition(|step| step.checkpoint.is_some());
    let checkpoint = base.and_then(|at| steps.get(at)).and_then(|step| step.checkpoint);
    let mut state = Budgeted::new(checkpoint.map_or_else(State::default, |checkpoint| {
        // A checkpoint's word on the owned half counts for nothing: only its
        // owners rebuild it, below.
        let mut state = State::from_json(checkpoint.unpack());
        state.remove_top_level(OWNED_NAMESPACE);
        state
    }));

    let mut skipped = Vec::new();
    for step in steps.iter().skip(base.map_or(0, |at| at + 1)) {
        if step.operation.is_none() {
            skipped.push(step.event_id.to_owned());
        }
        for member in step.members().iter().filter(|member| member.owner() == Owner::Shared) {
            state.apply(member);
        }
    }

    let mut refused = Vec::new();
    for step in steps {
        let mut is_forged = false;
        for member in step.members() {
            match member.owner() {
                Owner::Shared => {}
                Owner::User(owner) if owner == step.sender => state.apply(member),
                // Judged by the member, so the rest of a batch still counts.
                Owner::User(_) => is_forged = true,
            }
        }
        if is_forged {
            refused.push(step.event_id.to_owned());
        }
    }

    state.settle();
    Replay {
        state: state.state,
        skipped,
        refused,
        is_over_budget: state.is_over,
        offered: state.offered,
        kept: state.kept,
    }
}

/// Any action of a person answers the pings before it: whoever touched the
/// post has seen them.
fn awaiting(ordered: &[&Action]) -> BTreeSet<String> {
    let mut waiting = BTreeSet::new();
    for action in ordered {
        waiting.remove(action.sender());
        let mentions = action.mentions().iter().map(AsRef::as_ref);
        waiting.extend(mentions.filter(|user| *user != action.sender()).map(str::to_owned));
    }
    waiting
}

/// A state that stops growing at the budget.
///
/// Measuring after every operation would encode the whole state once per
/// action on every open, so it is measured once a stride, and only a stride
/// that does not fit is replayed one operation at a time. Where it stops is
/// part of the contract: the same operation on every phone.
struct Budgeted<'a> {
    state: State,
    /// The last state that was measured to fit.
    checkpoint: State,
    since: Vec<&'a Member>,
    is_over: bool,
    offered: usize,
    /// How many of them are in `checkpoint`, or at the end in `state`.
    kept: usize,
}

impl<'a> Budgeted<'a> {
    fn new(base: State) -> Self {
        let is_over = !base.fits();
        let state = if is_over { State::default() } else { base };
        Self {
            checkpoint: state.clone(),
            state,
            since: Vec::with_capacity(BUDGET_STRIDE),
            is_over,
            offered: 0,
            kept: 0,
        }
    }

    fn apply(&mut self, member: &'a Member) {
        self.offered += 1;
        if self.is_over {
            return;
        }
        self.state.apply_member(member);
        self.since.push(member);
        if self.since.len() == BUDGET_STRIDE {
            self.settle();
        }
    }

    fn settle(&mut self) {
        if self.since.is_empty() {
            return;
        }
        if self.state.fits() {
            self.checkpoint.clone_from(&self.state);
            self.kept += self.since.len();
            self.since.clear();
            return;
        }

        // Somewhere in this stride is the operation that crossed.
        self.is_over = true;
        self.state = self.checkpoint.take();
        for member in self.since.drain(..) {
            let mut next = self.state.clone();
            next.apply_member(member);
            if !next.fits() {
                break;
            }
            self.state = next;
            self.kept += 1;
        }
    }
}
