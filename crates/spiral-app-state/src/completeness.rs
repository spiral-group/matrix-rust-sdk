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

//! Whether the actions at hand are all of them.
//!
//! Reading a post's relations can come back short and raise nothing, but a
//! hole in the `seq` numbers shows.

use std::collections::BTreeSet;

use crate::{action::Action, limits::MAX_LISTED_GAPS};

/// A verdict on a set of actions. There is always one: an action without a
/// `seq` is not an action.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Completeness {
    /// No hole that a redaction doesn't explain.
    Complete,
    /// The first [`MAX_LISTED_GAPS`] numbers missing below the highest.
    Gaps(Vec<u32>),
}

/// Look for holes below the highest of `seqs`.
///
/// Two actions with one number are no hole. A redaction strips the content the
/// `seq` was in, so each of the `redacted` explains one hole.
///
/// Known limit (decided with Android, 2026-12-07). A redacted action spends
/// nothing, so a later write may take its `seq`; its redaction is then a spare
/// credit, and a relations read that came back short by one action reads as
/// complete. It takes a redaction, a write after it and a short read; every
/// phone holding the same events gives the same answer, and the next read
/// heals it. A precise rule would need the redacted action's `seq`, which the
/// redaction strips; a stricter credit would leave healthy posts incomplete
/// for good (actions 1 to 5, 3 redacted, 6 and 7 written later).
///
/// A redaction of an action the reader held, whose `seq` another held action
/// still spends (a dropped duplicate, D18, or the action that beat one), gives
/// no credit: it leaves no hole. So the redaction of a person's own lost write
/// adds no spare credit, however many collisions a post has. A reader that
/// hears of such a redaction before it knows the action can't tell, and
/// credits it: the same limit as above, healed by the next read.
///
/// A write made on such a short state is an operation ([`crate::build_action`]
/// writes nothing else): it lands after the missing actions in room order, so
/// the fold applies it to the full state. No event is lost; a value or summary
/// computed from the short state may be stale, and the person's own write may
/// be dropped if the read missed the newest action, since it then takes that
/// action's `seq` and comes second (D18). A missing newest action is never
/// detectable, redactions or not.
pub(crate) fn evaluate(seqs: &BTreeSet<u32>, redacted: usize) -> Completeness {
    // Walked from the numbers there are, never from `1..=highest`: one forged
    // number must not cost a count up to it.
    let mut missing: usize = 0;
    let mut listed = Vec::new();
    let mut previous: u32 = 0;
    for &number in seqs {
        let first = previous.saturating_add(1);
        let hole = number.saturating_sub(first);
        missing = missing.saturating_add(usize::try_from(hole).unwrap_or(usize::MAX));
        listed.extend((first..number).take(MAX_LISTED_GAPS - listed.len()));
        previous = number;
    }

    if missing <= redacted { Completeness::Complete } else { Completeness::Gaps(listed) }
}

/// [`Completeness`] of a set of actions, `redacted` of whose neighbours in the
/// room were found redacted.
#[must_use]
pub fn completeness<'a>(
    actions: impl IntoIterator<Item = &'a Action>,
    redacted: usize,
) -> Completeness {
    evaluate(&actions.into_iter().map(Action::seq).collect(), redacted)
}
