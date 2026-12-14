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

//! What one client knows of one post.

use std::{
    collections::{BTreeSet, HashMap, HashSet, hash_map::RandomState},
    hash::BuildHasher as _,
};

use crate::{
    action::{Action, Event, Redaction, read_event},
    completeness::{Completeness, evaluate},
    fold::{Outcome, first_of_each_seq, fold},
    limits::{
        MAX_HELD_TEXTS, MAX_KNOWN_ACTIONS, MAX_REDACTED_ACTIONS, MAX_UNATTRIBUTED_REDACTIONS,
    },
};

/// The actions of one post and the state they fold into.
///
/// Holds what was read; reading it (the relations, the live feed, the
/// retries) is the client's.
#[derive(Debug)]
pub struct PostReader {
    post_id: String,
    /// Accumulated, never replaced: two sources feed it, and either can hand
    /// over a part of what is there.
    known: HashMap<Box<str>, Known>,
    /// The post has had more actions than [`MAX_KNOWN_ACTIONS`]: the first
    /// ones in room order are kept, the others forgotten. For good, as on iOS:
    /// what was cut stays unknown, even once a redaction makes room.
    truncated: bool,
    /// Redacted actions of the whole room, at most [`MAX_REDACTED_ACTIONS`].
    /// For good: a copy of one from before its redaction must not bring it
    /// back (D14). Past the bound a redaction still takes its action out, but
    /// is neither counted nor remembered.
    redacted: HashSet<Box<str>>,
    /// Those of `redacted` that explain no hole: when each was taken out, a
    /// known action still held its `seq` (a dropped duplicate, D18, or the
    /// action that beat one). Only what this reader saw: a reader that hears
    /// of the redaction before it knows the action credits it.
    uncredited: HashSet<Box<str>>,
    /// Redacted `m.room.encrypted` events not known as actions of this post.
    /// Each may have been any message, so by itself it explains no hole; if
    /// its ID turns up as one of this post's actions, it is that action's
    /// redaction, whichever arrived first. Bounded, as anything others send.
    unattributed: HashSet<Box<str>>,
    /// The event a text was found to be about, by the text's hash; of a known
    /// action, only the text it was last read from. Every read delivers the
    /// whole history again. Hashed with a key of our own, so nobody can write
    /// two texts with one hash. Only a cache: past [`MAX_HELD_TEXTS`] it starts
    /// again empty.
    texts: HashMap<u64, Box<str>>,
    hasher: RandomState,
    /// The fold of `known`, until it changes.
    outcome: Option<Outcome>,
    /// The known actions' positions in room order, kept with every insert,
    /// change and removal: the newest is the last, whatever a batch brings
    /// (a long history read newest first, redactions between older actions),
    /// and a cut takes from the end without sorting.
    order: BTreeSet<(u64, Box<str>)>,
}

#[derive(Debug)]
struct Known {
    action: Action,
    text: u64,
}

/// Whether what is known may be shown and written on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Readiness {
    /// All of it.
    Ready,
    /// With the numbers known to be missing; none when everything was read but
    /// not everything could be kept or applied.
    Partial(Vec<u32>),
}

impl PostReader {
    /// A reader of the post `post_id` that knows nothing.
    #[must_use]
    pub fn new(post_id: impl Into<String>) -> Self {
        Self {
            post_id: post_id.into(),
            known: HashMap::new(),
            truncated: false,
            redacted: HashSet::new(),
            uncredited: HashSet::new(),
            unattributed: HashSet::new(),
            texts: HashMap::new(),
            hasher: RandomState::new(),
            outcome: None,
            order: BTreeSet::new(),
        }
    }

    /// Take raw, decrypted events, whatever they are, in any order and any
    /// number of times. Whether anything changed, the post becoming cut
    /// ([`Self::is_truncated`]) included.
    ///
    /// A redacted event is taken as it comes, decrypted or not: one still typed
    /// `com.spiral.app.action` counts for every post, and a redacted
    /// `m.room.encrypted` counts once its ID is known as an action of this
    /// post, before or after it ([`crate::redaction`]).
    pub fn absorb<E: AsRef<str>>(&mut self, raw_events: impl IntoIterator<Item = E>) -> bool {
        let mut changed = false;

        for raw_event in raw_events {
            let raw_event = raw_event.as_ref();
            let text = self.hasher.hash_one(raw_event);
            if self.is_settled(text) {
                continue;
            }
            // Dropped as soon as one event changed anything, before the next is
            // read, so a panic further on leaves no stale fold behind.
            if self.read(raw_event, text) {
                self.outcome = None;
                changed = true;
            }
        }

        if self.truncate() {
            self.outcome = None;
            changed = true;
        }
        if self.texts.len() > MAX_HELD_TEXTS {
            self.texts.clear();
        }
        changed
    }

    /// Take one event. Whether it changed what is known.
    fn read(&mut self, raw_event: &str, text: u64) -> bool {
        match read_event(raw_event, &self.post_id) {
            Some(Event::Action(action)) => {
                let id: Box<str> = action.event_id().into();
                if self.redacted.contains(&id) {
                    self.texts.insert(text, id);
                    return false;
                }
                if self.unattributed.remove(&id) {
                    // Its redaction came first, as `m.room.encrypted`.
                    return self.count_redaction(id);
                }
                if let Some(known) = self.known.get_mut(&id) {
                    // Two texts of one action: the one before is no longer
                    // what is known, but a transaction ID once known stays.
                    let action = action.keeping_transaction_id_of(&known.action);
                    let before = std::mem::replace(&mut known.text, text);
                    let changed = known.action != action;
                    if changed {
                        // Another text of one action may say another time.
                        self.order.remove(&(known.action.timestamp(), id.clone()));
                        self.order.insert((action.timestamp(), id.clone()));
                        known.action = action;
                    }
                    self.texts.remove(&before);
                    self.texts.insert(text, id);
                    return changed;
                }
                if self.known.len() >= MAX_KNOWN_ACTIONS && self.is_after_the_newest(&action) {
                    // Past the bound: cut again at once. Every read delivers
                    // it again, and it changes nothing again; the first time,
                    // the post becomes cut, and that is a change.
                    return !std::mem::replace(&mut self.truncated, true);
                }
                self.order.insert((action.timestamp(), id.clone()));
                self.texts.insert(text, id.clone());
                self.known.insert(id, Known { action, text });
                true
            }
            Some(Event::Redacted(Redaction { event_id, is_action })) => {
                let id = event_id.into_boxed_str();
                if is_action || self.known.contains_key(&id) {
                    let changed = self.count_redaction(id.clone());
                    if self.redacted.contains(&id) {
                        self.texts.insert(text, id);
                    }
                    return changed;
                }
                if !self.redacted.contains(&id)
                    && self.unattributed.len() < MAX_UNATTRIBUTED_REDACTIONS
                {
                    self.unattributed.insert(id);
                }
                false
            }
            None => false,
        }
    }

    /// Count `id` as a redacted action, and take it out of what is known.
    /// Whether that changed anything.
    fn count_redaction(&mut self, id: Box<str>) -> bool {
        self.unattributed.remove(&id);
        let removed = self.known.remove(&id).map(|known| {
            self.texts.remove(&known.text);
            self.order.remove(&(known.action.timestamp(), id.clone()));
            known.action.seq()
        });
        // Its `seq` is still there: the redaction leaves no hole to explain.
        let explains_nothing = removed.is_some_and(|seq| self.is_spent(seq));
        let counted = !self.redacted.contains(&id)
            && self.redacted.len() < MAX_REDACTED_ACTIONS
            && self.redacted.insert(id.clone());
        if counted && explains_nothing {
            self.uncredited.insert(id);
        }
        removed.is_some() || counted
    }

    /// Whether a text was read before and says nothing new.
    fn is_settled(&self, text: u64) -> bool {
        self.texts
            .get(&text)
            .is_some_and(|id| self.redacted.contains(id) || self.known.contains_key(id))
    }

    /// Keep the first actions in room order. Whether any was cut.
    fn truncate(&mut self) -> bool {
        if self.known.len() <= MAX_KNOWN_ACTIONS {
            return false;
        }
        while self.known.len() > MAX_KNOWN_ACTIONS {
            let Some((_, id)) = self.order.pop_last() else { break };
            if let Some(known) = self.known.remove(&id) {
                self.texts.remove(&known.text);
            }
        }
        self.truncated = true;
        true
    }

    /// Whether `action` comes after the newest action known, in room order.
    fn is_after_the_newest(&self, action: &Action) -> bool {
        self.order
            .last()
            .is_some_and(|(timestamp, id)| action.position() > (*timestamp, id.as_ref()))
    }

    /// The fold of everything known.
    pub fn outcome(&mut self) -> &Outcome {
        self.outcome.get_or_insert_with(|| fold(self.known.values().map(|known| &known.action)))
    }

    /// Whether the numbers known have holes.
    #[must_use]
    pub fn completeness(&self) -> Completeness {
        let seqs: BTreeSet<u32> = self.actions().map(Action::seq).collect();
        evaluate(&seqs, self.redacted.len() - self.uncredited.len())
    }

    /// Whether what is known may be shown. Only after a read succeeded: a
    /// reader that knows nothing cannot tell "no actions" from "could not
    /// read".
    pub fn readiness(&mut self) -> Readiness {
        match self.completeness() {
            Completeness::Gaps(missing) => Readiness::Partial(missing),
            Completeness::Complete if self.is_truncated() || self.outcome().over_budget => {
                Readiness::Partial(Vec::new())
            }
            Completeness::Complete => Readiness::Ready,
        }
    }

    /// How many actions are known.
    #[must_use]
    pub fn known_count(&self) -> usize {
        self.known.len()
    }

    /// How many redacted actions are remembered and counted: at most
    /// [`MAX_REDACTED_ACTIONS`].
    #[must_use]
    pub fn redacted_count(&self) -> usize {
        self.redacted.len()
    }

    /// How many IDs and texts the reader holds in all: what bounds its memory
    /// whatever others send.
    #[must_use]
    pub fn held_ids(&self) -> usize {
        self.known.len()
            + self.redacted.len()
            + self.uncredited.len()
            + self.unattributed.len()
            + self.texts.len()
    }

    /// Whether the post has had more actions than are kept. For good, as on
    /// iOS: a post once cut is partial, even after a redaction made room.
    #[must_use]
    pub fn is_truncated(&self) -> bool {
        self.truncated
    }

    /// Whether the relations should be read again: a redaction made room
    /// below the bound in a post that was cut, and what was cut is forgotten.
    #[must_use]
    pub fn wants_reading(&self) -> bool {
        self.truncated && self.known.len() < MAX_KNOWN_ACTIONS
    }

    /// The highest `seq` known, 0 if none.
    #[must_use]
    pub fn highest_seq(&self) -> u32 {
        self.actions().map(Action::seq).max().unwrap_or_default()
    }

    /// The newest `origin_server_ts` known, 0 if none. The floor of the clock
    /// an app is told.
    #[must_use]
    pub fn newest_timestamp(&self) -> u64 {
        self.actions().map(Action::timestamp).max().unwrap_or_default()
    }

    /// Other people's actions after `user`'s newest one, in room order: what a
    /// write by `user` now answers.
    #[must_use]
    pub fn actions_after(&self, user: &str) -> Vec<&Action> {
        let ordered = self.kept();
        let start =
            ordered.iter().rposition(|action| action.sender() == user).map_or(0, |at| at + 1);
        ordered.into_iter().skip(start).filter(|action| action.sender() != user).collect()
    }

    fn actions(&self) -> impl Iterator<Item = &Action> {
        self.known.values().map(|known| &known.action)
    }

    /// The known actions the fold keeps, in room order ([`first_of_each_seq`]).
    pub(crate) fn kept(&self) -> Vec<&Action> {
        first_of_each_seq(self.ordered())
    }

    pub(crate) fn post_id(&self) -> &str {
        &self.post_id
    }

    /// Whether `event_id` is remembered as a redacted action.
    pub(crate) fn is_redacted(&self, event_id: &str) -> bool {
        self.redacted.contains(event_id)
    }

    /// Whether a known action spent `seq`. A redacted one spends nothing.
    pub(crate) fn is_spent(&self, seq: u32) -> bool {
        self.actions().any(|action| action.seq() == seq)
    }

    pub(crate) fn ordered(&self) -> Vec<&Action> {
        self.order
            .iter()
            .filter_map(|(_, id)| self.known.get(id).map(|known| &known.action))
            .collect()
    }
}
