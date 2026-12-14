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

//! A state document, and what one operation does to it.

use std::{collections::btree_map::Entry, mem};

use crate::{
    json::{Json, Members, Numbers, Style},
    limits::MAX_STATE_BYTES,
    operation::{Change, Member, Operation, Path},
};

/// A post's state: a JSON document whose numbers are all doubles.
///
/// An object, unless a checkpoint said otherwise.
#[derive(Clone, Debug, PartialEq)]
pub struct State(Json);

impl Default for State {
    /// The empty object every post starts from.
    fn default() -> Self {
        Self(Json::Object(Members::new()))
    }
}

impl State {
    /// Read a state document. `None` if it is not JSON (see the crate's
    /// bounds); any JSON value is a state.
    #[must_use]
    pub fn parse(json: &str) -> Option<Self> {
        Json::parse(json, Numbers::Doubles).map(Self)
    }

    /// The document as compact JSON, keys sorted. What the budget measures.
    #[must_use]
    pub fn to_json(&self) -> String {
        self.0.encode(Style::State)
    }

    /// How many bytes [`Self::to_json`] has.
    #[must_use]
    pub fn byte_len(&self) -> usize {
        self.to_json().len()
    }

    /// Whether the document is within [`MAX_STATE_BYTES`].
    #[must_use]
    pub fn fits(&self) -> bool {
        self.byte_len() <= MAX_STATE_BYTES
    }

    /// Apply every member of `operation`, in order, whoever owns it and
    /// however large the result.
    pub fn apply(&mut self, operation: &Operation) {
        for member in operation.members() {
            self.apply_member(member);
        }
    }

    pub(crate) fn apply_member(&mut self, member: &Member) {
        let path = member.path();
        match member.change() {
            Change::Set(value) => self.set(path, value.unpack()),
            Change::SetIfAbsent(value) => {
                // Null counts as absent: an app that clears a slot by writing
                // null must be able to claim it again.
                if matches!(self.get(path), None | Some(Json::Null)) {
                    self.set(path, value.unpack());
                }
            }
            Change::Delete => self.remove(path),
            Change::Increment(by) => {
                let sum = self.get(path).and_then(Json::as_double).unwrap_or(0.0) + by;
                // D2. A document that cannot be written is no document.
                if sum.is_finite() {
                    self.set(path, Json::Double(sum));
                }
            }
            Change::ListAppend(item) => {
                let item = item.unpack();
                let slot = self.slot(path);
                if let Json::Array(items) = slot {
                    items.push(item);
                } else {
                    *slot = Json::Array(vec![item]);
                }
            }
            Change::ListRemove(id) => {
                if let Some(Json::Array(items)) = self.get_mut(path) {
                    items.retain(|item| {
                        let own = item.as_object().and_then(|members| members.get("id"));
                        own.and_then(Json::as_str) != Some(id)
                    });
                }
            }
        }
    }

    /// Whether `member` only adds to what stands at its path, so it means on
    /// this state what it meant on the one it was made on: an `incr` of a
    /// number or of nothing, a `listAppend` to a list or to nothing, under
    /// parents that are objects or nothing. Anything else may overwrite what
    /// somebody else wrote there.
    pub(crate) fn only_adds(&self, member: &Member) -> bool {
        let fits: fn(&Json) -> bool = match member.change() {
            Change::Increment(_) => |value| value.as_double().is_some(),
            Change::ListAppend(_) => |value| matches!(value, Json::Array(_)),
            _ => return false,
        };
        let mut place = &self.0;
        for name in member.path().components() {
            let Json::Object(members) = place else { return false };
            let Some(child) = members.get(name) else { return true };
            place = child;
        }
        matches!(place, Json::Null) || fits(place)
    }

    /// Drop the top-level member `name`.
    pub(crate) fn remove_top_level(&mut self, name: &str) {
        if let Json::Object(members) = &mut self.0 {
            members.remove(name);
        }
    }

    pub(crate) fn from_json(json: Json) -> Self {
        Self(json)
    }

    /// Only objects are walked: a list is opaque to a path.
    fn get(&self, path: &Path) -> Option<&Json> {
        path.components().try_fold(&self.0, |value, name| value.as_object()?.get(name))
    }

    fn get_mut(&mut self, path: &Path) -> Option<&mut Json> {
        path.components().try_fold(&mut self.0, |value, name| match value {
            Json::Object(members) => members.get_mut(name),
            _ => None,
        })
    }

    fn set(&mut self, path: &Path, value: Json) {
        *self.slot(path) = value;
    }

    /// The place at `path`, made if it isn't there.
    ///
    /// A parent that is not an object is replaced by one. An app that writes
    /// `a.b` over a number `a` has contradicted itself, and refusing would
    /// leave two clients with two states.
    fn slot(&mut self, path: &Path) -> &mut Json {
        let mut place = &mut self.0;
        for name in path.components() {
            if !matches!(place, Json::Object(_)) {
                *place = Json::Object(Members::new());
            }
            let Json::Object(members) = place else { return place };
            place = match members.entry(name.to_owned()) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => entry.insert(Json::Null),
            };
        }
        place
    }

    /// Removing what isn't there, or what is under something that isn't an
    /// object, changes nothing; parents left empty stay.
    fn remove(&mut self, path: &Path) {
        let mut place = &mut self.0;
        let mut names = path.components().peekable();
        while let Some(name) = names.next() {
            let Json::Object(members) = place else { return };
            if names.peek().is_none() {
                members.remove(name);
                return;
            }
            let Some(child) = members.get_mut(name) else { return };
            place = child;
        }
    }

    /// Replace the document with the empty object and return it.
    pub(crate) fn take(&mut self) -> Self {
        mem::take(self)
    }
}
