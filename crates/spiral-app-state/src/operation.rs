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

//! The operations an action may carry: six, and `batch`, which carries the
//! others.

use crate::{
    json::{Json, Members, Numbers, Style, write_double},
    limits::{MAX_BATCH, MAX_PATH_COMPONENTS, MAX_VALUE_DEPTH},
};

/// The top-level key under which every user has a namespace of their own:
/// `by.<user id>` is written only by that user.
pub const OWNED_NAMESPACE: &str = "by";

/// Whose namespace a member of an operation writes into.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Owner<'a> {
    /// Anybody may write there.
    Shared,
    /// Only this user. The bare `by` is every namespace at once, so it is
    /// nobody's and its owner is the empty string.
    User(&'a str),
}

/// One readable operation, as the list of simple ones it performs.
#[derive(Clone, Debug, PartialEq)]
pub struct Operation {
    members: Vec<Member>,
    is_batch: bool,
}

impl Operation {
    /// Read an `op` object from its JSON, as an app hands it over to be
    /// written.
    ///
    /// `None` for anything that is not exactly one known operation within the
    /// bounds. A newer client's seventh operation must not make this one
    /// compute a different state, so what isn't understood is not guessed at.
    /// Nor for one that breaks the number rule (W9 § 6.8): an action that
    /// carried it would be no action on any phone. The runtime sends a
    /// fraction, or an integer past 2^53, as a tagged string.
    #[must_use]
    pub fn parse(json: &str) -> Option<Self> {
        let json = Json::parse(json, Numbers::AsWritten)?;
        if !json.holds_only_safe_integers() {
            return None;
        }
        Self::from_json(&json)
    }

    pub(crate) fn from_json(json: &Json) -> Option<Self> {
        let (name, arguments) = single(json)?;
        if name != "batch" {
            return Some(Self { members: vec![Member::read(name, arguments)?], is_batch: false });
        }

        // One unreadable member refuses the batch whole: half a batch is a
        // state no other client computes. `Member::read` knows no `batch`, so
        // one cannot hold another.
        let ops = arguments.get("ops")?.as_array()?;
        if !(1..=MAX_BATCH).contains(&ops.len()) {
            return None;
        }
        let members = ops
            .iter()
            .map(|op| single(op).and_then(|(name, arguments)| Member::read(name, arguments)));
        Some(Self { members: members.collect::<Option<_>>()?, is_batch: true })
    }

    /// The `op` object, as an action carries it.
    #[must_use]
    pub fn to_json(&self) -> String {
        let mut out = String::new();
        if self.is_batch {
            out.push_str(r#"{"batch":{"ops":["#);
        }
        for (at, member) in self.members.iter().enumerate() {
            if at > 0 {
                out.push(',');
            }
            member.encode_into(&mut out);
        }
        if self.is_batch {
            out.push_str("]}}");
        }
        out
    }

    /// Whose namespaces the operation writes into, member by member.
    pub fn owners(&self) -> impl Iterator<Item = Owner<'_>> {
        self.members.iter().map(Member::owner)
    }

    pub(crate) fn members(&self) -> &[Member] {
        &self.members
    }

    /// What of this operation still stands after `later`, written after it
    /// by the same person: the members no later member overrides
    /// ([`Member::is_overridden_by`]), as a batch if this one was one. `None`
    /// when every member is overridden.
    pub(crate) fn standing_after(&self, later: &[&Operation]) -> Option<Self> {
        let overridden = |member: &Member| {
            later.iter().any(|operation| {
                operation.members.iter().any(|newer| member.is_overridden_by(newer))
            })
        };
        let members: Vec<Member> =
            self.members.iter().filter(|member| !overridden(member)).cloned().collect();
        (!members.is_empty()).then_some(Self { members, is_batch: self.is_batch })
    }
}

/// The only member of an object, its value an object.
fn single(json: &Json) -> Option<(&str, &Members)> {
    let members = json.as_object()?;
    if members.len() != 1 {
        return None;
    }
    let (name, arguments) = members.first_key_value()?;
    Some((name, arguments.as_object()?))
}

/// One simple operation.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Member {
    path: Path,
    change: Change,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Change {
    Set(Packed),
    SetIfAbsent(Packed),
    Delete,
    /// Finite; from an action, an integer within ±(2^53 - 1).
    Increment(f64),
    ListAppend(Packed),
    ListRemove(Box<str>),
}

impl Member {
    fn read(name: &str, arguments: &Members) -> Option<Self> {
        let path = Path::read(arguments.get("path")?)?;
        let value = |name: &str| Packed::bounded(arguments.get(name)?);
        let change = match name {
            "set" => Change::Set(value("value")?),
            "setIfAbsent" => Change::SetIfAbsent(value("value")?),
            "del" => Change::Delete,
            "incr" => Change::Increment(arguments.get("by")?.as_double()?),
            "listAppend" => Change::ListAppend(value("item")?),
            "listRemove" => Change::ListRemove(arguments.get("id")?.as_str()?.into()),
            _ => return None,
        };
        Some(Self { path, change })
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn change(&self) -> &Change {
        &self.change
    }

    /// Whether `later` writes where this one did: the same path, or one
    /// above or below it. Except two that only add the same way to one path
    /// (two `incr`, or two `listAppend`): they count the same in any order, so
    /// the later one leaves this one standing.
    pub(crate) fn is_overridden_by(&self, later: &Member) -> bool {
        let adds_alike = matches!(
            (&self.change, &later.change),
            (Change::Increment(_), Change::Increment(_))
                | (Change::ListAppend(_), Change::ListAppend(_))
        );
        !(adds_alike && self.path == later.path) && self.path.overlaps(&later.path)
    }

    pub(crate) fn owner(&self) -> Owner<'_> {
        let mut components = self.path.components();
        if components.next() == Some(OWNED_NAMESPACE) {
            Owner::User(components.next().unwrap_or_default())
        } else {
            Owner::Shared
        }
    }

    fn encode_into(&self, out: &mut String) {
        let (name, argument) = match &self.change {
            Change::Set(value) => ("set", Some(("value", value.to_wire()))),
            Change::SetIfAbsent(value) => ("setIfAbsent", Some(("value", value.to_wire()))),
            Change::Delete => ("del", None),
            Change::Increment(by) => {
                let mut digits = String::new();
                write_double(*by, &mut digits);
                ("incr", Some(("by", digits)))
            }
            Change::ListAppend(item) => ("listAppend", Some(("item", item.to_wire()))),
            Change::ListRemove(id) => (
                "listRemove",
                Some(("id", Json::String(id.as_ref().to_owned()).encode(Style::State))),
            ),
        };
        out.push_str("{\"");
        out.push_str(name);
        out.push_str("\":{\"path\":");
        out.push_str(&self.path.to_wire());
        if let Some((name, value)) = argument {
            out.push_str(",\"");
            out.push_str(name);
            out.push_str("\":");
            out.push_str(&value);
        }
        out.push_str("}}");
    }
}

/// A path of 1 to [`MAX_PATH_COMPONENTS`] non-empty components.
///
/// One string and where each component ends, because a batch may hold two
/// thousand components of one letter.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Path {
    text: Box<str>,
    ends: Box<[usize]>,
}

impl Path {
    /// Both wire forms. The array exists because a dotted string cannot
    /// address a key with a dot in it, and every Matrix user ID is one.
    fn read(json: &Json) -> Option<Self> {
        match json {
            // D9. At the code point, whatever combines with it.
            Json::String(dotted) => Self::of(dotted.split('.').filter(|piece| !piece.is_empty())),
            Json::Array(items) => {
                // An empty component refuses the whole path, rather than
                // shortening it to one that says something else.
                let strings = items.iter().map(Json::as_str);
                if items.len() > MAX_PATH_COMPONENTS
                    || !strings.clone().all(|item| item.is_some_and(|item| !item.is_empty()))
                {
                    return None;
                }
                Self::of(strings.flatten())
            }
            _ => None,
        }
    }

    fn of<'a>(components: impl Iterator<Item = &'a str>) -> Option<Self> {
        let mut text = String::new();
        let mut ends = Vec::new();
        for component in components {
            // D3.
            if ends.len() == MAX_PATH_COMPONENTS {
                return None;
            }
            text.push_str(component);
            ends.push(text.len());
        }
        (!ends.is_empty()).then(|| Self { text: text.into(), ends: ends.into() })
    }

    /// Whether one path is the other or lies under it.
    fn overlaps(&self, other: &Path) -> bool {
        self.components().zip(other.components()).all(|(mine, theirs)| mine == theirs)
    }

    pub(crate) fn components(&self) -> impl Iterator<Item = &str> {
        let starts = std::iter::once(0).chain(self.ends.iter().copied());
        starts.zip(self.ends.iter().copied()).filter_map(|(start, end)| self.text.get(start..end))
    }

    /// Dotted while that can be read back, an array once it cannot.
    fn to_wire(&self) -> String {
        let json = if self.text.contains('.') {
            Json::Array(self.components().map(|name| Json::String(name.to_owned())).collect())
        } else {
            Json::String(self.components().collect::<Vec<_>>().join("."))
        };
        json.encode(Style::State)
    }
}

/// A JSON value kept as text: a list of `0` takes twelve times the memory as a
/// tree, and a post keeps two thousand actions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Packed(Box<str>);

impl Packed {
    /// `None` past [`MAX_VALUE_DEPTH`] (D4, D10).
    pub(crate) fn bounded(json: &Json) -> Option<Self> {
        (!json.is_deeper_than(MAX_VALUE_DEPTH)).then(|| Self(json.encode(Style::Exact).into()))
    }

    pub(crate) fn unpack(&self) -> Json {
        // Our own encoding of a tree that was within the reader's bounds.
        Json::parse(&self.0, Numbers::Doubles).unwrap_or(Json::Null)
    }

    fn to_wire(&self) -> String {
        self.unpack().encode(Style::State)
    }
}
