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

//! What a post may be granted, and the grant.

/// What a post may be granted, by wire name: the method of a bridge request
/// is its capability's name (W9 § 3.2). The apps' one list; the shell's
/// `scripts/check-capabilities.mjs` reads it from this array.
pub const CAPABILITY_NAMES: [&str; 9] = [
    "app.context.read",
    "members.basic.read",
    "state.shared.read",
    "state.shared.write",
    "state.private.read",
    "state.private.write",
    "time.read",
    "ui.haptic",
    "ui.expand",
];

/// One of the nine things a post may be granted.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Capability {
    /// `app.context.read`: who reads, in which room, which post.
    AppContextRead,
    /// `members.basic.read`: the room's joined people.
    MembersBasicRead,
    /// `state.shared.read`: the post's shared state.
    StateSharedRead,
    /// `state.shared.write`: an action on the shared state.
    StateSharedWrite,
    /// `state.private.read`: this phone's state for the post.
    StatePrivateRead,
    /// `state.private.write`: replacing it.
    StatePrivateWrite,
    /// `time.read`: the clock, never behind the post's newest event.
    TimeRead,
    /// `ui.haptic`: a tap the hand feels.
    UiHaptic,
    /// `ui.expand`: the whole screen, after a touch.
    UiExpand,
}

impl Capability {
    /// The nine, in the order of [`CAPABILITY_NAMES`].
    pub const ALL: [Self; 9] = [
        Self::AppContextRead,
        Self::MembersBasicRead,
        Self::StateSharedRead,
        Self::StateSharedWrite,
        Self::StatePrivateRead,
        Self::StatePrivateWrite,
        Self::TimeRead,
        Self::UiHaptic,
        Self::UiExpand,
    ];

    /// The wire name: what a manifest asks for and a bridge request's method.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::AppContextRead => "app.context.read",
            Self::MembersBasicRead => "members.basic.read",
            Self::StateSharedRead => "state.shared.read",
            Self::StateSharedWrite => "state.shared.write",
            Self::StatePrivateRead => "state.private.read",
            Self::StatePrivateWrite => "state.private.write",
            Self::TimeRead => "time.read",
            Self::UiHaptic => "ui.haptic",
            Self::UiExpand => "ui.expand",
        }
    }

    /// The capability this wire name names, compared byte for byte: case,
    /// spaces and every other spelling are another name.
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|capability| capability.name() == name)
    }
}

/// What a manifest asking for `requested` is granted: all of it, or nothing.
///
/// `None` when it asks for any name outside the nine (`spike.report`, a name
/// in another case, a name from a newer build): an app written against a
/// capability it won't get would run half-working, so the post stays its
/// card. A name asked for twice is granted once; the order is the order of
/// first asking. Asking for nothing is granted nothing, and runs.
pub fn grant<S: AsRef<str>>(requested: &[S]) -> Option<Vec<Capability>> {
    let mut granted = Vec::with_capacity(requested.len().min(Capability::ALL.len()));
    for name in requested {
        let capability = Capability::from_name(name.as_ref())?;
        if !granted.contains(&capability) {
            granted.push(capability);
        }
    }
    Some(granted)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_names_are_the_list() {
        let names: Vec<&str> = Capability::ALL.iter().map(|capability| capability.name()).collect();
        assert_eq!(names, CAPABILITY_NAMES);
        for (capability, name) in Capability::ALL.into_iter().zip(CAPABILITY_NAMES) {
            assert_eq!(Capability::from_name(name), Some(capability));
        }
    }

    #[test]
    fn the_grant_is_all_or_nothing() {
        assert_eq!(grant::<&str>(&[]), Some(vec![]));
        assert_eq!(
            grant(&["ui.expand", "time.read", "ui.expand"]),
            Some(vec![Capability::UiExpand, Capability::TimeRead])
        );
        for unknown in ["spike.report", "UI.EXPAND", " ui.expand", "ui.expand ", "", "ui"] {
            assert_eq!(grant(&["time.read", unknown]), None, "{unknown:?}");
        }
    }
}
