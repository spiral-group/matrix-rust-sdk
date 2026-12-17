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

//! Whether the app may open, where a law makes the store share people's age
//! range with apps: there Spiral is for adults only
//! (`docs/DESIGNS/age-signal-check.md`).
//!
//! One pure function. The app asks the store whether such a law applies to the
//! person and, only when [`Outcome::request_age`] says so, for their age; it
//! gives the answer back with the same reading of the law, draws
//! [`Outcome::decision`] and keeps [`Outcome::keep`]. The store's answer lives
//! in memory alone: what is kept, a [`Record`], can't hold an age or a range.
//! [`Answer`] and [`Check`] have no `Debug`, so that no log line in Rust can
//! print one; the Kotlin and Swift types generated from them do print their
//! fields, and the apps never log them.

/// The age from which a person is an adult.
pub const ADULT_AGE: i32 = 18;

/// The days after which an adult is checked again: the 12 months within which
/// the laws forbid a routine second request, a leap year's 29 February
/// included. Never early: the check is due one or two days after the
/// anniversary.
const RECHECK_DAYS: u32 = 366;

const MS_PER_DAY: u64 = 86_400_000;

/// Whether a law on app stores and age applies to the person, as the store
/// says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Law {
    /// It applies.
    Applies,
    /// The store says clearly that it doesn't.
    DoesNotApply,
    /// An error, no network, no such question on this system, an app that came
    /// from elsewhere.
    Unknown,
}

/// What the store said of the person's age.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Answer {
    /// The store wasn't asked since the app's last call.
    NotAsked,
    /// The range was shared, its bounds in years as the store gave them. One
    /// that says nothing of the person or makes no sense counts as
    /// [`Answer::Error`].
    Shared {
        /// The lower bound; none below the store's lowest age gate.
        lower_bound: Option<i32>,
        /// The upper bound, that gate itself below it; none from the highest
        /// gate on.
        upper_bound: Option<i32>,
    },
    /// The person declined, or their store doesn't share the range.
    NotShared,
    /// The store has to verify the age first.
    VerificationNeeded,
    /// The store gave no answer.
    Error,
}

/// What the person is doing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Situation {
    /// Creating an account.
    CreateAccount,
    /// Signing in, before it. There is no second check after it, not even when
    /// it made a new account; an error leaves the check due at the next launch.
    SignIn,
    /// Opening the app, or returning to it, with an account on the phone.
    SignedIn,
}

/// What the phone keeps, one for all its accounts. Nothing else is ever kept.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Record {
    /// The store said that the person is an adult.
    Adult {
        /// The day it said so, in whole UTC days since 1 January 1970.
        checked_on: u32,
        /// The [`Check::revision`] it was checked under.
        revision: u32,
    },
    /// The app is closed.
    Closed {
        /// Why.
        reason: ClosedReason,
    },
}

/// Why the app is closed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClosedReason {
    /// The store doesn't take the person for an adult.
    Refused,
    /// The range wasn't shared.
    NotShared,
    /// The store has to verify the age first.
    VerificationNeeded,
}

/// What the rule decides from.
#[derive(Clone, Copy)]
pub struct Check {
    /// Whether a law applies. With the store's answer the app passes the same
    /// reading that it asked for the age with. The age is asked for only where
    /// the law applies, so an answer under [`Law::Unknown`] is judged as if it
    /// applies.
    pub law: Law,
    /// What the store said of the age.
    pub answer: Answer,
    /// What the person is doing.
    pub situation: Situation,
    /// What the phone keeps, as the last [`Outcome::keep`] gave it.
    pub record: Option<Record>,
    /// Now, in milliseconds since 1 January 1970 UTC.
    pub now_ms: u64,
    /// The age-check revision of this release: a constant the app raises with
    /// each release declared a significant change. A mark of another revision
    /// is due for a new check.
    pub revision: u32,
    /// Whether the person tapped «Check again» on the closed screen.
    pub is_check_again: bool,
}

/// What the app draws.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    /// The app is open.
    Allow,
    /// The app is open though the law applies and the age isn't known, or is
    /// due for a new check: the next launch asks again.
    AllowForNow,
    /// Closed until the range is shared.
    AskToShare,
    /// Closed until the store verifies the age.
    AskToVerify,
    /// No account is created before the store answers: «Try again».
    AskToTryAgain,
    /// Closed: the person isn't an adult.
    Refuse,
}

/// What the rule says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Outcome {
    /// What the app draws. While `request_age` is set it holds only until the
    /// answer: a launch goes on with it, creating an account and signing in
    /// wait for the answer instead.
    pub decision: Decision,
    /// What the phone keeps from now on, in place of what it kept; `None` for
    /// nothing.
    pub keep: Option<Record>,
    /// Whether to ask the store for the age now, then call again with its
    /// answer.
    pub request_age: bool,
}

/// The rule. A closed app stays closed through errors and an unknown law: only
/// an adult's answer or a clear «the law doesn't apply» opens it.
#[must_use]
pub fn check(check: Check) -> Outcome {
    let Check { law, answer, record, .. } = check;
    let open = |decision, keep| Outcome { decision, keep, request_age: false };

    if law == Law::DoesNotApply {
        // The mark of an adult stays true; a closed result has no more ground.
        return open(Decision::Allow, record.filter(|kept| matches!(kept, Record::Adult { .. })));
    }

    let today = u32::try_from(check.now_ms / MS_PER_DAY).unwrap_or(u32::MAX);
    let closes_for = match answer {
        Answer::Shared { lower_bound, upper_bound } => match is_adult(lower_bound, upper_bound) {
            Some(true) => {
                return open(
                    Decision::Allow,
                    Some(Record::Adult { checked_on: today, revision: check.revision }),
                );
            }
            Some(false) => Some(ClosedReason::Refused),
            None => None,
        },
        Answer::NotShared => Some(ClosedReason::NotShared),
        Answer::VerificationNeeded => Some(ClosedReason::VerificationNeeded),
        Answer::NotAsked | Answer::Error => None,
    };
    let keep = closes_for.map(|reason| Record::Closed { reason }).or(record);

    let request_age =
        law == Law::Applies && answer == Answer::NotAsked && is_request_due(&check, today);
    let decision = match keep {
        Some(Record::Closed { reason }) => match reason {
            ClosedReason::Refused => Decision::Refuse,
            ClosedReason::NotShared => Decision::AskToShare,
            ClosedReason::VerificationNeeded => Decision::AskToVerify,
        },
        _ if law == Law::Unknown && answer == Answer::NotAsked => Decision::Allow,
        // An adult whose check isn't due.
        Some(Record::Adult { .. }) if answer == Answer::NotAsked && !request_age => Decision::Allow,
        _ if check.situation == Situation::CreateAccount => Decision::AskToTryAgain,
        _ => Decision::AllowForNow,
    };
    Outcome { decision, keep, request_age }
}

/// Whether the range is an adult's; `None` when it doesn't say or makes no
/// sense. Below the lowest gate the App Store gives no lower bound and the gate
/// as the upper one.
fn is_adult(lower_bound: Option<i32>, upper_bound: Option<i32>) -> Option<bool> {
    let is_negative = |bound: Option<i32>| bound.is_some_and(|age| age < 0);
    if is_negative(lower_bound) || is_negative(upper_bound) {
        return None;
    }
    match (lower_bound, upper_bound) {
        (Some(lower), Some(upper)) if lower > upper => None,
        (Some(lower), _) => Some(lower >= ADULT_AGE),
        (None, Some(upper)) if upper <= ADULT_AGE => Some(false),
        (None, _) => None,
    }
}

/// Whether the age is to be asked for, where the law applies.
fn is_request_due(check: &Check, today: u32) -> bool {
    match (check.situation, check.record) {
        // A new account is a reason of its own, whatever the phone keeps.
        (Situation::CreateAccount, _) | (_, None) => true,
        (_, Some(Record::Closed { .. })) if check.is_check_again => true,
        (Situation::SignIn, Some(_)) => false,
        // A day that hasn't come yet says that the clock was moved: the mark
        // would never grow old, so it is due now, and the answer dates it
        // anew.
        (Situation::SignedIn, Some(Record::Adult { checked_on, revision })) => {
            revision != check.revision
                || today.checked_sub(checked_on).is_none_or(|days| days > RECHECK_DAYS)
        }
        (Situation::SignedIn, Some(Record::Closed { .. })) => false,
    }
}
