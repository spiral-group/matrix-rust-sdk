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

// Spiral (1.0.5, docs/DESIGNS/age-signal-check.md): whether the app may open
// where a law on app stores and age applies.
//
// `spiral-platform::age_gate` holds the rule, pure, with golden vectors
// (`tests/vectors/age-gate.json`) that both apps run too; the store's calls,
// the screens and the one value the phone keeps stay in the apps. In memory a
// `SpiralAgeAnswer` and a `SpiralAgeCheck` hold the person's range: they have
// no `Debug` here, but the generated Kotlin and Swift types do print their
// fields, so the apps never log them.

use spiral_platform::age_gate::{
    self, Answer, Check, ClosedReason, Decision, Law, Outcome, Record, Situation,
};

/// Whether a law on app stores and age applies to the person, as the store
/// says. `Unknown`: an error, no network, no such question on this system, an
/// app that came from elsewhere.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralAgeLaw {
    Applies,
    DoesNotApply,
    Unknown,
}

/// What the store said of the person's age. `NotAsked`: it wasn't asked since
/// the last call. `Shared` takes both bounds as the store gave them: a minor on
/// iPhone has no lower one. A range that says nothing of the person or makes no
/// sense counts as `Error`. An app never logs it.
#[derive(Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralAgeAnswer {
    NotAsked,
    Shared { lower_bound: Option<i32>, upper_bound: Option<i32> },
    NotShared,
    VerificationNeeded,
    Error,
}

/// What the person is doing. `SignIn` is before a sign-in; there is no second
/// check after it, not even when it made a new account, and an error leaves the
/// check due at the next launch. `SignedIn` opens the app, or returns to it,
/// with an account on the phone.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralAgeSituation {
    CreateAccount,
    SignIn,
    SignedIn,
}

/// What the phone keeps, one for all its accounts, and nothing else.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralAgeRecord {
    /// The store said on this day, in whole UTC days since 1 January 1970,
    /// that the person is an adult, under this `SpiralAgeCheck.revision`.
    Adult { checked_on: u32, revision: u32 },
    /// The app is closed.
    Closed { reason: SpiralAgeClosedReason },
}

/// Why the app is closed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralAgeClosedReason {
    Refused,
    NotShared,
    VerificationNeeded,
}

/// What the rule decides from. An app never logs it.
#[derive(Clone, Copy, uniffi::Record)]
pub struct SpiralAgeCheck {
    /// With the store's answer, the same reading that the age was asked for
    /// with. An answer under `Unknown` is judged as if the law applies.
    pub law: SpiralAgeLaw,
    pub answer: SpiralAgeAnswer,
    pub situation: SpiralAgeSituation,
    /// What the phone keeps, as the last `SpiralAgeOutcome.keep` gave it.
    pub record: Option<SpiralAgeRecord>,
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
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralAgeDecision {
    /// The app is open.
    Allow,
    /// The app is open though the age isn't known, or is due for a new check.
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
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralAgeOutcome {
    /// What the app draws. While `request_age` is set it holds only until the
    /// answer: a launch goes on with it, creating an account and signing in
    /// wait for the answer instead.
    pub decision: SpiralAgeDecision,
    /// What the phone keeps from now on, in place of what it kept; `None` for
    /// nothing.
    pub keep: Option<SpiralAgeRecord>,
    /// Whether to ask the store for the age now, then call again with its
    /// answer.
    pub request_age: bool,
}

/// The rule: whether the app may open, what the phone keeps, and whether to
/// ask the store for the age.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_age_check(check: SpiralAgeCheck) -> SpiralAgeOutcome {
    age_gate::check(check.into()).into()
}

impl From<SpiralAgeCheck> for Check {
    fn from(check: SpiralAgeCheck) -> Self {
        Self {
            law: match check.law {
                SpiralAgeLaw::Applies => Law::Applies,
                SpiralAgeLaw::DoesNotApply => Law::DoesNotApply,
                SpiralAgeLaw::Unknown => Law::Unknown,
            },
            answer: match check.answer {
                SpiralAgeAnswer::NotAsked => Answer::NotAsked,
                SpiralAgeAnswer::Shared { lower_bound, upper_bound } => {
                    Answer::Shared { lower_bound, upper_bound }
                }
                SpiralAgeAnswer::NotShared => Answer::NotShared,
                SpiralAgeAnswer::VerificationNeeded => Answer::VerificationNeeded,
                SpiralAgeAnswer::Error => Answer::Error,
            },
            situation: match check.situation {
                SpiralAgeSituation::CreateAccount => Situation::CreateAccount,
                SpiralAgeSituation::SignIn => Situation::SignIn,
                SpiralAgeSituation::SignedIn => Situation::SignedIn,
            },
            record: check.record.map(Into::into),
            now_ms: check.now_ms,
            revision: check.revision,
            is_check_again: check.is_check_again,
        }
    }
}

impl From<SpiralAgeRecord> for Record {
    fn from(record: SpiralAgeRecord) -> Self {
        match record {
            SpiralAgeRecord::Adult { checked_on, revision } => Self::Adult { checked_on, revision },
            SpiralAgeRecord::Closed { reason } => Self::Closed {
                reason: match reason {
                    SpiralAgeClosedReason::Refused => ClosedReason::Refused,
                    SpiralAgeClosedReason::NotShared => ClosedReason::NotShared,
                    SpiralAgeClosedReason::VerificationNeeded => ClosedReason::VerificationNeeded,
                },
            },
        }
    }
}

impl From<Record> for SpiralAgeRecord {
    fn from(record: Record) -> Self {
        match record {
            Record::Adult { checked_on, revision } => Self::Adult { checked_on, revision },
            Record::Closed { reason } => Self::Closed {
                reason: match reason {
                    ClosedReason::Refused => SpiralAgeClosedReason::Refused,
                    ClosedReason::NotShared => SpiralAgeClosedReason::NotShared,
                    ClosedReason::VerificationNeeded => SpiralAgeClosedReason::VerificationNeeded,
                },
            },
        }
    }
}

impl From<Outcome> for SpiralAgeOutcome {
    fn from(outcome: Outcome) -> Self {
        Self {
            decision: match outcome.decision {
                Decision::Allow => SpiralAgeDecision::Allow,
                Decision::AllowForNow => SpiralAgeDecision::AllowForNow,
                Decision::AskToShare => SpiralAgeDecision::AskToShare,
                Decision::AskToVerify => SpiralAgeDecision::AskToVerify,
                Decision::AskToTryAgain => SpiralAgeDecision::AskToTryAgain,
                Decision::Refuse => SpiralAgeDecision::Refuse,
            },
            keep: outcome.keep.map(Into::into),
            request_age: outcome.request_age,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TODAY: u32 = 20_802;
    const REVISION: u32 = 3;

    fn asked(
        law: SpiralAgeLaw,
        answer: SpiralAgeAnswer,
        situation: SpiralAgeSituation,
        record: Option<SpiralAgeRecord>,
    ) -> SpiralAgeOutcome {
        spiral_age_check(SpiralAgeCheck {
            law,
            answer,
            situation,
            record,
            now_ms: u64::from(TODAY) * 86_400_000,
            revision: REVISION,
            is_check_again: false,
        })
    }

    /// The rule itself runs its vectors in `spiral-platform`; here every case
    /// of the bindings' enums meets its own.
    #[test]
    fn test_every_case_passes_through_the_bindings() {
        use SpiralAgeAnswer as A;
        use SpiralAgeClosedReason as R;
        use SpiralAgeDecision as D;
        use SpiralAgeLaw as L;
        use SpiralAgeSituation as S;

        let closed = |reason| Some(SpiralAgeRecord::Closed { reason });
        let adult = Some(SpiralAgeRecord::Adult { checked_on: TODAY, revision: REVISION });
        let outcome =
            |decision, keep, request_age| SpiralAgeOutcome { decision, keep, request_age };

        for (answer, decision, keep) in [
            (A::Shared { lower_bound: Some(18), upper_bound: None }, D::Allow, adult),
            (A::Shared { lower_bound: None, upper_bound: Some(18) }, D::Refuse, closed(R::Refused)),
            (A::Shared { lower_bound: None, upper_bound: None }, D::AllowForNow, None),
            (A::NotShared, D::AskToShare, closed(R::NotShared)),
            (A::VerificationNeeded, D::AskToVerify, closed(R::VerificationNeeded)),
            (A::Error, D::AllowForNow, None),
        ] {
            let told = asked(L::Applies, answer, S::SignedIn, None);
            assert_eq!(told, outcome(decision, keep, false));
            // What is kept comes back as it went out.
            if keep != adult && keep.is_some() {
                let told = asked(L::Unknown, A::NotAsked, S::SignedIn, keep);
                assert_eq!(told, outcome(decision, keep, false));
                let told = asked(L::DoesNotApply, A::NotAsked, S::SignedIn, keep);
                assert_eq!(told, outcome(D::Allow, None, false));
            }
        }
        for (situation, decision, request_age) in [
            (S::CreateAccount, D::AskToTryAgain, true),
            (S::SignIn, D::Allow, false),
            (S::SignedIn, D::AllowForNow, true),
        ] {
            let yearly =
                Some(SpiralAgeRecord::Adult { checked_on: TODAY - 400, revision: REVISION });
            let told = asked(L::Applies, A::NotAsked, situation, yearly);
            assert_eq!(told, outcome(decision, yearly, request_age));
        }
    }

    #[test]
    fn test_both_reasons_to_ask_again_pass_through_the_bindings() {
        let check = |record, revision, is_check_again| {
            let outcome = spiral_age_check(SpiralAgeCheck {
                law: SpiralAgeLaw::Applies,
                answer: SpiralAgeAnswer::NotAsked,
                situation: SpiralAgeSituation::SignedIn,
                record: Some(record),
                now_ms: u64::from(TODAY) * 86_400_000,
                revision,
                is_check_again,
            });
            assert_eq!(outcome.keep, Some(record));
            outcome.request_age
        };
        let adult = SpiralAgeRecord::Adult { checked_on: TODAY, revision: REVISION };
        assert!(!check(adult, REVISION, false));
        assert!(check(adult, REVISION + 1, false));
        let closed = SpiralAgeRecord::Closed { reason: SpiralAgeClosedReason::NotShared };
        assert!(!check(closed, REVISION, false));
        assert!(check(closed, REVISION, true));
    }
}
