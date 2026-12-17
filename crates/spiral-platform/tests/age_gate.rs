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

//! Runs the age rule's golden vectors (`vectors/age-gate.json`), which both
//! apps run too: every cell of `docs/DESIGNS/age-signal-check.md` § 1 in each
//! situation, as § 10 amends it, the range's bounds and what the phone keeps.

use serde_json::Value;
use spiral_platform::age_gate::{
    Answer, Check, ClosedReason, Decision, Law, Outcome, Record, Situation, check,
};

const VECTORS: &str = include_str!("vectors/age-gate.json");

/// The areas, with the number of their vectors.
const AREAS: &[(&str, usize)] = &[
    ("table", 72),
    ("closed", 113),
    ("mark", 39),
    ("revision", 17),
    ("bounds", 47),
    ("year", 12),
    ("clock", 8),
];

fn law(vector: &Value) -> Law {
    match vector["law"].as_str() {
        Some("applies") => Law::Applies,
        Some("does_not_apply") => Law::DoesNotApply,
        Some("unknown") => Law::Unknown,
        _ => panic!("the law of {vector}"),
    }
}

fn bound(bound: &Value) -> Option<i32> {
    (!bound.is_null()).then(|| bound.as_i64().unwrap().try_into().unwrap())
}

fn answer(vector: &Value) -> Answer {
    match vector["answer"].as_str() {
        Some("not_asked") => Answer::NotAsked,
        Some("shared") => Answer::Shared {
            lower_bound: bound(&vector["lower_bound"]),
            upper_bound: bound(&vector["upper_bound"]),
        },
        Some("not_shared") => Answer::NotShared,
        Some("verification_needed") => Answer::VerificationNeeded,
        Some("error") => Answer::Error,
        _ => panic!("the answer of {vector}"),
    }
}

fn situation(vector: &Value) -> Situation {
    match vector["situation"].as_str() {
        Some("create_account") => Situation::CreateAccount,
        Some("sign_in") => Situation::SignIn,
        Some("signed_in") => Situation::SignedIn,
        _ => panic!("the situation of {vector}"),
    }
}

fn revision(of: &Value) -> u32 {
    of["revision"].as_u64().unwrap().try_into().unwrap()
}

fn record(record: &Value) -> Option<Record> {
    if record.is_null() {
        return None;
    }
    if let Some(day) = record["adult"].as_u64() {
        return Some(Record::Adult {
            checked_on: day.try_into().unwrap(),
            revision: revision(record),
        });
    }
    let reason = match record["closed"].as_str() {
        Some("refused") => ClosedReason::Refused,
        Some("not_shared") => ClosedReason::NotShared,
        Some("verification_needed") => ClosedReason::VerificationNeeded,
        _ => panic!("the record {record}"),
    };
    Some(Record::Closed { reason })
}

fn decision(vector: &Value) -> Decision {
    match vector["decision"].as_str() {
        Some("allow") => Decision::Allow,
        Some("allow_for_now") => Decision::AllowForNow,
        Some("ask_to_share") => Decision::AskToShare,
        Some("ask_to_verify") => Decision::AskToVerify,
        Some("ask_to_try_again") => Decision::AskToTryAgain,
        Some("refuse") => Decision::Refuse,
        _ => panic!("the decision of {vector}"),
    }
}

#[test]
fn test_the_vectors() {
    let vectors: Vec<Value> = serde_json::from_str(VECTORS).unwrap();
    for (area, count) in AREAS {
        let of_area = vectors.iter().filter(|vector| vector["area"] == *area);
        assert_eq!(of_area.count(), *count, "the vectors of {area}");
    }
    assert_eq!(vectors.len(), AREAS.iter().map(|(_, count)| count).sum::<usize>());

    let failures: Vec<_> = vectors
        .iter()
        .filter_map(|vector| {
            let got = check(Check {
                law: law(vector),
                answer: answer(vector),
                situation: situation(vector),
                record: record(&vector["record"]),
                now_ms: vector["now_ms"].as_u64().unwrap(),
                revision: revision(vector),
                is_check_again: vector["is_check_again"].as_bool().unwrap(),
            });
            let expected = Outcome {
                decision: decision(vector),
                keep: record(&vector["keep"]),
                request_age: vector["request_age"].as_bool().unwrap(),
            };
            (got != expected).then(|| {
                format!("{} ({}): {got:?}, not {expected:?}", vector["id"], vector["from"])
            })
        })
        .collect();
    assert!(failures.is_empty(), "{} failed:\n{}", failures.len(), failures.join("\n"));
}

/// A minor's age is nowhere in what the rule gives back.
#[test]
fn test_no_age_comes_out() {
    let outcome = |lower_bound, upper_bound| {
        check(Check {
            law: Law::Applies,
            answer: Answer::Shared { lower_bound, upper_bound },
            situation: Situation::SignedIn,
            record: None,
            now_ms: 0,
            revision: 1,
            is_check_again: false,
        })
    };
    let minor = outcome(None, Some(18));
    assert!((0..18).all(|age| outcome(Some(age), None) == minor));
    assert!((0..18).all(|age| outcome(None, Some(age)) == minor));
    assert!((18..120).all(|age| outcome(Some(age), None) == outcome(Some(18), None)));
}
