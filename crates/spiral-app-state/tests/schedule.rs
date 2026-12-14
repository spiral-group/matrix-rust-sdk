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

//! When a post's relations are read again: the crate's own vectors,
//! `data/read-schedule-vectors.json`.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use serde_json::Value;
use spiral_app_state::{
    FIRST_COOL_DOWN_S, FIRST_FAILED_RETRY_S, GAP_READ_DELAY_S, MAX_COOL_DOWN_S, MAX_FAILED_RETRY_S,
    MAX_READS_PER_REFRESH, ReadAction, ReadEvent, ReadSchedule, ReadVerdict,
};

fn vectors() -> Value {
    serde_json::from_str(include_str!("data/read-schedule-vectors.json")).unwrap()
}

fn time(at: &Value) -> f64 {
    match at {
        Value::String(text) if text == "NaN" => f64::NAN,
        Value::String(text) if text == "Infinity" => f64::INFINITY,
        Value::String(text) if text == "-Infinity" => f64::NEG_INFINITY,
        at => at.as_f64().unwrap(),
    }
}

fn event(step: &Value) -> ReadEvent {
    let wants_more = || step["wants_more"].as_bool().unwrap();
    match step["event"].as_str().unwrap() {
        "shown" => ReadEvent::Shown { wants_more: wants_more() },
        "hidden" => ReadEvent::Hidden,
        "requested" => ReadEvent::Requested,
        "live" => ReadEvent::Live { wants_more: wants_more() },
        "person_asked" => ReadEvent::PersonAsked,
        "read_succeeded" => ReadEvent::ReadSucceeded {
            wants_more: wants_more(),
            known_count: usize::try_from(step["known"].as_u64().unwrap()).unwrap(),
        },
        "read_failed" => ReadEvent::ReadFailed,
        "due" => ReadEvent::Due,
        other => panic!("unknown event {other}"),
    }
}

fn same_action(got: ReadAction, wanted: &Value) -> bool {
    match (got, wanted) {
        (ReadAction::ReadNow, Value::String(wanted)) => wanted == "read_now",
        (ReadAction::Idle, Value::String(wanted)) => wanted == "idle",
        (ReadAction::WakeAt(at), Value::Object(wanted)) => {
            (at - wanted["wake_at"].as_f64().unwrap()).abs() < 1e-9
        }
        _ => false,
    }
}

fn verdict_name(verdict: ReadVerdict) -> &'static str {
    match verdict {
        ReadVerdict::NotRead => "not_read",
        ReadVerdict::Failed => "failed",
        ReadVerdict::Read => "read",
    }
}

#[test]
fn the_constants_are_the_vectors() {
    let constants = &vectors()["constants"];
    assert_eq!(u64::from(MAX_READS_PER_REFRESH), constants["max_reads_per_refresh"]);
    for (value, name) in [
        (GAP_READ_DELAY_S, "gap_read_delay_s"),
        (FIRST_COOL_DOWN_S, "first_cool_down_s"),
        (MAX_COOL_DOWN_S, "max_cool_down_s"),
        (FIRST_FAILED_RETRY_S, "first_failed_retry_s"),
        (MAX_FAILED_RETRY_S, "max_failed_retry_s"),
    ] {
        assert_eq!(value, constants[name].as_f64().unwrap(), "{name}");
    }
}

#[test]
fn read_schedule_vectors() {
    let vectors = vectors();
    let cases = vectors["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 25, "a case was added or lost: count it here");
    let mut failures = Vec::new();
    for case in cases {
        let name = case["name"].as_str().unwrap();
        let mut schedule = ReadSchedule::new();
        for (index, step) in case["steps"].as_array().unwrap().iter().enumerate() {
            let (next, action) = schedule.next(time(&step["at"]), event(step));
            schedule = next;
            if !same_action(action, &step["expect"]) {
                failures.push(format!(
                    "{name}, step {index}: got {action:?}, wanted {}",
                    step["expect"]
                ));
                break;
            }
            if let Some(wanted) = step.get("verdict")
                && verdict_name(schedule.verdict()) != wanted.as_str().unwrap()
            {
                failures.push(format!(
                    "{name}, step {index}: verdict {:?}, wanted {wanted}",
                    schedule.verdict()
                ));
                break;
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// The schedule is a value: asking the same question of the same schedule
/// gives the same answer, and asks for no read twice.
#[test]
fn a_schedule_is_a_value() {
    let shown = ReadSchedule::new().next(0.0, ReadEvent::Shown { wants_more: false });
    assert_eq!(shown.1, ReadAction::ReadNow);
    assert_eq!(ReadSchedule::new().next(0.0, ReadEvent::Shown { wants_more: false }), shown);
    // A read is in flight: neither the same event again nor a due wake reads
    // another.
    let (schedule, _) = shown;
    assert_eq!(schedule.next(0.0, ReadEvent::Shown { wants_more: true }).1, ReadAction::Idle);
    assert_eq!(schedule.next(9.0, ReadEvent::Due).1, ReadAction::Idle);
}
