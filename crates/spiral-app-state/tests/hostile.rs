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

//! What a person could send to hurt whoever opens the room. Everything runs on
//! a 256 KB stack: an iPhone's main thread has four times that, and a Kotlin
//! coroutine's thread may have little.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use std::{
    thread,
    time::{Duration, Instant},
};

use spiral_app_state::{
    Completeness, Operation, PostReader, Readiness, State, capped_line, content_bytes, fold,
    limits, parse_action, redacted_action_id,
};

const POST: &str = "$post";

fn on_a_small_stack<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    thread::Builder::new().stack_size(256 * 1024).spawn(work).unwrap().join().unwrap()
}

fn event_of(id: usize, sender: &str, timestamp: usize, content: &str) -> String {
    format!(
        r#"{{"type":"com.spiral.app.action","event_id":"${id}","sender":"{sender}","origin_server_ts":{timestamp},"content":{{"m.relates_to":{{"rel_type":"m.reference","event_id":"{POST}"}}{content}}}}}"#
    )
}

fn event(seq: usize, rest: &str) -> String {
    event_of(seq, "@a:x", seq, &format!(r#","seq":{seq},{rest}"#))
}

fn nested(depth: usize) -> String {
    format!("{}1{}", "[".repeat(depth), "]".repeat(depth))
}

fn state_of(events: &[String]) -> String {
    let actions: Vec<_> = events.iter().filter_map(|event| parse_action(event, POST)).collect();
    fold(&actions).state.to_json()
}

#[test]
fn a_value_nested_out_of_sight_is_no_event_and_no_crash() {
    on_a_small_stack(|| {
        for depth in [128, 512, 10_000, 1_000_000] {
            let objects = format!("{}1{}", "{\"a\":".repeat(depth), "}".repeat(depth));
            for value in [nested(depth), objects, "[".repeat(depth), "{\"a\":".repeat(depth)] {
                assert!(
                    parse_action(
                        &event(1, &format!(r#""op":{{"set":{{"path":"a","value":{value}}}}}"#)),
                        POST
                    )
                    .is_none()
                );
                assert!(redacted_action_id(&format!(r#"{{"type":"com.spiral.app.action","event_id":"$1","unsigned":{{"redacted_because":{value}}}}}"#)).is_none());
                assert!(Operation::parse(&value).is_none());
                assert!(State::parse(&value).is_none());
                assert!(content_bytes(&value).is_none());
            }
        }
    });
}

#[test]
fn the_deepest_tree_there_can_be_is_written_compared_copied_and_released() {
    on_a_small_stack(|| {
        for depth in [limits::MAX_VALUE_DEPTH, limits::MAX_EVENT_DEPTH] {
            let text = nested(depth);
            let state = State::parse(&text).unwrap();
            assert_eq!(state.clone(), state);
            assert_eq!(state.to_json(), text);
        }
    });
}

#[test]
fn the_deepest_state_operations_can_build_is_folded() {
    on_a_small_stack(|| {
        let path = vec!["\"p\""; limits::MAX_PATH_COMPONENTS].join(",");
        let state = format!("{}{}{}", "{\"p\":".repeat(31), "{}", "}".repeat(31));
        let events = [
            event(1, &format!(r#""state":{state}"#)),
            event(
                2,
                &format!(r#""op":{{"listAppend":{{"path":[{path}],"item":{}}}}}"#, nested(32)),
            ),
        ];
        let json = state_of(&events);
        assert!(json.contains(&nested(33)), "{json}");
        assert_eq!(json.matches("\"p\"").count(), 32);
    });
}

#[test]
fn a_path_as_long_as_the_content_allows_is_an_unreadable_operation() {
    on_a_small_stack(|| {
        for path in [
            format!("[{}]", vec!["\"a\""; 8_000].join(",")),
            format!("\"{}\"", vec!["a"; 16_000].join(".")),
        ] {
            for (name, argument) in [
                ("set", r#","value":1"#),
                ("setIfAbsent", r#","value":1"#),
                ("del", ""),
                ("incr", r#","by":1"#),
                ("listAppend", r#","item":1"#),
                ("listRemove", r#","id":"x""#),
            ] {
                let event = event(1, &format!(r#""op":{{"{name}":{{"path":{path}{argument}}}}}"#));
                let action = parse_action(&event, POST).unwrap();
                assert!(action.operation().is_none());
                assert_eq!(fold([&action]).skipped, ["$1"]);
            }
        }
    });
}

#[test]
fn one_component_may_be_as_long_as_the_content() {
    on_a_small_stack(|| {
        let long = "a".repeat(32_000);
        let events = [
            event(1, &format!(r#""op":{{"set":{{"path":["{long}"],"value":1}}}}"#)),
            event(2, r#""op":{"set":{"path":"b","value":1}}"#),
        ];
        let actions: Vec<_> = events.iter().filter_map(|event| parse_action(event, POST)).collect();
        assert_eq!(actions.len(), 2);
        let outcome = fold(&actions);
        assert!(outcome.over_budget);
        assert_eq!(outcome.state, State::default());
    });
}

#[test]
fn a_component_may_hold_anything_a_string_can() {
    on_a_small_stack(|| {
        for name in
            [r"\u0000", r"\ud83d\ude00", r"\u202e", "__proto__", r#"\""#, r"\\", "/", r"e\u0301"]
        {
            let events =
                [event(1, &format!(r#""op":{{"set":{{"path":["{name}","x"],"value":1}}}}"#))];
            let state: serde_json::Value = serde_json::from_str(&state_of(&events)).unwrap();
            let name: String = serde_json::from_str(&format!("\"{name}\"")).unwrap();
            assert_eq!(state[&name]["x"], 1);
        }
    });
}

#[test]
fn numbers_past_a_double_never_reach_a_state() {
    on_a_small_stack(|| {
        for literal in [
            "1e309",
            "-1e309",
            "1e999999999999999999999",
            "-1e400",
            &"9".repeat(30_000),
            "NaN",
            "Infinity",
            "-Infinity",
        ] {
            for rest in [
                format!(r#""op":{{"incr":{{"path":"n","by":{literal}}}}}"#),
                format!(r#""op":{{"set":{{"path":"n","value":[{literal}]}}}}"#),
                format!(r#""state":{{"n":{literal}}}"#),
                format!(r#""summary":{{"line":"x","n":{literal}}}"#),
            ] {
                assert!(parse_action(&event(1, &rest), POST).is_none(), "{literal:.20}");
            }
        }
    });
}

#[test]
fn increments_by_the_largest_integer_stay_a_finite_double() {
    // The number rule keeps every `by` within 2^53 - 1, so a post's sums stay
    // far from infinity: the most a reader keeps, each the largest there is.
    on_a_small_stack(|| {
        let events: Vec<_> = (1..=limits::MAX_KNOWN_ACTIONS)
            .map(|seq| event(seq, r#""op":{"incr":{"path":"n","by":9007199254740991}}"#))
            .collect();
        let sum =
            (0..limits::MAX_KNOWN_ACTIONS).fold(0.0_f64, |sum, _| sum + 9_007_199_254_740_991.0);
        let state: serde_json::Value = serde_json::from_str(&state_of(&events)).unwrap();
        assert!(sum.is_finite());
        assert_eq!(state["n"].as_f64(), Some(sum));
    });
}

#[test]
fn a_seq_or_a_timestamp_that_is_not_one_is_no_action() {
    on_a_small_stack(|| {
        for seq in [
            "0",
            "-1",
            "-0",
            "01",
            "+1",
            "1.0",
            "1e0",
            "true",
            "null",
            "\"1\"",
            "100001",
            "4294967297",
            "18446744073709551617",
            "[1]",
            "{}",
        ] {
            assert!(
                parse_action(&event_of(1, "@a:x", 1, &format!(r#","seq":{seq}"#)), POST).is_none(),
                "{seq}"
            );
        }
        let good = event(1, r#""op":null"#);
        assert!(parse_action(&good, POST).is_some());
        for timestamp in ["-1", "-0", "1.0", "1e3", "true", "\"1\"", "18446744073709551616"] {
            let event = good.replace(
                r#""origin_server_ts":1,"#,
                &format!(r#""origin_server_ts":{timestamp},"#),
            );
            assert!(parse_action(&event, POST).is_none(), "{timestamp}");
        }
    });
}

#[test]
fn a_member_named_twice_refuses_the_event_wherever_it_is() {
    on_a_small_stack(|| {
        for rest in [
            r#""seq":2"#,
            r#""op":{"set":{"path":"a","path":"b","value":1}}"#,
            r#""op":{"set":{"path":"a","value":[[[{"x":1,"\u0078":1}]]]}}"#,
            r#""summary":{"line":"x","line":"x"}"#,
            r#""m.mentions":{"user_ids":[]},"m.mentions":{"user_ids":[]}"#,
        ] {
            assert!(parse_action(&event(1, rest), POST).is_none(), "{rest}");
        }
        // A thousand, so that the search for one is seen to end.
        let names: Vec<_> = (0..2_000).map(|at| format!("\"k{at}\":1")).collect();
        assert!(
            parse_action(&event(1, &format!(r#""x":{{{}}}"#, names.join(","))), POST).is_some()
        );
        assert!(
            parse_action(&event(1, &format!(r#""x":{{{},"k0":1}}"#, names.join(","))), POST)
                .is_none()
        );
    });
}

#[test]
fn content_past_its_bound_is_no_action() {
    on_a_small_stack(|| {
        let of = |length: usize| {
            event(1, &format!(r#""op":{{"set":{{"path":"a","value":"{}"}}}}"#, "x".repeat(length)))
        };
        let overhead = {
            let content =
                of(0).split_once(r#""content":"#).unwrap().1.strip_suffix('}').unwrap().to_owned();
            content_bytes(&content).unwrap()
        };
        assert!(parse_action(&of(limits::MAX_CONTENT_BYTES - overhead), POST).is_some());
        assert!(parse_action(&of(limits::MAX_CONTENT_BYTES - overhead + 1), POST).is_none());
    });
}

/// What two thousand of the heaviest actions may cost on this machine,
/// optimised: about a second was measured (2026-12-03).
const HEAVIEST_POST: Duration = Duration::from_secs(4);

/// W9 § 7's target for an ordinary post of two thousand actions on a mid-range
/// phone, held here on the build machine, optimised.
const ORDINARY_FOLD: Duration = Duration::from_millis(10);

/// The most work somebody can buy with two thousand events. Unoptimised code
/// is some ten times slower, so there each event weighs an eighth.
#[test]
fn two_thousand_of_the_heaviest_actions_are_folded_in_bounded_time() {
    on_a_small_stack(|| {
        let fill = |open: &str, item: &str, close: &str| {
            let weight = if cfg!(debug_assertions) { 4_000 } else { 32_000 };
            let count = (weight - open.len() - close.len()) / (item.len() + 1);
            format!("{open}{}{close}", vec![item; count].join(","))
        };
        let path = vec!["\"p\""; limits::MAX_PATH_COMPONENTS].join(",");
        let deep_batch = |op: &str| {
            let ops = vec![op; limits::MAX_BATCH].join(",");
            format!(r#""op":{{"batch":{{"ops":[{ops}]}}}}"#)
        };
        for (name, rest) in [
            ("a list of nulls", fill(r#""op":{"set":{"path":"a","value":["#, "0", "]}}")),
            ("a list of lists", fill(r#""op":{"listAppend":{"path":"a","item":["#, "[]", "]}}")),
            ("a checkpoint", fill(r#""state":{"s":["#, "0", "]}")),
            (
                "mentions",
                fill(
                    r#""op":{"incr":{"path":"n","by":1}},"m.mentions":{"user_ids":["#,
                    "\"\"",
                    "]}",
                ),
            ),
            ("a summary", fill(r#""summary":{"notify_users":["#, "\"\"", "]}")),
            (
                "a batch of deep appends",
                deep_batch(&format!(r#"{{"listAppend":{{"path":[{path}],"item":[[1]]}}}}"#)),
            ),
            (
                "a batch of owned sets",
                deep_batch(r#"{"set":{"path":["by","@a:x","v"],"value":"xxxxxxxxxxxxxxxx"}}"#),
            ),
            ("a batch of forgeries", deep_batch(r#"{"set":{"path":["by","@b:x","v"],"value":1}}"#)),
            ("a batch that removes", deep_batch(r#"{"listRemove":{"path":"a","id":"x"}}"#)),
        ] {
            let started = Instant::now();
            let mut reader = PostReader::new(POST);
            assert!(reader.absorb((1..=2_000).map(|seq| event(seq, &rest))));
            let read = started.elapsed();
            assert_eq!(reader.known_count(), 2_000, "{name}");
            let started = Instant::now();
            assert!(reader.outcome().state.fits(), "{name}");
            let folded = started.elapsed();
            println!("{name}: read in {read:?}, folded in {folded:?}");
            // Timed only where it means something: an optimised build at full
            // weight (`cargo test --release`). A phone is some times slower:
            // this is why apps fold off the main thread.
            if !cfg!(debug_assertions) {
                assert!(read + folded < HEAVIEST_POST, "{name}: {read:?} + {folded:?}");
            }
        }
    });
}

/// An ordinary game: two thousand moves of one small batch each. Folded
/// once more after every change; best of five, timed only optimised.
#[test]
fn an_ordinary_post_of_two_thousand_actions_folds_within_its_target() {
    let events: Vec<_> = (1..=2_000)
        .map(|seq| {
            event(seq, &format!(
                r#""op":{{"batch":{{"ops":[{{"set":{{"path":["board","{}"],"value":"wP"}}}},{{"set":{{"path":"turn","value":"b"}}}},{{"incr":{{"path":"moves","by":1}}}}]}}}},"summary":{{"line":"Move {seq}"}}"#,
                seq % 64
            ))
        })
        .collect();
    let mut best_read = Duration::MAX;
    let mut best_fold = Duration::MAX;
    for _ in 0..5 {
        let started = Instant::now();
        let mut reader = PostReader::new(POST);
        reader.absorb(&events);
        best_read = best_read.min(started.elapsed());
        let started = Instant::now();
        assert!(!reader.outcome().over_budget);
        best_fold = best_fold.min(started.elapsed());
    }
    println!("2,000 ordinary actions: read in {best_read:?}, folded in {best_fold:?}");
    if !cfg!(debug_assertions) {
        assert!(best_fold < ORDINARY_FOLD, "{best_fold:?}");
    }
}

/// What reading a long post's whole history, newest first, may cost on this
/// machine, optimised.
const LONG_HISTORY: Duration = Duration::from_millis(500);

fn newest_first(count: usize) -> Vec<String> {
    (1..=count).rev().map(|seq| event(seq, r#""op":{"incr":{"path":"n","by":1}}"#)).collect()
}

/// Reads `events` in one batch; how long it took, best of three.
fn timed_read(events: &[String]) -> (Duration, PostReader) {
    let mut best = Duration::MAX;
    let mut last = PostReader::new(POST);
    for _ in 0..3 {
        let started = Instant::now();
        let mut reader = PostReader::new(POST);
        reader.absorb(events);
        best = best.min(started.elapsed());
        last = reader;
    }
    (best, last)
}

/// A relations read hands the whole history over in one batch, newest first:
/// past the bound, every older action still comes in, and each is compared
/// with the newest known. Twice the history must cost about twice the time.
#[test]
fn a_long_history_read_newest_first_is_read_in_linear_time() {
    let (half, _) = timed_read(&newest_first(10_000));
    let (full, mut reader) = timed_read(&newest_first(20_000));
    println!("newest first: 10,000 read in {half:?}, 20,000 in {full:?}");
    assert_eq!(reader.known_count(), limits::MAX_KNOWN_ACTIONS);
    assert_eq!(reader.highest_seq(), 2_000);
    assert!(reader.is_truncated());
    assert_eq!(reader.outcome().state.to_json(), r#"{"n":2000}"#);
    if !cfg!(debug_assertions) {
        assert!(full < LONG_HISTORY, "{full:?}");
        assert!(full < half * 3, "not linear: {half:?}, then {full:?}");
    }
}

/// One batch past the bound with redactions between older actions: the
/// reader holds more than it keeps until the batch ends, and each older
/// action is still compared with the newest known.
#[test]
fn redactions_between_older_actions_past_the_bound_are_read_in_linear_time() {
    let batch = |count: usize| {
        let mut events = newest_first(limits::MAX_KNOWN_ACTIONS);
        // Two older actions in, one of them redacted: the reader grows by
        // one each time, and each redaction takes out an action it holds.
        for at in 0..count {
            for id in [100_000 + 2 * at, 100_001 + 2 * at] {
                events.push(event_of(
                    id,
                    "@a:x",
                    0,
                    &format!(r#","seq":{},"op":{{"incr":{{"path":"n","by":1}}}}"#, at % 1000 + 1),
                ));
            }
            events.push(format!(
                r#"{{"type":"com.spiral.app.action","event_id":"${}","sender":"@a:x","origin_server_ts":0,"content":{{}},"unsigned":{{"redacted_because":{{}}}}}}"#,
                100_000 + 2 * at
            ));
        }
        events
    };
    let (half, _) = timed_read(&batch(10_000));
    let (full, reader) = timed_read(&batch(20_000));
    println!("redactions between older actions: 10,000 in {half:?}, 20,000 in {full:?}");
    assert_eq!(reader.known_count(), limits::MAX_KNOWN_ACTIONS);
    if !cfg!(debug_assertions) {
        assert!(full < LONG_HISTORY, "{full:?}");
        assert!(full < half * 3, "not linear: {half:?}, then {full:?}");
    }
}

#[test]
fn a_game_of_two_thousand_moves_is_folded() {
    on_a_small_stack(|| {
        let mut reader = PostReader::new(POST);
        reader.absorb((1..=2_000).map(|seq| {
            event(seq, &format!(
                r#""op":{{"batch":{{"ops":[{{"set":{{"path":"board.e{}","value":"wP"}}}},{{"set":{{"path":"turn","value":"b"}}}},{{"incr":{{"path":"moves","by":1}}}}]}}}},"summary":{{"line":"Move {seq}"}}"#,
                seq % 8
            ))
        }));
        let started = Instant::now();
        let outcome = reader.outcome();
        println!("2,000 moves folded in {:?}", started.elapsed());
        assert!(!outcome.over_budget);
        assert!(outcome.state.to_json().contains(r#""moves":2000"#));
        assert_eq!(reader.readiness(), Readiness::Ready);
    });
}

#[test]
fn a_post_past_its_bound_keeps_the_first_actions_whatever_came_first() {
    on_a_small_stack(|| {
        let events: Vec<_> = (1..=2_500)
            .map(|seq| event(seq, &format!(r#""op":{{"set":{{"path":"n","value":{seq}}}}}"#)))
            .collect();
        let mut forwards = PostReader::new(POST);
        let mut backwards = PostReader::new(POST);
        assert!(forwards.absorb(&events));
        for chunk in events.chunks(7).rev() {
            backwards.absorb(chunk);
        }
        for reader in [&mut forwards, &mut backwards] {
            assert_eq!(reader.known_count(), limits::MAX_KNOWN_ACTIONS);
            assert!(reader.is_truncated());
            assert_eq!(reader.outcome().state.to_json(), r#"{"n":2000}"#);
            assert_eq!(reader.readiness(), Readiness::Partial(Vec::new()));
            assert!(
                !reader.absorb(&events),
                "the dropped ones are delivered again with every read"
            );
        }
    });
}

#[test]
fn a_forged_seq_costs_nothing() {
    on_a_small_stack(|| {
        let mut reader = PostReader::new(POST);
        reader.absorb([event(100_000, r#""op":{"set":{"path":"n","value":1}}"#)]);
        assert_eq!(reader.completeness(), Completeness::Gaps((1..=64).collect()));
        let refused = reader.prepare_write("@a:x", r#"{"del":{"path":"a"}}"#, &[]);
        assert_eq!(refused.unwrap_err(), spiral_app_state::WriteRefusal::SequenceExhausted);
    });
}

#[test]
fn a_line_made_to_be_slow_or_to_hide_is_neither() {
    on_a_small_stack(|| {
        for line in [
            "@".repeat(100_000),
            format!("@{}", "\u{200c}".repeat(100_000)),
            "@\u{200c}".repeat(50_000),
            "e\u{301}".repeat(50_000),
            "\u{301}".repeat(100_000),
            "\u{202e}".repeat(100_000),
            "\u{1f469}\u{200d}".repeat(50_000),
        ] {
            let started = Instant::now();
            assert!(capped_line(&line).chars().count() <= limits::MAX_SUMMARY_LINE_SCALARS);
            assert!(started.elapsed() < Duration::from_secs(5));
        }
    });
}
