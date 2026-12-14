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

//! What a client knows of a post, and what it checks before it writes.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use serde_json::{Value, json};
use spiral_app_state::{
    Completeness, Operation, PendingWrite, PostReader, Readiness, Redaction, TokenBucket,
    WriteRefusal, action_post_id, build_action, limits, parse_action, redacted_action_id,
    redaction,
};

const POST: &str = "$post";

fn event(id: &str, sender: &str, timestamp: u64, seq: u32, op: Value) -> String {
    json!({
        "type": "com.spiral.app.action", "event_id": id, "sender": sender, "origin_server_ts": timestamp,
        "content": {"m.relates_to": {"rel_type": "m.reference", "event_id": POST}, "op": op, "seq": seq},
    })
    .to_string()
}

fn redacted(id: &str) -> String {
    json!({
        "type": "com.spiral.app.action", "event_id": id, "sender": "@a:x", "origin_server_ts": 1, "content": {},
        "unsigned": {"redacted_because": {}},
    })
    .to_string()
}

/// A redacted event as a phone that never decrypted it holds it.
fn redacted_encrypted(id: &str) -> String {
    json!({
        "type": "m.room.encrypted", "event_id": id, "sender": "@a:x", "origin_server_ts": 1, "content": {},
        "unsigned": {"redacted_because": {}},
    })
    .to_string()
}

fn incr() -> Value {
    json!({"incr": {"path": "n", "by": 1}})
}

fn reader(events: &[String]) -> PostReader {
    let mut reader = PostReader::new(POST);
    reader.absorb(events);
    reader
}

#[test]
fn a_repeated_delivery_changes_nothing() {
    let events = [event("$1", "@a:x", 1, 1, incr()), redacted("$0")];
    let mut reader = reader(&events);
    assert!(!reader.absorb(&events));
    assert_eq!(reader.outcome().state.to_json(), r#"{"n":1}"#);
}

#[test]
fn what_is_no_action_of_the_post_changes_nothing() {
    let other = event("$1", "@a:x", 1, 1, incr()).replace(POST, "$other");
    assert!(!PostReader::new(POST).absorb(["", "{}", "not json", &other]));
}

#[test]
fn a_shorter_read_forgets_nothing() {
    let events: Vec<_> =
        (1..=3).map(|seq| event(&format!("${seq}"), "@a:x", u64::from(seq), seq, incr())).collect();
    let mut reader = reader(&events);
    assert!(!reader.absorb(&events[..1]));
    assert_eq!(reader.known_count(), 3);
    assert_eq!(reader.highest_seq(), 3);
    assert_eq!(reader.newest_timestamp(), 3);
}

#[test]
fn a_redaction_takes_the_action_out_and_explains_one_hole_once() {
    let events: Vec<_> =
        (1..=4).map(|seq| event(&format!("${seq}"), "@a:x", u64::from(seq), seq, incr())).collect();
    let mut reader = reader(&events);
    assert!(reader.absorb([redacted("$2")]));
    assert!(!reader.absorb([redacted("$2")]));
    assert_eq!(reader.outcome().state.to_json(), r#"{"n":3}"#);
    assert_eq!(reader.readiness(), Readiness::Ready);
    assert!(reader.absorb([redacted("$3"), redacted("$2")]));
    assert_eq!(reader.completeness(), Completeness::Complete);
}

#[test]
fn a_hole_is_named_until_it_is_filled() {
    let mut reader =
        reader(&[event("$1", "@a:x", 1, 1, incr()), event("$3", "@a:x", 3, 3, incr())]);
    assert_eq!(reader.readiness(), Readiness::Partial(vec![2]));
    assert!(reader.absorb([event("$2", "@b:x", 2, 2, incr())]));
    assert_eq!(reader.readiness(), Readiness::Ready);
    assert_eq!(reader.outcome().state.to_json(), r#"{"n":3}"#);
}

#[test]
fn a_post_over_its_budget_is_partial_with_nothing_missing() {
    let large = json!({"set": {"path": "a", "value": "x".repeat(limits::MAX_STATE_BYTES)}});
    let mut reader = reader(&[event("$1", "@a:x", 1, 1, large)]);
    assert_eq!(reader.readiness(), Readiness::Partial(Vec::new()));
}

#[test]
fn past_the_budget_everything_that_fitted_stays_and_nothing_after_it_counts() {
    // The crossing operation is the fourth of the second stride, in the owned
    // pass: the members of both passes and of a batch are counted alike.
    let own =
        |name: &str, value: String| json!({"set": {"path": ["by", "@a:x", name], "value": value}});
    let filler = vec![incr(); 33];
    let mut events = vec![
        event("$1", "@a:x", 1, 1, json!({"batch": {"ops": filler}})),
        event("$2", "@a:x", 2, 2, json!({"batch": {"ops": filler}})),
        event("$3", "@a:x", 3, 3, own("v", "small".to_owned())),
        event("$4", "@a:x", 4, 4, own("v", "x".repeat(limits::MAX_STATE_BYTES))),
        event("$5", "@a:x", 5, 5, own("w", "later".to_owned())),
    ];
    for _ in 0..2 {
        let mut reader = reader(&events);
        let outcome = reader.outcome();
        assert!(outcome.over_budget);
        assert_eq!(outcome.state.to_json(), r#"{"by":{"@a:x":{"v":"small"}},"n":66}"#);
        events.reverse();
    }
}

#[test]
fn what_a_write_answers_is_what_came_after_ones_own_newest() {
    let reader = reader(&[
        event("$1", "@b:x", 1, 1, incr()),
        event("$2", "@a:x", 2, 2, incr()),
        event("$4", "@c:x", 4, 4, incr()),
        event("$3", "@b:x", 3, 3, incr()),
    ]);
    let ids = |user: &str| -> Vec<String> {
        reader.actions_after(user).iter().map(|action| action.event_id().to_owned()).collect()
    };
    assert_eq!(ids("@a:x"), ["$3", "$4"]);
    assert_eq!(ids("@b:x"), ["$4"]);
    assert_eq!(ids("@d:x"), ["$1", "$2", "$3", "$4"]);
}

#[test]
fn a_write_is_numbered_after_everything_known_and_pending_and_echoed_on_top_of_it() {
    let mut reader = reader(&[event("$1", "@a:x", 1, 7, incr())]);
    let op = incr().to_string();
    let first = reader.prepare_write("@a:x", &op, &[]).unwrap();
    assert_eq!((first.seq, first.echo.to_json().as_str()), (8, r#"{"n":2}"#));
    let pending =
        [PendingWrite { seq: 8, operation: Operation::parse(&op).unwrap(), is_resend: false }];
    let second = reader.prepare_write("@a:x", &op, &pending).unwrap();
    assert_eq!((second.seq, second.echo.to_json().as_str()), (9, r#"{"n":3}"#));
    assert_eq!(reader.echo("@a:x", &pending).to_json(), r#"{"n":2}"#);
    assert_eq!(reader.outcome().state.to_json(), r#"{"n":1}"#);
}

/// The random part of a write's transaction ID, or why it isn't one.
fn random_part(transaction_id: &str) -> &str {
    let random = transaction_id
        .strip_prefix("spiral-write-")
        .unwrap_or_else(|| panic!("not a write's transaction id: {transaction_id:?}"));
    assert_eq!(random.len(), 32, "{transaction_id:?}");
    assert!(
        random.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)),
        "{transaction_id:?}"
    );
    random
}

#[test]
fn every_prepared_write_goes_under_a_transaction_id_of_its_own() {
    let reader = reader(&[event("$1", "@a:x", 1, 1, incr())]);
    let op = incr().to_string();
    let write = reader.prepare_write("@a:x", &op, &[]).unwrap();
    random_part(&write.transaction_id);
    // The same write prepared again, on the same state at the same seq, is
    // another write: another ID.
    let ids: Vec<String> = (0..256)
        .map(|_| reader.prepare_write("@a:x", &op, &[]).unwrap())
        .inspect(|again| assert_eq!(again.seq, write.seq))
        .map(|again| again.transaction_id)
        .chain([write.transaction_id])
        .collect();
    let distinct: std::collections::HashSet<&str> = ids.iter().map(|id| random_part(id)).collect();
    assert_eq!(distinct.len(), ids.len(), "two writes shared a transaction id");
}

#[test]
fn a_write_on_a_seq_a_redaction_freed_goes_under_a_new_transaction_id() {
    // Why the ID is random and not the post and the seq: a redacted action
    // spends nothing, so the next write takes its seq again.
    let op = incr().to_string();
    let mut reader = reader(&[event("$1", "@a:x", 1, 1, incr())]);
    let first = reader.prepare_write("@a:x", &op, &[]).unwrap();
    reader.absorb([event("$2", "@a:x", 2, first.seq, incr()), redacted("$2")]);
    let second = reader.prepare_write("@a:x", &op, &[]).unwrap();
    assert_eq!(second.seq, first.seq, "the redaction freed the seq");
    assert_ne!(random_part(&second.transaction_id), random_part(&first.transaction_id));
}

#[test]
fn a_write_that_no_reader_would_take_is_refused() {
    let empty = PostReader::new(POST);
    let refusal = |op: Value| empty.prepare_write("@a:x", &op.to_string(), &[]).err();
    assert_eq!(refusal(json!({"multiply": {"path": "n"}})), Some(WriteRefusal::NotAnOperation));
    assert_eq!(refusal(json!({"set": {"path": ["by", "@a:x"], "value": 1}})), None);
    assert_eq!(
        refusal(json!({"set": {"path": ["by", "@b:x"], "value": 1}})),
        Some(WriteRefusal::NotOwner)
    );
    assert_eq!(refusal(json!({"del": {"path": "by"}})), Some(WriteRefusal::NotOwner));
    assert_eq!(
        refusal(json!({"batch": {"ops": [incr(), {"del": {"path": ["by", "@b:x"]}}]}})),
        Some(WriteRefusal::NotOwner),
        "a forged member refuses the write whole"
    );
    let fitting = limits::MAX_STATE_BYTES - r#"{"a":""}"#.len();
    assert_eq!(refusal(json!({"set": {"path": "a", "value": "x".repeat(fitting)}})), None);
    assert_eq!(
        refusal(json!({"set": {"path": "a", "value": "x".repeat(fitting + 1)}})),
        Some(WriteRefusal::StateTooLarge)
    );
}

#[test]
fn the_last_seq_is_used_and_no_further() {
    let reader = reader(&[event("$1", "@a:x", 1, limits::MAX_SEQ - 1, incr())]);
    let op = incr().to_string();
    assert_eq!(reader.prepare_write("@a:x", &op, &[]).unwrap().seq, limits::MAX_SEQ);
    let pending = [PendingWrite {
        seq: limits::MAX_SEQ,
        operation: Operation::parse(&op).unwrap(),
        is_resend: false,
    }];
    let exhausted = reader.prepare_write("@a:x", &op, &pending);
    assert_eq!(exhausted, Err(WriteRefusal::SequenceExhausted));
}

#[test]
fn an_action_is_written_as_ios_writes_it() {
    let op = Operation::parse(r#"{"set":{"path":["votes","@a:x.y"],"value":{"n":1,"u":"a/b"}}}"#)
        .unwrap();
    let summary = r#"{"line":{"en":"@room a\nb","n":7},"notify":"none","n":1}"#;
    let content = build_action(POST, &op, 3, Some(summary), &["@b:x".to_owned()]).unwrap();
    assert_eq!(
        content,
        concat!(
            r#"{"m.mentions":{"user_ids":["@b:x"]},"#,
            r#""m.relates_to":{"event_id":"$post","rel_type":"m.reference"},"#,
            r#""op":{"set":{"path":["votes","@a:x.y"],"value":{"n":1,"u":"a\/b"}}},"seq":3,"#,
            r#""summary":{"line":{"en":"room a b","n":7},"n":1,"notify":"none"}}"#
        )
    );
    let bare = build_action(
        POST,
        &Operation::parse(r#"{"del":{"path":["a","b"]}}"#).unwrap(),
        1,
        None,
        &[],
    )
    .unwrap();
    assert_eq!(
        bare,
        r#"{"m.relates_to":{"event_id":"$post","rel_type":"m.reference"},"op":{"del":{"path":"a.b"}},"seq":1}"#
    );
}

#[test]
fn an_action_past_its_bound_is_not_written() {
    let op =
        Operation::parse(&json!({"set": {"path": "a", "value": "/".repeat(17_000)}}).to_string())
            .unwrap();
    assert_eq!(build_action(POST, &op, 1, None, &[]), Err(WriteRefusal::ActionTooLarge));
    let op = Operation::parse(r#"{"del":{"path":"a"}}"#).unwrap();
    for summary in ["", "null", "[]", "\"x\"", r#"{"line":"a","line":"b"}"#] {
        assert_eq!(build_action(POST, &op, 1, Some(summary), &[]), Err(WriteRefusal::NotASummary));
    }
}

#[test]
fn a_summary_is_read_for_the_reader() {
    let event = json!({
        "type": "com.spiral.app.action", "event_id": "$1", "sender": "@a:x", "origin_server_ts": 1,
        "content": {
            "m.relates_to": {"rel_type": "m.reference", "event_id": POST}, "seq": 1,
            "summary": {
                "line": {"uk": "у", "en": "e"}, "notify": "ping", "notify_users": ["@b:x"], "notify_kind": "turn",
                "countdown_to": "2027-01-01T00:00:00.250Z",
            },
        },
    });
    let summary = parse_action(&event.to_string(), POST).unwrap().summary().unwrap();
    for (language, line) in [
        ("uk", "у"),
        ("uk-UA", "у"),
        ("UK", "у"),
        ("uk_UA", "у"),
        ("_uk", "у"),
        ("de", "e"),
        ("", "e"),
        ("-", "e"),
    ] {
        assert_eq!(summary.line(language).as_deref(), Some(line), "{language}");
    }
    assert_eq!(summary.countdown_to_ms, Some(1_798_761_600_250));
    assert_eq!(summary.notify.as_deref(), Some("ping"));
    assert_eq!(summary.notify_users, ["@b:x"]);
    assert_eq!(summary.notify_kind.as_deref(), Some("turn"));
    assert_eq!(summary.writer, "@a:x");
}

#[test]
fn a_redacted_action_stays_redacted_whatever_is_delivered_after() {
    let events = [event("$1", "@a:x", 1, 1, incr()), event("$2", "@a:x", 2, 2, incr())];
    let other_text = events[0].replace(r#""by":1"#, r#""by":7"#);
    for deliveries in [
        [redacted("$1"), events[0].clone(), events[1].clone()],
        [events[0].clone(), redacted("$1"), events[1].clone()],
        [events[1].clone(), events[0].clone(), redacted("$1")],
    ] {
        let mut reader = reader(&deliveries);
        assert!(!reader.absorb(&events));
        assert!(!reader.absorb([&other_text]));
        assert_eq!(reader.outcome().state.to_json(), r#"{"n":1}"#);
        assert_eq!(reader.completeness(), Completeness::Complete);
        assert!(reader.absorb([event("$4", "@a:x", 4, 4, incr())]));
        assert_eq!(reader.completeness(), Completeness::Gaps(vec![1, 3]));
    }
}

#[test]
fn the_newest_text_of_an_action_counts_even_if_it_was_heard_before() {
    let first = event("$1", "@a:x", 1, 1, incr());
    let second = first.replace(r#""by":1"#, r#""by":2"#);
    let mut reader = PostReader::new(POST);
    for (text, state) in [(&first, r#"{"n":1}"#), (&second, r#"{"n":2}"#), (&first, r#"{"n":1}"#)] {
        assert!(reader.absorb([text]));
        assert!(!reader.absorb([text]));
        assert_eq!(reader.outcome().state.to_json(), state);
    }
    // The same action in other words is the same action.
    assert!(!reader.absorb([first.replace(',', ", ")]));
    assert!(reader.absorb([&second]));
}

fn numbered(count: u32) -> Vec<String> {
    (1..=count)
        .map(|seq| event(&format!("${seq:05}"), "@a:x", u64::from(seq), seq, incr()))
        .collect()
}

#[test]
fn a_redaction_makes_room_for_what_was_cut_once_it_is_read_again() {
    let events = numbered(limits::MAX_KNOWN_ACTIONS as u32 + 2);
    let mut late = reader(&events);
    assert!(late.is_truncated() && !late.wants_reading());
    assert!(late.absorb([redacted("$00005"), redacted("$00006")]));
    assert_eq!(late.known_count(), limits::MAX_KNOWN_ACTIONS - 2);
    assert!(late.wants_reading());
    assert_eq!(late.readiness(), Readiness::Partial(Vec::new()));
    assert!(late.absorb(&events[events.len() - 1..]));
    assert!(late.wants_reading());
    assert!(late.absorb(&events));
    assert!(!late.wants_reading());
    assert_eq!(late.known_count(), limits::MAX_KNOWN_ACTIONS);
    assert!(!late.absorb(&events));

    // As on iOS, a post once cut stays cut, so partial and vouched; one that
    // heard the redactions first never was.
    let mut early = reader(&[redacted("$00006"), redacted("$00005")]);
    assert!(early.absorb(&events));
    assert!(!early.is_truncated());
    assert_eq!(early.readiness(), Readiness::Ready);
    assert!(late.is_truncated());
    assert_eq!(late.readiness(), Readiness::Partial(Vec::new()));
    assert_eq!(late.outcome(), early.outcome());
}

#[test]
fn a_post_that_becomes_cut_has_changed_even_if_nothing_else_did() {
    let events = numbered(limits::MAX_KNOWN_ACTIONS as u32 + 1);
    let (full, next) = events.split_at(limits::MAX_KNOWN_ACTIONS);
    let mut reader = reader(full);
    assert!(!reader.is_truncated());
    let before = reader.outcome().clone();

    // The one past the bound is cut at once: the state is the same, the
    // reader's word on it isn't.
    assert!(reader.absorb(next));
    assert!(reader.is_truncated());
    assert_eq!(reader.outcome(), &before);
    assert_eq!(reader.readiness(), Readiness::Partial(Vec::new()));
    assert!(!reader.absorb(next), "cut once, the same event again changes nothing");
}

#[test]
fn one_read_is_enough_if_it_brings_the_redaction_too() {
    let count = limits::MAX_KNOWN_ACTIONS as u32 + 1;
    let events = numbered(count);
    let mut reader = reader(&events);
    assert!(reader.absorb([redacted("$00001")].iter().chain(&events)));
    assert!(!reader.wants_reading());
    assert_eq!(reader.highest_seq(), count);
    assert!(reader.is_truncated(), "cut once, cut for good");
}

#[test]
fn an_action_cut_behind_the_bound_takes_its_place_back_on_the_next_read() {
    let count = limits::MAX_KNOWN_ACTIONS as u32 + 1;
    let events = numbered(count);
    let mut reader = reader(&events);
    // In one delivery: the cut one (still full), room for one, a later one,
    // which takes the room: the cut one is forgotten, as on iOS.
    let later = event("$99999", "@a:x", u64::from(count) + 1, count + 1, incr());
    assert!(reader.absorb([events[events.len() - 1].clone(), redacted("$00001"), later]));
    assert_eq!(reader.known_count(), limits::MAX_KNOWN_ACTIONS);
    assert_eq!(reader.highest_seq(), count + 1);
    // The next read brings it back before the later one.
    assert!(reader.absorb(&events));
    assert_eq!(reader.known_count(), limits::MAX_KNOWN_ACTIONS);
    assert_eq!(reader.highest_seq(), count);
}

#[test]
fn a_write_past_what_readers_keep_is_refused() {
    let count = limits::MAX_KNOWN_ACTIONS as u32 - 1;
    let events: Vec<_> = (1..=count)
        .map(|seq| event(&format!("${seq}"), "@a:x", u64::from(seq), seq, incr()))
        .collect();
    let mut reader = reader(&events);
    let op = incr().to_string();
    let pending = [PendingWrite {
        seq: count + 1,
        operation: Operation::parse(&op).unwrap(),
        is_resend: false,
    }];
    assert!(reader.prepare_write("@a:x", &op, &[]).is_ok());
    let refused = Err(WriteRefusal::TooManyActions);
    assert_eq!(reader.prepare_write("@a:x", &op, &pending), refused);
    reader.absorb([event("$last", "@a:x", 9_000, count + 1, incr())]);
    assert_eq!(reader.prepare_write("@a:x", &op, &[]), refused);
}

#[test]
fn past_the_budget_only_a_write_the_fold_applies_is_accepted() {
    let large = |path: &str| json!({"set": {"path": path, "value": "x".repeat(9_000)}});
    let mut reader =
        reader(&[event("$1", "@a:x", 1, 1, large("a")), event("$2", "@b:x", 2, 2, large("b"))]);
    assert!(reader.outcome().over_budget);
    let set = reader.prepare_write("@a:x", r#"{"set":{"path":"c","value":1}}"#, &[]);
    assert_eq!(set, Err(WriteRefusal::StateTooLarge));
    let del = reader.prepare_write("@a:x", r#"{"del":{"path":"a"}}"#, &[]).unwrap();
    reader.absorb([event("$3", "@a:x", 3, 3, json!({"del": {"path": "a"}}))]);
    assert_eq!(reader.outcome().state, del.echo);
    assert!(!reader.outcome().over_budget);
}

#[test]
fn a_write_that_would_take_somebody_elses_past_the_budget_is_refused() {
    // Owned members are applied after shared ones, so the write itself fits.
    let own = json!({"set": {"path": ["by", "@b:x"], "value": "x".repeat(9_000)}});
    let reader = reader(&[event("$1", "@b:x", 1, 1, own)]);
    let set = json!({"set": {"path": "a", "value": "x".repeat(9_000)}}).to_string();
    assert_eq!(reader.prepare_write("@a:x", &set, &[]), Err(WriteRefusal::StateTooLarge));
    let pending =
        [PendingWrite { seq: 2, operation: Operation::parse(&set).unwrap(), is_resend: false }];
    assert_eq!(reader.echo("@a:x", &pending).byte_len(), 9_008);
}

#[test]
fn a_batch_that_overshoots_and_comes_back_is_refused() {
    let batch = json!({"batch": {"ops": [
        {"set": {"path": "t", "value": "x".repeat(17_000)}}, {"del": {"path": "t"}},
    ]}})
    .to_string();
    let refused = PostReader::new(POST).prepare_write("@a:x", &batch, &[]);
    assert_eq!(refused, Err(WriteRefusal::StateTooLarge));
}

#[test]
fn an_action_is_not_written_with_what_no_reader_reads() {
    let op = Operation::parse(&incr().to_string()).unwrap();
    for seq in [0, limits::MAX_SEQ + 1] {
        assert_eq!(build_action(POST, &op, seq, None, &[]), Err(WriteRefusal::SequenceExhausted));
    }
    let mut users: Vec<String> = (0..60).map(|at| format!("@{at}:x")).collect();
    users.insert(0, "@".repeat(256));
    let content = build_action(POST, &op, 1, None, &users).unwrap();
    let event = json!({"type": "com.spiral.app.action", "event_id": "$1", "sender": "@a:x", "origin_server_ts": 1,
                       "content": serde_json::from_str::<Value>(&content).unwrap()});
    let action = parse_action(&event.to_string(), POST).unwrap();
    assert!(
        action
            .mentions()
            .iter()
            .map(AsRef::as_ref)
            .eq(users[1..=limits::MAX_MENTIONS].iter().map(String::as_str))
    );
}

#[test]
fn a_bucket_takes_no_time_that_is_none() {
    for refill in [0.0, -1.0, f64::NAN, f64::INFINITY] {
        assert_eq!(TokenBucket::new(1, refill), None);
    }
    let mut bucket = TokenBucket::new(1, 1.0).unwrap();
    for now in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -1.0] {
        assert!(!bucket.take(now));
    }
    assert!(bucket.take(10.0));
    assert!(!bucket.take(0.0));
    assert!(!bucket.take(10.5), "a clock that went back and came forward again");
    assert!(bucket.take(11.0));
    assert!(!TokenBucket::new(0, 1.0).unwrap().take(1e9));
}

#[test]
fn a_redacted_encrypted_event_is_the_redaction_of_an_action_known_before_it() {
    let mut reader =
        reader(&[event("$1", "@a:x", 1, 1, incr()), event("$2", "@a:x", 2, 2, incr())]);
    assert!(reader.absorb([redacted_encrypted("$2")]));
    assert_eq!(reader.known_count(), 1);
    assert_eq!(reader.completeness(), Completeness::Complete);
    assert_eq!(reader.outcome().state.to_json(), r#"{"n":1}"#);
    assert!(!reader.absorb([event("$2", "@a:x", 2, 2, incr()), redacted_encrypted("$2")]));
}

#[test]
fn a_redacted_encrypted_event_heard_first_takes_out_the_action_heard_later() {
    let mut reader = reader(&[redacted_encrypted("$2")]);
    assert_eq!(reader.known_count(), 0);
    assert!(reader.absorb([event("$1", "@a:x", 1, 1, incr())]));
    assert!(reader.absorb([event("$2", "@a:x", 2, 2, incr()), event("$3", "@a:x", 3, 3, incr())]));
    assert_eq!(reader.known_count(), 2);
    assert_eq!(reader.completeness(), Completeness::Complete);
    assert_eq!(reader.outcome().state.to_json(), r#"{"n":2}"#);
}

#[test]
fn a_redacted_encrypted_event_alone_explains_no_hole() {
    // Any deleted message of the room is one, on a phone that never decrypted
    // it: it forgives nothing until its ID is one of the post's actions.
    let mut reader = reader(&[event("$1", "@a:x", 1, 1, incr()), redacted_encrypted("$9")]);
    reader.absorb([event("$3", "@a:x", 3, 3, incr())]);
    assert_eq!(reader.known_count(), 2);
    assert_eq!(reader.completeness(), Completeness::Gaps(vec![2]));
    // Nor does one of an action of another post.
    let other = event("$2", "@a:x", 2, 2, incr()).replace(POST, "$other");
    reader.absorb([redacted_encrypted("$2"), other]);
    assert_eq!(reader.completeness(), Completeness::Gaps(vec![2]));
}

#[test]
fn a_redaction_still_typed_as_an_action_counts_for_every_post() {
    let mut reader =
        reader(&[event("$1", "@a:x", 1, 1, incr()), event("$3", "@a:x", 3, 3, incr())]);
    assert_eq!(reader.completeness(), Completeness::Gaps(vec![2]));
    assert!(reader.absorb([redacted("$x")]));
    assert_eq!(reader.completeness(), Completeness::Complete);
}

#[test]
fn a_redacted_encrypted_event_of_an_action_that_was_cut_counts_once_it_is_read_again() {
    let events = numbered(limits::MAX_KNOWN_ACTIONS as u32 + 1);
    let mut reader = reader(&events);
    assert!(reader.is_truncated());
    let last = format!("${:05}", limits::MAX_KNOWN_ACTIONS + 1);
    // What was cut is forgotten: by itself the redaction is anybody's.
    assert!(!reader.absorb([redacted_encrypted(&last)]));
    assert!(reader.absorb(&events), "the read places it");
    assert!(!reader.absorb(&events));
    assert_eq!(reader.known_count(), limits::MAX_KNOWN_ACTIONS);
    assert_eq!(reader.completeness(), Completeness::Complete);
}

#[test]
fn the_redacted_encrypted_events_held_unattributed_are_bounded() {
    let unknown: Vec<_> = (0..=limits::MAX_UNATTRIBUTED_REDACTIONS)
        .map(|at| redacted_encrypted(&format!("$u{at}")))
        .collect();
    let mut reader = reader(&unknown);
    // The first ones are held, the one past the bound is not.
    let first = event("$u0", "@a:x", 1, 1, incr());
    let past = format!("$u{}", limits::MAX_UNATTRIBUTED_REDACTIONS);
    reader.absorb([first, event(&past, "@a:x", 2, 2, incr())]);
    assert_eq!(reader.known_count(), 1);
    assert_eq!(reader.completeness(), Completeness::Complete);
    assert_eq!(reader.highest_seq(), 2);
}

#[test]
fn a_phone_that_never_heard_of_a_redaction_stays_partial() {
    // `/relations` lists a redacted action in no room: a phone that held
    // neither the action nor its redaction sees a hole, and says so. Vouched,
    // and decided to leave (iOS lane AC).
    let mut reader =
        reader(&[event("$1", "@a:x", 1, 1, incr()), event("$3", "@a:x", 3, 3, incr())]);
    assert_eq!(reader.readiness(), Readiness::Partial(vec![2]));
}

#[test]
fn a_redaction_says_what_it_may_have_been() {
    assert_eq!(
        redaction(&redacted("$1")),
        Some(Redaction { event_id: "$1".into(), is_action: true })
    );
    assert_eq!(
        redaction(&redacted_encrypted("$1")),
        Some(Redaction { event_id: "$1".into(), is_action: false })
    );
    assert_eq!(redacted_action_id(&redacted_encrypted("$1")), None);
    let message = redacted("$1").replace("com.spiral.app.action", "m.room.message");
    assert_eq!(redaction(&message), None);
    assert_eq!(redaction(&event("$1", "@a:x", 1, 1, incr())), None);
    let not_finite =
        redacted_encrypted("$1").replace(r#""content":{}"#, r#""content":{},"n":-1e400"#);
    assert_eq!(redaction(&not_finite), None);
}

#[test]
fn an_action_is_routed_to_the_post_it_is_of() {
    assert_eq!(action_post_id(&event("$1", "@a:x", 1, 1, incr())).as_deref(), Some(POST));
    let fraction = event("$1", "@a:x", 1, 1, json!({"set": {"path": "a", "value": 0.5}}));
    assert_eq!(action_post_id(&fraction), None);
    assert_eq!(action_post_id(&redacted("$1")), None);
}

#[test]
fn unsigned_is_held_to_doubles_only() {
    let with_unsigned = |unsigned: &str| {
        event("$1", "@a:x", 1, 1, incr()).replacen('{', &format!(r#"{{"unsigned":{unsigned},"#), 1)
    };
    for unsigned in
        [r#"{"age":0.5}"#, r#"{"x":[1e300,-0,1E2]}"#, &format!(r#"{{"x":{}}}"#, "9".repeat(300))]
    {
        assert!(parse_action(&with_unsigned(unsigned), POST).is_some(), "{unsigned}");
    }
    for unsigned in [r#"{"age":-1e400}"#, &format!(r#"{{"x":{}}}"#, "9".repeat(309))] {
        assert!(parse_action(&with_unsigned(unsigned), POST).is_none(), "{unsigned:.20}");
    }
}

#[test]
fn a_write_against_the_number_rule_is_refused() {
    let reader = reader(&[]);
    for op in [
        json!({"set": {"path": "a", "value": 0.5}}),
        json!({"set": {"path": "a", "value": [9_007_199_254_740_992_u64]}}),
        json!({"incr": {"path": "a", "by": 1.5}}),
    ] {
        assert_eq!(
            reader.prepare_write("@a:x", &op.to_string(), &[]),
            Err(WriteRefusal::NotAnOperation),
            "{op}"
        );
    }
    for op in [r#"{"set":{"path":"a","value":1.0}}"#, r#"{"set":{"path":"a","value":-0}}"#] {
        assert_eq!(reader.prepare_write("@a:x", op, &[]), Err(WriteRefusal::NotAnOperation));
    }
    let tagged = json!({"set": {"path": "a", "value": "\u{1}f0.42"}}).to_string();
    assert!(reader.prepare_write("@a:x", &tagged, &[]).is_ok());

    let op = Operation::parse(r#"{"del":{"path":"a"}}"#).unwrap();
    for summary in [r#"{"line":"x","n":0.5}"#, r#"{"line":"x","n":9007199254740992}"#] {
        assert_eq!(build_action(POST, &op, 1, Some(summary), &[]), Err(WriteRefusal::NotASummary));
    }
    assert!(build_action(POST, &op, 1, Some(r#"{"line":"x","n":9007199254740991}"#), &[]).is_ok());
}

#[test]
fn a_send_then_redact_loop_does_not_grow_a_reader_for_good() {
    let mut reader = PostReader::new(POST);
    let rounds = 3 * (limits::MAX_REDACTED_ACTIONS + limits::MAX_UNATTRIBUTED_REDACTIONS);
    for round in 0..rounds {
        let id = format!("$loop{round}");
        let seq = u32::try_from(round % 1000 + 1).unwrap();
        reader.absorb([event(&id, "@a:x", round as u64, seq, incr())]);
        reader.absorb([redacted(&id)]);
        reader.absorb([redacted_encrypted(&format!("$other{round}"))]);
        // A copy of the redacted action, as a hostile server might send.
        reader.absorb([event(&id, "@a:x", round as u64, seq, incr()).replace(':', ": ")]);
    }
    // Past the bound a copy brings its action back: still within its bound.
    assert!(reader.known_count() <= limits::MAX_KNOWN_ACTIONS);
    assert_eq!(reader.redacted_count(), limits::MAX_REDACTED_ACTIONS);
    let bound = limits::MAX_KNOWN_ACTIONS
        + limits::MAX_REDACTED_ACTIONS
        + limits::MAX_UNATTRIBUTED_REDACTIONS
        + limits::MAX_HELD_TEXTS;
    assert!(reader.held_ids() <= bound, "{} > {bound}", reader.held_ids());
}

#[test]
fn past_the_bound_a_redaction_still_takes_its_action_out() {
    let full: Vec<_> =
        (0..limits::MAX_REDACTED_ACTIONS).map(|at| redacted(&format!("$r{at}"))).collect();
    let mut reader = reader(&full);
    assert!(reader.absorb([event("$1", "@a:x", 1, 1, incr())]));
    assert!(reader.absorb([redacted("$1")]), "taken out");
    assert_eq!(reader.known_count(), 0);
    assert_eq!(reader.redacted_count(), limits::MAX_REDACTED_ACTIONS);
    // Not remembered: a copy brings it back, the one cost of the bound.
    assert!(reader.absorb([event("$1", "@a:x", 1, 1, incr())]));
}

/// A full post: `$00001`…`$02000` at 10…20,000, seq as the id.
fn full_post() -> (PostReader, Vec<String>) {
    let events: Vec<_> = (1..=limits::MAX_KNOWN_ACTIONS as u32)
        .map(|seq| event(&format!("${seq:05}"), "@a:x", u64::from(seq) * 10, seq, incr()))
        .collect();
    (reader(&events), events)
}

#[test]
fn the_newest_position_follows_a_redaction_within_a_batch() {
    let (mut reader, _) = full_post();
    // Asks for the newest position once: a newer action is cut at once, and
    // the post becomes cut.
    assert!(reader.absorb([event("$99999", "@a:x", 20_010, 3_000, incr())]));
    assert!(reader.is_truncated());
    // The newest goes, A takes its room, B comes after A: cut.
    reader.absorb([
        redacted("$02000"),
        event("$0000A", "@a:x", 19_995, 2_001, incr()),
        event("$0000B", "@a:x", 19_998, 2_002, incr()),
        redacted("$00001"),
    ]);
    assert_eq!(reader.known_count(), limits::MAX_KNOWN_ACTIONS - 1);
    assert_eq!(reader.newest_timestamp(), 19_995, "B must be cut, A kept");
}

#[test]
fn the_newest_position_follows_another_text_of_an_action() {
    let (mut reader, _) = full_post();
    // Cut at once; the post becoming cut is the change.
    assert!(reader.absorb([event("$99999", "@a:x", 20_010, 3_000, incr())]));
    // `$00001` read again with a later time: it is the newest now.
    assert!(reader.absorb([event("$00001", "@a:x", 30_000, 1, incr())]));
    // So C, before it, comes in, and the cut takes `$00001`.
    assert!(reader.absorb([event("$0000C", "@a:x", 25_000, 2_001, incr())]));
    assert_eq!(reader.known_count(), limits::MAX_KNOWN_ACTIONS);
    assert_eq!(reader.newest_timestamp(), 25_000);
    assert_eq!(reader.highest_seq(), 2_001);
}

#[test]
fn the_newest_position_follows_an_earlier_text_of_the_newest_action() {
    let (mut reader, _) = full_post();
    // Cut at once; the post becoming cut is the change.
    assert!(reader.absorb([event("$99999", "@a:x", 20_010, 3_000, incr())]));
    // `$02000` read again with an early time: `$01999` is the newest now.
    assert!(reader.absorb([event("$02000", "@a:x", 5, 2_000, incr())]));
    // So D, after it, is cut, and `$02000` stays.
    assert!(!reader.absorb([event("$0000D", "@a:x", 19_995, 2_001, incr())]));
    assert_eq!(reader.known_count(), limits::MAX_KNOWN_ACTIONS);
    assert_eq!(reader.newest_timestamp(), 19_990);
    assert_eq!(reader.highest_seq(), 2_000);
}
