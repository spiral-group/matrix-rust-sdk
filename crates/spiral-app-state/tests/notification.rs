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

//! «Your move»: which actions ping whom, and what the push says (W9 § 4.9,
//! as iOS's `SpiralActionNotification`).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use serde_json::{Value, json};
use spiral_app_state::{NotifyKind, action_notification, limits};

const ME: &str = "@bob:spiral.md";

fn raw(mentions: Value, summary: Value, relation: Value) -> String {
    let mut content = json!({"seq": 3, "op": {"set": {"path": "board", "value": []}}});
    if !relation.is_null() {
        content["m.relates_to"] = relation;
    }
    if !mentions.is_null() {
        content["m.mentions"] = json!({"user_ids": mentions});
    }
    if !summary.is_null() {
        content["summary"] = summary;
    }
    json!({
        "type": "com.spiral.app.action", "event_id": "$move", "sender": "@emm2:spiral.md",
        "origin_server_ts": 1, "content": content,
    })
    .to_string()
}

fn reference() -> Value {
    json!({"rel_type": "m.reference", "event_id": "$post"})
}

fn ping(summary: Value) -> String {
    raw(json!([ME]), summary, reference())
}

#[test]
fn only_an_action_that_mentions_the_receiver_pings() {
    let move_ = action_notification(&ping(json!({"line": "emm2 placed O"})), ME).unwrap();
    assert_eq!(move_.kind, NotifyKind::Turn);
    assert_eq!(move_.line("en").as_deref(), Some("emm2 placed O"));
    assert_eq!(move_.post_event_id, "$post");

    assert!(action_notification(&ping(Value::Null), "@carol:spiral.md").is_none());
    assert!(action_notification(&raw(Value::Null, Value::Null, reference()), ME).is_none());
    let message = ping(Value::Null).replace("com.spiral.app.action", "m.room.message");
    assert!(action_notification(&message, ME).is_none());
    assert!(action_notification("not json", ME).is_none());
}

#[test]
fn an_action_against_the_number_rule_pings_nobody() {
    for literal in ["1.5", "1e3", "-0", "9007199254740992", "1e400"] {
        let forged = ping(Value::Null).replace(r#""value":[]"#, &format!(r#""value":[{literal}]"#));
        assert!(action_notification(&forged, ME).is_none(), "{literal}");
    }
    let integer = ping(Value::Null).replace(r#""value":[]"#, r#""value":[9007199254740991]"#);
    assert!(action_notification(&integer, ME).is_some());
    let unsigned = ping(Value::Null).replacen('{', r#"{"unsigned":{"age":0.5},"#, 1);
    assert!(action_notification(&unsigned, ME).is_some());
    let not_finite = ping(Value::Null).replacen('{', r#"{"unsigned":{"age":-1e400},"#, 1);
    assert!(action_notification(&not_finite, ME).is_none());
}

#[test]
fn more_than_fifty_mentions_or_one_too_long_are_nobody() {
    let mut mentions: Vec<String> =
        (0..limits::MAX_MENTIONS - 1).map(|at| format!("@p{at}:x")).collect();
    mentions.push(ME.to_owned());
    assert!(action_notification(&raw(json!(mentions), Value::Null, reference()), ME).is_some());
    mentions.insert(0, "@one-more:x".to_owned());
    assert!(action_notification(&raw(json!(mentions), Value::Null, reference()), ME).is_none());

    let at = |bytes: usize| format!("@{}:x", "a".repeat(bytes - 3));
    let fits = raw(json!([at(255), ME]), Value::Null, reference());
    assert!(action_notification(&fits, ME).is_some());
    let past = raw(json!([at(256), ME]), Value::Null, reference());
    assert!(action_notification(&past, ME).is_none());
}

#[test]
fn the_kind_is_the_summary_s_and_a_turn_by_default() {
    let kind = |kind: Value| {
        action_notification(&ping(json!({"line": "x", "notify_kind": kind})), ME).unwrap().kind
    };
    assert_eq!(kind(Value::Null), NotifyKind::Turn);
    assert_eq!(kind(json!("challenge")), NotifyKind::Challenge);
    assert_eq!(kind(json!("record")), NotifyKind::Record);
    assert_eq!(kind(json!("result")), NotifyKind::Result);
    assert_eq!(kind(json!("mention")), NotifyKind::Mention);
    assert_eq!(kind(json!("an-unknown-kind")), NotifyKind::Turn);
    assert_eq!(kind(json!(7)), NotifyKind::Turn);
}

#[test]
fn the_line_is_the_reader_s_cleaned_and_none_when_blank() {
    let lines = json!({"line": {"en": "emm2 placed O", "uk": "emm2 поставив O"}});
    let move_ = action_notification(&ping(lines), ME).unwrap();
    assert_eq!(move_.line("uk").as_deref(), Some("emm2 поставив O"));
    assert_eq!(move_.line("de").as_deref(), Some("emm2 placed O"));

    let long = action_notification(&ping(json!({"line": "x".repeat(500)})), ME).unwrap();
    let long = long.line("en").unwrap();
    assert_eq!(long.chars().count(), limits::MAX_SUMMARY_LINE_SCALARS);
    assert!(long.ends_with('…'));

    let blank = action_notification(&ping(json!({"line": " \n "})), ME).unwrap();
    assert_eq!(blank.line("en"), None);
    let everyone = action_notification(&ping(json!({"line": "@room look"})), ME).unwrap();
    assert_eq!(everyone.line("en").as_deref(), Some("room look"));
}

#[test]
fn a_line_for_the_empty_language_is_the_push_s_first() {
    // As iOS's notification service: `lines[""]` before the reader's.
    let lines = json!({"line": {"": "for all", "en": "in English", "uk": "українською"}});
    let move_ = action_notification(&ping(lines), ME).unwrap();
    assert_eq!(move_.line("en").as_deref(), Some("for all"));
    assert_eq!(move_.line("uk").as_deref(), Some("for all"));
    let without = action_notification(&ping(json!({"line": {"en": "x", "uk": "y"}})), ME).unwrap();
    assert_eq!(without.line("uk").as_deref(), Some("y"));
}

#[test]
fn only_an_action_every_reader_takes_pushes() {
    // The post would show nothing of these, so they ping nobody (decided with
    // iOS 2026-12-03).
    let no_relation = raw(json!([ME]), Value::Null, Value::Null);
    let a_thread =
        raw(json!([ME]), Value::Null, json!({"rel_type": "m.thread", "event_id": "$root"}));
    let bad_seq = ping(Value::Null).replace(r#""seq":3"#, r#""seq":0"#);
    let too_large = ping(json!({"line": "x".repeat(limits::MAX_CONTENT_BYTES)}));
    for event in [&no_relation, &a_thread, &bad_seq, &too_large] {
        assert!(action_notification(event, ME).is_none(), "{event:.120}");
    }
}

/// The push trims a line before it cuts it, as the room list does: white
/// space past the cap never leaves a bare ellipsis.
#[test]
fn a_push_line_is_trimmed_before_it_is_cut() {
    let line =
        |text: String| action_notification(&ping(json!({ "line": text })), ME).unwrap().line("en");
    let words = format!("{}emm2 placed O", " ".repeat(250));
    assert_eq!(line(words).as_deref(), Some("emm2 placed O"));
    assert_eq!(line(" ".repeat(300)), None);
}

/// A push's own pick stays: one that draws nothing is no line, and never
/// gives way to another language's.
#[test]
fn a_push_line_that_draws_nothing_is_none() {
    let line =
        |line: Value| action_notification(&ping(json!({ "line": line })), ME).unwrap().line("uk");
    assert_eq!(line(json!("\u{3164}".repeat(300))), None);
    assert_eq!(line(json!({"uk": "\u{200f}\u{2800}", "en": "Ann placed X at 4"})), None);
}
