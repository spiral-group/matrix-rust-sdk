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

//! Properties of the fold over generated input.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use std::fmt;

use proptest::{collection::vec, option, prelude::*, sample::select};
use serde::{
    Deserialize, Deserializer,
    de::{Error, MapAccess, SeqAccess, Visitor},
};
use serde_json::{Map, Value, json};
use spiral_app_state::{
    Action, Operation, PendingWrite, PostReader, State, WriteClaims, build_action, capped_line,
    content_bytes, fold, limits, parse_action, redacted_action_id,
};

const POST: &str = "$post";

/// Reads what `serde_json` reads, and refuses a member named twice.
struct Strict;

impl<'de> Deserialize<'de> for Strict {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Reads;

        impl<'de> Visitor<'de> for Reads {
            type Value = Strict;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("JSON")
            }

            fn visit_bool<E: Error>(self, _: bool) -> Result<Strict, E> {
                Ok(Strict)
            }

            fn visit_i64<E: Error>(self, _: i64) -> Result<Strict, E> {
                Ok(Strict)
            }

            fn visit_u64<E: Error>(self, _: u64) -> Result<Strict, E> {
                Ok(Strict)
            }

            fn visit_f64<E: Error>(self, _: f64) -> Result<Strict, E> {
                Ok(Strict)
            }

            fn visit_str<E: Error>(self, _: &str) -> Result<Strict, E> {
                Ok(Strict)
            }

            fn visit_unit<E: Error>(self) -> Result<Strict, E> {
                Ok(Strict)
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<Strict, A::Error> {
                while items.next_element::<Strict>()?.is_some() {}
                Ok(Strict)
            }

            fn visit_map<A: MapAccess<'de>>(self, mut members: A) -> Result<Strict, A::Error> {
                let mut names = std::collections::HashSet::new();
                while let Some((name, _)) = members.next_entry::<String, Strict>()? {
                    if !names.insert(name) {
                        return Err(A::Error::custom("a member named twice"));
                    }
                }
                Ok(Strict)
            }
        }

        deserializer.deserialize_any(Reads)
    }
}

fn json_value() -> impl Strategy<Value = Value> {
    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::from),
        (-1000_i64..1000).prop_map(Value::from),
        any::<i64>().prop_map(Value::from),
        any::<f64>()
            .prop_filter("JSON has no such number", |value| value.is_finite())
            .prop_map(Value::from),
        any::<String>().prop_map(Value::from),
    ];
    leaf.prop_recursive(5, 40, 6, |inner| {
        prop_oneof![
            vec(inner.clone(), 0..6).prop_map(Value::from),
            vec((name(), inner), 0..6)
                .prop_map(|members| Value::Object(members.into_iter().collect())),
        ]
    })
}

/// A value an action may carry: every number an integer within ±(2^53 - 1)
/// (the number rule).
fn action_value() -> impl Strategy<Value = Value> {
    let safe = (1_i64 << 53) - 1;
    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::from),
        (-1000_i64..1000).prop_map(Value::from),
        (-safe..=safe).prop_map(Value::from),
        any::<String>().prop_map(Value::from),
    ];
    leaf.prop_recursive(5, 40, 6, |inner| {
        prop_oneof![
            vec(inner.clone(), 0..6).prop_map(Value::from),
            vec((name(), inner), 0..6)
                .prop_map(|members| Value::Object(members.into_iter().collect())),
        ]
    })
}

/// Few, so that paths meet.
fn name() -> impl Strategy<Value = String> {
    prop_oneof![
        8 => select(vec!["a", "b", "c", "by", "id", "@a:x", "@b:x"]).prop_map(str::to_owned),
        1 => "\\PC{1,4}",
    ]
}

fn path() -> impl Strategy<Value = Value> {
    prop_oneof![
        4 => vec(name(), 1..5).prop_map(Value::from),
        1 => vec(name(), 1..4).prop_map(|names| Value::from(names.join("."))),
        1 => vec(Just("a".to_owned()), 30..36).prop_map(Value::from),
    ]
}

fn simple_op() -> impl Strategy<Value = Value> {
    (path(), action_value(), -5_i64..5, name()).prop_flat_map(|(path, value, by, id)| {
        select(vec![
            json!({"set": {"path": path, "value": value}}),
            json!({"set": {"path": path, "value": {"id": id}}}),
            json!({"setIfAbsent": {"path": path, "value": value}}),
            json!({"del": {"path": path}}),
            json!({"incr": {"path": path, "by": by}}),
            json!({"incr": {"path": path, "by": 9_007_199_254_740_991_i64}}),
            json!({"listAppend": {"path": path, "item": value}}),
            json!({"listAppend": {"path": path, "item": {"id": id}}}),
            json!({"listRemove": {"path": path, "id": id}}),
            json!({"unknown": {"path": path}}),
        ])
    })
}

fn op() -> impl Strategy<Value = Value> {
    prop_oneof![
        3 => simple_op(),
        1 => vec(simple_op(), 0..6).prop_map(|ops| json!({"batch": {"ops": ops}})),
    ]
}

prop_compose! {
    fn event_body()(
        sender in select(vec!["@a:x", "@b:x"]),
        timestamp in 0_u64..6,
        seq in 1_u32..12,
        op in option::weighted(0.9, op()),
        state in option::weighted(0.1, action_value()),
        mentions in vec(select(vec!["@a:x", "@b:x", "@c:x"]), 0..3),
        padding in select(vec![0_usize, 0, 0, 3_000]),
        is_redacted in prop::bool::weighted(0.05),
    ) -> Value {
        let mut content = Map::new();
        content.insert("m.relates_to".to_owned(), json!({"rel_type": "m.reference", "event_id": POST}));
        content.insert("seq".to_owned(), json!(seq));
        content.insert("m.mentions".to_owned(), json!({"user_ids": mentions}));
        content.insert("summary".to_owned(), json!({"line": format!("{sender} {seq}")}));
        if padding > 0 {
            content.insert("op".to_owned(), json!({"set": {"path": ["pad", seq.to_string()], "value": "/".repeat(padding)}}));
        } else if let Some(op) = op {
            content.insert("op".to_owned(), op);
        }
        if let Some(state) = state {
            content.insert("state".to_owned(), state);
        }
        if is_redacted {
            return json!({"type": "com.spiral.app.action", "sender": sender, "origin_server_ts": timestamp,
                          "content": {}, "unsigned": {"redacted_because": {}}});
        }
        json!({"type": "com.spiral.app.action", "sender": sender, "origin_server_ts": timestamp, "content": content})
    }
}

/// Every event with an ID of its own.
fn events(most: usize) -> impl Strategy<Value = Vec<String>> {
    vec(event_body(), 0..most).prop_map(|bodies| {
        let numbered = bodies.into_iter().enumerate().map(|(at, mut body)| {
            body["event_id"] = json!(format!("${at}"));
            body.to_string()
        });
        numbered.collect()
    })
}

fn actions(events: &[String]) -> Vec<Action> {
    events.iter().filter_map(|event| parse_action(event, POST)).collect()
}

/// Equal as JSON values whose numbers are doubles; `serde_json` reads a double
/// to within one unit in the last place.
fn same(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(a), Value::Number(b)) => {
            let (a, b) = (a.as_f64().unwrap(), b.as_f64().unwrap());
            a == b || (a - b).abs() <= a.abs() * 4e-16 || (a - b).abs() < 1e-307
        }
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| same(a, b))
        }
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len() && a.iter().all(|(name, a)| b.get(name).is_some_and(|b| same(a, b)))
        }
        _ => a == b,
    }
}

fn value_of(state: &State) -> Value {
    serde_json::from_str(&state.to_json()).unwrap()
}

/// The rules again, written the short recursive way over `serde_json` trees.
mod model {
    use serde_json::{Map, Value, json};

    pub fn components(path: &Value) -> Vec<String> {
        match path {
            Value::String(dotted) => {
                dotted.split('.').filter(|piece| !piece.is_empty()).map(str::to_owned).collect()
            }
            Value::Array(items) => {
                items.iter().map(|item| item.as_str().unwrap().to_owned()).collect()
            }
            _ => panic!("not a path"),
        }
    }

    fn get<'a>(state: &'a Value, path: &[String]) -> Option<&'a Value> {
        match path {
            [] => Some(state),
            [head, rest @ ..] => get(state.as_object()?.get(head)?, rest),
        }
    }

    fn set(state: Value, path: &[String], value: Value) -> Value {
        let [head, rest @ ..] = path else { return value };
        let mut members = match state {
            Value::Object(members) => members,
            _ => Map::new(),
        };
        let child = members.get(head).cloned().unwrap_or_else(|| json!({}));
        members.insert(head.clone(), set(child, rest, value));
        Value::Object(members)
    }

    fn remove(state: Value, path: &[String]) -> Value {
        let Value::Object(mut members) = state else { return state };
        match path {
            [] => {}
            [last] => {
                members.remove(last);
            }
            [head, rest @ ..] => {
                if let Some(child) = members.get(head).cloned() {
                    members.insert(head.clone(), remove(child, rest));
                }
            }
        }
        Value::Object(members)
    }

    pub fn apply(state: Value, op: &Value) -> Value {
        let (name, arguments) = op.as_object().unwrap().iter().next().unwrap();
        if name == "batch" {
            return arguments["ops"].as_array().unwrap().iter().fold(state, apply);
        }
        let path = components(&arguments["path"]);
        let current = get(&state, &path).cloned();
        match name.as_str() {
            "set" => set(state, &path, arguments["value"].clone()),
            "setIfAbsent" if current.as_ref().is_none_or(Value::is_null) => {
                set(state, &path, arguments["value"].clone())
            }
            "del" => remove(state, &path),
            "incr" => {
                let current = current.and_then(|value| value.as_f64()).unwrap_or_default();
                let sum = current + arguments["by"].as_f64().unwrap();
                if sum.is_finite() { set(state, &path, json!(sum)) } else { state }
            }
            "listAppend" => {
                let mut items =
                    current.and_then(|value| value.as_array().cloned()).unwrap_or_default();
                items.push(arguments["item"].clone());
                set(state, &path, Value::Array(items))
            }
            "listRemove" => match current {
                Some(Value::Array(mut items)) => {
                    items.retain(|item| {
                        item.get("id") != Some(&arguments["id"]) || !item.is_object()
                    });
                    set(state, &path, Value::Array(items))
                }
                _ => state,
            },
            _ => state,
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 512, failure_persistence: None, ..ProptestConfig::default() })]

    #[test]
    fn the_reader_accepts_what_serde_json_accepts(
        text in prop_oneof![
            "[\\[\\]{}:, \"\\\\a0-9eE.+\\-tfnu]{0,24}",
            vec(select(vec!["{", "}", "[", "]", ",", ":", "\"a\"", "\"\\u0061\"", "1", "-0", "1.5e3", "01", "true", "null", " ", "\"\\ud800\"", "\"\\ud83d\\ude00\"", "1e400"]), 0..14).prop_map(|tokens| tokens.concat()),
            json_value().prop_map(|value| value.to_string()),
            any::<String>(),
        ],
    ) {
        let theirs = serde_json::from_str::<Strict>(&text).is_ok();
        prop_assert_eq!(State::parse(&text).is_some(), theirs, "{}", text);
        prop_assert_eq!(content_bytes(&text).is_some(), theirs, "{}", text);
    }

    #[test]
    fn the_reader_reads_what_serde_json_reads(value in json_value()) {
        let state = State::parse(&value.to_string()).unwrap();
        prop_assert!(same(&value_of(&state), &value), "{} {}", state.to_json(), value);
    }

    #[test]
    fn a_truncated_or_mangled_event_is_read_or_refused_and_nothing_else(
        event in events(2),
        at in any::<prop::sample::Index>(),
        junk in "[\\[\\]{}:,\"\\\\a0-9eE.+\\-\u{0}]{0,3}",
    ) {
        for event in event {
            let at = (0..=at.index(event.len())).rev().find(|at| event.is_char_boundary(*at)).unwrap();
            let (before, after) = event.split_at(at);
            for mangled in [before.to_owned(), format!("{before}{junk}{after}"), format!("{before}{junk}")] {
                let mut reader = PostReader::new(POST);
                reader.absorb([&mangled]);
                let _ = (reader.outcome(), redacted_action_id(&mangled));
            }
        }
    }

    #[test]
    fn every_double_survives_being_written(bits in any::<u64>()) {
        let value = f64::from_bits(bits);
        prop_assume!(value.is_finite());
        let state = State::parse(&format!("{value:e}")).unwrap();
        prop_assert_eq!(state.to_json().parse::<f64>().unwrap().to_bits(), bits);
        prop_assert_eq!(State::parse(&state.to_json()).unwrap().byte_len(), state.byte_len());
    }

    #[test]
    fn an_operation_does_what_the_model_does(state in json_value(), ops in vec(op(), 1..6)) {
        let mut ours = State::parse(&state.to_string()).unwrap();
        let mut theirs = state;
        for op in ops {
            let Some(operation) = Operation::parse(&op.to_string()) else { continue };
            ours.apply(&operation);
            theirs = model::apply(theirs, &op);
            prop_assert!(same(&value_of(&ours), &theirs), "{op}: {} {theirs}", ours.to_json());
        }
    }

    #[test]
    fn an_operation_reads_back_what_it_writes(op in op()) {
        if let Some(operation) = Operation::parse(&op.to_string()) {
            prop_assert_eq!(Operation::parse(&operation.to_json()), Some(operation));
        }
    }

    #[test]
    fn the_fold_does_not_depend_on_arrival(events in events(40).prop_shuffle(), seed in any::<u64>()) {
        let expected = fold(&actions(&events));
        let mut shuffled = events;
        shuffled.sort_by_key(|event| event.len() as u64 ^ seed);
        prop_assert_eq!(&fold(&actions(&shuffled)), &expected);
        shuffled.reverse();
        prop_assert_eq!(&fold(&actions(&shuffled)), &expected);
    }

    #[test]
    fn a_folded_state_is_within_the_budget_and_the_depth(events in events(60)) {
        let outcome = fold(&actions(&events));
        prop_assert!(outcome.state.byte_len() <= limits::MAX_STATE_BYTES);
        prop_assert!(State::parse(&outcome.state.to_json()).is_some());
    }

    /// Under the budget, the fold is the model run twice: shared members from
    /// the checkpoint on, then everybody's own.
    #[test]
    fn the_fold_is_the_model_in_two_passes(events in events(12)) {
        let mut actions = actions(&events);
        let outcome = fold(&actions);
        prop_assume!(!outcome.over_budget);
        actions.sort_by(|a, b| (a.timestamp(), a.event_id()).cmp(&(b.timestamp(), b.event_id())));
        // Of two actions with one `seq`, the first in room order wins.
        let mut seqs = std::collections::HashSet::new();
        actions.retain(|action| seqs.insert(action.seq()));

        let base = actions.iter().rposition(|action| action.has_state() && action.operation().is_none());
        let mut state = json!({});
        if let Some(base) = base {
            let id = actions[base].event_id();
            let of_base = events.iter().map(|event| serde_json::from_str::<Value>(event).unwrap());
            state = of_base.into_iter().find(|event| event["event_id"] == id).unwrap()["content"]["state"].clone();
            if let Some(members) = state.as_object_mut() {
                members.remove("by");
            }
        }
        for (is_owned_pass, from) in [(false, base.map_or(0, |at| at + 1)), (true, 0)] {
            for action in actions.iter().skip(from) {
                let Some(operation) = action.operation() else { continue };
                let op: Value = serde_json::from_str(&operation.to_json()).unwrap();
                let members = op.get("batch").map_or_else(|| vec![op.clone()], |batch| batch["ops"].as_array().unwrap().clone());
                for member in members {
                    let path = model::components(&member.as_object().unwrap().values().next().unwrap()["path"]);
                    let is_owned = path[0] == "by";
                    let is_own = path.get(1).is_some_and(|owner| owner == action.sender());
                    if is_owned == is_owned_pass && (!is_owned || is_own) {
                        state = model::apply(state, &member);
                    }
                }
            }
        }
        prop_assert!(same(&value_of(&outcome.state), &state), "{} {state}", outcome.state.to_json());
    }

    #[test]
    fn a_reader_does_not_depend_on_how_it_was_told(events in events(30), size in 1_usize..8) {
        let is_redaction = |event: &String| redacted_action_id(event).is_some();
        prop_assume!(!events.iter().any(is_redaction));
        let mut at_once = PostReader::new(POST);
        at_once.absorb(&events);
        let mut in_parts = PostReader::new(POST);
        for part in events.chunks(size).rev() {
            in_parts.absorb(part);
        }
        prop_assert!(!in_parts.absorb(&events), "nothing new");
        prop_assert_eq!(at_once.outcome(), in_parts.outcome());
        prop_assert_eq!(at_once.completeness(), in_parts.completeness());
        prop_assert_eq!(at_once.readiness(), in_parts.readiness());
    }

    #[test]
    fn a_write_that_is_accepted_is_applied_by_every_reader(
        events in events(60),
        pending in vec(op(), 0..3),
        op in op(),
        size in select(vec![0_usize, 2_000, 9_000]),
    ) {
        let mut reader = PostReader::new(POST);
        reader.absorb(&events);
        let op = if size > 0 { json!({"set": {"path": ["w"], "value": "/".repeat(size)}}) } else { op };
        // Numbered as a client numbers them: the pending ones after what is
        // known, the write after them.
        let highest = reader.highest_seq();
        let pending: Vec<PendingWrite> = pending
            .iter()
            .filter_map(|op| Operation::parse(&op.to_string()))
            .zip(highest + 1..)
            .map(|(operation, seq)| PendingWrite { seq, operation, is_resend: false })
            .collect();
        let Ok(write) = reader.prepare_write("@a:x", &op.to_string(), &pending) else { return Ok(()) };
        let operation = Operation::parse(&op.to_string()).unwrap();
        let landed = pending.iter().map(|write| &write.operation).chain([&operation]).enumerate().map(|(at, operation)| {
            let seq = highest + 1 + u32::try_from(at).unwrap();
            let content = build_action(POST, operation, seq, None, &[]).unwrap();
            format!(
                r#"{{"type":"com.spiral.app.action","event_id":"$z{at}","sender":"@a:x","origin_server_ts":{},"content":{content}}}"#,
                1_000 + at
            )
        });
        prop_assert_eq!(reader.known_count() + pending.len() + 1, { reader.absorb(landed); reader.known_count() });
        prop_assert_eq!(&reader.outcome().state, &write.echo);
    }

    #[test]
    fn a_line_is_short_flat_and_shows_everything_visible(line in any::<String>()) {
        let shown = capped_line(&line);
        prop_assert!(shown.chars().count() <= limits::MAX_SUMMARY_LINE_SCALARS);
        prop_assert_eq!(&capped_line(&shown), &shown);
        prop_assert!(!shown.chars().any(char::is_control));
        let hidden = ['\u{2028}', '\u{202e}', '\u{200b}', '\u{feff}'];
        prop_assert!(!shown.contains(hidden));
    }

    #[test]
    fn an_action_that_was_built_is_the_action_that_is_read(
        op in op(),
        seq in 1..=limits::MAX_SEQ,
        mentions in vec("@[a-z]{1,4}:x", 0..3),
        line in any::<String>(),
    ) {
        let Some(operation) = Operation::parse(&op.to_string()) else { return Ok(()) };
        let summary = json!({"line": line, "notify": "badge", "n": 7, "big": 9_007_199_254_740_991_i64}).to_string();
        let Ok(content) = build_action(POST, &operation, seq, Some(&summary), &mentions) else {
            return Ok(());
        };
        prop_assert_eq!(content_bytes(&content), Some(content.len()));
        let event = format!(
            r#"{{"type":"com.spiral.app.action","event_id":"$1","sender":"@a:x","origin_server_ts":1,"content":{content}}}"#
        );
        let action = parse_action(&event, POST).unwrap();
        prop_assert_eq!(action.operation(), Some(&operation));
        prop_assert_eq!(action.seq(), seq);
        prop_assert!(action.mentions().iter().map(AsRef::as_ref).eq(mentions.iter().map(String::as_str)));
        let summary = action.summary().unwrap();
        prop_assert_eq!(summary.notify.as_deref(), Some("badge"));
        prop_assert_eq!(summary.line("en").unwrap().chars().count(), capped_line(&line).chars().count());
    }

    /// Whom a write pushes (P6): only joined people other than the writer,
    /// nobody awaiting or pinged by a write on the way, once each, within
    /// what every reader counts, and each of them named by the summary that
    /// goes out; untouched, that summary names only movers. Every reader
    /// counts every mention of the action built from it.
    #[test]
    fn a_write_pushes_only_whom_the_rules_allow(
        events in events(20),
        own in select(vec!["@a:x", "@b:x"]),
        named in vec(select(vec!["@a:x", "@b:x", "@c:x", "@d:x", "@long-name-of-a-person-who-is-here:x"]), 0..8),
        many in 0_usize..60,
        joined in vec(select(vec!["@a:x", "@b:x", "@c:x", "@d:x"]), 0..5),
        touched in any::<bool>(),
        notify in select(vec!["ping", "badge", "none"]),
        pending_mentions in vec(select(vec!["@b:x", "@c:x"]), 0..2),
        answers_first in any::<bool>(),
    ) {
        let mut reader = PostReader::new(POST);
        reader.absorb(&events);
        let after: Vec<(String, String)> = reader
            .actions_after(own)
            .into_iter()
            .map(|action| (action.event_id().to_owned(), action.sender().to_owned()))
            .collect();
        let answered: Vec<String> = after.iter().take(usize::from(answers_first)).map(|(id, _)| id.clone()).collect();
        let pending = [WriteClaims { mentions: pending_mentions.iter().map(|name| (*name).to_owned()).collect(), answers: answered.clone() }];
        let mut names: Vec<String> = named.iter().map(|name| (*name).to_owned()).collect();
        names.extend((0..many).map(|at| format!("@p{at}:x")));
        let mut joined: Vec<String> = joined.iter().map(|name| (*name).to_owned()).collect();
        joined.extend((0..many).map(|at| format!("@p{at}:x")));
        let summary = json!({"notify": notify, "notify_users": names}).to_string();

        let written = reader.write_summary(own, Some(&summary), touched, &joined, &pending).unwrap();
        let awaiting = reader.outcome().awaiting.clone();
        let mentions = &written.claims.mentions;
        prop_assert!(mentions.len() <= limits::MAX_MENTIONS);
        let mut seen = std::collections::HashSet::new();
        let out: Value = serde_json::from_str(written.summary_json.as_deref().unwrap()).unwrap();
        let out_named: Vec<String> = out.get("notify_users").map_or_else(Vec::new, |users| {
            users.as_array().unwrap().iter().map(|user| user.as_str().unwrap().to_owned()).collect()
        });
        for user in mentions {
            prop_assert!(joined.contains(user));
            prop_assert!(user != own);
            prop_assert!(!awaiting.contains(user));
            prop_assert!(!pending_mentions.contains(&user.as_str()));
            prop_assert!(user.len() <= limits::MAX_MENTION_BYTES);
            prop_assert!(seen.insert(user.clone()));
            prop_assert!(out_named.contains(user));
        }
        let answers: Vec<String> =
            after.iter().map(|(id, _)| id.clone()).filter(|id| !answered.contains(id)).collect();
        prop_assert_eq!(&written.claims.answers, &answers);
        if !touched {
            let movers: Vec<&str> = after
                .iter()
                .filter(|(id, _)| !answered.contains(id))
                .map(|(_, sender)| sender.as_str())
                .collect();
            prop_assert!(out_named.iter().all(|user| movers.contains(&user.as_str())));
            if out_named.is_empty() && notify == "ping" {
                prop_assert_eq!(out["notify"].as_str(), Some("badge"));
            }
        }

        let operation = Operation::parse(r#"{"incr":{"path":"n","by":1}}"#).unwrap();
        let content = build_action(POST, &operation, 1, written.summary_json.as_deref(), mentions).unwrap();
        let event = format!(
            r#"{{"type":"com.spiral.app.action","event_id":"$w","sender":"{own}","origin_server_ts":9,"content":{content}}}"#
        );
        let action = parse_action(&event, POST).unwrap();
        prop_assert!(action.mentions().iter().map(AsRef::as_ref).eq(mentions.iter().map(String::as_str)));
    }
}
