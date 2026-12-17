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

//! Every golden vector of `W9-state-fold-vectors.json`: a copy of Spiral's
//! `docs/DESIGNS/android/W9-state-fold-vectors.json`.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use std::collections::HashSet;

use serde_json::{Value, json};
use spiral_app_state::{
    Action, ActionNotification, Completeness, LOST_WRITE_REDACTION_REASON, NotifyKind, Operation,
    Owner, PendingWrite, PostReader, ResendRefusal, State, TOUCH_WINDOW_S, TokenBucket, Touches,
    WriteClaims, WriteOutcome, WriteRefusal, action_notification, artifact_opens, build_action,
    completeness, content_bytes, fold, is_lost_write_redaction, limits, parse_action,
    redacted_action_id, room_list_line,
};

const POST: &str = "$post";

fn vectors() -> Value {
    serde_json::from_str(include_str!("data/W9-state-fold-vectors.json")).unwrap()
}

/// Run every case of a section, then report all that failed.
fn each(section: &str, count: usize, check: impl Fn(&Value) -> Result<(), String>) {
    let vectors = vectors();
    let cases = vectors[section].as_array().unwrap();
    assert_eq!(cases.len(), count, "a section grew or shrank: update the count");
    let failures: Vec<String> = cases
        .iter()
        .filter_map(|case| check(case).err().map(|error| format!("{}: {error}", case["name"])))
        .collect();
    assert!(failures.is_empty(), "{section}:\n{}", failures.join("\n"));
}

fn expect<T: PartialEq + std::fmt::Debug>(what: &str, got: T, wanted: T) -> Result<(), String> {
    if got == wanted { Ok(()) } else { Err(format!("{what}: got {got:?}, wanted {wanted:?}")) }
}

/// Equal as JSON values whose numbers are doubles.
fn same(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(a), Value::Number(b)) => a.as_f64() == b.as_f64(),
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| same(a, b))
        }
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len() && a.iter().all(|(name, a)| b.get(name).is_some_and(|b| same(a, b)))
        }
        _ => a == b,
    }
}

fn expect_json(what: &str, got: &str, wanted: &Value) -> Result<(), String> {
    let got: Value =
        serde_json::from_str(got).map_err(|error| format!("{what} is not JSON: {error}"))?;
    if same(&got, wanted) { Ok(()) } else { Err(format!("{what}: got {got}, wanted {wanted}")) }
}

fn strings(value: &Value) -> Vec<String> {
    value.as_array().unwrap().iter().map(|item| item.as_str().unwrap().to_owned()).collect()
}

fn raw(event: &Value) -> String {
    event.as_str().map_or_else(|| event.to_string(), ToOwned::to_owned)
}

fn events(case: &Value) -> Vec<String> {
    let action = |id: &str, seq: u64, op: &Value| {
        json!({
            "type": "com.spiral.app.action", "event_id": id, "sender": "@a:x", "origin_server_ts": seq,
            "content": {"m.relates_to": {"rel_type": "m.reference", "event_id": POST}, "op": op, "seq": seq},
        })
    };
    if let Some(generate) = case.get("generate") {
        let generated = (1..=generate["count"].as_u64().unwrap())
            .map(|at| action(&format!("${at}"), at, &generate["op"]).to_string());
        return generated.chain(generate["then"].as_array().unwrap().iter().map(raw)).collect();
    }
    if let Some(count) = case.get("generate_path_components") {
        let path = vec!["a"; usize::try_from(count.as_u64().unwrap()).unwrap()];
        return vec![action("$1", 1, &json!({"set": {"path": path, "value": 1}})).to_string()];
    }
    if let Some(depth) = case.get("generate_value_depth") {
        let value = (0..depth.as_u64().unwrap()).fold(json!(1), |inner, _| json!([inner]));
        return vec![action("$1", 1, &json!({"set": {"path": "v", "value": value}})).to_string()];
    }
    case["events"].as_array().unwrap().iter().map(raw).collect()
}

/// What a reader makes of the events, told one by one.
fn check_reader(events: &[String], case: &Value) -> Result<(), String> {
    let wanted = &case["expect"];
    let mut reader = PostReader::new(POST);
    for event in events {
        reader.absorb([event]);
    }
    if let Some(known) = wanted["known"].as_u64() {
        expect("known", reader.known_count() as u64, known)?;
    }
    if case.get("state_by_bytes_only").is_none() && wanted.get("state").is_some() {
        expect_json("the reader's state", &reader.outcome().state.to_json(), &wanted["state"])?;
    }
    if let Some(seq) = wanted["highest_seq"].as_u64() {
        expect("the reader's highest_seq", u64::from(reader.highest_seq()), seq)?;
    }
    if let Some(wanted) = wanted.get("completeness") {
        expect("the reader's completeness", &completeness_json(reader.completeness()), wanted)?;
    }
    if reader.absorb(events) {
        return Err("the same events again changed something".to_owned());
    }
    Ok(())
}

fn completeness_json(completeness: Completeness) -> Value {
    match completeness {
        Completeness::Complete => json!("complete"),
        Completeness::Gaps(missing) => json!({ "gaps": missing }),
    }
}

fn check_fold(events: &[String], case: &Value) -> Result<(), String> {
    check_reader(events, case)?;
    let wanted = &case["expect"];
    if wanted.get("known").is_some() {
        // A matter of what was heard, which one set of actions doesn't say.
        return Ok(());
    }
    let actions: Vec<Action> =
        events.iter().filter_map(|event| parse_action(event, POST)).collect();
    let redacted: HashSet<String> =
        events.iter().filter_map(|event| redacted_action_id(event)).collect();
    let outcome = fold(&actions);

    for (name, wanted) in wanted.as_object().unwrap() {
        match name.as_str() {
            "parsed" => expect(name, actions.len() as u64, wanted.as_u64().unwrap())?,
            "highest_seq" => {
                let highest = actions.iter().map(Action::seq).max().unwrap_or_default();
                expect(name, u64::from(highest), wanted.as_u64().unwrap())?;
            }
            "state" if case.get("state_by_bytes_only").is_none() => {
                expect_json(name, &outcome.state.to_json(), wanted)?;
            }
            "state" => {}
            "state_text" => {
                expect(name, outcome.state.to_json().as_str(), wanted.as_str().unwrap())?
            }
            "state_bytes" => {
                expect(name, outcome.state.byte_len() as u64, wanted.as_u64().unwrap())?
            }
            "items_count" => {
                let state: Value = serde_json::from_str(&outcome.state.to_json()).unwrap();
                expect(
                    name,
                    state["items"].as_array().unwrap().len() as u64,
                    wanted.as_u64().unwrap(),
                )?;
            }
            "skipped" => expect(name, outcome.skipped.clone(), strings(wanted))?,
            "refused" => expect(name, outcome.refused.clone(), strings(wanted))?,
            "awaiting" => {
                expect(name, outcome.awaiting.iter().cloned().collect(), strings(wanted))?
            }
            "over_budget" => expect(name, outcome.over_budget, wanted.as_bool().unwrap())?,
            "summary_line" => {
                let line = outcome.summary.as_ref().and_then(|summary| summary.line("en"));
                expect(name, line.as_deref(), wanted.as_str())?;
            }
            "completeness" => {
                let got = completeness_json(completeness(&actions, redacted.len()));
                expect(name, &got, wanted)?;
            }
            _ => return Err(format!("nothing checks `{name}`")),
        }
    }
    Ok(())
}

/// [`check_fold`] in every order [`in_any_order`] takes.
fn check_fold_in_any_order(case: &Value) -> Result<(), String> {
    in_any_order(case, check_fold)
}

#[test]
fn fold_vectors() {
    each("fold", 53, check_fold_in_any_order);
}

#[test]
fn decided_vectors() {
    each("decided", 140, |case| {
        if case.get("line").is_some() {
            check_line(case, &case["expect"]["line"])
        } else if case.get("push").is_some() {
            let push = &case["push"];
            let receiver = push["receiver"].as_str().unwrap();
            let notification = action_notification(push["event"].as_str().unwrap(), receiver);
            check_notification(notification, push, &case["expect"])
        } else if ["answerable_for", "echo", "prepare_for"]
            .iter()
            .any(|key| case.get(key).is_some())
        {
            in_any_order(case, check_held_reader)
        } else if case.get("countdown_to").is_some() {
            check_countdown(&case["countdown_to"], &case["expect"]["countdown_ms"])
        } else {
            check_fold_in_any_order(case)
        }
    });
}

#[test]
fn parse_vectors() {
    each("parse", 28, |case| {
        let wanted = &case["expect"];
        let Some(action) = parse_action(case["event"].as_str().unwrap(), POST) else {
            return expect("refused", true, wanted.is_null());
        };
        if wanted.is_null() {
            return Err("read, wanted refused".to_owned());
        }
        expect("event_id", action.event_id(), wanted["event_id"].as_str().unwrap())?;
        expect("sender", action.sender(), wanted["sender"].as_str().unwrap())?;
        expect("ts", action.timestamp(), wanted["ts"].as_u64().unwrap())?;
        expect("seq", u64::from(action.seq()), wanted["seq"].as_u64().unwrap())?;
        expect("has_state", action.has_state(), wanted["has_state"].as_bool().unwrap())?;
        let mentions = action.mentions().iter().map(ToString::to_string).collect();
        expect("mentions", mentions, strings(&wanted["mentions"]))?;
        let summary = action.summary();
        let line = summary.as_ref().and_then(|summary| summary.line("en"));
        expect("line", line.as_deref(), wanted["line"].as_str())?;
        let countdown = summary.and_then(|summary| summary.countdown_to_ms);
        expect("countdown_ms", countdown, wanted["countdown_ms"].as_i64())?;
        let op = action.operation().map_or_else(|| "null".to_owned(), Operation::to_json);
        expect_json("op", &op, &wanted["op"])
    });
}

#[test]
fn operation_vectors() {
    each("operation", 55, |case| {
        let wanted = &case["expect"];
        let Some(operation) = Operation::parse(&case["op"].to_string()) else {
            return expect("parses", false, wanted["parses"].as_bool().unwrap());
        };
        expect("parses", true, wanted["parses"].as_bool().unwrap())?;
        let owner = match operation.owners().next().unwrap() {
            Owner::Shared => None,
            Owner::User(user) => Some(user),
        };
        expect("owner", owner, wanted["owner"].as_str())?;
        let mut state = State::parse(&case["state"].to_string()).unwrap();
        state.apply(&operation);
        expect_json("state", &state.to_json(), &wanted["state"])
    });
}

#[test]
fn size_vectors() {
    each("size", 31, |case| {
        let state = State::parse(case["json"].as_str().unwrap()).ok_or("not read")?;
        expect("encoded", state.to_json().as_str(), case["encoded"].as_str().unwrap())?;
        expect("bytes", state.byte_len() as u64, case["bytes"].as_u64().unwrap())
    });
}

#[test]
fn content_bytes_vectors() {
    each("content_bytes", 7, |case| {
        let bytes = content_bytes(case["content_json"].as_str().unwrap()).ok_or("not read")?;
        expect("bytes", bytes as u64, case["bytes"].as_u64().unwrap())
    });
}

#[test]
fn summary_depth_vectors() {
    let operation = Operation::parse(r#"{"incr":{"path":"n","by":1}}"#).unwrap();
    each("summary_depth", 4, |case| {
        // The summary is level 1, so `x` nests one level less.
        let depth = usize::try_from(case["depth"].as_u64().unwrap()).unwrap();
        let x = (1..depth).fold(json!(1), |inner, _| json!([inner]));
        let summary = json!({"line": "hi", "x": x}).to_string();
        let built = build_action(POST, &operation, 1, Some(&summary), &[]);
        if let Ok(content) = &built {
            let event = json!({
                "type": "com.spiral.app.action", "event_id": "$1", "sender": "@a:x",
                "origin_server_ts": 1, "content": serde_json::from_str::<Value>(content).unwrap(),
            });
            // What goes out, every reader reads.
            expect("read back", parse_action(&event.to_string(), POST).is_some(), true)?;
        }
        let refused = built == Err(WriteRefusal::NotASummary);
        expect("refused", refused, case["expect"]["refused"].as_bool().unwrap())
    });
}

#[test]
fn artifact_vectors() {
    each("artifact", 4, |case| {
        let opens = artifact_opens(case["bytes"].as_u64().unwrap());
        expect("opens", opens, case["expect"]["opens"].as_bool().unwrap())
    });
}

/// `[{seq, op}]`, oldest first.
fn pending_writes(pending: &Value) -> Vec<PendingWrite> {
    pending
        .as_array()
        .expect("`pending` is an array")
        .iter()
        .map(|write| PendingWrite {
            seq: u32::try_from(write["seq"].as_u64().unwrap()).unwrap(),
            operation: Operation::parse(&write["op"].to_string()).unwrap(),
            is_resend: false,
        })
        .collect()
}

/// A reader that absorbed the events one by one, asked what the case asks:
/// what a write by `answerable_for` answers, the `echo` of a user's writes on
/// the way, or a write it prepares and then reads back (`prepare_for`).
fn check_held_reader(events: &[String], case: &Value) -> Result<(), String> {
    let mut reader = PostReader::new(POST);
    for event in events {
        reader.absorb([event]);
    }
    let wanted = &case["expect"];
    if let Some(user) = case.get("answerable_for") {
        let answerable: Vec<&str> = reader
            .actions_after(user.as_str().unwrap())
            .into_iter()
            .map(Action::event_id)
            .collect();
        let wanted = strings(&wanted["answerable"]);
        expect("answerable", answerable, wanted.iter().map(String::as_str).collect())
    } else if let Some(echo) = case.get("echo") {
        let pending = pending_writes(&echo["pending"]);
        let state = reader.echo(echo["user"].as_str().unwrap(), &pending);
        expect_json("the echo", &state.to_json(), &wanted["state"])
    } else {
        let prepare = &case["prepare_for"];
        let user = prepare["user"].as_str().unwrap();
        let op = &prepare["op"];
        // Optional here only: a write with nothing on the way.
        let mut pending = prepare.get("pending").map_or_else(Vec::new, pending_writes);
        let write = reader
            .prepare_write(user, &op.to_string(), &pending)
            .map_err(|refusal| format!("refused: {refusal:?}"))?;
        expect("seq", u64::from(write.seq), wanted["seq"].as_u64().unwrap())?;
        expect_json("the write's echo", &write.echo.to_json(), &wanted["echo"])?;
        pending.push(PendingWrite {
            seq: write.seq,
            operation: Operation::parse(&op.to_string()).unwrap(),
            is_resend: false,
        });
        expect_json("the echo", &reader.echo(user, &pending).to_json(), &wanted["echo"])?;
        // The writes on the way land first, `$pending<n>` from 1, then this
        // one, `$landed`: one millisecond apart from `lands_at`.
        let lands_at = prepare["lands_at"].as_u64().unwrap();
        reader.absorb(landed(user, &pending, lands_at, "$landed"));
        expect_json(
            "the state once it landed",
            &reader.outcome().state.to_json(),
            &wanted["landed"],
        )
    }
}

/// The actions `user`'s writes become once they land, one millisecond apart
/// from `lands_at`: `$pending<n>` from 1, the last one `last_id`.
fn landed(user: &str, writes: &[PendingWrite], lands_at: u64, last_id: &str) -> Vec<String> {
    let count = writes.len();
    writes
        .iter()
        .zip(lands_at..)
        .enumerate()
        .map(|(at, (write, ts))| {
            let id = if at + 1 == count { last_id.to_owned() } else { format!("$pending{}", at + 1) };
            let op: Value = serde_json::from_str(&write.operation.to_json()).unwrap();
            json!({
                "type": "com.spiral.app.action", "event_id": id, "sender": user, "origin_server_ts": ts,
                "content": {"m.relates_to": {"rel_type": "m.reference", "event_id": POST}, "seq": write.seq, "op": op},
            })
            .to_string()
        })
        .collect()
}

fn reason_name(reason: ResendRefusal) -> &'static str {
    match reason {
        ResendRefusal::AlreadyResent => "already_resent",
        ResendRefusal::WouldOverwrite => "would_overwrite",
        ResendRefusal::NotOwner => "not_owner",
        ResendRefusal::TooManyActions => "too_many_actions",
        ResendRefusal::StateTooLarge => "state_too_large",
        ResendRefusal::SequenceExhausted => "sequence_exhausted",
        ResendRefusal::ActionTooLarge => "action_too_large",
    }
}

/// The event `event_id` of `sender`, redacted.
fn redacted_event(event_id: &str, sender: &str) -> String {
    json!({
        "type": "com.spiral.app.action", "event_id": event_id, "sender": sender,
        "origin_server_ts": 1, "content": {}, "unsigned": {"redacted_because": {}},
    })
    .to_string()
}

/// A reader that absorbed the events one by one, then the `relations` in one
/// read, asked once what becomes of `user`'s `write` now that its event is
/// back; the same answer from a reader that read everything at once. Then
/// what the app does with the answer: lands a resend, redacts the lost event.
fn check_own_write(events: &[String], case: &Value) -> Result<(), String> {
    let relations: Vec<String> = case.get("relations").map_or_else(Vec::new, strings_or_raw);
    let mut reader = PostReader::new(POST);
    for event in events {
        reader.absorb([event]);
    }
    reader.absorb(&relations);
    let mut at_once = PostReader::new(POST);
    at_once.absorb(events.iter().chain(&relations));

    let user = case["user"].as_str().unwrap();
    let sent = &case["write"];
    let event_id = sent["event_id"].as_str().unwrap();
    let write = PendingWrite {
        seq: u32::try_from(sent["seq"].as_u64().unwrap()).unwrap(),
        operation: Operation::parse(&sent["op"].to_string()).unwrap(),
        is_resend: sent["is_resend"].as_bool().unwrap(),
    };
    let mut pending = case.get("pending").map_or_else(Vec::new, pending_writes);
    let outcome = reader.settle_own_write(user, event_id, &write, &pending);
    expect(
        "the answer of a reader that read it all at once",
        &at_once.settle_own_write(user, event_id, &write, &pending),
        &outcome,
    )?;

    let wanted = &case["expect"];
    let name = wanted["outcome"].as_str().unwrap();
    let redact = match outcome {
        WriteOutcome::Landed => {
            expect("outcome", "landed", name)?;
            None
        }
        WriteOutcome::Gone => {
            expect("outcome", "gone", name)?;
            None
        }
        WriteOutcome::Superseded { redact_event_id } => {
            expect("outcome", "superseded", name)?;
            Some(redact_event_id)
        }
        WriteOutcome::Duplicate { redact_event_id } => {
            expect("outcome", "duplicate", name)?;
            Some(redact_event_id)
        }
        WriteOutcome::Refused { reason, redact_event_id } => {
            expect("outcome", "refused", name)?;
            expect("reason", reason_name(reason), wanted["reason"].as_str().unwrap())?;
            Some(redact_event_id)
        }
        WriteOutcome::Resend {
            write: resend,
            echo,
            content_json,
            transaction_id,
            redact_event_id,
        } => {
            expect("outcome", "resend", name)?;
            expect("seq", u64::from(resend.seq), wanted["seq"].as_u64().unwrap())?;
            expect("the resend's mark", resend.is_resend, true)?;
            match wanted.get("op") {
                Some(op) => expect_json("the resend's operation", &resend.operation.to_json(), op)?,
                None => expect("the resend's operation", &resend.operation, &write.operation)?,
            }
            expect_json("the resend's content", &content_json, &wanted["content"])?;
            expect(
                "the resend's transaction id",
                transaction_id.as_str(),
                wanted["transaction_id"].as_str().unwrap(),
            )?;
            expect_json("the resend's echo", &echo.to_json(), &wanted["echo"])?;
            // The resend takes the lost write's place among the writes on the
            // way; they land first, then it does, with the content built.
            let mut on_the_way = pending.clone();
            on_the_way.push(resend);
            expect_json("the echo", &reader.echo(user, &on_the_way).to_json(), &wanted["echo"])?;
            let lands_at = case["lands_at"].as_u64().unwrap();
            let last = format!("$pending{}", pending.len());
            reader.absorb(landed(user, &pending, lands_at, &last));
            let content: Value = serde_json::from_str(&content_json).unwrap();
            let at = lands_at + pending.len() as u64;
            reader.absorb([json!({
                "type": "com.spiral.app.action", "event_id": "$resent", "sender": user,
                "origin_server_ts": at, "content": content,
            })
            .to_string()]);
            pending = on_the_way;
            Some(redact_event_id)
        }
    };
    if let Some(redact) = redact {
        expect(
            "the event to redact",
            redact.as_str(),
            wanted["redact_event_id"].as_str().unwrap(),
        )?;
        if case.get("redact_lost").and_then(Value::as_bool) != Some(false) {
            // The lost event changed nothing, and once redacted it is gone.
            let before = reader.outcome().state.to_json();
            reader.absorb([redacted_event(&redact, user)]);
            expect(
                "the state once the lost event is redacted",
                reader.outcome().state.to_json(),
                before,
            )?;
            let again = reader.settle_own_write(user, event_id, &write, &pending);
            expect("asked again", again, WriteOutcome::Gone)?;
        }
    }
    if let Some(awaiting) = wanted.get("awaiting") {
        let held: Vec<String> = reader.outcome().awaiting.iter().cloned().collect();
        expect("awaiting", held, strings(awaiting))?;
    }
    if let Some(state) = wanted.get("landed") {
        expect_json("the state once it landed", &reader.outcome().state.to_json(), state)?;
    }
    if let Some(then) = case.get("then") {
        reader.absorb(strings_or_raw(then));
        expect_json("the state then", &reader.outcome().state.to_json(), &wanted["then_state"])?;
        if let Some(wanted) = wanted.get("then_completeness") {
            expect("the completeness then", &completeness_json(reader.completeness()), wanted)?;
        }
    }
    Ok(())
}

fn strings_or_raw(events: &Value) -> Vec<String> {
    events.as_array().unwrap().iter().map(raw).collect()
}

#[test]
fn own_write_vectors() {
    each("own_write", 53, |case| in_any_order(case, check_own_write));
}

/// A lost write its own sender redacted with the reason is no row; anything
/// else shows as before.
#[test]
fn lost_write_redaction_vectors() {
    each("lost_write_redaction", 28, |case| {
        let got = is_lost_write_redaction(case["event"].as_str().unwrap());
        expect("hidden", got, case["expect"].as_bool().unwrap())
    });
}

/// The reason is the one both apps agreed on, letter for letter.
#[test]
fn the_lost_write_reason_is_the_agreed_one() {
    assert_eq!(LOST_WRITE_REDACTION_REASON, "com.spiral.app.lost_write");
}

/// In three orders of arrival, or in the one listed when the case says so.
fn in_any_order(
    case: &Value,
    check: impl Fn(&[String], &Value) -> Result<(), String>,
) -> Result<(), String> {
    let mut events = events(case);
    check(&events, case)?;
    if case.get("in_order").and_then(Value::as_bool) == Some(true) {
        return Ok(());
    }
    events.reverse();
    check(&events, case).map_err(|error| format!("reversed: {error}"))?;
    let middle = events.len() / 2;
    events.rotate_left(middle);
    check(&events, case).map_err(|error| format!("rotated: {error}"))
}

fn check_notification(
    notification: Option<ActionNotification>,
    push: &Value,
    wanted: &Value,
) -> Result<(), String> {
    let Some(notification) = notification else {
        return expect("pushed", false, !wanted.is_null());
    };
    if wanted.is_null() {
        return Err("pushed, wanted no push".to_owned());
    }
    let kind = match notification.kind {
        NotifyKind::Turn => "turn",
        NotifyKind::Challenge => "challenge",
        NotifyKind::Record => "record",
        NotifyKind::Result => "result",
        NotifyKind::Mention => "mention",
    };
    expect("kind", kind, wanted["kind"].as_str().unwrap())?;
    let line = notification.line(push["language"].as_str().unwrap());
    expect("line", line.as_deref(), wanted["line"].as_str())?;
    expect("post", &json!(notification.post_event_id), &wanted["post"])
}

fn check_countdown(value: &Value, wanted: &Value) -> Result<(), String> {
    let event = json!({
        "type": "com.spiral.app.action", "event_id": "$1", "sender": "@a:x", "origin_server_ts": 1,
        "content": {
            "m.relates_to": {"rel_type": "m.reference", "event_id": POST},
            "seq": 1,
            "summary": {"line": "x", "countdown_to": value},
        },
    });
    let summary = parse_action(&event.to_string(), POST).and_then(|action| action.summary());
    expect("countdown_ms", summary.ok_or("no summary")?.countdown_to_ms, wanted.as_i64())
}

fn check_line(case: &Value, wanted: &Value) -> Result<(), String> {
    let event = json!({
        "type": "com.spiral.app.action", "event_id": "$1", "sender": "@a:x", "origin_server_ts": 1,
        "content": {
            "m.relates_to": {"rel_type": "m.reference", "event_id": POST},
            "seq": 1,
            "summary": {"line": case["line"]},
        },
    });
    let summary = parse_action(&event.to_string(), POST).and_then(|action| action.summary());
    let line = summary.ok_or("no summary")?.line(case["language"].as_str().unwrap());
    expect("line", line.as_deref(), wanted.as_str())
}

#[test]
fn line_vectors() {
    each("line", 27, |case| check_line(case, &case["expect"]));
}

fn takes(mut bucket: TokenBucket, case: &Value) -> Vec<bool> {
    case["take_at_s"]
        .as_array()
        .unwrap()
        .iter()
        .map(|at| bucket.take(at.as_f64().unwrap()))
        .collect()
}

#[test]
fn bucket_vectors() {
    each("bucket", 4, |case| {
        let capacity = u32::try_from(case["capacity"].as_u64().unwrap()).unwrap();
        let bucket = TokenBucket::new(capacity, case["refill_s"].as_f64().unwrap()).unwrap();
        let wanted: Vec<bool> = case["expect"]
            .as_array()
            .unwrap()
            .iter()
            .map(|taken| taken.as_bool().unwrap())
            .collect();
        expect("taken", takes(bucket, case), wanted.clone())?;
        // The apps take the presets, never the numbers.
        let name = case["name"].as_str().unwrap();
        let preset = if name.starts_with("shared writes") {
            Some(TokenBucket::post_writes())
        } else if name.starts_with("haptics") {
            Some(TokenBucket::post_haptics())
        } else {
            None
        };
        match preset {
            Some(preset) => expect("taken by the preset", takes(preset, case), wanted),
            None => Ok(()),
        }
    });
}

/// The copy is the file the iOS app runs, byte for byte: its SHA-256 is
/// recorded beside it, and checked against Spiral's docs.
///
/// The docs are looked for in `SPIRAL_DOCS_DIR` when it is set, and then they
/// must be there: a CI job sets it, so it cannot pass without comparing.
/// Unset, they are looked for beside this repository (`../docs`), and only
/// the recorded SHA-256 is checked when they are not there.
fn is_the_docs_file(name: &str, copy: &[u8]) {
    use sha2::{Digest, Sha256};

    let hex = |bytes: &[u8]| -> String {
        Sha256::digest(bytes).iter().map(|byte| format!("{byte:02x}")).collect()
    };
    let recorded = include_str!("data/SHA256")
        .lines()
        .find_map(|line| {
            let mut fields = line.split_whitespace();
            let sha = fields.next()?;
            (fields.next() == Some(name)).then_some(sha)
        })
        .unwrap_or_else(|| panic!("no SHA-256 recorded for {name}"));
    assert_eq!(
        hex(copy),
        recorded,
        "the copy of {name} changed: record its SHA-256, or restore it"
    );

    let required = std::env::var_os("SPIRAL_DOCS_DIR");
    let docs = required
        .clone()
        .map_or_else(
            || std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../docs"),
            std::path::PathBuf::from,
        )
        .join("DESIGNS/android")
        .join(name);
    match std::fs::read(&docs) {
        Ok(theirs) => {
            assert_eq!(hex(&theirs), recorded, "the docs' {name} changed: copy it");
        }
        Err(error) if required.is_some() => {
            panic!("SPIRAL_DOCS_DIR is set, but {} can't be read: {error}", docs.display())
        }
        Err(error) => {
            eprintln!("{}: {error}; only the recorded SHA-256 was checked", docs.display())
        }
    }
}

#[test]
fn the_vectors_are_the_docs_file() {
    is_the_docs_file(
        "W9-state-fold-vectors.json",
        include_bytes!("data/W9-state-fold-vectors.json"),
    );
}

#[test]
fn the_room_list_line_vectors_are_the_docs_file() {
    is_the_docs_file(
        "room-list-line-vectors.json",
        include_bytes!("data/room-list-line-vectors.json"),
    );
}

#[test]
fn the_post_touches_vectors_are_the_docs_file() {
    is_the_docs_file("post-touches-vectors.json", include_bytes!("data/post-touches-vectors.json"));
}

/// P6: `post-touches-vectors.json`, a copy of Spiral's
/// `docs/DESIGNS/android/post-touches-vectors.json`.
fn post_touches_file() -> Value {
    serde_json::from_str(include_str!("data/post-touches-vectors.json")).unwrap()
}

/// Run every case of a section of the touches file, then report all that
/// failed.
fn each_touches(section: &str, count: usize, check: impl Fn(&Value) -> Result<(), String>) {
    let vectors = post_touches_file();
    let cases = vectors[section].as_array().unwrap();
    assert_eq!(cases.len(), count, "a section grew or shrank: update the count");
    let failures: Vec<String> = cases
        .iter()
        .filter_map(|case| check(case).err().map(|error| format!("{}: {error}", case["name"])))
        .collect();
    assert!(failures.is_empty(), "{section}:\n{}", failures.join("\n"));
}

/// A step's time: seconds, or `NaN`, `inf` or `-inf`.
fn seconds(at: &Value) -> f64 {
    match at.as_str() {
        Some("NaN") => f64::NAN,
        Some("inf") => f64::INFINITY,
        Some("-inf") => f64::NEG_INFINITY,
        Some(other) => panic!("not a time: {other}"),
        None => at.as_f64().unwrap(),
    }
}

#[test]
fn touches_vectors_limits() {
    let vectors = post_touches_file();
    let limits_json = &vectors["limits"];
    assert_eq!(limits_json["touch_window_s"].as_f64(), Some(TOUCH_WINDOW_S));
    assert_eq!(limits_json["max_mentions"].as_u64(), Some(limits::MAX_MENTIONS as u64));
    assert_eq!(limits_json["max_mention_bytes"].as_u64(), Some(limits::MAX_MENTION_BYTES as u64));
}

#[test]
fn touches_vectors() {
    each_touches("touches", 23, |case| {
        let mut touches = Touches::new();
        for (index, step) in case["steps"].as_array().unwrap().iter().enumerate() {
            let at = step.get("at").map(seconds);
            let answer = match step["do"].as_str().unwrap() {
                "record" => {
                    touches.record(at.unwrap());
                    None
                }
                "revoke" => {
                    touches.revoke();
                    None
                }
                "viewer_closed" => {
                    touches.viewer_closed(at.unwrap());
                    None
                }
                "is_recent" => Some(touches.is_recent(at.unwrap())),
                "consume_for_expand" => Some(touches.consume_for_expand(at.unwrap())),
                "allows_haptic" => Some(touches.allows_haptic(at.unwrap())),
                other => panic!("no such step: {other}"),
            };
            if let Some(wanted) = step.get("expect") {
                let what = format!("step {index} ({} at {:?})", step["do"], at);
                expect(&what, answer, wanted.as_bool())?;
            }
        }
        Ok(())
    });
}

#[test]
fn write_summary_vectors() {
    each_touches("write_summary", 45, |case| {
        let mut reader = PostReader::new(POST);
        reader.absorb(case["actions"].as_array().unwrap().iter().map(raw));
        let pending: Vec<WriteClaims> = case["pending"]
            .as_array()
            .unwrap()
            .iter()
            .map(|write| WriteClaims {
                mentions: strings(&write["mentions"]),
                answers: strings(&write["answers"]),
            })
            .collect();
        let summary = match &case["summary"] {
            Value::Null => None,
            other => Some(raw(other)),
        };
        let written = reader.write_summary(
            case["own"].as_str().unwrap(),
            summary.as_deref(),
            case["touched"].as_bool().unwrap(),
            &strings(&case["joined"]),
            &pending,
        );
        let wanted = &case["expect"];
        if let Some(refused) = wanted.get("refused") {
            expect("refused", refused.as_str(), Some("not_a_summary"))?;
            return expect("the answer", written, Err(WriteRefusal::NotASummary));
        }
        let written = written.map_err(|refusal| format!("refused: {refusal:?}"))?;
        match (&written.summary_json, &wanted["summary"]) {
            (None, Value::Null) => {}
            (Some(got), wanted @ Value::Object(_)) => expect_json("the summary", got, wanted)?,
            (got, wanted) => return Err(format!("the summary: got {got:?}, wanted {wanted}")),
        }
        expect("mentions", written.claims.mentions, strings(&wanted["mentions"]))?;
        expect("answers", written.claims.answers, strings(&wanted["answers"]))
    });
}

#[test]
fn the_post_returned_writes_vectors_are_the_docs_file() {
    is_the_docs_file(
        "post-returned-writes-vectors.json",
        include_bytes!("data/post-returned-writes-vectors.json"),
    );
}

/// Run every case of a section of `post-returned-writes-vectors.json`, a copy
/// of Spiral's `docs/DESIGNS/android/post-returned-writes-vectors.json`, then
/// report all that failed.
fn each_returned(section: &str, count: usize, check: impl Fn(&Value) -> Result<(), String>) {
    let vectors: Value =
        serde_json::from_str(include_str!("data/post-returned-writes-vectors.json")).unwrap();
    let cases = vectors[section].as_array().unwrap();
    assert_eq!(cases.len(), count, "a section grew or shrank: update the count");
    let failures: Vec<String> = cases
        .iter()
        .filter_map(|case| check(case).err().map(|error| format!("{}: {error}", case["name"])))
        .collect();
    assert!(failures.is_empty(), "{section}:\n{}", failures.join("\n"));
}

/// A write of the vectors' `writes`, by name.
fn named_write(case: &Value, name: &Value) -> PendingWrite {
    let write = &case["writes"][name.as_str().unwrap()];
    PendingWrite {
        seq: u32::try_from(write["seq"].as_u64().unwrap()).unwrap(),
        operation: Operation::parse(&write["op"].to_string()).unwrap(),
        is_resend: write["is_resend"].as_bool().unwrap(),
    }
}

/// An outcome as the vectors write it: its name, and the event to redact or
/// the resend's `seq` where it has them.
fn write_outcome_json(outcome: &WriteOutcome) -> Value {
    match outcome {
        WriteOutcome::Landed => json!({"outcome": "landed"}),
        WriteOutcome::Gone => json!({"outcome": "gone"}),
        WriteOutcome::Resend { write, redact_event_id, .. } => {
            json!({"outcome": "resend", "redact_event_id": redact_event_id, "seq": write.seq})
        }
        WriteOutcome::Refused { redact_event_id, .. } => {
            json!({"outcome": "refused", "redact_event_id": redact_event_id})
        }
        WriteOutcome::Superseded { redact_event_id } => {
            json!({"outcome": "superseded", "redact_event_id": redact_event_id})
        }
        WriteOutcome::Duplicate { redact_event_id } => {
            json!({"outcome": "duplicate", "redact_event_id": redact_event_id})
        }
    }
}

/// A returned own event settles its write, found by its transaction ID
/// (`returned_writes`).
#[test]
fn returned_writes_vectors() {
    each_returned("returned_writes", 13, |case| {
        let user = case["user"].as_str().unwrap();
        let mut reader = PostReader::new(POST);
        for (index, step) in case["steps"].as_array().unwrap().iter().enumerate() {
            let pending = || -> Vec<PendingWrite> {
                step["pending"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|name| named_write(case, name))
                    .collect()
            };
            match step["do"].as_str().unwrap() {
                "absorb" => {
                    reader.absorb(strings_or_raw(&step["events"]));
                }
                "returned" => {
                    let name = &step["write"];
                    let transaction_id =
                        case["writes"][name.as_str().unwrap()]["transaction_id"].as_str().unwrap();
                    let write = named_write(case, name);
                    let got = reader
                        .settle_returned_write(user, transaction_id, &write, &pending())
                        .map_or(Value::Null, |returned| {
                            let mut got = write_outcome_json(&returned.outcome);
                            got["event_id"] = json!(returned.event_id);
                            got
                        });
                    let wanted = &step["expect"];
                    if !same(&got, wanted) {
                        return Err(format!("step {index} (returned): got {got}, wanted {wanted}"));
                    }
                }
                "settle" => {
                    let write = named_write(case, &step["write"]);
                    let event_id = step["event_id"].as_str().unwrap();
                    let outcome = reader.settle_own_write(user, event_id, &write, &pending());
                    let got = write_outcome_json(&outcome);
                    let wanted = &step["expect"];
                    if !same(&got, wanted) {
                        return Err(format!("step {index} (settle): got {got}, wanted {wanted}"));
                    }
                }
                "state" => {
                    let what = format!("step {index} (state)");
                    expect_json(&what, &reader.outcome().state.to_json(), &step["expect"])?;
                }
                other => panic!("no such step: {other}"),
            }
        }
        Ok(())
    });
}

/// The room list's line of an action: `room-list-line-vectors.json`, a copy
/// of Spiral's `docs/DESIGNS/android/room-list-line-vectors.json`.
#[test]
fn room_list_line_vectors() {
    let vectors: Value =
        serde_json::from_str(include_str!("data/room-list-line-vectors.json")).unwrap();
    let cases = vectors["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 58, "the file grew or shrank: update the count");
    let failures: Vec<String> = cases
        .iter()
        .filter_map(|case| {
            let event = raw(&case["event"]);
            let language = case["language"].as_str().unwrap();
            let line = room_list_line(&event, language);
            let wanted = case["expect"].as_str();
            let checked = expect("line", line.as_deref(), wanted).and_then(|()| {
                // Whether it is a latest event doesn't depend on the reader.
                let anyone = ["", "en", "uk", "de", "zz-ZZ"]
                    .iter()
                    .map(|language| room_list_line(&event, language).is_some())
                    .collect::<Vec<_>>();
                expect("a line for every reader", anyone, vec![wanted.is_some(); 5])
            });
            checked.err().map(|error| format!("{}: {error}", case["name"]))
        })
        .collect();
    assert!(failures.is_empty(), "room list line:\n{}", failures.join("\n"));
}

#[test]
fn the_limits_are_the_vectors() {
    let vectors = vectors();
    let limits = vectors["limits"].as_object().unwrap();
    let ours = [
        ("max_state_bytes", limits::MAX_STATE_BYTES),
        ("budget_stride", limits::BUDGET_STRIDE),
        ("max_content_bytes", limits::MAX_CONTENT_BYTES),
        ("max_seq", usize::try_from(limits::MAX_SEQ).unwrap()),
        ("max_batch", limits::MAX_BATCH),
        ("max_known_actions", limits::MAX_KNOWN_ACTIONS),
        ("max_listed_gaps", limits::MAX_LISTED_GAPS),
        ("max_summary_line_scalars", limits::MAX_SUMMARY_LINE_SCALARS),
        ("max_path_components", limits::MAX_PATH_COMPONENTS),
        ("max_value_depth", limits::MAX_VALUE_DEPTH),
        ("max_artifact_bytes", usize::try_from(limits::MAX_ARTIFACT_BYTES).unwrap()),
    ];
    assert_eq!(limits.len(), ours.len());
    for (name, value) in ours {
        assert_eq!(limits[name].as_u64(), Some(value as u64), "{name}");
    }
}
