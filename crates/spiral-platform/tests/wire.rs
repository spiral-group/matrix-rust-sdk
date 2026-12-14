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

//! What must hold of the stream's format and its frames for any input.

use proptest::{collection::vec, prelude::*};
use spiral_platform::{
    sse::{MAX_EVENT_BYTES, SseEvent, SseParser, SseTooLong},
    wire::{SyncChange, SyncFrame},
};

/// The events of a stream that came in these chunks.
fn parse<'a>(chunks: impl IntoIterator<Item = &'a [u8]>) -> Vec<SseEvent> {
    let mut parser = SseParser::new();
    let mut events = Vec::new();
    for chunk in chunks {
        parser.push(chunk, &mut events).unwrap();
    }
    events
}

fn event(event: &str, data: &str) -> SseEvent {
    SseEvent { event: event.to_owned(), data: data.to_owned() }
}

/// Bytes rich in what the format is made of, characters of several bytes
/// included.
fn stream() -> impl Strategy<Value = Vec<u8>> {
    let pieces: &[&[u8]] = &[
        b"\r",
        b"\n",
        b"\r\n",
        b"\n\n",
        b":",
        b" ",
        b"event: ready",
        b"data: {\"position\":\"p\"}",
        b"data",
        b"id: 7",
        "data: при\u{1f642}".as_bytes(),
        "\u{feff}".as_bytes(),
        b"\xff",
    ];
    let piece = prop::sample::select(pieces.to_vec());
    vec(piece, 0..40).prop_map(|pieces| pieces.concat())
}

proptest! {
    /// The network cuts a stream anywhere, in a character or in the middle of
    /// a CRLF: the events are the same.
    #[test]
    fn test_any_split_gives_the_same_events(bytes in stream(), cuts in vec(any::<prop::sample::Index>(), 0..12)) {
        let mut cuts: Vec<_> = cuts.iter().map(|cut| cut.index(bytes.len() + 1)).collect();
        cuts.sort_unstable();
        let mut chunks = Vec::new();
        let mut start = 0;
        for cut in cuts {
            chunks.push(&bytes[start..cut]);
            start = cut;
        }
        chunks.push(&bytes[start..]);

        let whole = parse([bytes.as_slice()]);
        prop_assert_eq!(&parse(chunks), &whole);
        prop_assert_eq!(&parse(bytes.chunks(1)), &whole);
    }

    /// Any bytes at all: no panic, and never an event with a line break but in
    /// its joined data.
    #[test]
    fn test_any_bytes_are_read(bytes in vec(any::<u8>(), 0..400)) {
        for event in parse([bytes.as_slice()]) {
            prop_assert!(!event.event.contains(['\r', '\n']));
            prop_assert!(!event.data.contains('\r'));
        }
    }

    /// The three line endings mean the same.
    #[test]
    fn test_line_endings_are_equal(lines in vec(prop_oneof![Just("data: a"), Just("event: e"), Just(""), Just(": c")], 0..12)) {
        let join = |ending: &str| lines.iter().map(|line| format!("{line}{ending}")).collect::<String>();
        let unix = parse([join("\n").as_bytes()]);
        prop_assert_eq!(&parse([join("\r\n").as_bytes()]), &unix);
        prop_assert_eq!(&parse([join("\r").as_bytes()]), &unix);
    }

    /// Whatever a frame holds, decoding answers without a panic.
    #[test]
    fn test_any_data_is_decoded(event in "ready|changes|limited|other", data in ".{0,200}") {
        let _ = SyncFrame::decode(&event, &data);
    }

    /// One change that can't be read takes nothing with it.
    #[test]
    fn test_a_broken_change_takes_only_itself(at in 0usize..4, broken in prop_oneof![
        Just("null"), Just("7"), Just("\"feed.blocks\""), Just("[]"), Just("{}"),
        Just(r#"{"kind":7}"#), Just(r#"{"kind":"feed.blocks","parent":1}"#),
        Just(r#"{"kind":"feed.counts","post":"p","likes":"1","comments":0,"shares":0}"#),
        Just(r#"{"kind":"feed.viewer_like","post":"p","liked":1}"#),
    ]) {
        let mut changes = vec![r#"{"kind":"feed.activity"}"#, r#"{"kind":"notification.seen"}"#, r#"{"kind":"new"}"#];
        changes.insert(at, broken);
        let data = format!(r#"{{"position":"p","changes":[{}]}}"#, changes.join(","));
        let Some(SyncFrame::Changes { changes, .. }) = SyncFrame::decode("changes", &data) else {
            return Err(TestCaseError::fail("the frame went"));
        };
        let kinds: Vec<_> = changes.iter().map(SyncChange::kind).collect();
        prop_assert_eq!(kinds, ["feed.activity", "notification.seen", "new"]);
    }
}

#[test]
fn test_a_byte_order_mark_counts_only_at_the_start() {
    assert_eq!(parse(["\u{feff}data: a\n\n".as_bytes()]), [event("message", "a")]);
    assert_eq!(parse(["\n\u{feff}data: a\n\n".as_bytes()]), []);
}

#[test]
fn test_empty_data_is_dispatched_and_no_data_is_not() {
    assert_eq!(parse([&b"data\n\n"[..]]), [event("message", "")]);
    assert_eq!(parse([&b"data:\ndata:\n\n"[..]]), [event("message", "\n")]);
    assert_eq!(parse([&b"event: ready\n\n"[..]]), []);
}

#[test]
fn test_an_event_too_long_ends_the_stream_after_those_before_it() {
    let mut parser = SseParser::new();
    let mut events = Vec::new();
    parser.push(b"data: a\n\ndata: ", &mut events).unwrap();
    let chunk = vec![b'x'; MAX_EVENT_BYTES / 2];
    parser.push(&chunk, &mut events).unwrap();
    assert_eq!(parser.push(&chunk, &mut events), Err(SseTooLong));
    assert_eq!(events, [event("message", "a")]);

    // Many short lines are one event too.
    let mut parser = SseParser::new();
    let lines = b"data: 0123456789\n".repeat(MAX_EVENT_BYTES / 10);
    assert_eq!(parser.push(&lines, &mut events), Err(SseTooLong));
    // And a long stream of short events is not.
    let events_bytes = b"data: 0123456789\n\n".repeat(MAX_EVENT_BYTES / 10);
    let mut parser = SseParser::new();
    parser.push(&events_bytes, &mut events).unwrap();
}

#[test]
fn test_a_frame_needs_all_it_names() {
    let decode = SyncFrame::decode;
    assert_eq!(decode("ready", r#"{"position":"p"}"#), None);
    assert_eq!(decode("ready", r#"{"position":"p","fresh":null}"#), None);
    assert_eq!(decode("changes", r#"{"position":"p"}"#), None);
    assert_eq!(decode("changes", r#"{"position":"p","changes":{}}"#), None);
    assert_eq!(decode("limited", r#"{"position":null}"#), None);
    assert_eq!(decode("limited", r#"{"position":true}"#), None);
    assert_eq!(decode("limited", r#"{"position":1.5}"#), None);
    assert_eq!(decode("limited", r#"{"position":"p"} x"#), None);
    let limited = decode("limited", r#"{"position":12,"newer":[]}"#).unwrap();
    assert_eq!(limited.position(), "12");
}

/// It goes back in a header, and a blank one would count as none.
#[test]
fn test_a_position_is_not_empty_and_holds_no_control_character() {
    for position in ["", " ", "\\t", "a\\r\\nX-Evil: 1", "a\\u0000", "a\\u007f", "\\u0085"] {
        for (event, rest) in
            [("ready", r#","fresh":true"#), ("changes", r#","changes":[]"#), ("limited", "")]
        {
            let data = format!(r#"{{"position":"{position}"{rest}}}"#);
            assert_eq!(SyncFrame::decode(event, &data), None, "{data}");
        }
    }
    let frame = SyncFrame::decode("limited", r#"{"position":"8125-4417"}"#).unwrap();
    assert_eq!(frame.position(), "8125-4417");
}
