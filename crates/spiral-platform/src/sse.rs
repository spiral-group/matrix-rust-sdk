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

//! The `text/event-stream` format, as the WHATWG specifies it.

/// The most bytes one event may take, its unfinished line included.
pub const MAX_EVENT_BYTES: usize = 1024 * 1024;

/// One dispatched event. `id:` and `retry:` are ignored: a frame's position is
/// in its data, and the waits are the client's own.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SseEvent {
    /// The event's type; `message` when the server named none.
    pub event: String,
    /// The `data:` lines, joined by line feeds.
    pub data: String,
}

/// An event longer than [`MAX_EVENT_BYTES`]. The stream can't be read further.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("a sync event is longer than {MAX_EVENT_BYTES} bytes")]
pub struct SseTooLong;

/// Turns the bytes of a stream into events, however the network cut them.
///
/// What is left when the body ends is an unfinished event, which is dropped
/// with the parser.
#[derive(Debug, Default)]
pub struct SseParser {
    line: Vec<u8>,
    event: String,
    data: Option<String>,
    /// The last line ended with a carriage return, whose line feed may be in
    /// the next chunk.
    skip_line_feed: bool,
    /// A line was read, so a byte order mark is content from here on.
    is_past_start: bool,
}

impl SseParser {
    /// A parser at the start of a stream.
    pub fn new() -> Self {
        Self::default()
    }

    /// Reads a chunk and appends the events it completes to `events`; those
    /// completed before an error are there too.
    pub fn push(&mut self, chunk: &[u8], events: &mut Vec<SseEvent>) -> Result<(), SseTooLong> {
        let mut rest = chunk;
        while !rest.is_empty() {
            if std::mem::take(&mut self.skip_line_feed)
                && let [b'\n', after @ ..] = rest
            {
                rest = after;
                continue;
            }
            let end = rest.iter().position(|byte| matches!(byte, b'\n' | b'\r'));
            let (text, after) = rest.split_at(end.unwrap_or(rest.len()));
            if self.held_bytes() + text.len() > MAX_EVENT_BYTES {
                return Err(SseTooLong);
            }
            self.line.extend_from_slice(text);
            let [terminator, after @ ..] = after else { break };
            self.skip_line_feed = *terminator == b'\r';
            rest = after;
            events.extend(self.end_line());
        }
        Ok(())
    }

    fn held_bytes(&self) -> usize {
        self.line.len() + self.event.len() + self.data.as_ref().map_or(0, String::len)
    }

    fn end_line(&mut self) -> Option<SseEvent> {
        let bytes = std::mem::take(&mut self.line);
        // A line ends at an ASCII byte, so no character is ever cut in two.
        let line = String::from_utf8_lossy(&bytes);
        let mut line = line.as_ref();
        if !std::mem::replace(&mut self.is_past_start, true) {
            line = line.strip_prefix('\u{feff}').unwrap_or(line);
        }

        if line.is_empty() {
            let event = std::mem::take(&mut self.event);
            let data = self.data.take()?;
            let event = if event.is_empty() { "message".to_owned() } else { event };
            return Some(SseEvent { event, data });
        }

        // A comment (the server's keepalive) is a line with an empty field
        // name.
        let (field, value) = line.split_once(':').unwrap_or((line, ""));
        let value = value.strip_prefix(' ').unwrap_or(value);
        match field {
            "event" => value.clone_into(&mut self.event),
            "data" => match &mut self.data {
                Some(data) => {
                    data.push('\n');
                    data.push_str(value);
                }
                None => self.data = Some(value.to_owned()),
            },
            _ => {}
        }
        None
    }
}
