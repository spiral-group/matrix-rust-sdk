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

//! The tree, the reader and the writer.

use std::{
    collections::{BTreeMap, btree_map::Entry},
    mem,
};

use crate::{MAX_DEPTH, MAX_SAFE_INTEGER, number::write_double};

/// An object's members, by name.
pub type Members = BTreeMap<String, Json>;

/// A JSON tree.
#[derive(Clone, Debug, PartialEq)]
pub enum Json {
    /// `null`.
    Null,
    /// `true` or `false`.
    Bool(bool),
    /// A number written without `.` or exponent, in its own digits. Only in a
    /// tree read with [`Numbers::AsWritten`].
    Integer(Box<str>),
    /// Always finite.
    Double(f64),
    /// A string.
    String(String),
    /// A list.
    Array(Vec<Json>),
    /// An object.
    Object(Members),
}

/// What an integer literal becomes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Numbers {
    /// [`Json::Integer`]: an event as it was received.
    AsWritten,
    /// [`Json::Double`]: a state, whose numbers are all doubles.
    Doubles,
}

/// How numbers are written out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Style {
    /// An integer literal in its own digits, a double as `%.17g`.
    Content,
    /// Every number a double, as `%.17g`.
    State,
    /// Like `State`, but reads back to the very same double: a negative zero
    /// is `-0.0`, because `-0` is an integer and integers have no such thing.
    Exact,
}

impl Json {
    /// Read one document. `None` if it is not JSON, nests deeper than
    /// [`MAX_DEPTH`], names a member twice in one object, or holds a
    /// number that is not finite as a double (D11).
    pub fn parse(text: &str, numbers: Numbers) -> Option<Self> {
        Reader { text, at: 0, numbers }.document()
    }

    /// The members of an object.
    pub fn as_object(&self) -> Option<&Members> {
        match self {
            Self::Object(members) => Some(members),
            _ => None,
        }
    }

    /// The items of a list.
    pub fn as_array(&self) -> Option<&[Self]> {
        match self {
            Self::Array(items) => Some(items),
            _ => None,
        }
    }

    /// The text of a string.
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(text) => Some(text),
            _ => None,
        }
    }

    /// The digits of an integer literal.
    pub fn as_integer(&self) -> Option<&str> {
        match self {
            Self::Integer(digits) => Some(digits),
            _ => None,
        }
    }

    /// A number as a double, whichever way it was read.
    pub fn as_double(&self) -> Option<f64> {
        match self {
            Self::Integer(digits) => integer_value(digits),
            Self::Double(value) => Some(*value),
            _ => None,
        }
    }

    /// The strings of a list that holds nothing else.
    pub fn as_strings(&self) -> Option<Vec<String>> {
        self.as_array()?.iter().map(|item| item.as_str().map(ToOwned::to_owned)).collect()
    }

    /// Whether every number here is an integer as Matrix's canonical JSON has
    /// them: a literal with no fraction and no exponent, not `-0`, within
    /// ±[`MAX_SAFE_INTEGER`] (the number rule, W9 § 6.8). Decided on the
    /// literal, as `serde_json` and ruma read one: `1.0` and `1e3` are not
    /// integers, whatever their value. Only a tree read with
    /// [`Numbers::AsWritten`] can say yes when it holds a number.
    pub fn holds_only_safe_integers(&self) -> bool {
        let mut open = vec![self];
        while let Some(value) = open.pop() {
            match value {
                Self::Integer(digits) if is_safe_integer(digits) => {}
                Self::Integer(_) | Self::Double(_) => return false,
                Self::Array(items) => open.extend(items),
                Self::Object(members) => open.extend(members.values()),
                Self::Null | Self::Bool(_) | Self::String(_) => {}
            }
        }
        true
    }

    /// Whether containers nest more than `limit` deep here.
    pub fn is_deeper_than(&self, limit: usize) -> bool {
        let mut open = vec![(self, 1)];
        while let Some((value, depth)) = open.pop() {
            let inside = match value {
                Self::Array(_) | Self::Object(_) if depth > limit => return true,
                Self::Array(items) => Children::Items(items.iter()),
                Self::Object(members) => Children::Members(members.values()),
                _ => continue,
            };
            open.extend(inside.map(|child| (child, depth + 1)));
        }
        false
    }

    /// Compact JSON as `JSONSerialization` writes it, with sorted keys.
    pub fn encode(&self, style: Style) -> String {
        let mut out = String::new();
        self.encode_into(style, &mut out);
        out
    }

    fn encode_into(&self, style: Style, out: &mut String) {
        let mut open: Vec<Open<'_>> = Vec::new();
        let mut next = Some(self);

        loop {
            if let Some(value) = next.take() {
                match value {
                    Self::Null => out.push_str("null"),
                    Self::Bool(true) => out.push_str("true"),
                    Self::Bool(false) => out.push_str("false"),
                    Self::Integer(digits) => write_integer(digits, style, out),
                    Self::Double(value) => write_number(*value, style, out),
                    Self::String(text) => write_string(text, out),
                    Self::Array(items) => {
                        out.push('[');
                        open.push(Open::Array(items.iter(), true));
                    }
                    Self::Object(members) => {
                        out.push('{');
                        open.push(Open::Object(members.iter(), true));
                    }
                }
            }

            let Some(container) = open.last_mut() else { return };
            match container {
                Open::Array(items, first) => match items.next() {
                    Some(item) => {
                        if !mem::replace(first, false) {
                            out.push(',');
                        }
                        next = Some(item);
                    }
                    None => {
                        out.push(']');
                        open.pop();
                    }
                },
                Open::Object(members, first) => match members.next() {
                    Some((name, value)) => {
                        if !mem::replace(first, false) {
                            out.push(',');
                        }
                        write_string(name, out);
                        out.push(':');
                        next = Some(value);
                    }
                    None => {
                        out.push('}');
                        open.pop();
                    }
                },
            }
        }
    }
}

enum Children<'a> {
    Items(std::slice::Iter<'a, Json>),
    Members(std::collections::btree_map::Values<'a, String, Json>),
}

impl<'a> Iterator for Children<'a> {
    type Item = &'a Json;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Items(items) => items.next(),
            Self::Members(members) => members.next(),
        }
    }
}

/// A container being written, and whether nothing of it has been yet.
enum Open<'a> {
    Array(std::slice::Iter<'a, Json>, bool),
    Object(std::collections::btree_map::Iter<'a, String, Json>, bool),
}

/// Whether an integer literal is one of the number rule's: not `-0`, and
/// within ±[`MAX_SAFE_INTEGER`].
fn is_safe_integer(digits: &str) -> bool {
    let magnitude = digits.strip_prefix('-').unwrap_or(digits);
    // Sixteen digits hold 2^53 - 1; JSON allows no leading zero.
    digits != "-0"
        && magnitude.len() <= 16
        && magnitude.parse::<u64>().is_ok_and(|magnitude| magnitude <= MAX_SAFE_INTEGER)
}

/// An integer literal as a double. `-0` is 0: an integer has no negative zero.
fn integer_value(digits: &str) -> Option<f64> {
    if digits == "-0" { Some(0.0) } else { digits.parse().ok() }
}

fn write_integer(digits: &str, style: Style, out: &mut String) {
    match (style, integer_value(digits)) {
        (Style::Content, _) | (_, None) => out.push_str(if digits == "-0" { "0" } else { digits }),
        (_, Some(value)) => write_double(value, out),
    }
}

fn write_number(value: f64, style: Style, out: &mut String) {
    write_double(value, out);
    if style == Style::Exact && value == 0.0 && value.is_sign_negative() {
        out.push_str(".0");
    }
}

fn write_string(text: &str, out: &mut String) {
    const HEX: &[u8; 16] = b"0123456789abcdef";

    out.push('"');
    let mut rest = text;
    while let Some(at) = rest.bytes().position(|byte| byte < 0x20 || b"\"\\/".contains(&byte)) {
        // Both indices sit on an ASCII byte, so neither split can fail.
        let (plain, special) = rest.split_at_checked(at).unwrap_or((rest, ""));
        out.push_str(plain);
        let mut characters = special.chars();
        match characters.next() {
            Some('\u{8}') => out.push_str("\\b"),
            Some('\t') => out.push_str("\\t"),
            Some('\n') => out.push_str("\\n"),
            Some('\u{c}') => out.push_str("\\f"),
            Some('\r') => out.push_str("\\r"),
            Some(control) if control < ' ' => {
                let code = control as usize;
                out.push_str("\\u00");
                for digit in [code >> 4, code & 0xf] {
                    out.push(HEX.get(digit).copied().map_or('0', char::from));
                }
            }
            Some(escaped) => {
                out.push('\\');
                out.push(escaped);
            }
            None => {}
        }
        rest = characters.as_str();
    }
    out.push_str(rest);
    out.push('"');
}

/// A container being read.
enum Frame {
    Array(Vec<Json>),
    /// The members so far and the name the next value belongs to.
    Object(Members, String),
}

/// What a finished value leads to.
enum Step {
    /// Another value of the same container follows.
    Value,
    /// The container is finished and is itself a value.
    Closed(Json),
}

struct Reader<'a> {
    text: &'a str,
    at: usize,
    numbers: Numbers,
}

impl Reader<'_> {
    fn document(mut self) -> Option<Json> {
        let mut open: Vec<Frame> = Vec::new();

        loop {
            self.skip_space();
            let mut value = match self.peek()? {
                b'[' => {
                    self.at += 1;
                    self.skip_space();
                    if self.eat(b']') {
                        // Counts as a level, like any other list.
                        (open.len() < MAX_DEPTH).then_some(Json::Array(Vec::new()))?
                    } else {
                        (open.len() < MAX_DEPTH).then_some(())?;
                        open.push(Frame::Array(Vec::new()));
                        continue;
                    }
                }
                b'{' => {
                    self.at += 1;
                    self.skip_space();
                    (open.len() < MAX_DEPTH).then_some(())?;
                    if self.eat(b'}') {
                        Json::Object(Members::new())
                    } else {
                        let name = self.name()?;
                        open.push(Frame::Object(Members::new(), name));
                        continue;
                    }
                }
                _ => self.scalar()?,
            };

            // Close every container this value ends.
            loop {
                self.skip_space();
                let Some(frame) = open.pop() else {
                    return (self.at == self.text.len()).then_some(value);
                };
                match self.add(frame, value, &mut open)? {
                    Step::Value => break,
                    Step::Closed(container) => value = container,
                }
            }
        }
    }

    /// Put `value` into `frame` and read what follows it.
    fn add(&mut self, frame: Frame, value: Json, open: &mut Vec<Frame>) -> Option<Step> {
        match frame {
            Frame::Array(mut items) => {
                items.push(value);
                if self.eat(b',') {
                    open.push(Frame::Array(items));
                    Some(Step::Value)
                } else {
                    self.eat(b']').then_some(Step::Closed(Json::Array(items)))
                }
            }
            Frame::Object(mut members, name) => {
                match members.entry(name) {
                    Entry::Vacant(entry) => entry.insert(value),
                    Entry::Occupied(_) => return None,
                };
                if self.eat(b',') {
                    self.skip_space();
                    let name = self.name()?;
                    open.push(Frame::Object(members, name));
                    Some(Step::Value)
                } else {
                    self.eat(b'}').then_some(Step::Closed(Json::Object(members)))
                }
            }
        }
    }

    /// A member's name and its colon.
    fn name(&mut self) -> Option<String> {
        let name = self.string()?;
        self.skip_space();
        self.eat(b':').then_some(name)
    }

    fn scalar(&mut self) -> Option<Json> {
        match self.peek()? {
            b'"' => self.string().map(Json::String),
            b't' => self.word("true").then_some(Json::Bool(true)),
            b'f' => self.word("false").then_some(Json::Bool(false)),
            b'n' => self.word("null").then_some(Json::Null),
            _ => self.number(),
        }
    }

    fn number(&mut self) -> Option<Json> {
        let start = self.at;
        self.eat(b'-');
        if !self.eat(b'0') {
            self.digits()?;
        }
        let mut is_integer = true;
        if self.eat(b'.') {
            is_integer = false;
            self.digits()?;
        }
        if self.eat(b'e') || self.eat(b'E') {
            is_integer = false;
            let _ = self.eat(b'+') || self.eat(b'-');
            self.digits()?;
        }

        let literal = self.text.get(start..self.at)?;
        let value = if is_integer { integer_value(literal)? } else { literal.parse().ok()? };
        // D11, for integers too: Foundation reads `-1e400` as minus infinity
        // and then cannot write it, so the event is refused instead of carried.
        // A literal of any length is read in time linear in its length.
        if !value.is_finite() {
            return None;
        }
        Some(if is_integer && self.numbers == Numbers::AsWritten {
            Json::Integer(literal.into())
        } else {
            Json::Double(value)
        })
    }

    /// At least one digit.
    fn digits(&mut self) -> Option<()> {
        let start = self.at;
        while self.peek().is_some_and(|byte| byte.is_ascii_digit()) {
            self.at += 1;
        }
        (self.at > start).then_some(())
    }

    fn string(&mut self) -> Option<String> {
        self.eat(b'"').then_some(())?;
        let mut out = String::new();
        loop {
            let rest = self.text.get(self.at..)?;
            let plain =
                rest.bytes().position(|byte| byte < 0x20 || matches!(byte, b'"' | b'\\'))?;
            out.push_str(rest.get(..plain)?);
            self.at += plain;
            if self.eat(b'"') {
                return Some(out);
            }
            self.eat(b'\\').then_some(())?;
            out.push(self.escaped()?);
        }
    }

    fn escaped(&mut self) -> Option<char> {
        let escape = self.peek()?;
        self.at += 1;
        Some(match escape {
            b'"' | b'\\' | b'/' => char::from(escape),
            b'b' => '\u{8}',
            b'f' => '\u{c}',
            b'n' => '\n',
            b'r' => '\r',
            b't' => '\t',
            b'u' => {
                let first = self.hex()?;
                if (0xd800..0xdc00).contains(&first) {
                    (self.eat(b'\\') && self.eat(b'u')).then_some(())?;
                    let second = self.hex()?;
                    (0xdc00..0xe000).contains(&second).then_some(())?;
                    char::from_u32(0x1_0000 + ((first - 0xd800) << 10) + (second - 0xdc00))?
                } else {
                    // Refuses a low surrogate on its own.
                    char::from_u32(first)?
                }
            }
            _ => return None,
        })
    }

    fn hex(&mut self) -> Option<u32> {
        let digits = self.text.get(self.at..self.at.checked_add(4)?)?;
        digits.bytes().all(|byte| byte.is_ascii_hexdigit()).then_some(())?;
        self.at += 4;
        u32::from_str_radix(digits, 16).ok()
    }

    fn word(&mut self, word: &str) -> bool {
        let found = self
            .text
            .as_bytes()
            .get(self.at..)
            .is_some_and(|rest| rest.starts_with(word.as_bytes()));
        if found {
            self.at += word.len();
        }
        found
    }

    fn skip_space(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.at += 1;
        }
    }

    fn eat(&mut self, byte: u8) -> bool {
        let found = self.peek() == Some(byte);
        if found {
            self.at += 1;
        }
        found
    }

    fn peek(&self) -> Option<u8> {
        self.text.as_bytes().get(self.at).copied()
    }
}

#[cfg(test)]
mod tests {
    use super::{Json, Numbers, Style};

    fn content(text: &str) -> Option<String> {
        Json::parse(text, Numbers::AsWritten).map(|json| json.encode(Style::Content))
    }

    #[test]
    fn integers_keep_their_digits_and_doubles_do_not() {
        assert_eq!(
            content(r#"[12345678901234567890123,-0,1.0,1e2,-0.0]"#).as_deref(),
            Some("[12345678901234567890123,0,1,100,-0]")
        );
    }

    #[test]
    fn a_member_named_twice_is_refused_however_it_is_spelled() {
        assert_eq!(content(r#"{"a":1,"a":2}"#), None);
        assert_eq!(content(r#"[{"b":{"a":1,"a":1}}]"#), None);
        assert!(content(r#"{"a":{"a":1},"b":{"a":1}}"#).is_some());
    }

    #[test]
    fn a_number_past_a_double_is_refused() {
        for literal in ["1e400", "-1e400", "1e309"] {
            assert_eq!(content(literal), None, "{literal}");
        }
        assert_eq!(content(&"9".repeat(400)), None);
        assert_eq!(content("1e-400").as_deref(), Some("0"));
    }

    #[test]
    fn a_long_number_literal_is_read_while_a_double_holds_it() {
        assert!(content(&"9".repeat(300)).is_some());
        assert!(content(&format!("-{}", "9".repeat(308))).is_some());
        assert!(content(&format!("-{}", "9".repeat(309))).is_none());
        assert!(content(&format!("0.{}", "1".repeat(1000))).is_some());
        assert!(content(&format!("1e{}1", "0".repeat(1000))).is_some());
    }

    fn safe(text: &str) -> bool {
        Json::parse(text, Numbers::AsWritten).is_some_and(|json| json.holds_only_safe_integers())
    }

    #[test]
    fn only_integer_literals_within_two_to_the_fifty_three_pass_the_number_rule() {
        for text in ["0", "1", "-1", "9007199254740991", "-9007199254740991", r#"{"a":[1,"1.5"]}"#]
        {
            assert!(safe(text), "{text}");
        }
        for text in [
            "1.0",
            "1e3",
            "1E2",
            "-0",
            "0.5",
            "9007199254740992",
            "-9007199254740992",
            "10000000000000000",
            "1e300",
            r#"{"a":[{"b":[1.5]}]}"#,
        ] {
            assert!(!safe(text), "{text}");
        }
    }

    #[test]
    fn a_tree_of_doubles_never_passes_the_number_rule() {
        let doubles = Json::parse("[1]", Numbers::Doubles).unwrap();
        assert!(!doubles.holds_only_safe_integers());
    }

    #[test]
    fn half_a_surrogate_pair_is_refused() {
        for text in [r#""\ud83d""#, r#""\ude00""#, r#""\ud83dx""#, r#""\ud83d\ud83d""#] {
            assert_eq!(content(text), None, "{text}");
        }
        assert_eq!(content(r#""😀""#).as_deref(), Some("\"\u{1f600}\""));
    }

    #[test]
    fn the_exact_style_reads_back_to_the_same_double() {
        let zero = Json::Double(-0.0).encode(Style::Exact);
        let Some(Json::Double(value)) = Json::parse(&zero, Numbers::Doubles) else {
            panic!("{zero}")
        };
        assert!(value == 0.0 && value.is_sign_negative());
    }

    #[test]
    fn depth_counts_containers() {
        let nested = |depth: usize| {
            Json::parse(&format!("{}1{}", "[".repeat(depth), "]".repeat(depth)), Numbers::Doubles)
        };
        assert!(!nested(32).unwrap().is_deeper_than(32));
        assert!(nested(33).unwrap().is_deeper_than(32));
        assert!(nested(127).is_some());
        assert!(nested(128).is_none());
    }
}
