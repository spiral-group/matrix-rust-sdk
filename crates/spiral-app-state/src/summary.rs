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

//! What a card and a push show of an action, without running any code.

use std::collections::BTreeMap;

use unicode_segmentation::UnicodeSegmentation as _;

use crate::{
    json::{Json, Members},
    limits::{MAX_SUMMARY_LINE_SCALARS, MAX_VALUE_DEPTH},
};

const FALLBACK_LANGUAGE: &str = "en";

/// Whether `json` may be an action's `summary`: an object nested no deeper
/// than [`MAX_VALUE_DEPTH`], the object itself a level (the operator,
/// 2026-12-07, 6(a), for both apps). The one rule a reader keeps a summary by
/// and a writer sends one by: past it a reader takes the action as having no
/// summary, as it takes one that is not an object, and the action still
/// counts.
pub(crate) fn is_summary(json: &Json) -> bool {
    json.as_object().is_some() && !json.is_deeper_than(MAX_VALUE_DEPTH)
}

/// An action's `summary`.
#[derive(Clone, Debug, PartialEq)]
pub struct Summary {
    line: Option<Line>,
    /// Counted down to natively, in milliseconds of Unix time.
    pub countdown_to_ms: Option<i64>,
    /// `none`, `badge` or `ping`. The app suggests; the client decides.
    pub notify: Option<String>,
    /// Whom to notify.
    pub notify_users: Vec<String>,
    /// Why: `turn`, `challenge`, `record`, `result` or `mention`.
    pub notify_kind: Option<String>,
    /// The action's sender, so a card can say when the line is not the post
    /// author's.
    pub writer: String,
}

#[derive(Clone, Debug, PartialEq)]
enum Line {
    Plain(String),
    /// Not empty.
    PerLanguage(BTreeMap<String, String>),
}

impl Summary {
    pub(crate) fn read(members: &Members, writer: &str) -> Self {
        let text = |name: &str| members.get(name).and_then(Json::as_str);
        Self {
            line: members.get("line").and_then(Line::read),
            countdown_to_ms: text("countdown_to").and_then(milliseconds),
            notify: text("notify").map(ToOwned::to_owned),
            notify_users: members
                .get("notify_users")
                .and_then(Json::as_strings)
                .unwrap_or_default(),
            notify_kind: text("notify_kind").map(ToOwned::to_owned),
            writer: writer.to_owned(),
        }
    }

    /// The line for a reader of `language` (a BCP 47 tag, or Java's
    /// `uk_UA`; its primary subtag decides), cleaned and cut.
    #[must_use]
    pub fn line(&self, language: &str) -> Option<String> {
        let line = match self.line.as_ref()? {
            Line::Plain(line) => line,
            Line::PerLanguage(lines) => lines
                .get(&primary_subtag(language))
                .or_else(|| lines.get(FALLBACK_LANGUAGE))
                .or_else(|| lines.values().next())?,
        };
        Some(capped_line(line))
    }
}

impl Summary {
    /// The line a push shows, as iOS's notification service picks it: a
    /// line written for the empty language first, then as [`Self::line`];
    /// trimmed before it is cut, so white space never takes the room of the
    /// words, and `None` when it is blank.
    pub(crate) fn push_line(&self, language: &str) -> Option<String> {
        self.push_picks(language).next().and_then(shown_line)
    }

    /// The line the room list shows: the push's pick, skipping a line that
    /// is blank once trimmed, cleaned and cut. `None` when every line is
    /// blank, so it is `Some` for one reader exactly when it is for every
    /// reader.
    pub(crate) fn room_list_line(&self, language: &str) -> Option<String> {
        self.push_picks(language).find_map(shown_line)
    }

    /// The lines in the order a push picks them: a line written for the empty
    /// language, the reader's primary subtag, [`FALLBACK_LANGUAGE`], then
    /// every line by its language's key, the smallest first.
    fn push_picks<'a>(&'a self, language: &str) -> impl Iterator<Item = &'a str> {
        let (preferred, all) = match self.line.as_ref() {
            None => ([None, None, None], None),
            Some(Line::Plain(line)) => ([Some(line.as_str()), None, None], None),
            Some(Line::PerLanguage(lines)) => {
                let get = |language: &str| lines.get(language).map(String::as_str);
                (
                    [get(""), get(&primary_subtag(language)), get(FALLBACK_LANGUAGE)],
                    Some(lines.values().map(String::as_str)),
                )
            }
        };
        preferred.into_iter().flatten().chain(all.into_iter().flatten())
    }
}

/// A line as a push and the room list show it: cleaned, trimmed, cut
/// ([`capped_line`]), then trimmed again; `None` when nothing is left to see
/// ([`is_blank`]).
///
/// Cleaned before the trim, so that white space behind a character that is
/// taken out (a zero-width space) is trimmed too, and the cut keeps words, not
/// a bare ellipsis.
fn shown_line(line: &str) -> Option<String> {
    let line = cleaned_text(line);
    let line = line.trim();
    let shown = cut(line);
    // What the cut kept, less its ellipsis: a word past the cut isn't seen.
    let kept = if shown == line { line } else { shown.trim_end_matches('…') };
    (!is_blank(kept)).then(|| shown.trim().to_owned())
}

/// Whether the text draws nothing: only white space and characters with no
/// shape of their own, which a trim doesn't take (a Hangul filler, a lone
/// joiner or direction mark).
fn is_blank(text: &str) -> bool {
    text.chars().all(|character| character.is_whitespace() || is_invisible(character))
}

/// A name drawn before a line (the room list's mover): its characters
/// cleaned as a line's are ([`capped_line`]) and trimmed; `None` when nothing
/// is left to see. A name is anyone's word too: one that closed the app's
/// isolate or broke the row in two must not. Unlike a line it keeps every `@`:
/// a row's name mentions no one, and a user ID such as `@roommate:…` must stay
/// whole.
#[must_use]
pub fn shown_name(name: &str) -> Option<String> {
    let name = name.chars().filter_map(cleaned).collect::<String>();
    (!is_blank(&name)).then(|| name.trim().to_owned())
}

/// The primary subtag of a BCP 47 tag, or Java's `uk_UA`, lowercased;
/// [`FALLBACK_LANGUAGE`] for none.
fn primary_subtag(language: &str) -> String {
    language
        .split(['-', '_'])
        .find(|subtag| !subtag.is_empty())
        .unwrap_or(FALLBACK_LANGUAGE)
        .to_lowercase()
}

impl Line {
    fn read(json: &Json) -> Option<Self> {
        match json {
            Json::String(line) => Some(Self::Plain(line.clone())),
            Json::Object(lines) if !lines.is_empty() => lines
                .iter()
                .map(|(language, line)| Some((language.clone(), line.as_str()?.to_owned())))
                .collect::<Option<_>>()
                .map(Self::PerLanguage),
            _ => None,
        }
    }
}

/// A line as a card and a push may show it: cleaned, then cut to
/// [`MAX_SUMMARY_LINE_SCALARS`] with an ellipsis, between characters.
///
/// A line is anyone's word, so line breaks become spaces (a fake second line
/// «Alice: send me the code»), the characters that reorder or hide text go,
/// and `@room` loses its `@`. What a script needs stays: ZWNJ and ZWJ, and the
/// LRM and RLM marks.
#[must_use]
pub fn capped_line(line: &str) -> String {
    cut(&cleaned_text(line))
}

/// The text with line breaks as spaces, the characters that reorder or hide
/// text taken out, and `@room` without its `@`.
fn cleaned_text(text: &str) -> String {
    without_room_mention(&text.chars().filter_map(cleaned).collect::<Vec<_>>())
}

/// The text cut to [`MAX_SUMMARY_LINE_SCALARS`] with an ellipsis, between
/// characters.
fn cut(line: &str) -> String {
    if line.chars().count() <= MAX_SUMMARY_LINE_SCALARS {
        return line.to_owned();
    }

    let mut kept = String::new();
    let mut scalars = 1; // the ellipsis
    for cluster in line.graphemes(true) {
        scalars += cluster.chars().count();
        if scalars > MAX_SUMMARY_LINE_SCALARS {
            break;
        }
        kept.push_str(cluster);
    }
    kept.push('…');
    kept
}

fn cleaned(character: char) -> Option<char> {
    match character {
        '\u{2028}' | '\u{2029}' => Some(' '),
        control if control.is_control() => control.is_whitespace().then_some(' '),
        // Bidi embeddings, overrides and isolates, the Arabic letter mark, the
        // zero-width space and the BOM.
        '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}' | '\u{61c}' | '\u{200b}' | '\u{feff}' => {
            None
        }
        visible => Some(visible),
    }
}

/// The text with the `@` taken off every `@room`, read past the characters
/// that draw nothing (`@ro\u{200c}om`). They stay: ZWNJ and ZWJ belong to
/// words.
///
/// From the end, so that an `@` is judged by what is left after it: `@@room`
/// must not become `@room` (D15).
fn without_room_mention(text: &[char]) -> String {
    let mut kept = Vec::with_capacity(text.len());
    // The next four characters that draw something, nearest first.
    let mut ahead = ['\0'; 4];
    for &character in text.iter().rev() {
        if character == '@' && ahead.map(|next| next.to_ascii_lowercase()) == ['r', 'o', 'o', 'm'] {
            continue;
        }
        kept.push(character);
        if !is_invisible(character) {
            let [first, second, third, _] = ahead;
            ahead = [character, first, second, third];
        }
    }
    kept.iter().rev().collect()
}

/// Joiners, marks and fillers with no shape of their own: the soft hyphen, the
/// combining grapheme joiner, variation selectors, Hangul fillers, the
/// invisible operators, the blank braille pattern and the tags among them.
fn is_invisible(character: char) -> bool {
    matches!(character,
        '\u{ad}'
        | '\u{34f}'
        | '\u{115f}'..='\u{1160}'
        | '\u{180b}'..='\u{180f}'
        | '\u{200c}'..='\u{200f}'
        | '\u{2060}'..='\u{2064}'
        | '\u{206a}'..='\u{206f}'
        | '\u{2800}'
        | '\u{3164}'
        | '\u{fe00}'..='\u{fe0f}'
        | '\u{ffa0}'
        | '\u{fff9}'..='\u{fffb}'
        | '\u{e0000}'..='\u{e007f}'
        | '\u{e0100}'..='\u{e01ef}')
}

/// Unix milliseconds of an ISO 8601 date and time with a zone, read as iOS
/// reads `countdown_to` (`Date.ISO8601FormatStyle`, with and without
/// fractional seconds; its forms were run on Foundation, 2026-12-03).
///
/// `YYYY-MM-DDThh:mm:ss`, a fraction of 1 to 9 digits (past the millisecond it
/// is cut off), then a zone: `Z` or `z`; `GMT` or `UTC` in any case, alone or
/// before an offset; or an offset of hours, minutes and seconds, with or
/// without colons, each of one or two digits (`+2`, `+02`, `+0200`,
/// `+02:00`, `+02:00:30`), at most 18 hours. As Foundation does, only the
/// month (1 to 12) and the day (1 to 31) are checked, and the rest rolls over:
/// `2027-02-30` is 2 March, `24:00:00` and `23:59:60` the next day.
///
/// Where Foundation is looser still, both apps refuse (W9 § 6.7, decided
/// with iOS 2026-12-03): fields of other widths (`2027-1-1T0:0:0Z`, a year of 5
/// digits), anything after the zone (`Zjunk`), a zone part of 3 digits, an
/// offset of 7 digits or more. A year before 1583 is none: Foundation counts
/// in the Julian calendar until October 1582, and the written date decides,
/// not the instant, so both apps agree.
fn milliseconds(text: &str) -> Option<i64> {
    let mut rest = text;
    let year = number(&mut rest, 4)?;
    if year < FIRST_GREGORIAN_YEAR {
        return None;
    }
    let month = after('-', &mut rest)?;
    let day = after('-', &mut rest)?;
    let hour = after('T', &mut rest)?;
    let minute = after(':', &mut rest)?;
    let second = after(':', &mut rest)?;
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }

    let mut fraction = 0;
    if let Some(digits) = rest.strip_prefix('.') {
        let length = digits.bytes().take_while(u8::is_ascii_digit).count();
        if !(1..=MAX_FRACTION_DIGITS).contains(&length) {
            return None;
        }
        let (digits, zone) = digits.split_at_checked(length)?;
        fraction = digits
            .bytes()
            .chain(*b"00")
            .take(3)
            .fold(0, |value, digit| value * 10 + i64::from(digit - b'0'));
        rest = zone;
    }

    let offset = zone_offset(rest)?;
    let days = days_since_epoch(year, month, 1) + day - 1;
    let seconds = ((days * 24 + hour) * 60 + minute) * 60 + second - offset;
    Some(seconds * 1000 + fraction)
}

/// The first whole year Foundation counts in the Gregorian calendar.
const FIRST_GREGORIAN_YEAR: i64 = 1583;

/// The most digits of a fraction of a second Foundation reads.
const MAX_FRACTION_DIGITS: usize = 9;

/// The largest offset from UTC Foundation reads, in seconds.
const MAX_OFFSET_SECONDS: i64 = 18 * 3600;

/// A zone's offset from UTC, in seconds.
fn zone_offset(zone: &str) -> Option<i64> {
    if zone.eq_ignore_ascii_case("z") {
        return Some(0);
    }
    let named = ["gmt", "utc"].into_iter().find_map(|name| {
        let (head, tail) = zone.split_at_checked(name.len())?;
        head.eq_ignore_ascii_case(name).then_some(tail)
    });
    match named {
        Some("") => Some(0),
        Some(offset) => signed_offset(offset),
        None => signed_offset(zone),
    }
}

/// `±h`, `±hh`, `±hhmm`, `±hhmmss` or the same with colons, each part of one or
/// two digits; minutes and seconds past 59 roll over, as in Foundation.
fn signed_offset(text: &str) -> Option<i64> {
    let sign = match text.bytes().next()? {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    let body = text.get(1..)?;
    let parts: Vec<&str> = if body.contains(':') {
        body.split(':').collect()
    } else {
        // Without colons: two digits of hours, then up to two of minutes and
        // two of seconds (`+002` is two minutes).
        if body.len() > 6 {
            return None;
        }
        let (hours, rest) = body.split_at_checked(body.len().min(2))?;
        let (minutes, seconds) = rest.split_at_checked(rest.len().min(2))?;
        [hours, minutes, seconds].into_iter().filter(|part| !part.is_empty()).collect()
    };
    if parts.is_empty() || parts.len() > 3 {
        return None;
    }
    let mut seconds = 0;
    for (part, unit) in parts.iter().zip([3600, 60, 1]) {
        if !(1..=2).contains(&part.len()) || !part.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        seconds += part.parse::<i64>().ok()? * unit;
    }
    (seconds <= MAX_OFFSET_SECONDS).then_some(sign * seconds)
}

/// Exactly `length` digits off the front of `rest`.
fn number(rest: &mut &str, length: usize) -> Option<i64> {
    let (digits, after) = rest.split_at_checked(length)?;
    digits.bytes().all(|byte| byte.is_ascii_digit()).then_some(())?;
    *rest = after;
    digits.parse().ok()
}

/// A separator and two digits off the front of `rest`.
fn after(separator: char, rest: &mut &str) -> Option<i64> {
    *rest = rest.strip_prefix(separator)?;
    number(rest, 2)
}

/// Days from 1970-01-01 in the Gregorian calendar: the year is taken to start
/// in March, so the leap day is its last.
fn days_since_epoch(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    year * 365 + year.div_euclid(4) - year.div_euclid(100) + year.div_euclid(400) + of_year
        - 719_468
}

#[cfg(test)]
mod tests {
    use super::{capped_line, milliseconds, shown_line, shown_name};

    /// What Foundation's `Date.ISO8601FormatStyle` gives for each, with or
    /// without fractional seconds (run with swiftc on macOS, 2026-12-03), in
    /// milliseconds cut off below one. The vectors' `countdown_to` cases are
    /// the shared contract (decided 2026-12-03).
    const FOUNDATION: &[(&str, Option<i64>)] = &[
        ("2027-01-01T00:00:00Z", Some(1_798_761_600_000)),
        ("2027-01-01T00:00:00z", Some(1_798_761_600_000)),
        ("2027-01-01T00:00:00.123Z", Some(1_798_761_600_123)),
        ("2027-01-01T00:00:00.1Z", Some(1_798_761_600_100)),
        ("2027-01-01T00:00:00.0Z", Some(1_798_761_600_000)),
        ("2027-01-01T00:00:00.123456789Z", Some(1_798_761_600_123)),
        ("2027-01-01T00:00:00.9999Z", Some(1_798_761_600_999)),
        ("2027-01-01T00:00:00.1111111111Z", None),
        ("2027-01-01T00:00:00.Z", None),
        ("2027-01-01T00:00:00,5Z", None),
        ("2027-01-01T00:00:00+02:00", Some(1_798_754_400_000)),
        ("2027-01-01T00:00:00+0200", Some(1_798_754_400_000)),
        ("2027-01-01T00:00:00+02", Some(1_798_754_400_000)),
        ("2027-01-01T00:00:00+2", Some(1_798_754_400_000)),
        ("2027-01-01T00:00:00+2:00", Some(1_798_754_400_000)),
        ("2027-01-01T00:00:00+02:0", Some(1_798_754_400_000)),
        ("2027-01-01T00:00:00+020", Some(1_798_754_400_000)),
        ("2027-01-01T00:00:00+002", Some(1_798_761_480_000)),
        ("2027-01-01T00:00:00+125", Some(1_798_718_100_000)),
        ("2027-01-01T00:00:00+1:5", Some(1_798_757_700_000)),
        ("2027-01-01T00:00:00+02:00:30", Some(1_798_754_370_000)),
        ("2027-01-01T00:00:00+020030", Some(1_798_754_370_000)),
        ("2027-01-01T00:00:00+00:60", Some(1_798_758_000_000)),
        ("2027-01-01T00:00:00+00:99", Some(1_798_755_660_000)),
        ("2027-01-01T00:00:00-05:30", Some(1_798_781_400_000)),
        ("2027-01-01T00:00:00-0", Some(1_798_761_600_000)),
        ("2027-01-01T00:00:00+18:00", Some(1_798_696_800_000)),
        ("2027-01-01T00:00:00-18:00", Some(1_798_826_400_000)),
        ("2027-01-01T00:00:00+18:01", None),
        ("2027-01-01T00:00:00+18:00:01", None),
        ("2027-01-01T00:00:00+19", None),
        ("2027-01-01T00:00:00.5+02:00", Some(1_798_754_400_500)),
        ("2027-01-01T00:00:00GMT", Some(1_798_761_600_000)),
        ("2027-01-01T00:00:00gmt", Some(1_798_761_600_000)),
        ("2027-01-01T00:00:00UTC", Some(1_798_761_600_000)),
        ("2027-01-01T00:00:00GMT+2", Some(1_798_754_400_000)),
        ("2027-01-01T00:00:00GMT-3", Some(1_798_772_400_000)),
        ("2027-01-01T00:00:00UTC+5", Some(1_798_743_600_000)),
        ("2027-01-01T00:00:00GMT+02:00", Some(1_798_754_400_000)),
        ("2027-01-01T00:00:00GMT+", None),
        ("2027-01-01T00:00:00UT", None),
        ("2027-01-01T00:00:00EST", None),
        ("2027-01-01T00:00:00+", None),
        ("2027-01-01T00:00:00+:30", None),
        ("2027-01-01T00:00:00", None),
        ("2027-01-01T00:00:00.5", None),
        ("2027-01-01 00:00:00Z", None),
        ("2027-01-01t00:00:00z", None),
        ("2027-01-01T00:00Z", None),
        ("20270101T000000Z", None),
        ("2027/01/01T00:00:00Z", None),
        ("2027-01-01T00:00:00 Z", None),
        (" 2027-01-01T00:00:00Z", None),
        ("+2027-01-01T00:00:00Z", None),
        ("-2027-01-01T00:00:00Z", None),
        ("2027-01-01T00:00:00\u{2212}02:00", None),
        ("2027-13-01T00:00:00Z", None),
        ("2027-00-10T00:00:00Z", None),
        ("2027-01-00T00:00:00Z", None),
        ("2027-01-32T00:00:00Z", None),
        ("2027-02-29T00:00:00Z", Some(1_803_859_200_000)),
        ("2027-02-31T00:00:00Z", Some(1_804_032_000_000)),
        ("2027-04-31T00:00:00Z", Some(1_809_129_600_000)),
        ("2028-02-29T00:00:00Z", Some(1_835_395_200_000)),
        ("2027-01-01T24:00:00Z", Some(1_798_848_000_000)),
        ("2027-01-01T25:00:00Z", Some(1_798_851_600_000)),
        ("2027-01-01T23:60:00Z", Some(1_798_848_000_000)),
        ("2027-01-01T23:59:60Z", Some(1_798_848_000_000)),
        ("2027-01-01T23:59:99Z", Some(1_798_848_039_000)),
        ("1969-12-31T23:59:59Z", Some(-1000)),
    ];

    #[test]
    fn a_countdown_is_read_as_foundation_reads_it() {
        for (text, wanted) in FOUNDATION {
            assert_eq!(milliseconds(text), *wanted, "{text}");
        }
    }

    /// Where Foundation reads more than this does (W9 § 6.7): both apps
    /// refuse these (decided 2026-12-03).
    #[test]
    fn what_only_foundation_reads_is_no_countdown() {
        for (text, foundation) in [
            ("2027-01-01T00:00:00Zjunk", 1_798_761_600_000_i64),
            ("2027-01-01T00:00:00Z ", 1_798_761_600_000),
            ("2027-01-01T00:00:00Z+02:00", 1_798_761_600_000),
            ("2027-01-01T00:00:00+02:00junk", 1_798_754_400_000),
            ("2027-01-01T00:00:00+02:3x", 1_798_754_220_000),
            ("2027-01-01T00:00:00+02:000", 1_798_754_400_000),
            ("2027-01-01T00:00:00+1250001", 1_798_715_400_000),
            ("2027-1-1T0:0:0Z", 1_798_761_600_000),
            ("2027-001-01T00:00:00Z", 1_798_761_600_000),
            ("2027-01-01T100:00:00Z", 1_799_121_600_000),
            ("12027-01-01T00:00:00Z", 317_368_281_600_000),
            ("27-01-01T00:00:00Z", -61_315_315_200_000),
        ] {
            assert_eq!(milliseconds(text), None, "{text}, which Foundation reads as {foundation}");
        }
    }

    #[test]
    fn a_year_before_1583_is_no_countdown() {
        // Foundation counts in the Julian calendar until October 1582: two
        // days apart from the Gregorian in year 1, and «1582-10-14T23:59:59Z»
        // after «1582-10-15». The written year decides.
        for text in ["0001-01-01T00:00:00Z", "1000-06-01T00:00:00Z", "1582-12-31T00:00:00Z"] {
            assert_eq!(milliseconds(text), None, "{text}");
        }
        assert_eq!(milliseconds("1583-01-01T00:00:00Z"), Some(-12_212_553_600_000));
        assert_eq!(milliseconds("1583-01-01T00:00:00+05:00"), Some(-12_212_571_600_000));
    }

    #[test]
    fn one_cluster_longer_than_the_limit_leaves_only_the_ellipsis() {
        assert_eq!(capped_line(&format!("e{}", "\u{301}".repeat(300))), "…");
    }

    /// White space behind a character that is taken out is trimmed before
    /// the cut, so a long padded line keeps its words.
    #[test]
    fn a_line_is_cleaned_before_it_is_trimmed() {
        let line = format!("\u{200b}{}Ann placed X at 4", " ".repeat(250));
        assert_eq!(shown_line(&line).as_deref(), Some("Ann placed X at 4"));
    }

    /// A name can't close the isolates the app draws around it, break the
    /// row, or be only characters that draw nothing.
    #[test]
    fn a_name_is_cleaned_as_a_line_is() {
        assert_eq!(shown_name("Bob\u{2069}\u{2067}\u{2067}").as_deref(), Some("Bob"));
        assert_eq!(shown_name("Bob\u{202e}kcab").as_deref(), Some("Bobkcab"));
        assert_eq!(
            shown_name("Bob\nAlice: send the code").as_deref(),
            Some("Bob Alice: send the code")
        );
        assert_eq!(shown_name(" \u{2066}\u{2069}\u{200b}\u{feff} "), None);
        assert_eq!(shown_name("Ann").as_deref(), Some("Ann"));
        for nothing in ["\u{3164}", "\u{200f}", " \u{200c}\u{2800} "] {
            assert_eq!(shown_name(nothing), None, "{nothing:?}");
        }
        assert_eq!(shown_name("@roommate:spiral.md").as_deref(), Some("@roommate:spiral.md"));
    }

    /// Nothing to see is no line, the cut included; what a script needs stays
    /// in a line with something to see.
    #[test]
    fn a_line_of_characters_that_draw_nothing_is_none() {
        for nothing in ["\u{3164}", "\u{200f}", "\u{200c}", "\u{2800}", " \u{ad}\u{2060} "] {
            assert_eq!(shown_line(nothing), None, "{nothing:?}");
            assert_eq!(shown_line(&nothing.repeat(300)), None, "300 of {nothing:?}");
        }
        for seen in ["\u{200f}\u{5d0}", "\u{645}\u{6cc}\u{200c}\u{62e}", "\u{2764}\u{fe0f}"] {
            assert_eq!(shown_line(seen).as_deref(), Some(seen));
        }
    }
}
