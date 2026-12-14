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

//! Whether this build runs a post, and how its row is shaped.

use spiral_json::{Json, Numbers};

use crate::{Capability, Manifest, grant};

/// The runtimes this build plays, as a post names them. `1.<level>` is the
/// same runtime with names added later: `1.1` the games, `1.2` the motion
/// helpers and `useLayoutEffect`, `1.3` the kit's own `Picker`.
pub const SUPPORTED_RUNTIMES: [&str; 4] = ["1", "1.1", "1.2", "1.3"];

/// The runtime a post that names none, or a blank one, was written for.
pub const DEFAULT_RUNTIME: &str = "1";

/// The narrowest a post's row may be, as width over height.
pub const NARROWEST_ASPECT: f64 = 0.5;

/// The widest a post's row may be, as width over height.
pub const WIDEST_ASPECT: f64 = 4.0;

/// The `msgtype` of a post: a message, like a photo.
pub const POST_MSGTYPE: &str = "com.spiral.app";

/// The runtime a post names, as this build reads it: a blank one
/// ([`is_blank`]) is [`DEFAULT_RUNTIME`], anything else is itself.
#[must_use]
pub fn effective_runtime(runtime: &str) -> &str {
    if is_blank(runtime) { DEFAULT_RUNTIME } else { runtime }
}

/// Whether this build plays a post written for `runtime`, read as
/// [`effective_runtime`] reads it, then compared byte for byte: ` 1`, `1.0`
/// and `01` are runtimes this build doesn't know.
#[must_use]
pub fn runtime_supported(runtime: &str) -> bool {
    SUPPORTED_RUNTIMES.contains(&effective_runtime(runtime))
}

/// The shape a post's row takes, as width over height: its `aspect`, `w:h`,
/// clamped to [`NARROWEST_ASPECT`]…[`WIDEST_ASPECT`], and a square when it
/// says nothing usable. A post asks; the host decides, as it does for
/// capabilities.
///
/// Each side is decimal digits with an optional fraction (`16`, `1.91`):
/// no sign, no exponent, no space, no other notation, exactly one `:`. A
/// side that is zero, or a ratio that is not finite, says nothing usable.
#[must_use]
pub fn display_aspect(aspect: &str) -> f64 {
    let ratio = aspect.split_once(':').and_then(|(width, height)| {
        let (width, height) = (side(width)?, side(height)?);
        let ratio = width / height;
        (width > 0.0 && height > 0.0 && ratio.is_finite() && ratio > 0.0).then_some(ratio)
    });
    ratio.map_or(1.0, |ratio| ratio.clamp(NARROWEST_ASPECT, WIDEST_ASPECT))
}

/// One side of an aspect: `[0-9]+(\.[0-9]+)?`.
fn side(text: &str) -> Option<f64> {
    let digits = |part: &str| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit());
    let well_formed = match text.split_once('.') {
        Some((whole, fraction)) => digits(whole) && digits(fraction),
        None => digits(text),
    };
    well_formed.then(|| text.parse::<f64>().ok()).flatten().filter(|value| value.is_finite())
}

/// The most text [`is_post`] reads, in bytes: 1 MiB. A guard on the text a
/// client holds, not the server's limit on an event: that text carries
/// `unsigned` too, a bundled thread's latest event among it, so a real
/// thread root can weigh more than the event the server took. The reader is
/// iterative and stops at 127 levels, so reading this much is safe.
pub const MAX_EVENT_BYTES: usize = 1024 * 1024;

/// Whether `text` is blank: empty, or Unicode White_Space only (a no-break
/// space, an ideographic space and U+0085 are; U+001F and a zero-width space
/// are not). The one blank of the posts: a runtime, a post's claim, a
/// manifest's `app_id`.
#[must_use]
pub fn is_blank(text: &str) -> bool {
    text.trim().is_empty()
}

/// Whether a raw event, as JSON text, is a post, by the rule the SDK's typed
/// reader keeps ([`claims_a_post`]): an `m.room.message` whose content has a
/// `body` string (which the SDK's reader of a message needs), the `msgtype`
/// [`POST_MSGTYPE`], an `app_id` and a `sha256` that are not blank, and a
/// `url` or a `file`'s `url` that is not blank. For the places that see events
/// as text (the notification extension, the room list); anything with typed
/// content asks the SDK.
///
/// It gates nothing protective: what a post runs is decided by its
/// artifact's digest and [`mount_verdict`], never here. Text of more than
/// [`MAX_EVENT_BYTES`] bytes is not read and is no post. The text is read by
/// `spiral-json`, which refuses a member named twice where `serde_json`
/// keeps the last, a number a double can't hold and nesting past 127 levels:
/// such an event is no post here, though it is not one a server sends.
#[must_use]
pub fn is_post(raw_event: &str) -> bool {
    if raw_event.len() > MAX_EVENT_BYTES {
        return false;
    }
    let Some(event) = Json::parse(raw_event, Numbers::AsWritten) else { return false };
    let Some(event) = event.as_object() else { return false };
    let Some(content) = event.get("content").and_then(Json::as_object) else { return false };
    let text = |key: &str| content.get(key).and_then(Json::as_str);
    event.get("type").and_then(Json::as_str) == Some("m.room.message")
        && text("msgtype") == Some(POST_MSGTYPE)
        && text("body").is_some()
        && claims_a_post(
            text("app_id"),
            text("sha256"),
            text("url"),
            content
                .get("file")
                .and_then(Json::as_object)
                .and_then(|file| file.get("url"))
                .and_then(Json::as_str),
        )
}

/// Whether a post's content claims all a post must: an `app_id` and a
/// `sha256` that are not blank, and somewhere to fetch from, a `url` or a
/// `file`'s `url` that is not blank ([`is_blank`]). Each argument is the field
/// as a string, or `None` when it is missing or not a string. The one rule of
/// [`is_post`] and the SDK's typed reader of a post's content (agreed with
/// Android, 2026-12-07).
#[must_use]
pub fn claims_a_post(
    app_id: Option<&str>,
    sha256: Option<&str>,
    url: Option<&str>,
    file_url: Option<&str>,
) -> bool {
    let filled = |text: Option<&str>| text.is_some_and(|text| !is_blank(text));
    filled(app_id) && filled(sha256) && (filled(url) || filled(file_url))
}

/// Whether this build runs a post: the one rule for the event's runtime and
/// the artifact's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MountVerdict {
    /// Run it, granted these, on this runtime.
    Mount {
        /// What it asked for, all of it ([`grant`]).
        granted: Vec<Capability>,
        /// The manifest's runtime as [`effective_runtime`] reads it: what the
        /// frame is told it runs on, a blank one already `1`.
        runtime: String,
    },
    /// Its event or its manifest names a runtime this build doesn't play:
    /// the card asks for an update, and nothing here tries it again.
    NeedsNewerApp,
    /// It isn't a post this build runs, and no update is known to change
    /// that: the card stays.
    Refused {
        /// Why.
        reason: MountRefusal,
    },
}

/// Why a post this build could play is not run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MountRefusal {
    /// The manifest has no `runtime` string.
    NoRuntime,
    /// The manifest has no `app_id` string that is not blank.
    NoAppId,
    /// The manifest's `capabilities` is missing, not a list, or holds
    /// something other than a string.
    NoCapabilities,
    /// It asks for a capability outside the nine.
    NotGranted,
}

/// Whether to run a post whose event names `event_runtime` (the SDK reads a
/// missing one as `"1"`) and whose artifact opened with `manifest`.
///
/// In this order, the first that holds decides:
/// 1. the event's runtime is not one this build plays:
///    [`MountVerdict::NeedsNewerApp`];
/// 2. the manifest has no `runtime`: refused; one this build doesn't play (a
///    blank one is `1`, as the event's): [`MountVerdict::NeedsNewerApp`],
///    whatever else it says, since a newer runtime may say it otherwise;
/// 3. no `app_id`, then no `capabilities`: refused;
/// 4. a capability outside the nine: refused;
/// 5. else [`MountVerdict::Mount`] with all it asked for.
#[must_use]
pub fn mount_verdict(event_runtime: &str, manifest: &Manifest) -> MountVerdict {
    let refused = |reason| MountVerdict::Refused { reason };
    if !runtime_supported(event_runtime) {
        return MountVerdict::NeedsNewerApp;
    }
    let Some(runtime) = &manifest.runtime else { return refused(MountRefusal::NoRuntime) };
    if !runtime_supported(runtime) {
        return MountVerdict::NeedsNewerApp;
    }
    if manifest.app_id.is_none() {
        return refused(MountRefusal::NoAppId);
    }
    let Some(requested) = &manifest.capabilities else {
        return refused(MountRefusal::NoCapabilities);
    };
    match grant(requested) {
        Some(granted) => {
            MountVerdict::Mount { granted, runtime: effective_runtime(runtime).to_owned() }
        }
        None => refused(MountRefusal::NotGranted),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_blank_runtime_is_the_first() {
        for runtime in ["1", "1.1", "1.2", "1.3", "", " ", "\t\n", "\u{a0}", "\u{3000}"] {
            assert!(runtime_supported(runtime), "{runtime:?}");
        }
        assert_eq!(effective_runtime("\u{3000}"), "1");
        assert_eq!(effective_runtime("1.3"), "1.3");
        for runtime in ["1.4", "2", " 1", "1 ", "1.0", "01", "1.", "v1", "１", "\u{200b}"] {
            assert!(!runtime_supported(runtime), "{runtime:?}");
        }
    }

    #[test]
    fn an_aspect_is_clamped_and_nonsense_is_square() {
        for (aspect, ratio) in [
            ("16:9", 16.0 / 9.0),
            ("4:3", 4.0 / 3.0),
            ("1.91:1", 1.91),
            ("1:9", 0.5),
            ("9:1", 4.0),
            ("1:2", 0.5),
            ("4:1", 4.0),
        ] {
            assert_eq!(display_aspect(aspect), ratio, "{aspect}");
        }
        let huge = format!("{}:1", "9".repeat(400));
        for aspect in [
            "", "1:1", "0:1", "1:0", "0:0", "a:b", "3", "-1:2", "+1:2", "1e3:1", " 16:9", "16:9 ",
            "16::9", ":16:9", "16:9:1", "0x10:9", "inf:1", "NaN:1", "1.:2", ".5:1", "１:2", &huge,
        ] {
            assert_eq!(display_aspect(aspect), 1.0, "{aspect:?}");
        }
    }

    #[test]
    fn a_post_is_a_message_of_its_msgtype_claiming_all_a_post_must() {
        let post = |extra: &str| {
            format!(
                r#"{{"type":"m.room.message","content":{{"msgtype":"com.spiral.app","body":"P"{extra}}}}}"#
            )
        };
        assert!(is_post(&post(r#","app_id":"a","sha256":"0","url":"mxc://x/y""#)));
        assert!(is_post(&post(r#","app_id":"a","sha256":"0","file":{"url":"mxc://x/y"}"#)));
        for raw in [
            post(""),
            post(r#","app_id":"","sha256":"0","url":"mxc://x/y""#),
            post(r#","app_id":"a","url":"mxc://x/y""#),
            post(r#","app_id":"a","sha256":"0","url":"""#),
            post(r#","app_id":" ","sha256":"0","url":"mxc://x/y""#),
            post(r#","app_id":"a","sha256":"\t","url":"mxc://x/y""#),
            post(r#","app_id":"a","sha256":"0","url":" ""#),
            post(r#","app_id":"a","sha256":"0","file":{"url":""}"#),
            post(r#","app_id":"a","sha256":"0","file":{"url":" "}"#),
            post(r#","app_id":"a","sha256":"0","file":{}"#),
            post(r#","app_id":"a","sha256":"0","file":"mxc://x/y""#),
            r#"{"type":"m.room.message","content":{"msgtype":"com.spiral.app","app_id":"a","sha256":"0","url":"mxc://x/y"}}"#.to_owned(),
            r#"{"type":"m.room.message","content":{"msgtype":"m.text"}}"#.to_owned(),
            String::new(),
        ] {
            assert!(!is_post(&raw), "{raw}");
        }
    }

    #[test]
    fn an_event_past_the_servers_limit_is_not_read() {
        let event = |length: usize| {
            let head = r#"{"type":"m.room.message","content":{"msgtype":"com.spiral.app","body":"P","app_id":"a","sha256":"0","url":"mxc://x/y","pad":""#;
            let tail = r#""}}"#;
            format!("{head}{}{tail}", "x".repeat(length - head.len() - tail.len()))
        };
        assert!(is_post(&event(MAX_EVENT_BYTES)));
        assert!(!is_post(&event(MAX_EVENT_BYTES + 1)));
    }
}
