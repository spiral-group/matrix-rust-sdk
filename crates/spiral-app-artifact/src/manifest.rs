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

//! What a container's manifest says.

use spiral_json::{Json, MAX_SAFE_INTEGER, Members, Numbers};

use crate::{COMPILED_ENTRY, MANIFEST_ENTRY, MAX_MANIFEST_BYTES, is_blank};

/// Windows' reserved device names, refused as an entry's stem.
const DEVICE_STEMS: [&str; 4] = ["con", "prn", "aux", "nul"];

/// The longest name an entry may have, in bytes.
pub const MAX_ENTRY_BYTES: usize = 64;

/// The aspect a manifest that says none has: a square.
pub const DEFAULT_ASPECT: &str = "1:1";

/// The state channel a manifest that names none has: the room.
pub const DEFAULT_STATE_CHANNEL: &str = "matrix";

/// The state budget a manifest that states none has, in bytes. Read, never
/// enforced from here: the shared state's bound is the fold's.
pub const DEFAULT_MAX_STATE_BYTES: u64 = 16 * 1024;

/// An artifact's manifest: its text as packed, and what it says.
///
/// Opening the container needs only [`Manifest::entry`]; the other fields are
/// read as far as they are there. Which of them a post must have, and what a
/// missing one means, is the mount's to decide ([`crate::mount_verdict`]), so
/// `app_id`, `runtime` and `capabilities` are `None` when they are missing or
/// not what they must be. The optional fields take their defaults when they
/// are missing or not what they must be, as both apps read them before.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Manifest {
    /// The manifest's text, exactly as packed: what a publisher packs again
    /// to reproduce the same digest.
    pub json: String,
    /// The name of the entry the module is packed under: `app.jsx`, source
    /// the frame compiles, or `app.js` ([`COMPILED_ENTRY`]). Always a name
    /// [`entry_name_allowed`] allows.
    pub entry: String,
    /// `app_id`: a string that is not blank ([`crate::is_blank`]), else
    /// `None`: the same rule as a post's event, so a manifest never mounts
    /// what its published event can't claim.
    pub app_id: Option<String>,
    /// `runtime`: a string, as written (blank included), else `None`.
    pub runtime: Option<String>,
    /// `capabilities`: a list of strings, as written, else `None`: a list
    /// holding anything else is no list of capabilities.
    pub capabilities: Option<Vec<String>>,
    /// `aspect` as written, `w:h`; [`DEFAULT_ASPECT`] when it is not a
    /// string. Whether it says anything usable is
    /// [`crate::display_aspect`]'s to say.
    pub aspect: String,
    /// `state_channel`; [`DEFAULT_STATE_CHANNEL`] when it is not a string.
    pub state_channel: String,
    /// `limits.max_state_bytes`: an integer from 0 to 2^53 - 1, written
    /// without a fraction or an exponent; [`DEFAULT_MAX_STATE_BYTES`]
    /// otherwise.
    pub max_state_bytes: u64,
    /// `origin`, when both its `room_id` and its `thread_root` are strings
    /// that are not empty.
    pub origin: Option<Origin>,
}

/// The generation thread a post came from: the DM with its agent and the
/// thread's root, so «Change» on a published post opens the conversation it
/// was made in. Inside the digest, so a post can't be re-pointed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Origin {
    /// The room the thread is in.
    pub room_id: String,
    /// The thread's root event.
    pub thread_root: String,
}

impl Manifest {
    /// Read a manifest's bytes: UTF-8 (no byte-order mark), one JSON object
    /// as `spiral-json` reads it (no member named twice, no number a double
    /// can't hold, at most [`spiral_json::MAX_DEPTH`] levels), whose `entry`
    /// is a string [`entry_name_allowed`] allows.
    pub(crate) fn read(bytes: &[u8]) -> Option<Self> {
        let json = std::str::from_utf8(bytes).ok()?;
        let tree = Json::parse(json, Numbers::AsWritten)?;
        let root = tree.as_object()?;
        let entry = root.get("entry")?.as_str()?;
        if !entry_name_allowed(entry) {
            return None;
        }
        Some(Self {
            json: json.to_owned(),
            entry: entry.to_owned(),
            app_id: string(root, "app_id").filter(|id| !is_blank(id)).map(ToOwned::to_owned),
            runtime: string(root, "runtime").map(ToOwned::to_owned),
            capabilities: root.get("capabilities").and_then(Json::as_strings),
            aspect: string(root, "aspect").unwrap_or(DEFAULT_ASPECT).to_owned(),
            state_channel: string(root, "state_channel")
                .unwrap_or(DEFAULT_STATE_CHANNEL)
                .to_owned(),
            max_state_bytes: max_state_bytes(root).unwrap_or(DEFAULT_MAX_STATE_BYTES),
            origin: origin(root),
        })
    }

    /// Read a manifest's text as a container's manifest is read: no more than
    /// [`MAX_MANIFEST_BYTES`] bytes, then as [`Manifest::read`] reads it. What
    /// a draft preview and a publisher read a manifest with, so no record is
    /// built by hand. `None` for a manifest no container could carry.
    #[must_use]
    pub fn from_json(text: &str) -> Option<Self> {
        if text.len() > MAX_MANIFEST_BYTES {
            return None;
        }
        Self::read(text.as_bytes())
    }

    /// Whether the module is compiled already: its entry is `app.js`.
    #[must_use]
    pub fn is_compiled(&self) -> bool {
        self.entry == COMPILED_ENTRY
    }
}

/// Whether `name` may name a container's entry: one lowercase file name
/// with one extension, never a path.
///
/// 1 to [`MAX_ENTRY_BYTES`] bytes of the form `[a-z0-9][a-z0-9_-]*` `.`
/// `[a-z0-9]+`, and not [`MANIFEST_ENTRY`]. So it guarantees:
/// - no separator of any platform (`/`, `\`, `:`), no `.` or `..`, no hidden
///   name, no space, no control character, nothing outside ASCII;
/// - one spelling per name on every file system: no capital that a case-folding
///   system would make another name of (`Manifest.json`, `APP.JS`);
/// - exactly one dot, with a part on each side: no `app.`, `a..b` or
///   `app.tar.gz`, and no name without an extension;
/// - none of Windows' reserved device names, with or without an extension: the
///   stems `con`, `prn`, `aux`, `nul`, `com0`–`com9` and `lpt0`–`lpt9` are
///   refused (`con`, `nul.jsx`, `com1.js`).
///
/// No host reads the name as a path today; this keeps any host that ever
/// does from being handed one. Every packer writes `app.jsx` or `app.js`,
/// and a later kind of module (`app.wasm`) still opens and is the mount
/// verdict's to judge.
#[must_use]
pub fn entry_name_allowed(name: &str) -> bool {
    let Some((stem, extension)) = name.split_once('.') else { return false };
    let lowercase = |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit();
    let stem_ok = stem.bytes().next().is_some_and(lowercase)
        && stem.bytes().all(|byte| lowercase(byte) || byte == b'_' || byte == b'-');
    let extension_ok = !extension.is_empty() && extension.bytes().all(lowercase);
    name.len() <= MAX_ENTRY_BYTES
        && stem_ok
        && extension_ok
        && !is_device_name(stem)
        && name != MANIFEST_ENTRY
}

/// `con`, `prn`, `aux`, `nul`, or `com` or `lpt` and one digit.
fn is_device_name(stem: &str) -> bool {
    DEVICE_STEMS.contains(&stem)
        || matches!(
            stem.as_bytes(),
            [b'c', b'o', b'm', digit] | [b'l', b'p', b't', digit] if digit.is_ascii_digit()
        )
}

fn string<'a>(members: &'a Members, key: &str) -> Option<&'a str> {
    members.get(key)?.as_str()
}

fn max_state_bytes(root: &Members) -> Option<u64> {
    let limits = root.get("limits")?.as_object()?;
    let digits = limits.get("max_state_bytes")?.as_integer()?;
    // An integer literal's digits: `-` first when negative, which `parse`
    // refuses for a `u64`, as it refuses a count past 20 digits.
    digits.parse::<u64>().ok().filter(|&value| value <= MAX_SAFE_INTEGER)
}

fn origin(root: &Members) -> Option<Origin> {
    let origin = root.get("origin")?.as_object()?;
    let room_id = string(origin, "room_id").filter(|id| !id.is_empty())?;
    let thread_root = string(origin, "thread_root").filter(|id| !id.is_empty())?;
    Some(Origin { room_id: room_id.to_owned(), thread_root: thread_root.to_owned() })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(text: &[u8]) -> Option<String> {
        Manifest::read(text).map(|manifest| manifest.entry)
    }

    #[test]
    fn a_manifest_names_its_entry() {
        assert_eq!(entry(br#"{"entry":"app.jsx"}"#).as_deref(), Some("app.jsx"));
        assert_eq!(entry(b" {\"app_id\":\"x\",\"entry\":\"app.js\"}\n").as_deref(), Some("app.js"));
    }

    #[test]
    fn what_names_no_entry_is_unreadable() {
        for text in [
            &br#"{}"#[..],
            br#"{"entry":""}"#,
            br#"{"entry":1}"#,
            br#"["entry","app.jsx"]"#,
            br#""app.jsx""#,
            br#"{"entry":"app.jsx","entry":"app.jsx"}"#,
            b"\xef\xbb\xbf{\"entry\":\"app.jsx\"}",
            b"{\"entry\":\"app\xff.jsx\"}",
            br#"{"entry":"app.jsx"} x"#,
            br#"{"entry":"app.jsx","n":1e400}"#,
            br#"{"entry":"../app.jsx"}"#,
            b"",
        ] {
            assert_eq!(entry(text), None, "{}", String::from_utf8_lossy(text));
        }
    }

    #[test]
    fn a_hostile_depth_is_refused_without_recursion() {
        let nested = |depth: usize| {
            format!(r#"{{"entry":"app.jsx","x":{}{}}}"#, "[".repeat(depth), "]".repeat(depth))
        };
        assert!(entry(nested(126).as_bytes()).is_some());
        assert!(entry(nested(127).as_bytes()).is_none());
        assert!(entry(nested(1_000_000).as_bytes()).is_none());
    }

    #[test]
    fn an_entry_is_one_lowercase_name_with_one_extension() {
        let longest = format!("a{}.jsx", "b".repeat(MAX_ENTRY_BYTES - 5));
        for name in [
            "app.jsx",
            "app.js",
            "main.mjs",
            "app.wasm",
            "a.b",
            "0.1",
            "a-b_c.d",
            "cons.js",
            "com.js",
            "com10.js",
            "lpt.js",
            "nul_.js",
            "console.js",
            &longest,
        ] {
            assert!(entry_name_allowed(name), "{name:?}");
        }
        let too_long = format!("a{longest}");
        for name in [
            "",
            ".",
            "..",
            "app",
            "con",
            "CON",
            "con.js",
            "prn.jsx",
            "aux.js",
            "nul.jsx",
            "com0.js",
            "com1.js",
            "com9.jsx",
            "lpt1.js",
            "lpt9.mjs",
            "app.",
            ".jsx",
            "a..b",
            "app.tar.gz",
            ".app.jsx",
            "-app.jsx",
            "_app.jsx",
            "APP.JS",
            "App.jsx",
            "app.JSX",
            "app.j-s",
            "Manifest.json",
            "manifest.json",
            "../app.jsx",
            "/app.jsx",
            "dir/app.jsx",
            "app.jsx/",
            "app\\x.jsx",
            "c:app.jsx",
            "app .jsx",
            " app.jsx",
            "app.jsx\n",
            "app.jsx\r",
            "app\0.jsx",
            "app%2e.jsx",
            "апп.jsx",
            "app\u{200b}.jsx",
            "ａpp.jsx",
            &too_long,
        ] {
            assert!(!entry_name_allowed(name), "{name:?}");
        }
    }

    #[test]
    fn a_manifest_reads_from_text_as_from_a_container() {
        let text = r#"{"app_id":"x","runtime":"1","entry":"app.jsx","capabilities":[]}"#;
        assert_eq!(Manifest::from_json(text), Manifest::read(text.as_bytes()));
        assert!(Manifest::from_json(text).is_some());
        let largest =
            format!(r#"{{"entry":"app.jsx","x":"{}"}}"#, "a".repeat(MAX_MANIFEST_BYTES - 26));
        assert!(Manifest::from_json(&largest).is_some());
        let too_large =
            format!(r#"{{"entry":"app.jsx","x":"{}"}}"#, "a".repeat(MAX_MANIFEST_BYTES - 25));
        assert_eq!(Manifest::from_json(&too_large), None);
        assert_eq!(Manifest::from_json(r#"{"entry":"APP.JS"}"#), None);
        assert_eq!(Manifest::from_json("\u{feff}{\"entry\":\"app.jsx\"}"), None);
    }

    #[test]
    fn the_fields_are_read_as_far_as_they_are_there() {
        let manifest = Manifest::read(
            br#"{"app_id":"poll","runtime":"1.2","entry":"app.jsx","aspect":"4:3","state_channel":"matrix","capabilities":["ui.haptic"],"limits":{"max_state_bytes":8192},"origin":{"room_id":"!r:x","thread_root":"$t"}}"#,
        )
        .unwrap();
        assert_eq!(manifest.app_id.as_deref(), Some("poll"));
        assert_eq!(manifest.runtime.as_deref(), Some("1.2"));
        assert_eq!(manifest.capabilities, Some(vec!["ui.haptic".to_owned()]));
        assert_eq!(manifest.aspect, "4:3");
        assert_eq!(manifest.max_state_bytes, 8192);
        assert_eq!(
            manifest.origin,
            Some(Origin { room_id: "!r:x".to_owned(), thread_root: "$t".to_owned() })
        );

        for blank in [r#""""#, r#"" ""#, r#""\u00a0""#, r#""\u3000""#, r#""\u0085""#] {
            let text = format!(r#"{{"entry":"app.jsx","app_id":{blank}}}"#);
            assert_eq!(Manifest::read(text.as_bytes()).unwrap().app_id, None, "{blank}");
        }
        for filled in [r#""\u200b""#, r#""\u001f""#] {
            let text = format!(r#"{{"entry":"app.jsx","app_id":{filled}}}"#);
            assert!(Manifest::read(text.as_bytes()).unwrap().app_id.is_some(), "{filled}");
        }
        let bare = Manifest::read(br#"{"entry":"app.jsx","app_id":"","capabilities":[1],"aspect":4,"limits":{"max_state_bytes":-1},"origin":{"room_id":"!r:x"}}"#).unwrap();
        assert_eq!(
            (bare.app_id, bare.runtime, bare.capabilities, bare.origin),
            (None, None, None, None)
        );
        assert_eq!((bare.aspect.as_str(), bare.state_channel.as_str()), ("1:1", "matrix"));
        assert_eq!(bare.max_state_bytes, DEFAULT_MAX_STATE_BYTES);
    }

    #[test]
    fn a_state_budget_is_a_plain_safe_integer() {
        let budget = |value: &str| {
            Manifest::read(
                format!(r#"{{"entry":"app.jsx","limits":{{"max_state_bytes":{value}}}}}"#)
                    .as_bytes(),
            )
            .unwrap()
            .max_state_bytes
        };
        assert_eq!(budget("0"), 0);
        assert_eq!(budget("9007199254740991"), MAX_SAFE_INTEGER);
        for value in [
            "9007199254740992",
            "-1",
            "-0",
            "1.0",
            "1e3",
            "\"8192\"",
            "null",
            "99999999999999999999999",
        ] {
            assert_eq!(budget(value), DEFAULT_MAX_STATE_BYTES, "{value}");
        }
    }
}
