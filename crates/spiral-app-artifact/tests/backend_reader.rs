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

//! What the phones write into a generation thread, read by the backend's
//! own reader.
//!
//! `backend` mirrors matrix-agent-platform's
//! `src/domain/spiral_app/request.rs` (`InteractiveRequest`,
//! `InteractiveSeed`, `RequestMember`, their `from_content`) and
//! `src/adapters/matrix/intent.rs` `thread_root_of`, both as on `main` at
//! commit `a8f16dec`: the same field names and types, the same
//! `#[serde(default)]` on the same fields, the same blank checks (the apps'
//! white space, `request.rs` `is_blank`). Change it only when that
//! reader changes, and name the new commit here.
//!
//! Every root, seed and text the crate writes for the shared vectors is read
//! back as what was written: a writer that drops `user_id`, writes `source`
//! as anything but a string, or leaves the thread, fails here.

use serde_json::Value;
use spiral_app_artifact::{
    MAX_REQUEST_MEMBERS, RequestMember, request_content, seed_content, thread_text,
};

/// The backend's reader, as at matrix-agent-platform `a8f16dec`.
mod backend {
    use serde::Deserialize;

    /// White space as the apps trim a person's text: Unicode `White_Space`
    /// and U+200B ZERO WIDTH SPACE.
    fn is_white_space(c: char) -> bool {
        c.is_whitespace() || c == '\u{200B}'
    }

    /// Whether nothing is left of `text` once trimmed as the apps trim it.
    fn is_blank(text: &str) -> bool {
        text.trim_matches(is_white_space).is_empty()
    }

    pub const INTERACTIVE_MARKER_KEY: &str = "com.spiral.interactive";
    pub const INTERACTIVE_MARKER_VERSION: u32 = 1;
    pub const SEED_KEY: &str = "com.spiral.seed";

    #[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
    pub struct RequestMember {
        pub user_id: String,
        #[serde(default)]
        pub name: String,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
    pub struct InteractiveRequest {
        #[serde(default = "default_version")]
        pub v: u32,
        pub target_room_id: String,
        #[serde(default)]
        pub target_room_name: String,
        #[serde(default)]
        pub members: Vec<RequestMember>,
        #[serde(default)]
        pub language: Option<String>,
    }

    fn default_version() -> u32 {
        INTERACTIVE_MARKER_VERSION
    }

    impl InteractiveRequest {
        pub fn from_content(content: &serde_json::Value) -> Option<Self> {
            let raw = content.get(INTERACTIVE_MARKER_KEY)?;
            let request: Self = serde_json::from_value(raw.clone()).ok()?;
            if request.v != INTERACTIVE_MARKER_VERSION || is_blank(&request.target_room_id) {
                return None;
            }
            Some(request)
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
    pub struct InteractiveSeed {
        #[serde(default)]
        pub title: String,
        #[serde(default)]
        pub aspect: String,
        pub source: String,
        #[serde(default)]
        pub asks: Option<String>,
    }

    impl InteractiveSeed {
        pub fn from_content(content: &serde_json::Value) -> Option<Self> {
            let seed: Self = serde_json::from_value(content.get(SEED_KEY)?.clone()).ok()?;
            (!is_blank(&seed.source)).then_some(seed)
        }
    }

    /// The root of the thread `content` is in, if any.
    pub fn thread_root_of(content: &serde_json::Value) -> Option<String> {
        let relates = content.get("m.relates_to")?;
        if relates.get("rel_type")?.as_str()? != "m.thread" {
            return None;
        }
        relates.get("event_id")?.as_str().map(str::to_owned)
    }
}

fn vectors() -> Value {
    serde_json::from_str(include_str!("data/W9-post-artifact-vectors.json")).unwrap()
}

fn text_of(value: &Value) -> String {
    match value.as_str() {
        Some(text) => text.to_owned(),
        None => value
            .as_array()
            .unwrap()
            .iter()
            .map(|part| match part["text"].as_str() {
                Some(text) => text.to_owned(),
                None => part["repeat"]
                    .as_str()
                    .unwrap()
                    .repeat(usize::try_from(part["count"].as_u64().unwrap()).unwrap()),
            })
            .collect(),
    }
}

fn str_of<'a>(case: &'a Value, key: &str) -> &'a str {
    case[key].as_str().unwrap_or_else(|| panic!("{}: no {key}", case["name"]))
}

/// The case's written text, `None` for one the crate refuses.
fn read(written: Option<String>) -> Option<Value> {
    written.map(|text| serde_json::from_str(&text).unwrap())
}

#[test]
fn every_root_is_the_request_the_backend_reads() {
    let vectors = vectors();
    let mut read_back = 0;
    for case in vectors["request_content"].as_array().unwrap() {
        let name = &case["name"];
        let own = str_of(case, "own_user_id");
        let members: Vec<RequestMember> = case["members"]
            .as_array()
            .unwrap()
            .iter()
            .map(|member| RequestMember {
                user_id: str_of(member, "user_id").to_owned(),
                name: str_of(member, "name").to_owned(),
            })
            .collect();
        let Some(content) = read(request_content(
            str_of(case, "body"),
            str_of(case, "target_room_id"),
            str_of(case, "target_room_name"),
            &members,
            str_of(case, "language"),
            own,
        )) else {
            continue;
        };
        let request = backend::InteractiveRequest::from_content(&content)
            .unwrap_or_else(|| panic!("{name}: the backend reads no request"));
        assert_eq!(request.v, 1, "{name}");
        assert_eq!(request.target_room_id, str_of(case, "target_room_id"), "{name}");
        assert_eq!(request.target_room_name, str_of(case, "target_room_name"), "{name}");
        assert_eq!(request.language.as_deref(), Some(str_of(case, "language")), "{name}");
        let wanted = &case["expect"];
        if let Some(text) = wanted["text"].as_str() {
            // The members the vectors' own text names, in its order: the
            // backend reads the crate's root as it reads that text.
            let written = serde_json::from_str(text).unwrap();
            let expected = backend::InteractiveRequest::from_content(&written)
                .unwrap_or_else(|| panic!("{name}: the backend reads no request in the vector"));
            assert_eq!(request, expected, "{name}");
        } else {
            // A large case: its text is checked by bytes and digest in
            // vectors.rs; here, how many it names and who comes first.
            let count = wanted["members_written"].as_u64().unwrap();
            assert_eq!(request.members.len() as u64, count, "{name}");
            assert_eq!(
                request.members.first().map(|first| first.user_id.as_str()),
                wanted["first_user_id"].as_str(),
                "{name}"
            );
        }
        assert!(request.members.len() <= MAX_REQUEST_MEMBERS, "{name}");
        for member in &request.members {
            let given = members
                .iter()
                .any(|given| given.user_id == member.user_id && given.name == member.name);
            assert!(given, "{name}: {} was not given", member.user_id);
            assert!(!spiral_app_artifact::is_local_agent(&member.user_id, own), "{name}");
        }
        assert_eq!(content["body"], str_of(case, "body"), "{name}");
        assert_eq!(backend::thread_root_of(&content), None, "{name}: a root is in no thread");
        assert_eq!(backend::InteractiveSeed::from_content(&content), None, "{name}");
        read_back += 1;
    }
    assert_eq!(read_back, 21, "a non-null case was added or lost: update the count");
}

/// A root whose target is blank, as the crate refuses to write it, is no
/// request to the backend either.
#[test]
fn a_blank_target_is_no_request_to_the_backend() {
    let vectors = vectors();
    let mut refused = 0;
    for case in vectors["request_content"].as_array().unwrap() {
        if !case["expect"].get("content").is_some_and(Value::is_null) {
            continue;
        }
        let root = request_content("", "!r:x", "", &[], "uk", "@o:x").unwrap();
        let mut content: Value = serde_json::from_str(&root).unwrap();
        content[backend::INTERACTIVE_MARKER_KEY]["target_room_id"] = case["target_room_id"].clone();
        assert_eq!(backend::InteractiveRequest::from_content(&content), None, "{}", case["name"]);
        refused += 1;
    }
    assert_eq!(refused, 4);
}

#[test]
fn every_seed_is_the_seed_the_backend_reads() {
    let vectors = vectors();
    let mut read_back = 0;
    for case in vectors["seed_content"].as_array().unwrap() {
        let name = &case["name"];
        let source = text_of(&case["source"]);
        let Some(content) = read(seed_content(
            str_of(case, "thread_root"),
            str_of(case, "in_reply_to"),
            str_of(case, "body"),
            str_of(case, "title"),
            str_of(case, "aspect"),
            &source,
            case["asks"].as_str(),
        )) else {
            continue;
        };
        let seed = backend::InteractiveSeed::from_content(&content)
            .unwrap_or_else(|| panic!("{name}: the backend reads no seed"));
        let wanted = backend::InteractiveSeed {
            title: str_of(case, "title").to_owned(),
            aspect: str_of(case, "aspect").to_owned(),
            source,
            asks: case["asks"].as_str().map(str::to_owned),
        };
        assert_eq!(seed, wanted, "{name}");
        assert_eq!(
            backend::thread_root_of(&content).as_deref(),
            Some(str_of(case, "thread_root")),
            "{name}"
        );
        assert_eq!(backend::InteractiveRequest::from_content(&content), None, "{name}");
        read_back += 1;
    }
    assert_eq!(read_back, 13, "a non-null case was added or lost: update the count");
}

#[test]
fn every_text_is_words_in_the_thread_the_backend_reads() {
    let vectors = vectors();
    let mut read_back = 0;
    for case in vectors["thread_text"].as_array().unwrap() {
        let name = &case["name"];
        let Some(content) = read(thread_text(
            str_of(case, "thread_root"),
            str_of(case, "in_reply_to"),
            str_of(case, "text"),
        )) else {
            continue;
        };
        assert_eq!(content["msgtype"], "m.text", "{name}");
        assert!(content["body"].as_str().is_some_and(|body| !body.is_empty()), "{name}");
        assert_eq!(
            backend::thread_root_of(&content).as_deref(),
            Some(str_of(case, "thread_root")),
            "{name}"
        );
        assert_eq!(backend::InteractiveRequest::from_content(&content), None, "{name}");
        assert_eq!(backend::InteractiveSeed::from_content(&content), None, "{name}");
        read_back += 1;
    }
    assert_eq!(read_back, 11, "a non-null case was added or lost: update the count");
}

/// The mirror refuses what the backend refuses, so a pass above is not one
/// that reads anything.
#[test]
fn the_mirror_refuses_what_the_backend_refuses() {
    use serde_json::json;
    let request = |record: Value| {
        backend::InteractiveRequest::from_content(&json!({ "com.spiral.interactive": record }))
    };
    assert!(request(json!({"v": 1, "target_room_id": "!r:h"})).is_some());
    assert!(request(json!({"v": 1, "target_room_id": ""})).is_none());
    assert!(request(json!({"v": 2, "target_room_id": "!r:h"})).is_none());
    assert!(request(json!({"v": 1})).is_none());
    assert!(
        request(json!({"v": 1, "target_room_id": "!r:h", "members": [{"name": "A"}]})).is_none()
    );
    assert!(request(json!({"v": 1, "target_room_id": "!r:h", "language": 1})).is_none());

    let seed = |record: Value| {
        backend::InteractiveSeed::from_content(&json!({ "com.spiral.seed": record }))
    };
    assert!(seed(json!({"source": "x"})).is_some());
    assert!(seed(json!({"source": " \n"})).is_none());
    assert!(seed(json!({"source": ["x"]})).is_none());
    assert!(seed(json!({"title": "T"})).is_none());

    let thread = json!({"m.relates_to": {"rel_type": "m.thread", "event_id": "$r"}});
    assert_eq!(backend::thread_root_of(&thread).as_deref(), Some("$r"));
    let reply = json!({"m.relates_to": {"m.in_reply_to": {"event_id": "$r"}}});
    assert_eq!(backend::thread_root_of(&reply), None);
}
