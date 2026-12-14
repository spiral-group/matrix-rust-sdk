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

//! Runs the golden vectors (`vectors/platform-sync.json`, W4 § 9.3), which the
//! iOS app runs too.

#[path = "vectors/agents.rs"]
mod agents;
#[path = "vectors/connection.rs"]
mod connection;
#[path = "vectors/feed.rs"]
mod feed;
#[path = "vectors/wire.rs"]
mod wire;

use serde_json::Value;

const VECTORS: &str = include_str!("vectors/platform-sync.json");

/// Runs one vector; an error says what differed.
type Run = fn(&Value) -> Result<(), String>;

/// The areas, with the number of their vectors.
const AREAS: &[(&str, usize, Run)] = &[
    ("sse", 4, wire::run_sse),
    ("wire", 8, wire::run_wire),
    ("status_map", 1, wire::run_status_map),
    ("refusal", 1, wire::run_refusal),
    ("backoff", 1, wire::run_backoff),
    ("connection", 27, connection::run),
    ("feed", 59, feed::run),
    ("agents", 35, agents::run),
    ("kinds", 1, agents::run_kinds),
];

fn vectors() -> Vec<Value> {
    serde_json::from_str(VECTORS).expect("the vectors are JSON")
}

/// `expected == got`, or both, for a failure message.
fn check(what: &str, got: &Value, expected: &Value) -> Result<(), String> {
    if got == expected { Ok(()) } else { Err(format!("{what}: got {got}, expected {expected}")) }
}

/// The strings of an array in order of the alphabet: effects are compared as a
/// multiset.
fn sorted(effects: &Value) -> Value {
    let mut effects: Vec<_> =
        effects.as_array().unwrap().iter().map(|effect| effect.as_str().unwrap()).collect();
    effects.sort_unstable();
    effects.into()
}

/// A number for the screen a vector names.
fn owner(op: &Value) -> u64 {
    op["owner"].as_str().unwrap_or("s").bytes().fold(0, |owner, byte| owner * 256 + u64::from(byte))
}

/// An object with the keys of `expected` and the values `get` answers for them.
fn each(expected: &Value, get: impl Fn(&str, &Value) -> Value) -> Value {
    let keys = expected.as_object().unwrap().iter();
    Value::Object(keys.map(|(key, value)| (key.clone(), get(key, value))).collect())
}

fn text<'a>(op: &'a Value, field: &str) -> &'a str {
    op[field].as_str().unwrap_or_else(|| panic!("{op} has no {field}"))
}

fn flag(op: &Value, field: &str) -> bool {
    op[field].as_bool().unwrap_or_else(|| panic!("{op} has no {field}"))
}

fn array<'a>(op: &'a Value, field: &str) -> &'a [Value] {
    op[field].as_array().unwrap_or_else(|| panic!("{op} has no {field}"))
}

#[test]
fn test_the_vectors() {
    let mut failures = Vec::new();
    for (area, count, run) in AREAS {
        let vectors: Vec<_> =
            vectors().into_iter().filter(|vector| vector["area"] == *area).collect();
        assert_eq!(vectors.len(), *count, "the vectors of {area}");
        for vector in vectors {
            if let Err(failure) = run(&vector) {
                failures.push(format!("{} ({}): {failure}", vector["id"], vector["from"]));
            }
        }
    }
    assert_eq!(vectors().len(), AREAS.iter().map(|(_, count, _)| count).sum::<usize>());
    assert!(failures.is_empty(), "{} failed:\n{}", failures.len(), failures.join("\n"));
}

/// Every line of `vectors/SHA256` names a file of `vectors/` and its SHA-256,
/// which the apps check the copy they run against: a vectors file changed
/// without its line fails here.
#[test]
fn test_every_vectors_file_has_its_sha256() {
    use sha2::{Digest, Sha256};

    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/vectors");
    let lines = std::fs::read_to_string(dir.join("SHA256")).expect("the SHA256 file is there");
    let mut checked = 0;
    for line in lines.lines().filter(|line| !line.trim().is_empty()) {
        let (sha256, name) = line.split_once("  ").expect("a line is `<sha256>  <file>`");
        let bytes = std::fs::read(dir.join(name)).unwrap_or_else(|_| panic!("{name} is there"));
        let got: String = Sha256::digest(&bytes).iter().map(|byte| format!("{byte:02x}")).collect();
        assert_eq!(got, sha256, "{name} changed: write its new SHA-256 into tests/vectors/SHA256");
        checked += 1;
    }
    assert!(checked > 0, "the SHA256 file names no file");
}
