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

//! Every golden vector of `W9-post-artifact-vectors.json`: a copy of Spiral's
//! `docs/DESIGNS/android/W9-post-artifact-vectors.json`.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use spiral_app_artifact::{
    AgentDm, BridgeCode, BridgeRequest, CAPABILITY_NAMES, Capability, Catalog, CatalogItem,
    CatalogRefusal, DEFAULT_MAX_STATE_BYTES, Fact, Fault, HapticStrength, LivePost, LivePostAction,
    LivePostReadError, MAX_ARTIFACT_BYTES, MAX_BRIDGE_REQUEST_BYTES, MAX_CATALOG_BYTES,
    MAX_CHANGE_WORDING_BYTES, MAX_COUNT_DIGITS, MAX_ECHOED_METHOD_BYTES, MAX_ENTRY_BYTES,
    MAX_EVENT_BYTES, MAX_MANIFEST_BYTES, MAX_POST_CONTENT_BYTES, MAX_PRIVATE_STATE_BYTES,
    MAX_REQUEST_MEMBERS, MAX_TIME_MS, Manifest, MountRefusal, MountVerdict, NARROWEST_ASPECT,
    Origin, OriginCheck, PackRefusal, PublishDestination, Refusal, RequestMember, Resolution,
    SUPPORTED_RUNTIMES, SeedRefusal, WIDEST_ASPECT, artifact_document, artifact_frame_source,
    bridge_request, digest, digest_matches, display_aspect, failure_reply, grant, is_local_agent,
    is_post, mount_verdict, newest_live_post, ok_reply, open, origin_check, pack, pack_template,
    publish_destination, request_content, request_room_name, runtime_supported, seed_check,
    seed_content, shell_csp, template_title, thread_text, time_reply,
};

fn vectors() -> Value {
    serde_json::from_str(include_str!("data/W9-post-artifact-vectors.json")).unwrap()
}

fn hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes).iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The bytes a list of parts makes.
fn bytes(parts: &Value) -> Vec<u8> {
    let mut out = Vec::new();
    for part in parts.as_array().unwrap() {
        if let Some(text) = part["text"].as_str() {
            out.extend_from_slice(text.as_bytes());
        } else if let Some(digits) = part["hex"].as_str() {
            let digits = digits.as_bytes();
            out.extend(
                digits.chunks(2).map(|pair| {
                    u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap()
                }),
            );
        } else if let Some(encoded) = part["base64"].as_str() {
            out.extend(STANDARD.decode(encoded).unwrap());
        } else if let Some(text) = part["repeat"].as_str() {
            let count = usize::try_from(part["count"].as_u64().unwrap()).unwrap();
            out.extend(text.as_bytes().repeat(count));
        } else {
            panic!("not a part: {part}");
        }
    }
    out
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

/// The case's bytes, checked against its own `bytes` and `sha256`.
fn packed(case: &Value) -> Result<Vec<u8>, String> {
    let packed = bytes(&case["packed"]);
    expect("byte count", packed.len() as u64, case["bytes"].as_u64().unwrap())?;
    expect("sha256", digest(&packed), case["sha256"].as_str().unwrap().to_owned())?;
    Ok(packed)
}

fn pack_refusal(wanted: &Value) -> PackRefusal {
    match wanted["refused"].as_str().unwrap() {
        "manifest_too_large" => PackRefusal::ManifestTooLarge,
        "manifest_unreadable" => PackRefusal::ManifestUnreadable,
        "entry_not_named" => PackRefusal::EntryNotNamed,
        "source_not_utf8" => PackRefusal::SourceNotUtf8,
        "too_large" => PackRefusal::TooLarge { byte_count: wanted["byte_count"].as_u64().unwrap() },
        other => panic!("not a pack refusal: {other}"),
    }
}

fn refusal(wanted: &Value) -> Refusal {
    let fault = || match wanted["reason"].as_str().unwrap() {
        "wrong_magic" => Fault::WrongMagic,
        "truncated" => Fault::Truncated,
        "byte_count" => Fault::ByteCount,
        "manifest_not_first" => Fault::ManifestNotFirst,
        "manifest_too_large" => Fault::ManifestTooLarge,
        "entry_not_named" => Fault::EntryNotNamed,
        "trailing_bytes" => Fault::TrailingBytes,
        "source_not_utf8" => Fault::SourceNotUtf8,
        other => panic!("not a reason: {other}"),
    };
    match wanted["refused"].as_str().unwrap() {
        "too_large" => Refusal::TooLarge { byte_count: wanted["byte_count"].as_u64().unwrap() },
        "digest_mismatch" => Refusal::DigestMismatch,
        "not_a_container" => Refusal::NotAContainer(fault()),
        "manifest_unreadable" => Refusal::ManifestUnreadable,
        other => panic!("not a refusal: {other}"),
    }
}

#[test]
fn container_vectors() {
    each("container", 170, |case| {
        let packed = packed(case)?;
        let claim = case.get("claim").unwrap_or(&case["sha256"]).as_str().unwrap();
        let wanted = &case["expect"];
        let opened = open(&packed, claim);
        if !wanted["opens"].as_bool().unwrap() {
            return expect("refusal", opened.err(), Some(refusal(wanted)));
        }
        let artifact = opened.map_err(|refusal| format!("refused: {refusal:?}"))?;
        expect("digest", artifact.digest.as_str(), case["sha256"].as_str().unwrap())?;
        expect("packed byte count", artifact.packed_byte_count, case["bytes"].as_u64().unwrap())?;
        expect("manifest", artifact.manifest.json.as_str(), wanted["manifest"].as_str().unwrap())?;
        expect("entry", artifact.manifest.entry.as_str(), wanted["entry"].as_str().unwrap())?;
        expect("is_compiled", artifact.is_compiled(), wanted["is_compiled"].as_bool().unwrap())?;
        expect(
            "source bytes",
            artifact.source.len() as u64,
            wanted["source_bytes"].as_u64().unwrap(),
        )?;
        expect(
            "source sha256",
            hex(&artifact.source),
            wanted["source_sha256"].as_str().unwrap().to_owned(),
        )
    });
}

#[test]
fn pack_vectors() {
    let vectors = vectors();
    let opened = |name: &str| {
        vectors["container"].as_array().unwrap().iter().find(|case| case["name"] == name).cloned()
    };
    each("pack", 39, |case| {
        if let Some(from) = case["from"].as_str() {
            let from = opened(from).ok_or("no such container case")?;
            let packed = packed(&from)?;
            let artifact = open(&packed, &digest(&packed)).map_err(|error| error.to_string())?;
            let again = pack(&artifact.manifest.json, &artifact.manifest.entry, &artifact.source);
            return expect("bytes", again.as_ref().ok() == Some(&packed), true);
        }
        let wanted = &case["expect"];
        let (manifest, entry, source) = (
            case["manifest"].as_str().unwrap(),
            case["entry"].as_str().unwrap(),
            bytes(&case["source"]),
        );
        let packed = pack(manifest, entry, &source);
        if !wanted["packs"].as_bool().unwrap() {
            return expect("refusal", packed.err(), Some(pack_refusal(wanted)));
        }
        let packed = packed.map_err(|refusal| format!("refused: {refusal:?}"))?;
        expect("bytes", packed.len() as u64, wanted["bytes"].as_u64().unwrap())?;
        expect("sha256", digest(&packed), wanted["sha256"].as_str().unwrap().to_owned())?;
        if let Some(parts) = wanted.get("packed") {
            expect("packed", packed == bytes(parts), true)?;
        }
        // What is packed opens, as it was given.
        let artifact = open(&packed, &digest(&packed)).map_err(|error| error.to_string())?;
        expect("manifest", artifact.manifest.json.as_str(), manifest)?;
        expect("entry", artifact.manifest.entry.as_str(), entry)?;
        expect("source", artifact.source == source, true)
    });
}

#[test]
fn the_limits_are_the_vectors() {
    let vectors = vectors();
    let limits = &vectors["limits"];
    assert_eq!(limits["max_artifact_bytes"].as_u64(), Some(MAX_ARTIFACT_BYTES));
    assert_eq!(limits["max_count_digits"].as_u64(), Some(MAX_COUNT_DIGITS as u64));
    assert_eq!(limits["max_manifest_bytes"].as_u64(), Some(MAX_MANIFEST_BYTES as u64));
    assert_eq!(limits["max_manifest_depth"].as_u64(), Some(spiral_json_depth()));
    assert_eq!(limits["max_entry_bytes"].as_u64(), Some(MAX_ENTRY_BYTES as u64));
    assert_eq!(limits["max_event_bytes"].as_u64(), Some(MAX_EVENT_BYTES as u64));
    assert_eq!(limits["max_post_content_bytes"].as_u64(), Some(MAX_POST_CONTENT_BYTES as u64));
    // What seed_check counts besides the fields: code of exactly the rest
    // passes, one byte more doesn't.
    let overhead = limits["seed_check_overhead_bytes"].as_u64().unwrap() as usize;
    let code = "-".repeat(MAX_POST_CONTENT_BYTES - overhead);
    assert_eq!(seed_check("", "", "", &code, None), Ok(()));
    assert_eq!(seed_check("", "", "", &format!("{code}-"), None), Err(SeedRefusal::TooLarge));
    assert_eq!(limits["default_max_state_bytes"].as_u64(), Some(DEFAULT_MAX_STATE_BYTES));
    assert_eq!(limits["narrowest_aspect"].as_f64(), Some(NARROWEST_ASPECT));
    assert_eq!(limits["widest_aspect"].as_f64(), Some(WIDEST_ASPECT));
    assert_eq!(limits["max_catalog_bytes"].as_u64(), Some(MAX_CATALOG_BYTES as u64));
    assert_eq!(limits["max_request_members"].as_u64(), Some(MAX_REQUEST_MEMBERS as u64));
    assert_eq!(limits["max_change_wording_bytes"].as_u64(), Some(MAX_CHANGE_WORDING_BYTES as u64));
    assert_eq!(strings(&vectors["capability_names"]), CAPABILITY_NAMES);
    assert_eq!(strings(&vectors["supported_runtimes"]), SUPPORTED_RUNTIMES);
    assert_eq!(limits["max_bridge_request_bytes"].as_u64(), Some(MAX_BRIDGE_REQUEST_BYTES as u64));
    assert_eq!(limits["max_private_state_bytes"].as_u64(), Some(MAX_PRIVATE_STATE_BYTES as u64));
    assert_eq!(limits["max_echoed_method_bytes"].as_u64(), Some(MAX_ECHOED_METHOD_BYTES as u64));
    assert_eq!(limits["max_time_ms"].as_i64(), Some(MAX_TIME_MS));
    let strengths: Vec<&str> = HapticStrength::ALL.iter().map(|strength| strength.name()).collect();
    assert_eq!(strings(&vectors["haptic_strengths"]), strengths);
    let codes: Vec<String> = strings(&vectors["bridge_codes"]);
    for code in &codes {
        assert_eq!(bridge_code(code).name(), code.as_str());
    }
    assert_eq!(codes.len(), 5);
}

fn strings(list: &Value) -> Vec<String> {
    list.as_array().unwrap().iter().map(|item| item.as_str().unwrap().to_owned()).collect()
}

/// A list of strings, or `null`.
fn optional_strings(value: &Value) -> Option<Vec<String>> {
    (!value.is_null()).then(|| strings(value))
}

/// The manifest of the case's `manifest` text, packed under its `entry` (or
/// `app.jsx`) with no source, then opened.
fn manifest_of(case: &Value) -> Result<Manifest, String> {
    let entry = case.get("entry").map_or("app.jsx", |entry| entry.as_str().unwrap());
    let packed = pack(case["manifest"].as_str().unwrap(), entry, b"")
        .map_err(|refusal| format!("not packed: {refusal:?}"))?;
    Ok(open(&packed, &digest(&packed))
        .map_err(|refusal| format!("not opened: {refusal:?}"))?
        .manifest)
}

fn names(granted: &[Capability]) -> Vec<String> {
    granted.iter().map(|capability| capability.name().to_owned()).collect()
}

#[test]
fn manifest_vectors() {
    each("manifest", 42, |case| {
        let text = case["manifest"].as_str().unwrap();
        let wanted = &case["expect"];
        if !wanted["readable"].as_bool().unwrap() {
            expect("read from text", Manifest::from_json(text), None)?;
            return expect("packed", pack(text, "app.jsx", b"").is_ok(), false);
        }
        let manifest = manifest_of(case)?;
        expect("read from text", Manifest::from_json(text).as_ref(), Some(&manifest))?;
        expect("app_id", manifest.app_id.as_deref(), wanted["app_id"].as_str())?;
        expect("runtime", manifest.runtime.as_deref(), wanted["runtime"].as_str())?;
        expect("capabilities", manifest.capabilities, optional_strings(&wanted["capabilities"]))?;
        expect("aspect", manifest.aspect.as_str(), wanted["aspect"].as_str().unwrap())?;
        expect(
            "state_channel",
            manifest.state_channel.as_str(),
            wanted["state_channel"].as_str().unwrap(),
        )?;
        expect(
            "max_state_bytes",
            manifest.max_state_bytes,
            wanted["max_state_bytes"].as_u64().unwrap(),
        )?;
        let origin = manifest.origin.map(|origin| (origin.room_id, origin.thread_root));
        let wanted_origin = (!wanted["origin"].is_null()).then(|| {
            let origin = &wanted["origin"];
            (
                origin["room_id"].as_str().unwrap().to_owned(),
                origin["thread_root"].as_str().unwrap().to_owned(),
            )
        });
        expect("origin", origin, wanted_origin)
    });
}

#[test]
fn grant_vectors() {
    each("grant", 27, |case| {
        let requested = case["requested"].as_array().unwrap();
        let wanted = optional_strings(&case["expect"]["granted"]);
        if !requested.iter().all(Value::is_string) {
            // A manifest's capabilities that are no list of strings.
            let manifest = format!(r#"{{"entry":"app.jsx","capabilities":{}}}"#, case["requested"]);
            let read = Manifest::from_json(&manifest).ok_or("unreadable")?;
            return expect("capabilities", (read.capabilities, wanted), (None, None));
        }
        let granted = grant(&strings(&case["requested"])).map(|granted| names(&granted));
        expect("granted", granted, wanted)
    });
}

#[test]
fn runtime_vectors() {
    each("runtime", 19, |case| {
        let runtime = case["runtime"].as_str().unwrap();
        expect(
            "supported",
            runtime_supported(runtime),
            case["expect"]["supported"].as_bool().unwrap(),
        )
    });
}

#[test]
fn aspect_vectors() {
    each("aspect", 30, |case| {
        let ratio = display_aspect(case["aspect"].as_str().unwrap());
        expect("ratio", ratio, case["expect"]["ratio"].as_f64().unwrap())
    });
}

#[test]
fn is_post_vectors() {
    each("is_post", 69, |case| {
        let event = match case["event"].as_str() {
            Some(text) => text.to_owned(),
            None => String::from_utf8(bytes(&case["event"])).unwrap(),
        };
        expect("is_post", is_post(&event), case["expect"]["is_post"].as_bool().unwrap())
    });
}

#[test]
fn mount_vectors() {
    each("mount", 37, |case| {
        let manifest = manifest_of(case)?;
        let verdict = mount_verdict(case["event_runtime"].as_str().unwrap(), &manifest);
        let wanted = &case["expect"];
        let wanted = match wanted["verdict"].as_str().unwrap() {
            "mount" => {
                let granted = strings(&wanted["granted"]);
                let granted = granted.iter().map(|name| Capability::from_name(name).unwrap());
                let runtime = wanted["runtime"].as_str().unwrap().to_owned();
                MountVerdict::Mount { granted: granted.collect(), runtime }
            }
            "needs_newer_app" => MountVerdict::NeedsNewerApp,
            "refused" => MountVerdict::Refused {
                reason: match wanted["reason"].as_str().unwrap() {
                    "no_runtime" => MountRefusal::NoRuntime,
                    "no_app_id" => MountRefusal::NoAppId,
                    "no_capabilities" => MountRefusal::NoCapabilities,
                    "not_granted" => MountRefusal::NotGranted,
                    other => panic!("not a reason: {other}"),
                },
            },
            other => panic!("not a verdict: {other}"),
        };
        expect("verdict", verdict, wanted)
    });
}

/// A case's text: a string, or a list of parts as `bytes` has them.
fn text_of(value: &Value) -> String {
    match value.as_str() {
        Some(text) => text.to_owned(),
        None => String::from_utf8(bytes(value)).unwrap(),
    }
}

#[test]
fn template_vectors() {
    each("template", 35, |case| {
        let manifest = case["manifest"].as_str().unwrap();
        let module = text_of(&case["module"]);
        let wanted = &case["expect"];
        let template = pack_template(manifest, &module, case["title"].as_str().unwrap());
        if !wanted["packs"].as_bool().unwrap() {
            return expect("refusal", template.err(), Some(pack_refusal(wanted)));
        }
        let template = template.map_err(|refusal| format!("refused: {refusal:?}"))?;
        expect("bytes", template.packed.len() as u64, wanted["bytes"].as_u64().unwrap())?;
        expect("sha256", template.sha256.as_str(), wanted["sha256"].as_str().unwrap())?;
        expect("digest of the bytes", digest(&template.packed), template.sha256.clone())?;
        if let Some(parts) = wanted.get("packed") {
            expect("packed", template.packed == bytes(parts), true)?;
        }
        let post = &wanted["post"];
        expect("app_id", template.app_id.as_str(), post["app_id"].as_str().unwrap())?;
        expect("runtime", template.runtime.as_str(), post["runtime"].as_str().unwrap())?;
        expect("aspect", template.aspect.as_str(), post["aspect"].as_str().unwrap())?;
        expect("title", template.title.as_str(), post["title"].as_str().unwrap())?;
        expect("body", post["body"].as_str(), Some(template.title.as_str()))?;
        expect("post sha256", post["sha256"].as_str(), Some(template.sha256.as_str()))?;
        // What is packed opens, as it was given.
        let artifact =
            open(&template.packed, &template.sha256).map_err(|error| error.to_string())?;
        expect("manifest", artifact.manifest.json.as_str(), manifest)?;
        expect("source", artifact.source == module.as_bytes(), true)
    });
}

fn marker_of(value: &Value) -> Option<LivePost> {
    (!value.is_null()).then(|| LivePost {
        room_id: value["room_id"].as_str().unwrap().to_owned(),
        event_id: value["event_id"].as_str().unwrap().to_owned(),
        room_name: value["room_name"].as_str().unwrap().to_owned(),
    })
}

#[test]
fn marker_vectors() {
    each("marker", 28, |case| {
        let event = text_of(&case["event"]);
        let own = case["own_user_id"].as_str().unwrap();
        expect("marker", LivePost::from_event(&event, own), marker_of(&case["expect"]["marker"]))
    });
}

#[test]
fn marker_content_vectors() {
    each("marker_content", 4, |case| {
        let live = marker_of(&case["marker"]).unwrap();
        let text = live.marker_content(
            action(case["action"].as_str().unwrap()),
            case["body"].as_str().unwrap(),
            case["thread_root"].as_str().unwrap(),
        );
        let wanted = &case["expect"];
        expect("text", text.as_str(), wanted["text"].as_str().unwrap())?;
        let content: Value = serde_json::from_str(&text).map_err(|error| error.to_string())?;
        expect("content", &content, &wanted["content"])?;
        let event = format!(r#"{{"type":"m.room.message","sender":"@w:x","content":{text}}}"#);
        expect("read back", LivePost::from_event(&event, "@w:x"), Some(live))
    });
}

fn optional(value: &Value) -> Option<&str> {
    value.as_str()
}

#[test]
fn publish_destination_vectors() {
    each("publish_destination", 23, |case| {
        let live_post = marker_of(&case["live_post"]);
        let destination = publish_destination(
            case["here_room_id"].as_str().unwrap(),
            live_post.as_ref(),
            optional(&case["publish_room_id"]),
            optional(&case["draft_target_room_id"]),
            case["draft_sender"].as_str().unwrap(),
            case["own_user_id"].as_str().unwrap(),
        );
        let wanted = &case["expect"];
        expect(
            "destination",
            destination,
            PublishDestination {
                update: marker_of(&wanted["update"]),
                publish_room_id: wanted["publish_room_id"].as_str().unwrap().to_owned(),
            },
        )
    });
}

/// A case's answer: `marker` (null for none), or `error`.
fn live_post_answer(wanted: &Value) -> Result<Option<LivePost>, LivePostReadError> {
    match wanted["error"].as_str() {
        Some("undecryptable") => Err(LivePostReadError::Undecryptable),
        Some("incomplete") => Err(LivePostReadError::Incomplete),
        Some(other) => panic!("not an error: {other}"),
        None => Ok(marker_of(&wanted["marker"])),
    }
}

#[test]
fn live_post_newest_vectors() {
    each("live_post_newest", 26, |case| {
        let events: Vec<String> = case["events"].as_array().unwrap().iter().map(text_of).collect();
        let newest = newest_live_post(
            case["room_id"].as_str().unwrap(),
            case["thread_root"].as_str().unwrap(),
            case["draft_event_id"].as_str().unwrap(),
            case["own_user_id"].as_str().unwrap(),
            events.iter().map(String::as_str),
        );
        expect("newest", newest, live_post_answer(&case["expect"]))
    });
}

/// The agent rule the destination keeps is `spiral-platform`'s: its
/// `isLocalAgent` vectors, run here too.
#[test]
fn the_agent_rule_is_the_platforms() {
    let vectors: Value =
        serde_json::from_str(include_str!("../../spiral-platform/tests/vectors/room-tools.json"))
            .unwrap();
    let cases: Vec<&Value> =
        vectors.as_array().unwrap().iter().filter(|case| case["area"] == "isLocalAgent").collect();
    assert_eq!(cases.len(), 8);
    for case in cases {
        let local = is_local_agent(case["user"].as_str().unwrap(), case["me"].as_str().unwrap());
        assert_eq!(Some(local), case["ok"].as_bool(), "{}", case["id"]);
    }
}

/// A content case's answer: `content` null for none; else `text` exactly and
/// `content` as JSON, or, for a large one, the text's `bytes` and `sha256`.
fn content_answer(text: Option<String>, wanted: &Value) -> Result<(), String> {
    if wanted.get("content").is_some_and(Value::is_null) {
        return expect("content", text, None);
    }
    let text = text.ok_or("refused")?;
    if let Some(byte_count) = wanted.get("bytes") {
        expect("bytes", text.len() as u64, byte_count.as_u64().unwrap())?;
        return expect(
            "sha256",
            digest(text.as_bytes()),
            wanted["sha256"].as_str().unwrap().into(),
        );
    }
    expect("text", text.as_str(), wanted["text"].as_str().unwrap())?;
    let content: Value = serde_json::from_str(&text).map_err(|error| error.to_string())?;
    expect("content", &content, &wanted["content"])
}

#[test]
fn request_content_vectors() {
    each("request_content", 25, |case| {
        let members: Vec<RequestMember> = case["members"]
            .as_array()
            .unwrap()
            .iter()
            .map(|member| RequestMember {
                user_id: member["user_id"].as_str().unwrap().to_owned(),
                name: member["name"].as_str().unwrap().to_owned(),
            })
            .collect();
        let text = request_content(
            case["body"].as_str().unwrap(),
            case["target_room_id"].as_str().unwrap(),
            case["target_room_name"].as_str().unwrap(),
            &members,
            case["language"].as_str().unwrap(),
            case["own_user_id"].as_str().unwrap(),
        );
        let wanted = &case["expect"];
        if let (Some(text), Some(count)) = (&text, wanted["members_written"].as_u64()) {
            let content: Value = serde_json::from_str(text).map_err(|error| error.to_string())?;
            let members = content["com.spiral.interactive"]["members"].as_array().unwrap();
            expect("members written", members.len() as u64, count)?;
            expect(
                "first",
                members.first().map(|first| &first["user_id"]),
                wanted.get("first_user_id"),
            )?;
        }
        content_answer(text, wanted)
    });
}

/// The two cases of one set of people in two orders hold one text: each is
/// checked against its own, so this keeps them from drifting apart.
#[test]
fn a_request_is_the_same_whatever_order_its_people_come_in() {
    let vectors = vectors();
    let cases = vectors["request_content"].as_array().unwrap();
    let text = |name: &str| {
        let case = cases.iter().find(|case| case["name"] == name).unwrap();
        case["expect"]["text"].as_str().unwrap().to_owned()
    };
    assert_eq!(
        text("members in one order: the requester first, then by MXID in byte order"),
        text("the same members in another order write the same text"),
    );
}

#[test]
fn seed_content_vectors() {
    each("seed_content", 23, |case| {
        let text = seed_content(
            case["thread_root"].as_str().unwrap(),
            case["in_reply_to"].as_str().unwrap(),
            case["body"].as_str().unwrap(),
            case["title"].as_str().unwrap(),
            case["aspect"].as_str().unwrap(),
            &text_of(&case["source"]),
            optional(&case["asks"]),
        );
        if let Some(text) = &text {
            expect("within the ceiling", text.len() <= MAX_POST_CONTENT_BYTES, true)?;
        }
        content_answer(text, &case["expect"])
    });
}

#[test]
fn seed_check_vectors() {
    each("seed_check", 12, |case| {
        let checked = seed_check(
            case["body"].as_str().unwrap(),
            case["title"].as_str().unwrap(),
            case["aspect"].as_str().unwrap(),
            &text_of(&case["source"]),
            optional(&case["asks"]),
        );
        let wanted = match case["expect"]["refusal"].as_str() {
            None => Ok(()),
            Some("no_code") => Err(SeedRefusal::NoCode),
            Some("too_large") => Err(SeedRefusal::TooLarge),
            Some(other) => return Err(format!("not a refusal: {other}")),
        };
        expect("check", checked, wanted)
    });
}

#[test]
fn thread_text_vectors() {
    each("thread_text", 18, |case| {
        let text = thread_text(
            case["thread_root"].as_str().unwrap(),
            case["in_reply_to"].as_str().unwrap(),
            case["text"].as_str().unwrap(),
        );
        content_answer(text, &case["expect"])
    });
}

#[test]
fn request_room_name_vectors() {
    each("request_room_name", 41, |case| {
        let name =
            request_room_name(case["root_text"].as_str().unwrap(), &strings(&case["formats"]));
        expect("name", name.as_deref(), optional(&case["expect"]["name"]))
    });
}

/// The rule is an exact round trip: every name put into any shipped format
/// (iOS's `%1$@` and Android's `%1$s`) reads back as itself, including names
/// with combining marks, joiners, flags, bidi marks, other languages'
/// quotes and `%@`; the empty name reads as none.
#[test]
fn request_room_name_round_trip() {
    let vectors = vectors();
    let section = &vectors["request_room_name_round_trip"];
    let shipped = strings(&section["formats"]);
    let names = strings(&section["names"]);
    assert_eq!(shipped.len(), 40, "the shipped formats changed: regenerate the vectors");
    assert!(names.iter().any(String::is_empty));
    let android: Vec<String> =
        shipped.iter().map(|format| format.replace("%1$@", "%1$s")).collect();
    let mut failures = Vec::new();
    for (formats, hole) in [(&shipped, "%1$@"), (&android, "%1$s")] {
        for format in formats {
            for name in &names {
                let root = format.replacen(hole, name, 1);
                let read = request_room_name(&root, formats);
                let wanted = (!name.is_empty()).then(|| name.clone());
                if read != wanted {
                    failures.push(format!("{format:?} with {name:?}: read {read:?}"));
                }
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} of the round trips failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// A marker's word, as the vectors write it.
fn action(word: &str) -> LivePostAction {
    let action = [LivePostAction::Published, LivePostAction::Updated, LivePostAction::Editing]
        .into_iter()
        .find(|action| action.as_str() == word);
    action.unwrap_or_else(|| panic!("not an action: {word}"))
}

/// A catalogue case's `index_json` text: its `index` written as JSON, its
/// `index_text` exactly, or the index of the earlier case `index_of`.
fn index_text(cases: &[Value], case: &Value) -> String {
    let mut case = case;
    while let Some(name) = case["index_of"].as_str() {
        case = cases.iter().find(|earlier| earlier["name"] == name).unwrap();
    }
    if let Some(text) = case.get("index_text") {
        return text_of(text);
    }
    serde_json::to_string(&case["index"]).unwrap()
}

fn fact_name(fact: Fact) -> &'static str {
    match fact {
        Fact::PlayersSolo => "players_solo",
        Fact::PlayersTwo => "players_two",
        Fact::PlayersGroup => "players_group",
        Fact::Sealed => "sealed",
        Fact::SealedTwo => "sealed_two",
        Fact::Secret => "secret",
        Fact::Turns => "turns",
        Fact::Live => "live",
        Fact::SameForAll => "same_for_all",
        Fact::Score => "score",
        Fact::Names => "names",
        Fact::AgentFills => "agent_fills",
        Fact::Shown => "shown",
        Fact::Together => "together",
    }
}

/// An item as the vectors write it.
fn item_value(item: &CatalogItem) -> Value {
    serde_json::json!({
        "id": item.id,
        "title": item.title,
        "description": item.description,
        "ask": item.ask,
        "aspect": item.aspect,
        "runtime": item.runtime,
        "source": item.source,
        "module": item.module,
        "module_sha256": item.module_sha256,
        "manifest": item.manifest,
        "still": item.still.as_ref().map(|still| serde_json::json!({
            "path": still.path,
            "sha256": still.sha256,
            "language": still.language,
        })),
        "facts": item.facts.iter().map(|fact| fact_name(*fact)).collect::<Vec<_>>(),
        "is_new": item.is_new,
    })
}

fn ids(items: &[&CatalogItem]) -> Vec<String> {
    items.iter().map(|item| item.id.clone()).collect()
}

fn people(value: &Value) -> Option<u32> {
    value.as_u64().map(|people| u32::try_from(people).unwrap())
}

#[test]
fn catalog_vectors() {
    let vectors = vectors();
    let cases = vectors["catalog"].as_array().unwrap();
    each("catalog", 40, |case| {
        let languages = strings(&case["languages"]);
        let parsed = Catalog::parse(&index_text(cases, case), &languages);
        let wanted = &case["expect"];
        if let Some(refused) = wanted["refused"].as_str() {
            let refusal = match refused {
                "newer_format" => CatalogRefusal::NewerFormat,
                "unreadable" => CatalogRefusal::Unreadable,
                other => panic!("not a catalogue refusal: {other}"),
            };
            return expect("refusal", parsed.err(), Some(refusal));
        }
        let catalog = parsed.map_err(|refusal| format!("refused: {refusal:?}"))?;
        let all: Vec<&CatalogItem> = catalog.items().iter().collect();
        expect("item ids", ids(&all), strings(&wanted["item_ids"]))?;
        for item in wanted["items"].as_array().unwrap() {
            let id = item["id"].as_str().unwrap();
            let got = catalog.item(id).ok_or_else(|| format!("no item {id}"))?;
            expect("item", &item_value(got), item)?;
        }
        let newer: Vec<String> = catalog.needs_newer_build().iter().cloned().collect();
        expect("needs newer build", newer, strings(&wanted["needs_newer_build"]))?;
        for order in wanted["sections"].as_array().unwrap() {
            let got: Vec<Value> = catalog
                .sections(people(&order["people"]))
                .iter()
                .map(|section| {
                    serde_json::json!({"id": section.id, "title": section.title, "items": section.items})
                })
                .collect();
            expect(
                &format!("sections for {}", order["people"]),
                &Value::from(got),
                &order["sections"],
            )?;
        }
        for (id, resolution) in wanted["resolve"].as_object().unwrap() {
            let got = match catalog.resolve(id) {
                Resolution::Template(item) if item.id == *id => "template",
                Resolution::Template(_) => "another template",
                Resolution::NeedsNewerApp => "needs_newer_app",
                Resolution::Unknown => "unknown",
            };
            expect(&format!("resolve {id:?}"), got, resolution.as_str().unwrap())?;
        }
        for search in wanted["search"].as_array().unwrap() {
            let found = catalog
                .search(
                    search["query"].as_str().unwrap(),
                    people(&search["people"]),
                    search["section_id"].as_str(),
                )
                .map(|found| ids(&found));
            expect(
                &format!("search {}", search["query"]),
                found,
                (!search["found"].is_null()).then(|| strings(&search["found"])),
            )?;
        }
        expect("introduction", ids(&catalog.introduction()), strings(&wanted["introduction"]))?;
        expect("new items", ids(&catalog.new_items()), strings(&wanted["new_items"]))?;
        if let Some(titles) = wanted["titles_json"].as_str() {
            expect("titles json", catalog.titles_json().as_str(), titles)?;
        }
        Ok(())
    });
}

#[test]
fn catalog_title_vectors() {
    let vectors = vectors();
    let catalogs = vectors["catalog"].as_array().unwrap();
    each("catalog_title", 21, |case| {
        let stored = match case["stored_of"].as_str() {
            Some(name) => {
                let from = catalogs.iter().find(|catalog| catalog["name"] == name).unwrap();
                Catalog::parse(&index_text(catalogs, from), &[]).unwrap().titles_json()
            }
            None => text_of(&case["stored"]),
        };
        let title =
            template_title(&stored, case["app_id"].as_str().unwrap(), &strings(&case["languages"]));
        expect("title", title.as_deref(), case["expect"]["title"].as_str())
    });
}

#[test]
fn catalog_digest_vectors() {
    each("catalog_digest", 10, |case| {
        let matches = digest_matches(&bytes(&case["bytes"]), case["expected"].as_str().unwrap());
        expect("matches", matches, case["expect"]["matches"].as_bool().unwrap())
    });
}

fn bridge_code(name: &str) -> BridgeCode {
    match name {
        "conflict" => BridgeCode::Conflict,
        "gone" => BridgeCode::Gone,
        "rejected" => BridgeCode::Rejected,
        "unavailable" => BridgeCode::Unavailable,
        "full" => BridgeCode::Full,
        other => panic!("not a code: {other}"),
    }
}

/// A vector's text: a string, or a list of parts as `bytes` has them.
fn utf8_of(value: &Value) -> String {
    match value.as_str() {
        Some(text) => text.to_owned(),
        None => String::from_utf8(bytes(value)).unwrap(),
    }
}

fn strength_of(name: &str) -> HapticStrength {
    HapticStrength::ALL.into_iter().find(|strength| strength.name() == name).unwrap()
}

/// A written op or state against the vectors: its text, or for a large one
/// its UTF-8 length (`…_bytes`) and SHA-256 (`…_sha256`).
fn json_text(key: &str, wanted: &Value, got: &str) -> Result<(), String> {
    if let Some(text) = wanted[key].as_str() {
        return expect(key, got, text);
    }
    expect(key, got.len() as u64, wanted[format!("{key}_bytes")].as_u64().unwrap())?;
    expect(key, hex(got.as_bytes()), wanted[format!("{key}_sha256")].as_str().unwrap().to_owned())
}

#[test]
fn bridge_request_vectors() {
    each("bridge_request", 108, |case| {
        let args = utf8_of(&case["args"]);
        if let Some(length) = case["args_bytes"].as_u64() {
            expect("args bytes", args.len() as u64, length)?;
        }
        let granted: Vec<Capability> = strings(&case["granted"])
            .iter()
            .map(|name| Capability::from_name(name).unwrap())
            .collect();
        let got = bridge_request(case["method"].as_str().unwrap(), &args, &granted);
        let wanted = &case["expect"];
        if let Some(code) = wanted["refused"].as_str() {
            let reply = failure_reply(bridge_code(code), wanted["message"].as_str().unwrap());
            expect("reply as built", reply.as_str(), wanted["reply"].as_str().unwrap())?;
            return expect("request", got, BridgeRequest::Refused { reply_json: reply });
        }
        let wanted = match wanted["request"].as_str().unwrap() {
            "app_context" => BridgeRequest::AppContext,
            "members" => BridgeRequest::Members,
            "shared_read" => BridgeRequest::SharedRead,
            "private_read" => BridgeRequest::PrivateRead,
            "time" => BridgeRequest::Time,
            "expand" => BridgeRequest::Expand,
            "haptic" => BridgeRequest::Haptic {
                strength: strength_of(wanted["strength"].as_str().unwrap()),
            },
            "shared_write" => {
                let BridgeRequest::SharedWrite { op_json, summary_json } = &got else {
                    return Err(format!("request: {got:?}, not a shared write"));
                };
                json_text("op_json", wanted, op_json)?;
                return expect(
                    "summary_json",
                    summary_json.as_deref(),
                    wanted["summary_json"].as_str(),
                );
            }
            "private_write" => {
                let BridgeRequest::PrivateWrite { state_json } = &got else {
                    return Err(format!("request: {got:?}, not a private write"));
                };
                return json_text("state_json", wanted, state_json);
            }
            other => panic!("not a request: {other}"),
        };
        expect("request", got, wanted)
    });
}

#[test]
fn bridge_reply_vectors() {
    each("bridge_reply", 22, |case| {
        let text = match case["code"].as_str() {
            Some(code) => failure_reply(bridge_code(code), case["message"].as_str().unwrap()),
            None => ok_reply(case["data"].as_str()),
        };
        expect("text", text.as_str(), case["expect"]["text"].as_str().unwrap())?;
        let reply: Value = serde_json::from_str(&text).map_err(|error| error.to_string())?;
        expect("no request id", reply.get("id"), None)
    });
}

#[test]
fn bridge_time_vectors() {
    each("bridge_time", 12, |case| {
        let text =
            time_reply(case["wall_ms"].as_i64().unwrap(), case["floor_ms"].as_i64().unwrap());
        expect("text", text.as_str(), case["expect"]["text"].as_str().unwrap())
    });
}

#[test]
fn artifact_document_vectors() {
    each("artifact_document", 22, |case| {
        let source = match case["source"].as_str() {
            Some(text) => text.as_bytes().to_vec(),
            None => bytes(&case["source"]),
        };
        let document = artifact_document(
            &source,
            case["is_compiled"].as_bool().unwrap(),
            case["origin"].as_str().unwrap(),
            case["shell_origin"].as_str().unwrap(),
        );
        let wanted = &case["expect"];
        expect("csp", document.csp.as_str(), wanted["csp"].as_str().unwrap())?;
        match wanted["html"].as_str() {
            Some(html) => expect("html", document.html.as_str(), html),
            None => {
                expect(
                    "html bytes",
                    document.html.len() as u64,
                    wanted["html_bytes"].as_u64().unwrap(),
                )?;
                expect(
                    "html sha256",
                    hex(document.html.as_bytes()),
                    wanted["html_sha256"].as_str().unwrap().to_owned(),
                )
            }
        }
    });
}

#[test]
fn shell_csp_vectors() {
    each("shell_csp", 19, |case| {
        let origin = case["shell_origin"].as_str().unwrap();
        let wanted = &case["expect"];
        expect("csp", shell_csp(origin).as_str(), wanted["csp"].as_str().unwrap())?;
        expect(
            "frame source",
            artifact_frame_source(origin).as_deref(),
            wanted["frame_source"].as_str(),
        )
    });
}

/// Every section of the vectors, and the test that runs it. A section no
/// test reads would be a contract nobody holds: adding one means adding its
/// harness here.
const SECTIONS: [(&str, &str); 35] = [
    ("about", "prose"),
    ("format", "prose, one entry per case section (checked below)"),
    ("limits", "the_limits_are_the_vectors"),
    ("capability_names", "the_limits_are_the_vectors"),
    ("supported_runtimes", "the_limits_are_the_vectors"),
    ("container", "container_vectors"),
    ("pack", "pack_vectors"),
    ("manifest", "manifest_vectors"),
    ("grant", "grant_vectors"),
    ("runtime", "runtime_vectors"),
    ("aspect", "aspect_vectors"),
    ("is_post", "is_post_vectors"),
    ("mount", "mount_vectors"),
    ("template", "template_vectors"),
    (
        "content",
        "matrix-sdk-ffi spiral_post::tests::every_content_vector_is_what_the_sdk_reads_back",
    ),
    ("marker", "marker_vectors"),
    ("marker_content", "marker_content_vectors"),
    ("catalog", "catalog_vectors"),
    ("catalog_title", "catalog_title_vectors"),
    ("catalog_digest", "catalog_digest_vectors"),
    ("publish_destination", "publish_destination_vectors"),
    ("live_post_newest", "live_post_newest_vectors"),
    ("request_content", "request_content_vectors"),
    ("seed_content", "seed_content_vectors"),
    ("seed_check", "seed_check_vectors"),
    ("thread_text", "thread_text_vectors"),
    ("request_room_name", "request_room_name_vectors"),
    ("request_room_name_round_trip", "request_room_name_round_trip"),
    ("haptic_strengths", "the_limits_are_the_vectors"),
    ("bridge_codes", "the_limits_are_the_vectors"),
    ("bridge_request", "bridge_request_vectors"),
    ("bridge_reply", "bridge_reply_vectors"),
    ("bridge_time", "bridge_time_vectors"),
    ("artifact_document", "artifact_document_vectors"),
    ("shell_csp", "shell_csp_vectors"),
];

#[test]
fn every_section_has_a_harness() {
    let vectors = vectors();
    let mut sections: Vec<&str> = vectors.as_object().unwrap().keys().map(String::as_str).collect();
    let mut known: Vec<&str> = SECTIONS.iter().map(|(section, _)| *section).collect();
    sections.sort_unstable();
    known.sort_unstable();
    assert_eq!(sections, known, "a section without a harness, or a harness without a section");

    let mut described: Vec<&str> =
        vectors["format"].as_object().unwrap().keys().map(String::as_str).collect();
    let mut cases: Vec<&str> = SECTIONS
        .iter()
        .map(|(section, _)| *section)
        .filter(|section| vectors[*section].is_array() && vectors[*section][0].is_object())
        .collect();
    cases.push("bytes");
    described.sort_unstable();
    cases.sort_unstable();
    assert_eq!(described, cases, "every case section is described in `format`, and only those");
}

/// The depth the manifest's reader stops at, measured: a manifest exactly
/// that deep opens, one level more does not.
fn spiral_json_depth() -> u64 {
    let manifest = |levels: usize| {
        format!(r#"{{"entry":"app.jsx","x":{}{}}}"#, "[".repeat(levels - 1), "]".repeat(levels - 1))
    };
    // Written by hand: a packer refuses what a reader can't read.
    let opens = |levels: usize| {
        let manifest = manifest(levels);
        let packed = format!("SPIRALv1\nmanifest.json\n{}\n{manifest}app.jsx\n0\n", manifest.len());
        open(packed.as_bytes(), &digest(packed.as_bytes())).is_ok()
    };
    let depth = (2..1000).find(|&levels| !opens(levels)).unwrap() - 1;
    depth as u64
}

/// The copy `name` is the docs' file, byte for byte: its SHA-256 is recorded
/// beside it, and checked against Spiral's docs.
///
/// The docs are looked for in `SPIRAL_DOCS_DIR` when it is set, and then they
/// must be there: a CI job sets it, so it cannot pass without comparing.
/// Unset, they are looked for beside this repository (`../docs`), and only
/// the recorded SHA-256 is checked when they are not there.
fn is_the_docs_file(name: &str, copy: &[u8]) {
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
        Ok(theirs) => assert_eq!(hex(&theirs), recorded, "the docs' {name} changed: copy it"),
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
        "W9-post-artifact-vectors.json",
        include_bytes!("data/W9-post-artifact-vectors.json"),
    );
}

#[test]
fn the_draft_origin_vectors_are_the_docs_file() {
    is_the_docs_file(
        "post-draft-origin-vectors.json",
        include_bytes!("data/post-draft-origin-vectors.json"),
    );
}

#[test]
fn the_edit_content_vectors_are_the_docs_file() {
    // Run through the FFI (`Room::spiral_post_edit_content`, against a mock
    // server): the edit is the SDK's `make_edit_event` of the post's content.
    is_the_docs_file(
        "post-edit-content-vectors.json",
        include_bytes!("data/post-edit-content-vectors.json"),
    );
}

/// Every case of `post-draft-origin-vectors.json`, a copy of Spiral's
/// `docs/DESIGNS/android/post-draft-origin-vectors.json`.
#[test]
fn draft_origin_vectors() {
    let vectors: Value =
        serde_json::from_str(include_str!("data/post-draft-origin-vectors.json")).unwrap();
    let cases = vectors["origin_check"].as_array().unwrap();
    assert!(!cases.is_empty());
    let failures: Vec<String> = cases
        .iter()
        .filter_map(|case| {
            let origin = Origin {
                room_id: case["origin"]["room_id"].as_str().unwrap().to_owned(),
                thread_root: case["origin"]["thread_root"].as_str().unwrap().to_owned(),
            };
            let agent_dms: Vec<AgentDm> = case["agent_dms"]
                .as_array()
                .unwrap()
                .iter()
                .map(|dm| AgentDm {
                    agent_user_id: dm["agent_user_id"].as_str().unwrap().to_owned(),
                    owner_dm_room_id: dm["owner_dm_room_id"].as_str().unwrap().to_owned(),
                })
                .collect();
            let root = (!case["root_event"].is_null()).then(|| text_of(&case["root_event"]));
            let answer = origin_check(
                &origin,
                &agent_dms,
                root.as_deref(),
                case["own_user_id"].as_str().unwrap(),
            );
            let wanted = match case["expect"].as_str().unwrap() {
                "thread" => OriginCheck::Thread,
                "not_thread" => OriginCheck::NotThread,
                "root_not_at_hand" => OriginCheck::RootNotAtHand,
                other => panic!("not an answer: {other}"),
            };
            (answer != wanted)
                .then(|| format!("{}: got {answer:?}, wanted {wanted:?}", case["name"]))
        })
        .collect();
    assert!(failures.is_empty(), "origin_check:\n{}", failures.join("\n"));
}
