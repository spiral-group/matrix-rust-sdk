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

//! Mangled inputs, many of them: nothing panics, and what opens still keeps
//! every rule. A fixed seed, so a failure is the same failure every run.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use spiral_app_artifact::{
    BridgeRequest, CAPABILITY_NAMES, Capability, LivePost, MAX_BRIDGE_REQUEST_BYTES,
    MAX_EVENT_BYTES, MAX_POST_CONTENT_BYTES, MAX_PRIVATE_STATE_BYTES, MountVerdict,
    NARROWEST_ASPECT, RequestMember, WIDEST_ASPECT, artifact_csp, artifact_document,
    artifact_frame_source, bridge_request, digest, display_aspect, entry_name_allowed, grant,
    is_post, mount_verdict, newest_live_post, ok_reply, open, origin_allowed, pack,
    publish_destination, request_content, request_room_name, runtime_supported, seed_content,
    shell_csp, thread_text,
};

/// xorshift64*: enough to scatter bytes, and the same every run.
struct Bytes(u64);

impl Bytes {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    fn below(&mut self, bound: usize) -> usize {
        usize::try_from(self.next() % bound as u64).unwrap()
    }

    /// Bytes drawn mostly from `alphabet`, now and then any byte at all.
    fn text(&mut self, alphabet: &[u8], length: usize) -> Vec<u8> {
        (0..length)
            .map(|_| {
                if self.below(16) == 0 {
                    self.next().to_le_bytes()[0]
                } else {
                    alphabet[self.below(alphabet.len())]
                }
            })
            .collect()
    }
}

const MANIFEST: &str = r#"{"app_id":"poll","runtime":"1.3","entry":"app.jsx","aspect":"4:3","capabilities":["time.read","ui.expand"],"limits":{"max_state_bytes":16384},"origin":{"room_id":"!r:x","thread_root":"$t"}}"#;

#[test]
fn a_mangled_container_is_refused_or_keeps_every_rule() {
    let good = pack(MANIFEST, "app.jsx", "export default () => null;".as_bytes()).unwrap();
    let mut bytes = Bytes(0x5eed_0001);
    let mut opened = 0;
    for _ in 0..20_000 {
        let mut packed = good.clone();
        for _ in 0..=bytes.below(4) {
            let at = bytes.below(packed.len());
            match bytes.below(3) {
                0 => packed[at] = bytes.next().to_le_bytes()[0],
                1 => drop(packed.remove(at)),
                _ => packed.insert(at, b"\"/.:[]{}\\0a\n"[bytes.below(12)]),
            }
        }
        // The claim is the bytes' own digest: past the digest check, into the
        // reader.
        let Ok(artifact) = open(&packed, &digest(&packed)) else { continue };
        opened += 1;
        assert!(entry_name_allowed(&artifact.manifest.entry), "{:?}", artifact.manifest.entry);
        assert_eq!(
            pack(&artifact.manifest.json, &artifact.manifest.entry, &artifact.source),
            Ok(packed)
        );
        let ratio = display_aspect(&artifact.manifest.aspect);
        assert!((NARROWEST_ASPECT..=WIDEST_ASPECT).contains(&ratio));
        if let MountVerdict::Mount { granted, .. } = mount_verdict("1", &artifact.manifest) {
            let requested = artifact.manifest.capabilities.as_deref().unwrap();
            assert_eq!(grant(requested), Some(granted));
            assert!(runtime_supported(artifact.manifest.runtime.as_deref().unwrap()));
        }
    }
    assert!(opened > 0, "nothing opened: the mangling is too heavy to test anything");
}

#[test]
fn hostile_text_never_panics_and_keeps_the_bounds() {
    let mut bytes = Bytes(0x5eed_0002);
    for _ in 0..20_000 {
        let length = bytes.below(24);
        let text = String::from_utf8_lossy(&bytes.text(b"0123456789.:-+e xa", length)).into_owned();
        let ratio = display_aspect(&text);
        assert!(ratio == 1.0 || (NARROWEST_ASPECT..=WIDEST_ASPECT).contains(&ratio), "{text:?}");
        let _ = runtime_supported(&text);
        let _ = entry_name_allowed(&text);
        let _ = grant(&[text.as_str()]);

        let length = bytes.below(96);
        let event = bytes.text(br#"{}[]":,typecontentmsgm.room.messagecom.spiral.app 1e9"#, length);
        let _ = is_post(&String::from_utf8_lossy(&event));
    }
}

#[test]
fn deep_and_large_events_are_no_post_and_no_panic() {
    let post = r#"{"type":"m.room.message","content":{"msgtype":"com.spiral.app","body":"P","app_id":"a","sha256":"0","url":"mxc://x/y"},"unsigned":"#;
    for depth in [126, 127, 1_000, 30_000] {
        let deep = format!("{post}{}{}}}", "[".repeat(depth), "]".repeat(depth));
        assert_eq!(is_post(&deep), depth < 127 && deep.len() <= MAX_EVENT_BYTES, "{depth}");
        let unclosed = format!("{post}{}", "{\"a\":".repeat(depth));
        assert!(!is_post(&unclosed));
    }
    for length in [MAX_EVENT_BYTES + 1, 4 * 1024 * 1024] {
        let large = format!("{post}\"{}\"}}", "x".repeat(length));
        assert!(!is_post(&large));
    }
}

/// `text` trimmed as iOS trims (`CharacterSet.whitespacesAndNewlines`):
/// Unicode `White_Space` and U+200B.
fn swift_trimmed(text: &str) -> &str {
    text.trim_matches(|c: char| c.is_whitespace() || c == '\u{200B}')
}

fn swift_blank(text: &str) -> bool {
    swift_trimmed(text).is_empty()
}

/// Whatever a thread's messages are given, what is written is one JSON
/// object that says what was given, and nothing panics.
#[test]
fn hostile_thread_messages_never_panic_and_read_back() {
    let mut bytes = Bytes(0x5eed_0003);
    let alphabet = "\"\\/{}[]:,\u{0}\u{1f}\u{7f}\n\t \u{a0}\u{3000}\u{2028}\u{200b}é\u{301}й👩‍👧«»%1$s%1$@@:assistant-agent-!$x".as_bytes();
    let text = |bytes: &mut Bytes| {
        let length = bytes.below(40);
        String::from_utf8_lossy(&bytes.text(alphabet, length)).into_owned()
    };
    for _ in 0..5_000 {
        let [a, b, c, d, e, f] = std::array::from_fn(|_| text(&mut bytes));
        let members = vec![
            RequestMember { user_id: a.clone(), name: b.clone() },
            RequestMember { user_id: c.clone(), name: d.clone() },
        ];
        if let Some(request) = request_content(&a, &b, &c, &members, &d, &e) {
            let content: serde_json::Value = serde_json::from_str(&request).unwrap();
            assert_eq!(content["body"], a.as_str());
            assert_eq!(content["com.spiral.interactive"]["target_room_id"], b.as_str());
            assert_eq!(content["com.spiral.interactive"]["v"], 1);
        } else {
            assert!(swift_blank(&b));
        }
        if let Some(seed) = seed_content(&a, &b, &c, &d, &e, &f, Some(&a)) {
            assert!(seed.len() <= MAX_POST_CONTENT_BYTES);
            let content: serde_json::Value = serde_json::from_str(&seed).unwrap();
            assert_eq!(content["com.spiral.seed"]["source"], f.as_str());
            assert_eq!(content["m.relates_to"]["event_id"], a.as_str());
            assert_eq!(content["m.relates_to"]["m.in_reply_to"]["event_id"], b.as_str());
        } else {
            assert!(swift_blank(&a) || swift_blank(&b) || swift_blank(&f));
        }
        if let Some(words) = thread_text(&a, &b, &c) {
            let content: serde_json::Value = serde_json::from_str(&words).unwrap();
            assert_eq!(content["body"], swift_trimmed(&c));
        } else {
            assert!(swift_blank(&a) || swift_blank(&b) || swift_blank(&c));
        }
        let live_post = LivePost { room_id: a.clone(), event_id: b.clone(), room_name: c.clone() };
        let destination = publish_destination(&a, Some(&live_post), Some(&d), Some(&e), &f, &c);
        assert!(
            [a.as_str(), d.as_str(), e.as_str()].contains(&destination.publish_room_id.as_str())
        );
        if let Some(name) = request_room_name(&a, &[b, c, d]) {
            assert!(!name.is_empty() && a.contains(&name));
        }
    }
}

#[test]
fn a_huge_seed_is_refused_not_built_past_the_ceiling() {
    let source = "\"".repeat(4 * 1024 * 1024);
    assert_eq!(seed_content("$r", "$r", "", "", "", &source, None), None);
    let words = "x".repeat(4 * 1024 * 1024);
    assert_eq!(thread_text("$r", "$r", &words).map(|text| text.len() > words.len()), Some(true));
}

/// Mangled events of a thread's read never panic, and whatever marker comes
/// back is one of them, read as one's own.
#[test]
fn a_mangled_thread_read_never_panics() {
    let mut bytes = Bytes(0x5eed_0004);
    let own = "@o:x";
    let marker = format!(
        r#"{{"type":"m.room.message","event_id":"$m","sender":"{own}","content":{{"com.spiral.live_post":{{"room_id":"!r:x","event_id":"$p"}}}}}}"#
    );
    let encrypted = format!(r#"{{"type":"m.room.encrypted","event_id":"$u","sender":"{own}"}}"#);
    let alphabet = marker.as_bytes();
    for _ in 0..5_000 {
        let events: Vec<String> = (0..bytes.below(6))
            .map(|_| match bytes.below(4) {
                0 => marker.clone(),
                1 => encrypted.clone(),
                _ => {
                    let length = bytes.below(marker.len() + 1);
                    String::from_utf8_lossy(&bytes.text(alphabet, length)).into_owned()
                }
            })
            .collect();
        let draft = if bytes.below(2) == 0 { "$root" } else { "$m" };
        if let Ok(Some(live)) =
            newest_live_post("!r:x", "$root", draft, own, events.iter().map(String::as_str))
        {
            assert!(
                events.iter().any(|event| LivePost::from_event(event, own) == Some(live.clone()))
            );
        }
    }
}

/// Whatever a frame sends, the decoder never panics: a refusal is a failure
/// envelope the shell reads, a write's texts read back as objects, a kept
/// state stays within its bound, and nothing past the size cap is read.
#[test]
fn a_hostile_request_is_refused_or_keeps_its_shape() {
    let mut bytes = Bytes(0x5eed_0005);
    let alphabet = br#"{}[]":,0123456789.-+eE truefalsnul\/"opstatesummarystrengthheavy"#;
    let methods: Vec<String> = CAPABILITY_NAMES
        .iter()
        .map(|name| (*name).to_owned())
        .chain(["spike.report", "", "UI.HAPTIC", "ui.haptic\u{0}"].map(ToOwned::to_owned))
        .collect();
    for _ in 0..20_000 {
        let method = &methods[bytes.below(methods.len())];
        let granted: Vec<Capability> =
            Capability::ALL.into_iter().filter(|_| bytes.below(4) != 0).collect();
        let length = bytes.below(80);
        let mut args = String::from_utf8_lossy(&bytes.text(alphabet, length)).into_owned();
        if bytes.below(3) == 0 {
            let prefix = ["{\"op\":", "{\"state\":", "{\"strength\":", "{\"op\":{\"set\":"];
            args.insert_str(0, prefix[bytes.below(prefix.len())]);
        }
        match bridge_request(method, &args, &granted) {
            BridgeRequest::Refused { reply_json } => {
                let reply: serde_json::Value = serde_json::from_str(&reply_json).unwrap();
                assert_eq!(reply["ok"], false);
                assert_eq!(reply["code"], "rejected");
                assert!(reply["message"].is_string());
            }
            BridgeRequest::SharedWrite { op_json, summary_json } => {
                assert!(serde_json::from_str::<serde_json::Value>(&op_json).unwrap().is_object());
                if let Some(summary) = summary_json {
                    assert!(
                        serde_json::from_str::<serde_json::Value>(&summary).unwrap().is_object()
                    );
                }
            }
            BridgeRequest::PrivateWrite { state_json } => {
                assert!(state_json.len() <= MAX_PRIVATE_STATE_BYTES);
                assert!(
                    serde_json::from_str::<serde_json::Value>(&state_json).unwrap().is_object()
                );
            }
            _ => {}
        }
        let _ = ok_reply(Some(args.as_str()));
    }
}

#[test]
fn a_request_past_the_cap_is_never_read() {
    let all = Capability::ALL;
    for args in [
        format!("{{\"op\":{}}}", "[".repeat(MAX_BRIDGE_REQUEST_BYTES)),
        "x".repeat(4 * 1024 * 1024),
        format!("{{\"state\":{{\"s\":\"{}\"}}}}", "x".repeat(MAX_BRIDGE_REQUEST_BYTES)),
    ] {
        for method in CAPABILITY_NAMES {
            let BridgeRequest::Refused { reply_json } = bridge_request(method, &args, &all) else {
                panic!("{method} read a request past the cap");
            };
            assert!(reply_json.contains("request too large"));
        }
    }
    // Deep, within the cap: refused as a shape, never a stack.
    let deep = format!("{{\"op\":{}{}}}", "[".repeat(30_000), "]".repeat(30_000));
    assert!(matches!(
        bridge_request("state.shared.write", &deep, &all),
        BridgeRequest::Refused { .. }
    ));
}

/// Whatever a module holds, its document has our two scripts and no other,
/// and nothing in the module reaches the markup.
#[test]
fn a_hostile_module_never_escapes_its_element() {
    let mut bytes = Bytes(0x5eed_0006);
    let alphabet = b"<>/\\\"'!-script SCRIPT</ScRiPt>\n\x00\xe2\x80\xa8\xff";
    for _ in 0..5_000 {
        let length = bytes.below(120);
        let source = bytes.text(alphabet, length);
        let document = artifact_document(
            &source,
            bytes.below(2) == 0,
            "spiral-app://a-0",
            "spiral-app://shell",
        );
        assert_eq!(document.html.matches('<').count(), 25, "{source:?}");
        assert_eq!(document.html.to_ascii_lowercase().matches("<script").count(), 2);
        assert_eq!(document.html.to_ascii_lowercase().matches("</script").count(), 2);
    }
}

/// Whatever the origins, a policy has its fixed directives and no other.
#[test]
fn a_hostile_origin_never_adds_a_directive() {
    let mut bytes = Bytes(0x5eed_0007);
    let alphabet = b"abz09-.+:/;, '*\"\nhttpsspiral-app";
    // Real origins, alone or with hostile text after them, so both the
    // allowed and the refused paths are walked.
    let real = [
        "spiral-app://a-0f",
        "spiral-app://shell",
        "https://a0f.b1e.spiral-post.invalid",
        "https://shell.spiral-post.invalid",
    ];
    let lists = ["script-src", "style-src", "img-src", "font-src", "media-src", "frame-ancestors"];
    let (mut allowed, mut refused) = (0, 0);
    for _ in 0..20_000 {
        let [origin, shell] = std::array::from_fn(|_| {
            let length = bytes.below(32);
            let noise = String::from_utf8_lossy(&bytes.text(alphabet, length)).into_owned();
            match bytes.below(4) {
                0 => noise,
                1 => real[bytes.below(real.len())].to_owned(),
                _ => format!("{}{noise}", real[bytes.below(real.len())]),
            }
        });
        let names = |policy: &str| -> Vec<String> {
            policy
                .split("; ")
                .map(|directive| directive.split(' ').next().unwrap().to_owned())
                .collect()
        };
        let artifact = artifact_csp(&origin, &shell);
        assert_eq!(names(&artifact).len(), 15, "{artifact}");
        assert!(!artifact.contains('*') && !artifact.contains('\n'), "{artifact}");
        let source = |policy: &str, name: &str| -> String {
            let prefix = format!("{name} ");
            let directive = policy.split("; ").find(|directive| directive.starts_with(&prefix));
            directive.unwrap()[prefix.len()..].to_owned()
        };
        if origin_allowed(&origin) && origin_allowed(&shell) {
            allowed += 1;
            assert_eq!(source(&artifact, "frame-ancestors"), shell, "{artifact}");
        } else {
            refused += 1;
            for name in lists {
                assert_eq!(source(&artifact, name), "'none'", "{name} in {artifact}");
            }
        }
        let shell_policy = shell_csp(&shell);
        assert_eq!(names(&shell_policy).len(), 9, "{shell_policy}");
        assert_eq!(shell_policy.matches('*').count(), usize::from(shell_policy.contains("://*.")));
        if artifact_frame_source(&shell).is_none() {
            for name in ["script-src", "style-src", "frame-src"] {
                assert_eq!(source(&shell_policy, name), "'none'", "{name} in {shell_policy}");
            }
        }
    }
    assert!(allowed > 1_000 && refused > 1_000, "{allowed} allowed, {refused} refused");
}
