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

//! The budget against a real Megolm encryption: a seed of
//! exactly `MAX_POST_CONTENT_BYTES`, encrypted by the SDK's own outbound
//! group session as a send encrypts it, in a worst-case Synapse PDU, fits
//! 65,536 bytes with the margin untouched; one byte more does not.

use std::sync::Arc;

use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};
use matrix_sdk_crypto::{
    EncryptionSettings,
    olm::{Account, OutboundGroupSession},
};
use ruma::{OwnedDeviceId, RoomId, UserId, events::AnyMessageLikeEventContent, serde::Raw};
use serde_json::{Value, json};

use super::{
    AES_BLOCK_BYTES, MARGIN_BYTES, MAX_ID_BYTES, MAX_PDU_BYTES, MAX_POST_CONTENT_BYTES,
    MEGOLM_FRAMING_BYTES, PDU_FIXED_BYTES, PDU_IDENTIFIERS, PLAINTEXT_WRAPPER_BYTES,
};
use crate::seed_content;

/// An identifier of `MAX_ID_BYTES` bytes starting with `sigil`, nothing in
/// it JSON escapes.
fn longest(sigil: &str) -> String {
    format!("{sigil}{}", "a".repeat(MAX_ID_BYTES - sigil.len()))
}

/// The seed of exactly the budget, in a thread on the longest event ID.
fn seed_at_budget() -> String {
    let root = longest("$");
    let empty = seed_content(&root, &root, "", "", "", "-", None).unwrap().len();
    let source = "-".repeat(1 + MAX_POST_CONTENT_BYTES - empty);
    let seed = seed_content(&root, &root, "", "", "", &source, None).unwrap();
    assert_eq!(seed.len(), MAX_POST_CONTENT_BYTES);
    seed
}

/// The size of the PDU Synapse measures, as canonical JSON, for `text` sent
/// raw into the longest room by the longest sender's longest device, as
/// the SDK encrypts it; and the length of the Megolm message's AES
/// ciphertext, as its framing says.
async fn pdu_bytes(text: &str) -> (usize, usize) {
    // `Room::send_raw` takes the app's text as a `serde_json::Value`.
    let value: Value = serde_json::from_str(text).unwrap();
    let raw: Raw<AnyMessageLikeEventContent> = Raw::new(&value).unwrap().cast_unchecked();

    let user_id = UserId::parse(format!("@{}:x", "u".repeat(MAX_ID_BYTES - 3))).unwrap();
    let device_id: OwnedDeviceId = "D".repeat(MAX_ID_BYTES).into();
    let room_id = RoomId::parse(format!("!{}:x", "r".repeat(MAX_ID_BYTES - 3))).unwrap();
    assert_eq!((user_id.as_str().len(), room_id.as_str().len()), (MAX_ID_BYTES, MAX_ID_BYTES));
    let account = Account::with_device_id(&user_id, &device_id);
    let session = OutboundGroupSession::new(
        device_id,
        Arc::new(account.identity_keys()),
        &room_id,
        EncryptionSettings::default(),
    )
    .unwrap();
    let encrypted = session.encrypt("m.room.message", &raw).await;
    let mut content: Value = serde_json::from_str(encrypted.content.json().get()).unwrap();

    // A Megolm message: its version, the message index (tag 0x08, a varint),
    // the ciphertext (tag 0x12, a 3-byte length), then MAC and signature.
    // The session's first message has index 0, one varint byte; the worst
    // case is an index of 5.
    let ciphertext = STANDARD_NO_PAD.decode(content["ciphertext"].as_str().unwrap()).unwrap();
    assert_eq!((ciphertext[1], ciphertext[2], ciphertext[3]), (0x08, 0, 0x12));
    let aes = ciphertext.len() - (1 + 2 + 1 + 3 + 8 + 64);
    let worst = ciphertext.len() - 2 + 6;
    assert_eq!(worst, aes + MEGOLM_FRAMING_BYTES);
    content["ciphertext"] = Value::String("c".repeat(unpadded_base64(worst)));

    let server = "s".repeat(MAX_ID_BYTES);
    let reference = format!("${}", "h".repeat(43));
    let pdu = json!({
        "auth_events": vec![reference.clone(); 3],
        "content": content,
        "depth": i64::MAX,
        "event_id": longest("$"),
        "hashes": {"sha256": "x".repeat(43)},
        "origin": server,
        "origin_server_ts": 9_999_999_999_999_u64,
        "prev_events": vec![reference; 10],
        "room_id": room_id,
        "sender": user_id,
        "signatures": {server: {format!("ed25519:{}", "k".repeat(32)): "g".repeat(86)}},
        "type": "m.room.encrypted",
        "unsigned": {"age_ts": 9_999_999_999_999_u64},
    });
    (serde_json::to_string(&pdu).unwrap().len(), aes)
}

/// How many characters unpadded base64 writes `bytes` bytes in.
fn unpadded_base64(bytes: usize) -> usize {
    (4 * bytes).div_ceil(3)
}

#[tokio::test]
async fn a_seed_of_exactly_the_budget_fits_once_encrypted() {
    let text = seed_at_budget();
    let (pdu, aes) = pdu_bytes(&text).await;
    eprintln!("budget {MAX_POST_CONTENT_BYTES}: worst-case PDU {pdu} bytes, AES {aes}");

    // The plaintext Megolm encrypts is the content in its wrapper, padded by
    // one byte to whole blocks: the largest the budget allows.
    assert_eq!(aes, MAX_POST_CONTENT_BYTES + PLAINTEXT_WRAPPER_BYTES + 1);
    assert_eq!(aes % AES_BLOCK_BYTES, 0);
    // The envelope is what the budget counts.
    let base64 = unpadded_base64(aes + MEGOLM_FRAMING_BYTES);
    assert_eq!(pdu - base64, PDU_FIXED_BYTES + PDU_IDENTIFIERS * MAX_ID_BYTES);

    assert!(pdu <= MAX_PDU_BYTES - MARGIN_BYTES, "{pdu} bytes eat into the margin");
    assert!(pdu <= MAX_PDU_BYTES);
}

#[tokio::test]
async fn one_byte_past_the_budget_does_not() {
    // `seed_content` writes none past the budget: one more byte of code.
    let past = seed_at_budget().replacen(r#""source":"-"#, r#""source":"--"#, 1);
    assert_eq!(past.len(), MAX_POST_CONTENT_BYTES + 1);
    let (pdu, _) = pdu_bytes(&past).await;
    eprintln!("budget + 1: worst-case PDU {pdu} bytes");
    assert!(pdu > MAX_PDU_BYTES - MARGIN_BYTES, "{pdu} bytes: the budget is not tight");
}
