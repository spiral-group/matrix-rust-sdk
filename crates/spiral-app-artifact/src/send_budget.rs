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

//! How much content a phone may send as one event of a post (the post, its
//! edit, a seed) so that it still fits a homeserver's event once encrypted.
//!
//! Synapse refuses an event whose PDU, as canonical JSON, is past 65,536
//! bytes (`413 event too large`). In an encrypted room the content is not
//! sent as written: Megolm encrypts it inside a wrapper, base64 makes the
//! ciphertext a third larger, and the PDU adds its own fields around that.
//! The budget is the largest content whose worst-case PDU still fits, with
//! a margin, derived below from those numbers once. Its `proof` test
//! encrypts content of exactly the budget with a
//! real Megolm session, wraps it in that worst-case PDU, and holds both the
//! fit and the tightness.

/// Synapse's limit on one event, its PDU as canonical JSON, in bytes: an
/// event of more is refused, one of exactly this many is kept.
pub(crate) const MAX_PDU_BYTES: usize = 65_536;

/// The longest identifier counted, in bytes: the specification's bound on a
/// user, room and event ID, used for every identifier the PDU carries whose
/// length the sender doesn't choose (a server's name, a device's ID too).
pub(crate) const MAX_ID_BYTES: usize = 255;

/// How many identifiers of up to [`MAX_ID_BYTES`] an encrypted thread
/// reply's PDU carries outside its ciphertext: the device ID and the two
/// event IDs of the cleartext `m.relates_to` in the content; the PDU's
/// `event_id` (room versions 1 and 2), `origin`, `room_id`, `sender`, and the
/// server name its signature is under.
pub(crate) const PDU_IDENTIFIERS: usize = 8;

/// What the worst-case PDU holds besides its ciphertext's characters and its
/// [`PDU_IDENTIFIERS`] identifiers, in bytes of canonical JSON: every key and
/// all punctuation, `m.megolm.v1.aes-sha2`, the sender's key and the
/// session's ID (43 characters each), the thread relation's own words
/// (`is_falling_back`, `m.thread`), 13 event references of 44 characters
/// (3 `auth_events`, 10 `prev_events`, the most Synapse puts), the SHA-256
/// hash (43), the signature (86) under a key ID of 40 (`ed25519:` and 32),
/// `depth` of 19 digits, `origin_server_ts` and `unsigned.age_ts` of 13, and
/// the type `m.room.encrypted`.
pub(crate) const PDU_FIXED_BYTES: usize = 1_340;

/// What Megolm encrypts besides the content, in bytes:
/// `{"type":"m.room.message","content":` … `,"room_id":"` … `"}`, 49, and the
/// room's ID, up to [`MAX_ID_BYTES`].
pub(crate) const PLAINTEXT_WRAPPER_BYTES: usize = 49 + MAX_ID_BYTES;

/// A Megolm message's bytes besides its AES ciphertext: the version (1), the
/// message index as a protobuf field (tag 1, varint up to 5), the ciphertext
/// field's tag (1) and length (a 3-byte varint, for 16 KiB to 2 MiB), the
/// truncated MAC (8), and the Ed25519 signature (64).
pub(crate) const MEGOLM_FRAMING_BYTES: usize = 1 + 6 + 1 + 3 + 8 + 64;

/// AES-CBC's block: PKCS#7 pads the plaintext to the next multiple, by at
/// least one byte.
pub(crate) const AES_BLOCK_BYTES: usize = 16;

/// Kept free of the PDU for what these numbers miss, in bytes.
pub(crate) const MARGIN_BYTES: usize = 256;

/// The most a post's content may weigh when a phone builds it to send, in
/// bytes of its JSON text: 46,031, the largest that still fits Synapse's
/// 65,536-byte event once Megolm-encrypted in the worst case, with
/// `MARGIN_BYTES` to spare. The same in a room without encryption, so one
/// bound holds wherever the content goes. Derived by `encrypted_budget`:
///
/// ```text
///   65,536  MAX_PDU_BYTES
/// −  3,380  the envelope: PDU_FIXED_BYTES 1,340 + 8 identifiers × 255
/// −    256  MARGIN_BYTES
/// = 61,900  base64 characters of the ciphertext at most
/// → 46,425  Megolm bytes at most (unpadded base64: 4 characters per 3 bytes)
/// −     83  MEGOLM_FRAMING_BYTES
/// → 46,336  AES ciphertext, rounded down to whole 16-byte blocks
/// −      1  PKCS#7's least padding
/// = 46,335  plaintext
/// −    304  PLAINTEXT_WRAPPER_BYTES (49 + a room ID of 255)
/// = 46,031  content
/// ```
pub const MAX_POST_CONTENT_BYTES: usize = 46_031;

/// The most the apps' «Change» seed wording may take, in bytes: 64. The
/// wording («Starting from «%1$s»» on Android, `%@` on iOS) with its
/// placeholder removed, measured in the bytes a JSON string encoding writes:
/// its UTF-8 bytes unless it holds `"`, `\`, `/` or a control character,
/// each of which is written escaped. The template's title fills the
/// placeholder and counts separately, as its own escaped bytes.
///
/// [`seed_check`](crate::seed_check) measures the body a seed actually
/// carries, so nothing here reads this bound: the backend and the shell,
/// which size a seed before any app has worded it, and each app's
/// localisation test, which holds every translation to it, read it from the
/// W9 vectors' `limits.max_change_wording_bytes`, pinned to this.
pub const MAX_CHANGE_WORDING_BYTES: usize = 64;

/// [`MAX_POST_CONTENT_BYTES`] from its parts, as its comment shows.
#[must_use]
pub(crate) const fn encrypted_budget() -> usize {
    let envelope = PDU_FIXED_BYTES + PDU_IDENTIFIERS * MAX_ID_BYTES;
    let base64_chars = MAX_PDU_BYTES - envelope - MARGIN_BYTES;
    // Unpadded base64 of n bytes is ⌈4n/3⌉ characters: at most ⌊3c/4⌋ bytes
    // fit in c of them.
    let megolm_bytes = base64_chars * 3 / 4;
    let ciphertext_bytes =
        (megolm_bytes - MEGOLM_FRAMING_BYTES) / AES_BLOCK_BYTES * AES_BLOCK_BYTES;
    let plaintext_bytes = ciphertext_bytes - 1;
    plaintext_bytes - PLAINTEXT_WRAPPER_BYTES
}

const _: () = assert!(MAX_POST_CONTENT_BYTES == encrypted_budget());
// The ciphertext's length takes 3 bytes as a varint only from 2^14 to 2^21.
const _: () = assert!(MAX_POST_CONTENT_BYTES + PLAINTEXT_WRAPPER_BYTES >= 1 << 14);
const _: () = assert!(MAX_POST_CONTENT_BYTES + PLAINTEXT_WRAPPER_BYTES < 1 << 21);

#[cfg(test)]
mod proof;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_budget_is_its_arithmetic() {
        assert_eq!(encrypted_budget(), 46_031);
    }
}
