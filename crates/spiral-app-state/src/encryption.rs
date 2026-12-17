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

//! Whether a post opens, and an event that says something of it counts, by how
//! they arrived.

/// What this device knows of a room's encryption.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoomEncryption {
    /// The room is encrypted.
    Encrypted,
    /// The room is known not to be encrypted.
    NotEncrypted,
    /// This device hasn't learnt it yet.
    Unknown,
}

/// Whether an event that says something of a post (an action, the marker of
/// a thread's live post) counts in a room, by whether this device decrypted
/// it: one it did not decrypt counts only in a room known not to be
/// encrypted.
///
/// A server can write an event in the clear with anybody's name on it. A room
/// that isn't encrypted has nothing better to offer, but in an encrypted one
/// every client encrypts what it sends, so an event in the clear is the
/// server's own word.
///
/// * An action sent before its room was encrypted doesn't count either: its
///   time and its place in the room are the server's word too.
/// * A room whose encryption isn't known is taken as encrypted: the caller
///   learns it, or fails its read, and never says that nobody moved.
/// * It is not asked of an event this device couldn't decrypt, which says
///   nothing yet, nor of a redaction, which is sent in the clear by design. A
///   redacted copy of an event this device decrypted is still one it decrypted.
#[must_use]
pub fn clear_action_counts(was_decrypted: bool, room: RoomEncryption) -> bool {
    was_decrypted || matches!(room, RoomEncryption::NotEncrypted)
}

/// Whether a post runs in a room, by how it came.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PostOpening {
    /// It runs.
    Opens,
    /// It came in the clear, and this device doesn't know yet whether the room
    /// is encrypted: it neither runs nor is refused.
    RoomNotKnown,
    /// It came in the clear in an encrypted room: it doesn't run.
    SentInClear,
}

/// Whether a post runs in a room, by [`clear_action_counts`], so that a post
/// and its moves can't disagree.
///
/// `came_in_clear` is false for a post of one's own still being sent, and for
/// one this device couldn't decrypt. A post sent before its room was encrypted
/// doesn't run either: «before» is the server's word.
#[must_use]
pub fn post_opening(came_in_clear: bool, room: RoomEncryption) -> PostOpening {
    if clear_action_counts(!came_in_clear, room) {
        PostOpening::Opens
    } else if room == RoomEncryption::Unknown {
        PostOpening::RoomNotKnown
    } else {
        PostOpening::SentInClear
    }
}

#[cfg(test)]
mod tests {
    use super::{PostOpening, RoomEncryption, clear_action_counts, post_opening};

    #[test]
    fn a_clear_action_counts_only_in_a_room_known_to_be_clear() {
        let cases = [
            (true, RoomEncryption::Encrypted, true),
            (true, RoomEncryption::NotEncrypted, true),
            (true, RoomEncryption::Unknown, true),
            (false, RoomEncryption::Encrypted, false),
            (false, RoomEncryption::NotEncrypted, true),
            (false, RoomEncryption::Unknown, false),
        ];
        for (was_decrypted, room, counts) in cases {
            assert_eq!(
                clear_action_counts(was_decrypted, room),
                counts,
                "decrypted: {was_decrypted}, room: {room:?}"
            );
        }
    }

    #[test]
    fn a_clear_post_opens_only_in_a_room_known_to_be_clear() {
        let cases = [
            (false, RoomEncryption::Encrypted, PostOpening::Opens),
            (false, RoomEncryption::NotEncrypted, PostOpening::Opens),
            (false, RoomEncryption::Unknown, PostOpening::Opens),
            (true, RoomEncryption::Encrypted, PostOpening::SentInClear),
            (true, RoomEncryption::NotEncrypted, PostOpening::Opens),
            (true, RoomEncryption::Unknown, PostOpening::RoomNotKnown),
        ];
        for (came_in_clear, room, opening) in cases {
            assert_eq!(
                post_opening(came_in_clear, room),
                opening,
                "in clear: {came_in_clear}, room: {room:?}"
            );
        }
    }
}
