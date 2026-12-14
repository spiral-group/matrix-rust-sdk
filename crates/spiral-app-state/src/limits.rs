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

//! What an action and a state are held to.
//!
//! The `seq` and size bounds are also the homeserver's
//! (`spiral_post_guard.py`), and all of them are the iOS app's. Change none
//! alone.

/// The most a state may weigh, in bytes of its encoded JSON.
pub const MAX_STATE_BYTES: usize = 16 * 1024;

/// How many applied operations lie between two measurements of the state.
pub const BUDGET_STRIDE: usize = 64;

/// The most an action's `content` may weigh, in bytes of its encoded JSON:
/// the whole content, its `m.mentions` included, as `build_action` writes it
/// and every reader measures it.
pub const MAX_CONTENT_BYTES: usize = 32 * 1024;

// An action is sent into the post's room, encrypted there: it must fit the
// event a homeserver takes once encrypted, as a post's content does.
const _: () = assert!(MAX_CONTENT_BYTES <= spiral_app_artifact::MAX_POST_CONTENT_BYTES);

/// The highest `seq` an action may carry.
pub const MAX_SEQ: u32 = 100_000;

/// The most operations one `batch` may carry.
pub const MAX_BATCH: usize = 64;

/// The most actions a post keeps; past it, the first ones in room order.
pub const MAX_KNOWN_ACTIONS: usize = 2000;

/// How many missing `seq` numbers a verdict names.
pub const MAX_LISTED_GAPS: usize = 64;

/// The longest summary line, in code points.
pub const MAX_SUMMARY_LINE_SCALARS: usize = 200;

/// The most components a path may have.
pub const MAX_PATH_COMPONENTS: usize = 32;

/// The most levels a value in an operation, or a checkpoint's state, may nest.
/// A list or an object of scalars is one level.
pub const MAX_VALUE_DEPTH: usize = 32;

/// The largest integer an action's content may hold, and minus it the
/// smallest: 2^53 - 1, the bound of Matrix's canonical JSON (the number rule,
/// W9 § 6.8).
pub const MAX_SAFE_INTEGER: u64 = spiral_json::MAX_SAFE_INTEGER;

/// The most people one action may mention, and the longest name of one, in
/// bytes; past either it mentions nobody (D16). A Matrix user ID has 255 bytes
/// at most.
pub const MAX_MENTIONS: usize = 50;

/// See [`MAX_MENTIONS`].
pub const MAX_MENTION_BYTES: usize = 255;

/// The longest transaction ID an action is read with
/// (`unsigned.transaction_id`, which the server shows only to the device that
/// sent it), in bytes; a longer one is none. Ours are `spiral-write-` or
/// `spiral-resend-` and 32 hex digits.
pub const MAX_TRANSACTION_ID_BYTES: usize = 255;

pub use spiral_app_artifact::MAX_ARTIFACT_BYTES;

/// The most levels a whole event may nest. What `serde_json` reads by default,
/// so an event that reaches this crate through the SDK is inside it.
pub const MAX_EVENT_DEPTH: usize = spiral_json::MAX_DEPTH;

/// The most redacted `m.room.encrypted` events a reader holds while none of
/// them is known as one of its actions; past it, more are not held.
pub const MAX_UNATTRIBUTED_REDACTIONS: usize = 2000;

/// The most redacted actions a reader remembers and counts. Past it a
/// redaction still takes its action out, but explains no hole and is not
/// remembered: a send-then-redact loop must not grow a reader for good.
pub const MAX_REDACTED_ACTIONS: usize = 2000;

/// The most texts a reader remembers having read, to skip them when they are
/// delivered again; past it the cache starts again empty. Room for every
/// action and redaction it holds, twice.
pub const MAX_HELD_TEXTS: usize =
    2 * (MAX_KNOWN_ACTIONS + MAX_REDACTED_ACTIONS + MAX_UNATTRIBUTED_REDACTIONS);
