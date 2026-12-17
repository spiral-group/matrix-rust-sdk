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

//! The state of a Spiral Interactive Post, folded from the actions related to
//! it.
//!
//! A post (`m.room.message` with `msgtype: com.spiral.app`) keeps no state of
//! its own. Its state is a fold over the `com.spiral.app.action` events that
//! reference it, and every client that holds the same events must compute the
//! same state. The rules are written down in Spiral's
//! `docs/DESIGNS/android/W9-post-host.md` § 6; `tests/vectors.rs` runs its
//! golden vectors.
//!
//! Anybody in the room can write an action by hand, and in an encrypted room
//! no server has looked at it, so everything here treats an event as hostile:
//!
//! * nothing recurses as deep as the input says: the JSON reader, the writer
//!   and the path walks are loops, and the reader stops at
//!   [`limits::MAX_EVENT_DEPTH`], which bounds what copies, compares or
//!   releases a tree (`tests/hostile.rs` does all three on a 256 KB stack);
//! * an event is refused past fixed bounds ([`limits`]), and a value's depth, a
//!   path's length and a batch's size are bounded before they are applied;
//! * an action is kept as text, so what it costs in memory stays near what it
//!   weighed on the wire.
//!
//! The crate does no I/O, holds no clock and starts no tasks.

#![forbid(unsafe_code)]
#![deny(
    missing_docs,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
#![cfg_attr(
    test,
    allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)
)]

// The bounded reader, shared with the artifact's manifest.
use spiral_json as json;

mod action;
mod bucket;
mod completeness;
mod encryption;
mod fold;
pub mod limits;
mod mention;
mod notification;
mod operation;
mod reader;
mod schedule;
mod state;
mod summary;
mod touches;
mod write;

pub use action::{
    Action, ENCRYPTED_EVENT_TYPE, EVENT_TYPE, Redaction, action_post_id, content_bytes,
    parse_action, redacted_action_id, redaction,
};
pub use bucket::TokenBucket;
pub use completeness::{Completeness, completeness};
pub use encryption::{PostOpening, RoomEncryption, clear_action_counts, post_opening};
pub use fold::{Outcome, fold};
pub use mention::{WriteClaims, WriteSummary};
pub use notification::{ActionNotification, NotifyKind, action_notification, room_list_line};
pub use operation::{OWNED_NAMESPACE, Operation, Owner};
pub use reader::{PostReader, Readiness};
pub use schedule::{
    FIRST_COOL_DOWN_S, FIRST_FAILED_RETRY_S, GAP_READ_DELAY_S, MAX_COOL_DOWN_S, MAX_FAILED_RETRY_S,
    MAX_READS_PER_REFRESH, ReadAction, ReadEvent, ReadSchedule, ReadVerdict,
};
// The artifact's bound is the artifact crate's, kept where the apps found it.
pub use spiral_app_artifact::artifact_opens;
pub use state::State;
pub use summary::{Summary, capped_line, shown_name};
pub use touches::{TOUCH_WINDOW_S, Touches};
pub use write::{
    LOST_WRITE_REDACTION_REASON, PendingWrite, PreparedWrite, ResendRefusal, ReturnedWrite,
    WriteOutcome, WriteRefusal, build_action, is_lost_write_redaction, is_lost_write_redaction_by,
};
