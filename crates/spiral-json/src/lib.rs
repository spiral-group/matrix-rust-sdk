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

//! JSON as a Spiral Interactive Post needs it read: whether a number was
//! written as an integer, refused duplicate member names, and no recursion.
//!
//! What a post carries is written by anybody in the room, so the reader is a
//! loop that stops at [`MAX_DEPTH`], never a recursion as deep as the input
//! says. `serde_json` gives none of the three without a feature the rest of
//! the workspace would inherit. What this reader accepts is what `serde_json`
//! accepts, less an object that names a member twice and a number no double
//! holds (`spiral-app-state`'s `tests/properties.rs` holds the two together).
//!
//! Shared by `spiral-app-state` (an action, a state) and
//! `spiral-app-artifact` (a manifest), so both read hostile JSON one way.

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

mod json;
mod number;

pub use json::{Json, Members, Numbers, Style};
pub use number::write_double;

/// The most levels a document may nest; deeper, it is not read. What
/// `serde_json` reads by default, so an event that reaches a reader through
/// the SDK is inside it.
pub const MAX_DEPTH: usize = 127;

/// The largest integer the number rule lets through, and minus it the
/// smallest: 2^53 - 1, the bound of Matrix's canonical JSON.
pub const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;
