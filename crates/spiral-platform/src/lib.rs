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

//! Spiral: the rules of the platform sync stream (ADR-0092) and of the stores
//! that follow it.
//!
//! Everything here is a pure state machine: inputs in, effects out. There is
//! no clock, no I/O and no task. Whoever drives a machine performs its effects
//! (opens a stream, waits, reads from the server) and gives the results back
//! as inputs. The same inputs always give the same effects in the same order,
//! but for the random part of the connection's waits, which its
//! [`connection::Jitter`] draws and a test fixes.
//!
//! The machines never see content: a post's text, an agent's model and the
//! error behind a [`FailureCode`] stay with the app.
//!
//! [`tools`] is an exception, pure functions rather than a machine: the rules
//! of room tools read and write the tools themselves, a room's read and its
//! timeline's tools events, so that both apps decide them alike.
//! [`age_gate`] is one more: whether a person may use the app where a law on
//! app stores and age applies.

#![forbid(unsafe_code)]
#![warn(missing_docs)]
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic)
)]

pub mod age_gate;
pub mod agents;
pub mod connection;
#[cfg(not(target_family = "wasm"))]
pub mod driver;
mod error;
pub mod feed;
pub mod sse;
pub mod tools;
#[cfg(not(target_family = "wasm"))]
pub mod transport;
pub mod wire;

pub use error::{FailureCode, MAX_RETRY_AFTER, SyncError, parse_retry_after};
