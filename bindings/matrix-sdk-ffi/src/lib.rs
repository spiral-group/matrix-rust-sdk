// Modified by the Spiral authors, 2026: the matrixrtc, spiral_agents,
// spiral_app_state, spiral_apps, spiral_catalog, spiral_platform,
// spiral_post, spiral_post_fetch, spiral_presence and spiral_profile
// modules.

#![recursion_limit = "256"]
#![allow(unused_qualifications, clippy::new_without_default)]
// Needed because uniffi macros contain empty lines after docs.
#![allow(clippy::empty_line_after_doc_comments)]
// Needed because uniffi generates a big const array.
#![allow(clippy::large_const_arrays)]

mod authentication;
mod chunk_iterator;
mod client;
mod client_builder;
mod content_scanner;
mod encryption;
mod error;
mod event;
mod helpers;
mod identity_status_change;
mod live_locations_observer;
// Native MatrixRTC needs the crypto + HTTP stack that is only built for
// non-wasm targets.
#[cfg(not(target_family = "wasm"))]
mod matrixrtc;
mod notification;
mod notification_settings;
mod password_strength;
mod platform;
mod qr_code;
mod room;
mod room_alias;
mod room_directory_search;
mod room_list;
mod room_member;
mod room_preview;
mod ruma;
mod runtime;
#[cfg(feature = "experimental-search")]
mod search_service;
mod session_verification;
mod spaces;
// SPIRAL (Brief 0066): Interactive Post timeline filter + relations FFI.
mod spiral_agents;
// Spiral (I2): the posts' state fold.
mod spiral_app_state;
mod spiral_apps;
// Spiral (posts crate P4): the catalogue of ready posts.
mod spiral_catalog;
// Spiral (R1): the platform sync; its transport needs the native HTTP stack.
#[cfg(not(target_family = "wasm"))]
mod spiral_platform;
// Spiral (posts crate P1): the artifact's container and its open.
mod spiral_post;
// Spiral (spiral.20): a post's artifact, read with its bound; it streams
// the response, which needs the native HTTP stack.
#[cfg(not(target_family = "wasm"))]
mod spiral_post_fetch;
mod spiral_presence;
mod spiral_profile;
mod store;
mod sync_service;
mod sync_v2;
mod task_handle;
mod timeline;
mod user_id;
mod utd;
mod utils;
mod widget;

use matrix_sdk::ruma::events::room::message::RoomMessageEventContentWithoutRelation;

use self::{
    error::ClientError,
    ruma::{Mentions, RoomMessageEventContentWithoutRelationExt},
    task_handle::TaskHandle,
};

uniffi::include_scaffolding!("api");

#[matrix_sdk_ffi_macros::export]
fn sdk_git_sha() -> String {
    env!("VERGEN_GIT_SHA").to_owned()
}
