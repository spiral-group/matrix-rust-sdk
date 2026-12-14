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

//! Event types a client never notifies about, set once for the whole client.
//!
//! A client may show an event type of its own without that event being news:
//! a marker drawn under another message, for instance. No default push rule
//! matches a custom type, but a room rule does (the "all messages" mode of a
//! room is a `room` rule, which matches every event in it), and so does the
//! user mention rule when the event carries `m.mentions`. A client that wants
//! such a type to stay silent names it with
//! [`BaseClient::set_silent_event_types`]: wherever the SDK computes push
//! actions, an event of a silent type gets none, so it counts as neither a
//! notification nor a mention, and it never becomes a notification.
//!
//! The type is compared with the event's `type` field, after decryption, and
//! whether it is a message-like or a state event.
//!
//! [`BaseClient::set_silent_event_types`]: crate::BaseClient::set_silent_event_types

use std::sync::{Arc, PoisonError, RwLock as StdRwLock};

use ruma::serde::Raw;

/// The client-wide silent event types, shared by the state store and the sync
/// processors.
///
/// Empty by default, which keeps the upstream behaviour.
#[derive(Clone, Debug, Default)]
pub(crate) struct SilentEventTypes(Arc<StdRwLock<Arc<[String]>>>);

impl SilentEventTypes {
    /// Replace the types.
    pub(crate) fn set(&self, event_types: Vec<String>) {
        *self.0.write().unwrap_or_else(PoisonError::into_inner) = event_types.into();
    }

    /// The current types.
    pub(crate) fn get(&self) -> Arc<[String]> {
        self.0.read().unwrap_or_else(PoisonError::into_inner).clone()
    }

    /// Whether `event`'s `type` is one of the types. An event whose type can't
    /// be read is not silent.
    pub(crate) fn silences<T>(&self, event: &Raw<T>) -> bool {
        is_silent(&self.get(), event)
    }
}

/// Whether `event`'s `type` is one of `event_types`, compared exactly. An
/// event whose type can't be read is not silent.
pub fn is_silent<T>(event_types: &[String], event: &Raw<T>) -> bool {
    if event_types.is_empty() {
        return false;
    }
    matches!(
        event.get_field::<String>("type"),
        Ok(Some(event_type)) if event_types.contains(&event_type)
    )
}

#[cfg(test)]
mod tests {
    use ruma::{events::AnySyncTimelineEvent, serde::Raw};
    use serde_json::json;

    use super::SilentEventTypes;

    fn raw(event_type: &str) -> Raw<AnySyncTimelineEvent> {
        Raw::new(&json!({
            "type": event_type,
            "event_id": "$marker",
            "sender": "@bot:example.org",
            "origin_server_ts": 1,
            "content": {}
        }))
        .unwrap()
        .cast_unchecked()
    }

    #[test]
    fn test_nothing_is_silent_by_default() {
        let silent = SilentEventTypes::default();

        assert!(!silent.silences(&raw("org.example.marker")));
        assert!(!silent.silences(&raw("m.room.message")));
    }

    #[test]
    fn test_a_set_type_is_silent_and_only_exactly() {
        let silent = SilentEventTypes::default();
        silent.set(vec!["org.example.marker".to_owned()]);

        assert!(silent.silences(&raw("org.example.marker")));
        assert!(!silent.silences(&raw("org.example.marker.v2")));
        assert!(!silent.silences(&raw("org.example")));
        assert!(!silent.silences(&raw("m.room.message")));
        assert!(!silent.silences(&raw("m.room.encrypted")));
    }

    #[test]
    fn test_a_state_event_of_the_type_is_silent_too() {
        let silent = SilentEventTypes::default();
        silent.set(vec!["org.example.marker".to_owned()]);
        let state = Raw::new(&json!({
            "type": "org.example.marker",
            "state_key": "",
            "event_id": "$state",
            "sender": "@bot:example.org",
            "origin_server_ts": 1,
            "content": {}
        }))
        .unwrap()
        .cast_unchecked::<AnySyncTimelineEvent>();

        assert!(silent.silences(&state));
    }

    #[test]
    fn test_setting_again_replaces_the_types() {
        let silent = SilentEventTypes::default();
        silent.set(vec!["org.example.marker".to_owned()]);
        silent.set(Vec::new());

        assert!(!silent.silences(&raw("org.example.marker")));
    }
}
