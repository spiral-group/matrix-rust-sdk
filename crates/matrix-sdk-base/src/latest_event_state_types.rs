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

//! State event types a client takes as a room's latest event, set once for
//! the whole client.
//!
//! Of the state events, only membership changes that concern the user and
//! live location sharing are a room's latest event. A client that keeps its
//! own state event about a sender itself, and wants a change of it to be the
//! room's news (an automated user saying what it now does in the room, for
//! instance), names its type with
//! [`BaseClient::set_latest_event_state_types`], together with whose word it
//! takes: users of the client's own server whose localpart starts with one of
//! the given prefixes. A client that draws nothing for some events of the
//! type (one that says nothing changed, say) adds its own test, so that such
//! an event never takes the room's last line from the one before it.
//!
//! Of the message-like events, the SDK takes messages, polls, stickers and
//! calls. A client that sends a message-like event type of its own, and wants
//! one to be the room's news, names it with
//! [`BaseClient::set_latest_event_message_types`], with its own test of which
//! events of the type draw a line.
//!
//! [`BaseClient::set_latest_event_state_types`]: crate::BaseClient::set_latest_event_state_types
//! [`BaseClient::set_latest_event_message_types`]: crate::BaseClient::set_latest_event_message_types

use std::{
    fmt,
    sync::{Arc, PoisonError, RwLock as StdRwLock},
};

use ruma::{
    UserId,
    events::{AnySyncMessageLikeEvent, AnySyncStateEvent, AnySyncTimelineEvent},
    serde::Raw,
};

use crate::{BaseClient, EncryptionState, Room, deserialized_responses::TimelineEvent};

/// A client's own test of an event the rest of a [`LatestEventStateType`]
/// takes: the event as received, and the user the latest event is for.
pub type LatestEventStateTest =
    Arc<dyn Fn(&Raw<AnySyncTimelineEvent>, &UserId) -> bool + Send + Sync>;

/// A state event type that is suitable as a room's latest event, and whose.
///
/// An event of `event_type` is suitable when it is not redacted, its state
/// key is its sender, its sender is a user of the client's own server whose
/// localpart starts with one of `sender_localpart_prefixes`, and `accepts`,
/// if set, takes it. Anyone else's is not, so a member can't put a copy of it
/// keyed by such a user in place of the room's real latest event.
#[derive(Clone)]
pub struct LatestEventStateType {
    /// The event's `type`, compared exactly.
    pub event_type: String,
    /// The starts of the senders' localparts, compared exactly. None: no
    /// sender's event is suitable.
    pub sender_localpart_prefixes: Vec<String>,
    /// The client's own test, run last: an event it refuses is not suitable,
    /// and the room keeps the latest event before it. `None` takes every
    /// event the rest of the rule takes.
    pub accepts: Option<LatestEventStateTest>,
}

impl fmt::Debug for LatestEventStateType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LatestEventStateType")
            .field("event_type", &self.event_type)
            .field("sender_localpart_prefixes", &self.sender_localpart_prefixes)
            .field("accepts", &self.accepts.is_some())
            .finish()
    }
}

impl LatestEventStateType {
    /// Whether `event`, received as `raw`, is suitable as a latest event for
    /// the user `own_user_id` by this rule. The fields are compared before
    /// the type, which is allocated only for a custom state event of a sender
    /// of the rule about itself, and the client's test runs last.
    pub fn is_suitable(
        &self,
        event: &AnySyncStateEvent,
        raw: &Raw<AnySyncTimelineEvent>,
        own_user_id: &UserId,
    ) -> bool {
        let sender = event.sender();
        sender.server_name() == own_user_id.server_name()
            && event.state_key() == sender.as_str()
            && self
                .sender_localpart_prefixes
                .iter()
                .any(|prefix| sender.localpart().starts_with(prefix.as_str()))
            && !event.is_redacted()
            && event.event_type().to_string() == self.event_type
            && self.accepts.as_ref().is_none_or(|accepts| accepts(raw, own_user_id))
    }
}

/// Whether `event`, received as `raw`, is suitable as a latest event for
/// `own_user_id` by one of `state_types`.
pub fn is_suitable_state_event(
    state_types: &[LatestEventStateType],
    event: &AnySyncStateEvent,
    raw: &Raw<AnySyncTimelineEvent>,
    own_user_id: &UserId,
) -> bool {
    state_types.iter().any(|state_type| state_type.is_suitable(event, raw, own_user_id))
}

/// A message-like event type of the client's own that is suitable as a
/// room's latest event, when the client's test takes the event.
///
/// For a type the SDK doesn't take as a latest event itself: an event of
/// `event_type` that is not redacted, and that `accepts`, if set, takes, is
/// suitable, decrypted or, in a room that isn't encrypted, sent in the clear
/// ([`RoomLatestEventMessageTypes`]). One `accepts` refuses is not, and the
/// room keeps the latest event before it.
#[derive(Clone)]
pub struct LatestEventMessageType {
    /// The event's `type`, compared exactly.
    pub event_type: String,
    /// The client's own test, run last. `None` takes every event of the type.
    pub accepts: Option<LatestEventStateTest>,
}

impl fmt::Debug for LatestEventMessageType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LatestEventMessageType")
            .field("event_type", &self.event_type)
            .field("accepts", &self.accepts.is_some())
            .finish()
    }
}

/// The client's latest event message types, as one room takes them: an event
/// that came in the clear is suitable only in a room known not to be
/// encrypted. A server can write one with anybody's name on it, and in an
/// encrypted room it would stand where every real event of the type was
/// decrypted.
#[derive(Clone, Debug, Default)]
pub struct RoomLatestEventMessageTypes {
    types: Arc<[LatestEventMessageType]>,
    takes_clear: bool,
}

impl RoomLatestEventMessageTypes {
    /// `types` in a room whose encryption is `encryption`.
    pub fn new(types: Arc<[LatestEventMessageType]>, encryption: EncryptionState) -> Self {
        Self { types, takes_clear: matches!(encryption, EncryptionState::NotEncrypted) }
    }

    /// The types to test `event` against: none when the room can't take it.
    pub fn of(&self, event: &TimelineEvent) -> &[LatestEventMessageType] {
        if self.takes_clear || event.encryption_info().is_some() { &self.types } else { &[] }
    }
}

impl BaseClient {
    /// This client's latest event message types
    /// ([`Self::set_latest_event_message_types`]), as `room` takes them.
    pub fn latest_event_message_types_in(&self, room: &Room) -> RoomLatestEventMessageTypes {
        RoomLatestEventMessageTypes::new(self.latest_event_message_types(), room.encryption_state())
    }
}

/// Whether `event`, received as `raw` (decrypted when it was encrypted), is
/// suitable as a latest event for `own_user_id` by one of `message_types`. The
/// type is allocated only when there are some, and only an event of one of
/// them is tested.
pub fn is_suitable_message_event(
    message_types: &[LatestEventMessageType],
    event: &AnySyncMessageLikeEvent,
    raw: &Raw<AnySyncTimelineEvent>,
    own_user_id: &UserId,
) -> bool {
    if message_types.is_empty() || event.is_redacted() {
        return false;
    }
    let event_type = event.event_type().to_string();
    message_types.iter().any(|message_type| {
        message_type.event_type == event_type
            && message_type.accepts.as_ref().is_none_or(|accepts| accepts(raw, own_user_id))
    })
}

/// A client-wide list of latest event types, shared by the state store.
///
/// Empty by default, which keeps the upstream behaviour.
#[derive(Clone, Debug)]
pub(crate) struct LatestEventTypes<T>(Arc<StdRwLock<Arc<[T]>>>);

impl<T> Default for LatestEventTypes<T> {
    fn default() -> Self {
        Self(Arc::new(StdRwLock::new(Arc::new([]))))
    }
}

impl<T> LatestEventTypes<T> {
    /// Replace the types.
    pub(crate) fn set(&self, types: Vec<T>) {
        *self.0.write().unwrap_or_else(PoisonError::into_inner) = types.into();
    }

    /// The current types.
    pub(crate) fn get(&self) -> Arc<[T]> {
        self.0.read().unwrap_or_else(PoisonError::into_inner).clone()
    }
}

/// The client-wide latest event state types.
pub(crate) type LatestEventStateTypes = LatestEventTypes<LatestEventStateType>;

/// The client-wide latest event message types.
pub(crate) type LatestEventMessageTypes = LatestEventTypes<LatestEventMessageType>;

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use ruma::{
        events::{AnySyncStateEvent, AnySyncTimelineEvent},
        serde::Raw,
        user_id,
    };
    use serde_json::json;

    use super::{
        LatestEventMessageType, LatestEventMessageTypes, LatestEventStateType,
        LatestEventStateTypes, is_suitable_message_event, is_suitable_state_event,
    };

    fn state_types() -> Vec<LatestEventStateType> {
        vec![LatestEventStateType {
            event_type: "org.example.status".to_owned(),
            sender_localpart_prefixes: vec!["bot-".to_owned(), "helper-".to_owned()],
            accepts: None,
        }]
    }

    fn event(
        event_type: &str,
        sender: &str,
        state_key: &str,
        redacted: bool,
    ) -> (AnySyncStateEvent, Raw<AnySyncTimelineEvent>) {
        let mut event = json!({
            "type": event_type,
            "event_id": "$state",
            "sender": sender,
            "state_key": state_key,
            "origin_server_ts": 1,
            "content": { "status": "on" }
        });
        if redacted {
            event["content"] = json!({});
            event["unsigned"] = json!({ "redacted_because": {
                "type": "m.room.redaction",
                "event_id": "$redaction",
                "sender": "@owner:example.org",
                "origin_server_ts": 2,
                "redacts": "$state",
                "content": { "redacts": "$state" }
            }});
        }
        let raw: Raw<AnySyncTimelineEvent> = Raw::new(&event).unwrap().cast_unchecked();
        (raw.deserialize_as_unchecked().unwrap(), raw)
    }

    fn suitable((event, raw): &(AnySyncStateEvent, Raw<AnySyncTimelineEvent>)) -> bool {
        is_suitable_state_event(&state_types(), event, raw, user_id!("@me:example.org"))
    }

    #[test]
    fn test_a_sender_of_the_namespace_about_itself_is_suitable() {
        let bot = "@bot-1:example.org";
        assert!(suitable(&event("org.example.status", bot, bot, false)));
        let helper = "@helper-2:example.org";
        assert!(suitable(&event("org.example.status", helper, helper, false)));
    }

    #[test]
    fn test_anything_else_is_not() {
        let bot = "@bot-1:example.org";
        // Another type.
        assert!(!suitable(&event("org.example.status.v2", bot, bot, false)));
        // Redacted.
        assert!(!suitable(&event("org.example.status", bot, bot, true)));
        // Keyed by someone else, or sent by someone else about the bot.
        assert!(!suitable(&event("org.example.status", bot, "@bot-2:example.org", false)));
        assert!(!suitable(&event("org.example.status", "@ann:example.org", bot, false)));
        // A person about themselves.
        let ann = "@ann:example.org";
        assert!(!suitable(&event("org.example.status", ann, ann, false)));
        // A user of the namespace on another server.
        let stranger = "@bot-1:elsewhere.org";
        assert!(!suitable(&event("org.example.status", stranger, stranger, false)));
        // Nothing by default.
        let (status, raw) = event("org.example.status", bot, bot, false);
        assert!(!is_suitable_state_event(&[], &status, &raw, user_id!("@me:example.org")));
    }

    #[test]
    fn test_the_clients_test_runs_last_and_decides() {
        let bot = "@bot-1:example.org";
        let me = user_id!("@me:example.org");
        let only_off = LatestEventStateType {
            accepts: Some(Arc::new(|raw, own_user_id| {
                own_user_id == "@me:example.org"
                    && raw.get_field::<serde_json::Value>("content").ok().flatten()
                        == Some(json!({ "status": "off" }))
            })),
            ..state_types().remove(0)
        };
        let (on, on_raw) = event("org.example.status", bot, bot, false);
        assert!(!only_off.is_suitable(&on, &on_raw, me));
        let mut off_json: serde_json::Value = serde_json::from_str(on_raw.json().get()).unwrap();
        off_json["content"] = json!({ "status": "off" });
        let off_raw: Raw<AnySyncTimelineEvent> = Raw::new(&off_json).unwrap().cast_unchecked();
        let off: AnySyncStateEvent = off_raw.deserialize_as_unchecked().unwrap();
        assert!(only_off.is_suitable(&off, &off_raw, me));
        // The rest of the rule still holds first.
        let (ann, ann_raw) =
            event("org.example.status", "@ann:example.org", "@ann:example.org", false);
        assert!(!only_off.is_suitable(&ann, &ann_raw, me));
    }

    #[test]
    fn test_setting_again_replaces_the_types() {
        let types = LatestEventStateTypes::default();
        assert!(types.get().is_empty());
        types.set(state_types());
        assert_eq!(types.get().len(), 1);
        assert_eq!(types.get()[0].event_type, "org.example.status");
        types.set(Vec::new());
        assert!(types.get().is_empty());
    }

    fn message(
        event_type: &str,
        line: &str,
        redacted: bool,
    ) -> (ruma::events::AnySyncMessageLikeEvent, Raw<AnySyncTimelineEvent>) {
        let mut event = json!({
            "type": event_type,
            "event_id": "$move",
            "sender": "@ann:example.org",
            "origin_server_ts": 1,
            "content": { "line": line }
        });
        if redacted {
            event["content"] = json!({});
            event["unsigned"] = json!({ "redacted_because": {
                "type": "m.room.redaction",
                "event_id": "$redaction",
                "sender": "@ann:example.org",
                "origin_server_ts": 2,
                "redacts": "$move",
                "content": { "redacts": "$move" }
            }});
        }
        let raw: Raw<AnySyncTimelineEvent> = Raw::new(&event).unwrap().cast_unchecked();
        (raw.deserialize_as_unchecked().unwrap(), raw)
    }

    fn move_types() -> Vec<LatestEventMessageType> {
        vec![LatestEventMessageType {
            event_type: "org.example.move".to_owned(),
            accepts: Some(Arc::new(|raw, _| {
                raw.get_field::<serde_json::Value>("content").ok().flatten()
                    != Some(json!({ "line": "" }))
            })),
        }]
    }

    #[test]
    fn test_a_message_of_the_type_the_client_takes_is_suitable() {
        let me = user_id!("@me:example.org");
        let (event, raw) = message("org.example.move", "Ann moved", false);
        assert!(is_suitable_message_event(&move_types(), &event, &raw, me));
        // With no test, every event of the type is.
        let any = LatestEventMessageType { accepts: None, ..move_types().remove(0) };
        let (blank, blank_raw) = message("org.example.move", "", false);
        assert!(is_suitable_message_event(&[any], &blank, &blank_raw, me));
    }

    #[test]
    fn test_a_message_the_client_refuses_redacted_or_of_another_type_is_not() {
        let me = user_id!("@me:example.org");
        let (blank, blank_raw) = message("org.example.move", "", false);
        assert!(!is_suitable_message_event(&move_types(), &blank, &blank_raw, me));
        let (redacted, redacted_raw) = message("org.example.move", "Ann moved", true);
        assert!(!is_suitable_message_event(&move_types(), &redacted, &redacted_raw, me));
        let (other, other_raw) = message("org.example.move.v2", "Ann moved", false);
        assert!(!is_suitable_message_event(&move_types(), &other, &other_raw, me));
        // Nothing by default.
        let (event, raw) = message("org.example.move", "Ann moved", false);
        assert!(!is_suitable_message_event(&[], &event, &raw, me));
    }

    #[test]
    fn test_setting_again_replaces_the_message_types() {
        let types = LatestEventMessageTypes::default();
        assert!(types.get().is_empty());
        types.set(move_types());
        assert_eq!(types.get()[0].event_type, "org.example.move");
        types.set(Vec::new());
        assert!(types.get().is_empty());
    }
}
