// Copyright 2026 The Matrix.org Foundation C.I.C.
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

// Modified by the Spiral authors, 2026: tests that a silent event type
// (Spiral's «Not translated» marker) counts as neither unread, a notification
// nor a mention, also once decrypted.

//! All the tests in this file follow the same pattern:
//!
//! - join a room with no events at first,
//! - then, start a listener to get notified when the read receipt state is
//!   updated,
//! - then, sync a batch of events (messages, receipts, etc.) that should
//!   trigger an update for the listener,
//! - then, run assertions on the room unread counts.
//!
//! This avoids potential race conditions where a sync could be done, but the
//! processing by the event cache isn't, at the time we check the unread counts.

use std::{sync::Arc, time::Duration};

use matrix_sdk::{
    MemoryStore as MemoryStateStore, ThreadingSupport, assert_let_timeout,
    cross_process_lock::CrossProcessLockConfig,
    event_cache::RoomEventCacheUpdate,
    linked_chunk::{ChunkIdentifier, LinkedChunkId, Position, Update},
    store::StoreConfig,
    test_utils::mocks::{MatrixMockServer, RoomMessagesResponseTemplate},
};
use matrix_sdk_base::event_cache::store::{EventCacheStore, MemoryStore};
use matrix_sdk_test::{JoinedRoomBuilder, User, async_test, event_factory::EventFactory};
use ruma::{
    event_id,
    events::{
        Mentions,
        receipt::{ReceiptThread, ReceiptType},
        room::{member::MembershipState, message::RedactedRoomMessageEventContent},
    },
    room_id,
};

/// Test that the unread count increases when new messages arrive and no read
/// receipt is known.
#[async_test]
async fn test_unread_count_new_message_no_receipt() {
    let server = MatrixMockServer::new().await;
    let client = server.client_builder().build().await;

    let room_id = room_id!("!omelette:fromage.fr");
    let f = EventFactory::new().room(room_id).sender(User::Bob);

    let room = server.sync_joined_room(&client, room_id).await;
    let (room_event_cache, _drop_handles) =
        client.event_cache().unwrap().room(room_id).await.unwrap();
    let (_, mut room_cache_updates) = room_event_cache.subscribe().await.unwrap();
    assert!(room_cache_updates.is_empty());

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.text_msg("hello").event_id(event_id!("$1")))
                .add_timeline_event(f.text_msg("world").event_id(event_id!("$2"))),
        )
        .await;

    assert_let_timeout!(Ok(_) = room_cache_updates.recv());

    // Both messages from BOB count as unread since there is no read receipt.
    assert_eq!(room.num_unread_messages(), 2);
}

/// Test that the unread count only includes messages after the last known read
/// receipt.
#[async_test]
async fn test_unread_count_new_message_with_known_receipt() {
    let server = MatrixMockServer::new().await;
    let client = server.client_builder().build().await;

    let own_user_id = client.user_id().unwrap();
    let room_id = room_id!("!omelette:fromage.fr");
    let f = EventFactory::new().room(room_id).sender(User::Bob);

    let room = server.sync_joined_room(&client, room_id).await;
    let (room_event_cache, _drop_handles) =
        client.event_cache().unwrap().room(room_id).await.unwrap();
    let (_, mut room_cache_updates) = room_event_cache.subscribe().await.unwrap();
    assert!(room_cache_updates.is_empty());

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.text_msg("ev1").event_id(event_id!("$1")))
                .add_timeline_event(f.text_msg("ev2").event_id(event_id!("$2")))
                .add_timeline_event(f.text_msg("ev3").event_id(event_id!("$3")))
                // The current user has read up to ev1.
                .add_receipt(
                    f.read_receipts()
                        .add(
                            event_id!("$2"),
                            own_user_id,
                            ReceiptType::Read,
                            ReceiptThread::Unthreaded,
                        )
                        .into_event(),
                ),
        )
        .await;

    assert_let_timeout!(Ok(_) = room_cache_updates.recv());

    // Only ev3 (after the receipt) is unread.
    assert_eq!(room.num_unread_messages(), 1);
}

/// Test that a message sent by the current user creates an implicit read
/// receipt so that only messages after the user's own message count as unread.
#[async_test]
async fn test_unread_count_implicit_receipt_own_message() {
    let server = MatrixMockServer::new().await;
    let client = server.client_builder().build().await;

    let room_id = room_id!("!omelette:fromage.fr");
    let f = EventFactory::new().room(room_id).sender(User::Bob);
    let own_user_id = client.user_id().unwrap();

    let room = server.sync_joined_room(&client, room_id).await;
    let (room_event_cache, _drop_handles) =
        client.event_cache().unwrap().room(room_id).await.unwrap();
    let (_, mut room_cache_updates) = room_event_cache.subscribe().await.unwrap();
    assert!(room_cache_updates.is_empty());

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.text_msg("ev1").event_id(event_id!("$1")))
                .add_timeline_event(f.text_msg("ev2").event_id(event_id!("$2")))
                // The current user sends ev3: implicit read receipt up to here.
                .add_timeline_event(f.text_msg("ev3").sender(own_user_id).event_id(event_id!("$3")))
                .add_timeline_event(f.text_msg("ev4").event_id(event_id!("$4")))
                .add_timeline_event(f.text_msg("ev5").event_id(event_id!("$5"))),
        )
        .await;

    assert_let_timeout!(Ok(_) = room_cache_updates.recv());

    // ev4 and ev5 (after our own ev3) are unread; ev1/ev2/ev3 are read via
    // implicit receipt.
    assert_eq!(room.num_unread_messages(), 2);
    assert_eq!(room.read_receipts().latest_active.unwrap().event_id, "$3");
}

/// Test that receiving only a new read receipt event (with no new messages)
/// decreases the unread count.
#[async_test]
async fn test_unread_count_receipt_only_no_new_message() {
    let server = MatrixMockServer::new().await;
    let client = server.client_builder().build().await;

    let room_id = room_id!("!omelette:fromage.fr");
    let f = EventFactory::new().room(room_id).sender(User::Bob);
    let own_user_id = client.user_id().unwrap();

    let room = server.sync_joined_room(&client, room_id).await;
    let (room_event_cache, _drop_handles) =
        client.event_cache().unwrap().room(room_id).await.unwrap();
    let (_, mut room_cache_updates) = room_event_cache.subscribe().await.unwrap();
    assert!(room_cache_updates.is_empty());

    // First sync: three messages from BOB, no receipt.
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.text_msg("ev1").event_id(event_id!("$1")))
                .add_timeline_event(f.text_msg("ev2").event_id(event_id!("$2")))
                .add_timeline_event(f.text_msg("ev3").event_id(event_id!("$3"))),
        )
        .await;

    assert_let_timeout!(Ok(_) = room_cache_updates.recv());

    assert_eq!(room.num_unread_messages(), 3);

    // Second sync: a read receipt for ev2 arrives, no new messages.
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_receipt(
                f.read_receipts()
                    .add(event_id!("$2"), own_user_id, ReceiptType::Read, ReceiptThread::Unthreaded)
                    .into_event(),
            ),
        )
        .await;

    assert_let_timeout!(Ok(_) = room_cache_updates.recv());

    // Only ev3 (after the receipt) is unread now.
    assert_eq!(room.num_unread_messages(), 1);
}

/// Test that a read receipt for an unknown event is stored as pending, and
/// resolves once that event arrives in a subsequent sync.
#[async_test]
async fn test_unread_count_pending_receipt() {
    let server = MatrixMockServer::new().await;
    let client = server.client_builder().build().await;

    let room_id = room_id!("!omelette:fromage.fr");
    let f = EventFactory::new().room(room_id).sender(User::Bob);
    let own_user_id = client.user_id().unwrap();

    let room = server.sync_joined_room(&client, room_id).await;
    let (room_event_cache, _drop_handles) =
        client.event_cache().unwrap().room(room_id).await.unwrap();
    let (_, mut room_cache_updates) = room_event_cache.subscribe().await.unwrap();
    assert!(room_cache_updates.is_empty());

    // First sync: three messages from BOB plus a receipt for a future event.
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.text_msg("ev1").event_id(event_id!("$1")))
                .add_timeline_event(f.text_msg("ev2").event_id(event_id!("$2")))
                .add_timeline_event(f.text_msg("ev3").event_id(event_id!("$3")))
                // Receipt refers to $future, which isn't known yet.
                .add_receipt(
                    f.read_receipts()
                        .add(
                            event_id!("$future"),
                            own_user_id,
                            ReceiptType::Read,
                            ReceiptThread::Unthreaded,
                        )
                        .into_event(),
                ),
        )
        .await;

    assert_let_timeout!(
        Ok(RoomEventCacheUpdate::UpdateTimelineEvents(..)) = room_cache_updates.recv()
    );
    assert_let_timeout!(
        Ok(RoomEventCacheUpdate::AddReadReceiptEvent { .. }) = room_cache_updates.recv()
    );

    // All three events are unread because the receipt target is unknown.
    assert_eq!(room.num_unread_messages(), 3);
    // The receipt is stored as pending.
    let room_read_receipts = room.read_receipts();
    assert!(room_read_receipts.pending.iter().any(|id| id == event_id!("$future")));
    assert_eq!(room_read_receipts.pending.len(), 1);

    // Second sync: $future arrives along with another message.
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.text_msg("the future event").event_id(event_id!("$future")))
                .add_timeline_event(f.text_msg("ev4").event_id(event_id!("$4"))),
        )
        .await;

    assert_let_timeout!(Ok(_) = room_cache_updates.recv());

    // The pending receipt resolves: only ev4 (after $future) is unread.
    assert_eq!(room.num_unread_messages(), 1);
    assert!(room.read_receipts().pending.is_empty());
}

/// Test that unread counts accumulate across multiple syncs when no read
/// receipt is updated.
#[async_test]
async fn test_unread_count_accumulates_across_syncs() {
    let server = MatrixMockServer::new().await;
    let client = server.client_builder().build().await;

    let room_id = room_id!("!omelette:fromage.fr");
    let f = EventFactory::new().room(room_id).sender(User::Bob);

    let room = server.sync_joined_room(&client, room_id).await;
    let (room_event_cache, _drop_handles) =
        client.event_cache().unwrap().room(room_id).await.unwrap();
    let (_, mut room_cache_updates) = room_event_cache.subscribe().await.unwrap();
    assert!(room_cache_updates.is_empty());

    // First sync: two messages.
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.text_msg("ev1").event_id(event_id!("$1")))
                .add_timeline_event(f.text_msg("ev2").event_id(event_id!("$2"))),
        )
        .await;

    assert_let_timeout!(Ok(_) = room_cache_updates.recv());

    assert_eq!(room.num_unread_messages(), 2);

    // Second sync: one more message, still no receipt.
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.text_msg("ev3").event_id(event_id!("$3"))),
        )
        .await;

    assert_let_timeout!(Ok(_) = room_cache_updates.recv());

    // Three messages are now unread in total.
    assert_eq!(room.num_unread_messages(), 3);
}

/// Test that state events (e.g. a membership change) in the timeline do not
/// increment the unread count.
#[async_test]
async fn test_state_event_does_not_increment_unread() {
    let server = MatrixMockServer::new().await;
    let client = server.client_builder().build().await;

    let room_id = room_id!("!omelette:fromage.fr");
    let f = EventFactory::new().room(room_id);

    let room = server.sync_joined_room(&client, room_id).await;
    let (room_event_cache, _drop_handles) =
        client.event_cache().unwrap().room(room_id).await.unwrap();
    let (_, mut room_cache_updates) = room_event_cache.subscribe().await.unwrap();
    assert!(room_cache_updates.is_empty());

    server
        .sync_room(
            &client,
            // BOB joining the room is a state event, not a message.
            JoinedRoomBuilder::new(room_id).add_timeline_state_bulk([f
                .member(User::Bob)
                .membership(MembershipState::Join)
                .event_id(event_id!("$1"))
                .into_raw_sync_state()]),
        )
        .await;

    assert_let_timeout!(Ok(_) = room_cache_updates.recv());

    assert_eq!(room.num_unread_messages(), 0);
}

/// Test that reactions don't count in the unread message count.
#[async_test]
async fn test_reaction_does_not_increment_unread() {
    let server = MatrixMockServer::new().await;
    let client = server.client_builder().build().await;

    let room_id = room_id!("!omelette:fromage.fr");
    let f = EventFactory::new().room(room_id).sender(User::Bob);

    let room = server.sync_joined_room(&client, room_id).await;
    let (room_event_cache, _drop_handles) =
        client.event_cache().unwrap().room(room_id).await.unwrap();
    let (_, mut room_cache_updates) = room_event_cache.subscribe().await.unwrap();
    assert!(room_cache_updates.is_empty());

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_timeline_bulk([
                f.text_msg("hello").event_id(event_id!("$1")).into_raw(),
                f.reaction(event_id!("$1"), "👍").event_id(event_id!("$2")).into(),
            ]),
        )
        .await;

    assert_let_timeout!(Ok(_) = room_cache_updates.recv());

    // Only the text message counts as unread, the reaction doesn't.
    assert_eq!(room.num_unread_messages(), 1);
}

/// Test that redactions don't count in the unread message count.
#[async_test]
async fn test_redaction_does_not_increment_unread() {
    let server = MatrixMockServer::new().await;
    let client = server.client_builder().build().await;

    let room_id = room_id!("!omelette:fromage.fr");
    let f = EventFactory::new().room(room_id).sender(User::Bob);

    let room = server.sync_joined_room(&client, room_id).await;
    let (room_event_cache, _drop_handles) =
        client.event_cache().unwrap().room(room_id).await.unwrap();
    let (_, mut room_cache_updates) = room_event_cache.subscribe().await.unwrap();
    assert!(room_cache_updates.is_empty());

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.redacted(User::Bob, RedactedRoomMessageEventContent::new())),
        )
        .await;

    assert_let_timeout!(Ok(_) = room_cache_updates.recv());

    // Redacted events don't count as unread.
    assert_eq!(room.num_unread_messages(), 0);
}

/// Test unread count behavior across a gappy sync followed by a normal sync.
///
/// `update_read_receipts()` runs before `shrink_to_last_chunk()` inside
/// `handle_sync()`, so the unread count is recomputed against the pre-gap
/// events and stays unchanged immediately after the gappy sync. The shrink then
/// clears those events from memory, so the _subsequent_ normal sync only sees
/// the newly-arrived event when recomputing, yielding a count of 1.
#[async_test]
async fn test_gappy_sync_keeps_then_next_sync_resets_unread_count() {
    let server = MatrixMockServer::new().await;
    let client = server.client_builder().build().await;

    let room_id = room_id!("!omelette:fromage.fr");
    let f = EventFactory::new().room(room_id).sender(User::Bob);

    let room = server.sync_joined_room(&client, room_id).await;
    let (room_event_cache, _drop_handles) =
        client.event_cache().unwrap().room(room_id).await.unwrap();
    let (_, mut room_cache_updates) = room_event_cache.subscribe().await.unwrap();
    assert!(room_cache_updates.is_empty());

    // First sync: two messages from BOB, no read receipt → unread count becomes
    // 2.
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.text_msg("hello").event_id(event_id!("$1")))
                .add_timeline_event(f.text_msg("world").event_id(event_id!("$2"))),
        )
        .await;

    assert_let_timeout!(Ok(_) = room_cache_updates.recv());

    assert_eq!(room.num_unread_messages(), 2);

    // Gappy sync: limited timeline with a prev_batch token and no new events.
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .set_timeline_limited()
                .set_timeline_prev_batch("prev-batch".to_owned()),
        )
        .await;

    assert_let_timeout!(Ok(_) = room_cache_updates.recv());

    // The unread count is recomputed while "$1" and "$2" are still in the
    // linked chunk (shrinking happens after), so it remains 2.
    assert_eq!(room.num_unread_messages(), 2);

    // Normal (non-gappy) sync: one new message from BOB.
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.text_msg("again").event_id(event_id!("$3"))),
        )
        .await;

    assert_let_timeout!(Ok(_) = room_cache_updates.recv());

    // The gappy sync cleared "$1" and "$2" from the linked chunk, so this sync
    // only sees "$3" when recomputing the unread count, yielding 1.
    //
    // But this is incorrect, as the number should be _at least_ 2, and the SDK
    // should keep on showing this number in this case.
    //
    // TODO: fix it :-)
    assert_eq!(room.num_unread_messages(), 1);
}

/// Test that messages with mentions increment the number of mentions.
#[async_test]
async fn test_mentions_increments_unread_mentions() {
    let server = MatrixMockServer::new().await;
    let client = server.client_builder().build().await;

    let room_id = room_id!("!omelette:fromage.fr");
    let f = EventFactory::new().room(room_id).sender(User::Bob);

    let room = server.sync_joined_room(&client, room_id).await;
    let (room_event_cache, _drop_handles) =
        client.event_cache().unwrap().room(room_id).await.unwrap();
    let (_, mut room_cache_updates) = room_event_cache.subscribe().await.unwrap();
    assert!(room_cache_updates.is_empty());

    // For mentions to be properly counted, we need to have a member event for
    // the current user.
    let member_event = f
        .member(client.user_id().unwrap())
        .membership(MembershipState::Join)
        .event_id(event_id!("$member"));

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(
                    f.text_msg("hello example")
                        .event_id(event_id!("$1"))
                        .mentions(Mentions::with_user_ids([client.user_id().unwrap().to_owned()])),
                )
                .add_state_event(member_event),
        )
        .await;

    assert_let_timeout!(Ok(_) = room_cache_updates.recv());

    // The message counts as unread and also increments the mentions count.
    assert_eq!(room.num_unread_messages(), 1);
    assert_eq!(room.num_unread_mentions(), 1);
}

/// Test that the unread count computation doesn't skip a more-recent active
/// receipt, when iterating over events.
#[async_test]
async fn test_compute_unread_counts_considers_active_receipt() {
    let server = MatrixMockServer::new().await;
    let client = server.client_builder().build().await;
    let own_user_id = client.user_id().unwrap();

    let room_id = room_id!("!omelette:fromage.fr");
    let f = EventFactory::new().room(room_id).sender(User::Bob);

    let room = server.sync_joined_room(&client, room_id).await;

    let (room_event_cache, _drop_handles) =
        client.event_cache().unwrap().room(room_id).await.unwrap();
    let (_, mut room_cache_updates) = room_event_cache.subscribe().await.unwrap();
    assert!(room_cache_updates.is_empty());

    // Starting with a room with 1 implicit receipt, then two messages from Bob,
    // and a receipt on Bob's first message $2,
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(
                    f.text_msg("hello 1").sender(own_user_id).event_id(event_id!("$1")),
                )
                .add_timeline_event(f.text_msg("hello 2").event_id(event_id!("$2")))
                .add_timeline_event(f.text_msg("hello 3").event_id(event_id!("$3")))
                .add_receipt(
                    f.read_receipts()
                        .add(
                            event_id!("$2"),
                            own_user_id,
                            ReceiptType::Read,
                            ReceiptThread::Unthreaded,
                        )
                        .into_event(),
                ),
        )
        .await;

    // (one vector diff update, one read receipt update)
    assert_let_timeout!(Ok(_) = room_cache_updates.recv());
    assert_let_timeout!(Ok(_) = room_cache_updates.recv());

    // The message counts are properly updated (one new message unread after
    // $2).
    assert_eq!(room.num_unread_messages(), 1);

    // Provided a sync with one new message from Bob in the same room,
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.text_msg("hello 4").event_id(event_id!("$4"))),
        )
        .await;

    assert_let_timeout!(Ok(_) = room_cache_updates.recv());

    // The message counts are properly updated (two messages after $2).
    assert_eq!(room.num_unread_messages(), 2);
}

/// Test that the unread count computation doesn't select an implicit receipt
/// from a thread message, when it's configured for the main/unthreaded
/// timeline.
#[async_test]
async fn test_select_best_receipt_considers_thread_config() {
    let server = MatrixMockServer::new().await;

    // For a client that supports threading,
    let client = server
        .client_builder()
        .on_builder(|builder| {
            builder.with_threading_support(ThreadingSupport::Enabled { with_subscriptions: false })
        })
        .build()
        .await;
    let own_user_id = client.user_id().unwrap();

    let room_id = room_id!("!omelette:fromage.fr");
    let f = EventFactory::new().room(room_id).sender(User::Bob);

    let room = server.sync_joined_room(&client, room_id).await;

    let (room_event_cache, _drop_handles) =
        client.event_cache().unwrap().room(room_id).await.unwrap();
    let (_, mut room_cache_updates) = room_event_cache.subscribe().await.unwrap();
    assert!(room_cache_updates.is_empty());

    // Starting with a room that has two messages from Bob, and one threaded
    // answer to one of Bob's messages.
    let thread_root = event_id!("$1");
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.text_msg("hello 1").event_id(thread_root))
                .add_timeline_event(f.text_msg("hello 2").event_id(event_id!("$2")))
                .add_timeline_event(
                    f.text_msg("hello 3")
                        .in_thread(thread_root, thread_root)
                        .sender(own_user_id)
                        .event_id(event_id!("$3")),
                ),
        )
        .await;

    assert_let_timeout!(Ok(_) = room_cache_updates.recv());

    // The message counts include all messages from the main timeline, because
    // the implicit receipt sent in a thread isn't taken into account.
    assert_eq!(room.num_unread_messages(), 2);
}

/// Test that the unread count gets updated when the sync update only contains
/// duplicate events and a new read receipt.
#[async_test]
async fn test_unread_counts_updated_after_duplicate_only_sync_response() {
    let server = MatrixMockServer::new().await;
    let client = server.client_builder().build().await;
    let own_user_id = client.user_id().unwrap();

    let room_id = room_id!("!omelette:fromage.fr");
    let f = EventFactory::new().room(room_id).sender(User::Bob);

    let room = server.sync_joined_room(&client, room_id).await;

    let (room_event_cache, _drop_handles) =
        client.event_cache().unwrap().room(room_id).await.unwrap();
    let (_, mut room_cache_updates) = room_event_cache.subscribe().await.unwrap();
    assert!(room_cache_updates.is_empty());

    // Starting with a message from Bob, and no read receipt,
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.text_msg("hello 1").event_id(event_id!("$1")))
                .add_timeline_event(f.text_msg("hello 2").event_id(event_id!("$2"))),
        )
        .await;

    // We receive the room update for the two new messages.
    assert_let_timeout!(
        Ok(RoomEventCacheUpdate::UpdateTimelineEvents(..)) = room_cache_updates.recv()
    );

    // Then, provided a sync with a single duplicated message sent by somebody
    // else, but a read receipt for the existing message $2,
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.text_msg("hello 2").event_id(event_id!("$2")))
                .add_receipt(
                    f.read_receipts()
                        .add(
                            event_id!("$2"),
                            own_user_id,
                            ReceiptType::Read,
                            ReceiptThread::Unthreaded,
                        )
                        .into_event(),
                ),
        )
        .await;

    // We get an update only for the read receipt.
    assert_let_timeout!(
        Ok(RoomEventCacheUpdate::AddReadReceiptEvent { .. }) = room_cache_updates.recv()
    );

    // The message counts are properly updated (zero new message unread after
    // $2).
    assert_eq!(room.num_unread_messages(), 0);
}

/// Test that the unread count computation causes a back-pagination, when it
/// can't find an event pointed to by a read receipt.
#[async_test]
async fn test_compute_unread_counts_triggers_backpaginations() {
    let server = MatrixMockServer::new().await;
    let client = server
        .client_builder()
        .on_builder(|builder| builder.with_enable_automatic_back_pagination(true))
        .build()
        .await;
    let own_user_id = client.user_id().unwrap();

    let room_id = room_id!("!omelette:fromage.fr");
    let f = EventFactory::new().room(room_id).sender(User::Bob);

    let room = server.sync_joined_room(&client, room_id).await;

    let (room_event_cache, _drop_handles) =
        client.event_cache().unwrap().room(room_id).await.unwrap();
    let (_, mut room_cache_updates) = room_event_cache.subscribe().await.unwrap();
    assert!(room_cache_updates.is_empty());

    // Already set up the mock for /messages, as the background pagination will
    // hit it as soon as the sync is received.
    server
        .mock_room_messages()
        .match_from("prev_batch")
        .with_delay(Duration::from_millis(100))
        .ok(RoomMessagesResponseTemplate::default().events(vec![
            f.text_msg("hello 2").event_id(event_id!("$2")),
            f.text_msg("hello 1").event_id(event_id!("$1")),
        ]))
        .mock_once()
        .mount()
        .await;

    // Starting with a gappy sync, with a room with two messages from Bob, and a
    // receipt on Bob's first message $1, which is missing from the timeline,
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.text_msg("hello 3").event_id(event_id!("$3")))
                .add_timeline_event(f.text_msg("hello 4").event_id(event_id!("$4")))
                .add_receipt(
                    f.read_receipts()
                        .add(
                            event_id!("$1"),
                            own_user_id,
                            ReceiptType::Read,
                            ReceiptThread::Unthreaded,
                        )
                        .into_event(),
                )
                .set_timeline_limited()
                .set_timeline_prev_batch("prev_batch".to_owned()),
        )
        .await;

    // (one vector diff update, one read receipt update)
    assert_let_timeout!(Ok(_) = room_cache_updates.recv());
    assert_let_timeout!(Ok(_) = room_cache_updates.recv());

    // The message counts are properly updated (two unread messages in the
    // timeline, which are $3 and $4).
    assert_eq!(room.num_unread_messages(), 2);

    // Then, there's a background pagination happening in the room, which will
    // fetch the missing $1 and $2.
    assert_let_timeout!(Duration::from_millis(150), Ok(_) = room_cache_updates.recv());

    // The message counts are properly updated (three messages after $1).
    assert_eq!(room.num_unread_messages(), 3);
}

/// Test that a read receipt saved in the state store but not marked as active
/// is selected for unread count computation.
#[async_test]
async fn test_read_receipt_from_store_used_as_latest_active() {
    let state_store = Arc::new(MemoryStateStore::new());
    let event_cache_store = MemoryStore::new();
    let server = MatrixMockServer::new().await;

    let room_id = room_id!("!omelette:fromage.fr");
    let f = EventFactory::new().room(room_id).sender(User::Bob);

    // Important test note: the read receipt must be in the state store _before_
    // the event cache is subscribed to, so that it's not marked as active at
    // start.
    {
        let client = server
            .client_builder()
            .on_builder(|builder| {
                builder.store_config(
                    StoreConfig::new(CrossProcessLockConfig::MultiProcess {
                        holder_name: "foo".to_owned(),
                    })
                    .state_store(state_store.clone())
                    .event_cache_store(event_cache_store.clone()),
                )
            })
            .build()
            .await;

        let own_user_id = client.user_id().unwrap();

        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room_id).add_receipt(
                    f.read_receipts()
                        .add(
                            event_id!("$2"),
                            own_user_id,
                            ReceiptType::Read,
                            ReceiptThread::Unthreaded,
                        )
                        .into_event(),
                ),
            )
            .await;
    }

    // Now, let's rebuilt a client with the same event cache store.
    let client = server
        .client_builder()
        .on_builder(|builder| {
            builder.store_config(
                StoreConfig::new(CrossProcessLockConfig::MultiProcess {
                    holder_name: "foo".to_owned(),
                })
                .state_store(state_store)
                .event_cache_store(event_cache_store),
            )
        })
        .build()
        .await;

    let room = client.get_room(room_id).unwrap();
    let (room_event_cache, _drop_handles) =
        client.event_cache().unwrap().room(room_id).await.unwrap();
    let (_, mut room_cache_updates) = room_event_cache.subscribe().await.unwrap();
    assert!(room_cache_updates.is_empty());

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.text_msg("ev1").event_id(event_id!("$1")))
                .add_timeline_event(f.text_msg("ev2").event_id(event_id!("$2")))
                .add_timeline_event(f.text_msg("ev3").event_id(event_id!("$3"))),
        )
        .await;

    assert_let_timeout!(Ok(_) = room_cache_updates.recv());

    // Only ev3 (after the receipt) is unread.
    assert_eq!(room.num_unread_messages(), 1);
}

/// Test that _all_ the read receipts saved in the state store but not marked as
/// active may be selected for the unread count computation.
#[async_test]
async fn test_all_read_receipts_from_store_used_as_latest_active() {
    let state_store = Arc::new(MemoryStateStore::new());
    let event_cache_store = MemoryStore::new();
    let server = MatrixMockServer::new().await;

    let room_id = room_id!("!omelette:fromage.fr");
    let f = EventFactory::new().room(room_id).sender(User::Bob);

    // Important test note: the read receipt must be in the state store _before_
    // the event cache is subscribed to, so that it's not marked as active at
    // start.
    {
        let client = server
            .client_builder()
            .on_builder(|builder| {
                builder.store_config(
                    StoreConfig::new(CrossProcessLockConfig::MultiProcess {
                        holder_name: "foo".to_owned(),
                    })
                    .state_store(state_store.clone())
                    .event_cache_store(event_cache_store.clone()),
                )
            })
            .build()
            .await;

        let own_user_id = client.user_id().unwrap();

        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room_id).add_receipt(
                    f.read_receipts()
                        .add(
                            event_id!("$2"),
                            own_user_id,
                            ReceiptType::Read,
                            ReceiptThread::Unthreaded,
                        )
                        .add(
                            event_id!("$3"),
                            own_user_id,
                            ReceiptType::ReadPrivate,
                            ReceiptThread::Main,
                        )
                        .into_event(),
                ),
            )
            .await;
    }

    // Now, let's rebuilt a client with the same event cache store.
    let client = server
        .client_builder()
        .on_builder(|builder| {
            builder.store_config(
                StoreConfig::new(CrossProcessLockConfig::MultiProcess {
                    holder_name: "foo".to_owned(),
                })
                .state_store(state_store)
                .event_cache_store(event_cache_store.clone()),
            )
        })
        .build()
        .await;

    let room = client.get_room(room_id).unwrap();
    let (room_event_cache, _drop_handles) =
        client.event_cache().unwrap().room(room_id).await.unwrap();
    let (_, mut room_cache_updates) = room_event_cache.subscribe().await.unwrap();
    assert!(room_cache_updates.is_empty());

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.text_msg("ev1").event_id(event_id!("$1")))
                .add_timeline_event(f.text_msg("ev2").event_id(event_id!("$2")))
                .add_timeline_event(f.text_msg("ev3").event_id(event_id!("$3"))),
        )
        .await;

    assert_let_timeout!(Ok(_) = room_cache_updates.recv());

    // No event is unread, because the private main receipt points to $3.
    assert_eq!(room.num_unread_messages(), 0);
}

/// Test that the unread counts are recomputed when the read-receipt backfill
/// resolves the receipt's target event from the local store, instead of the
/// network.
#[async_test]
async fn test_compute_unread_counts_after_backfill_from_disk() {
    let room_id = room_id!("!omelette:fromage.fr");
    let f = EventFactory::new().room(room_id).sender(User::Bob);

    // Set up the event cache store with two item chunks, and no gap: only the
    // last one will be loaded in memory, the first one has to be paginated in
    // from the store.
    let event_cache_store = MemoryStore::new();
    event_cache_store
        .handle_linked_chunk_updates(
            LinkedChunkId::Room(room_id),
            vec![
                Update::NewItemsChunk { previous: None, new: ChunkIdentifier::new(0), next: None },
                Update::PushItems {
                    at: Position::new(ChunkIdentifier::new(0), 0),
                    items: vec![
                        f.text_msg("hello 1").event_id(event_id!("$1")).into_event(),
                        f.text_msg("hello 2").event_id(event_id!("$2")).into_event(),
                        f.text_msg("hello 3").event_id(event_id!("$3")).into_event(),
                    ],
                },
                Update::NewItemsChunk {
                    previous: Some(ChunkIdentifier::new(0)),
                    new: ChunkIdentifier::new(1),
                    next: None,
                },
                Update::PushItems {
                    at: Position::new(ChunkIdentifier::new(1), 0),
                    items: vec![
                        f.text_msg("hello 4").event_id(event_id!("$4")).into_event(),
                        f.text_msg("hello 5").event_id(event_id!("$5")).into_event(),
                    ],
                },
            ],
        )
        .await
        .unwrap();

    let server = MatrixMockServer::new().await;
    let client = server
        .client_builder()
        .on_builder(|builder| {
            builder.with_enable_automatic_back_pagination(true).store_config(
                StoreConfig::new(CrossProcessLockConfig::MultiProcess {
                    holder_name: "foo".to_owned(),
                })
                .event_cache_store(event_cache_store),
            )
        })
        .build()
        .await;
    let own_user_id = client.user_id().unwrap();

    let room = server.sync_joined_room(&client, room_id).await;
    let (room_event_cache, _drop_handles) =
        client.event_cache().unwrap().room(room_id).await.unwrap();
    let (initial_events, mut room_cache_updates) = room_event_cache.subscribe().await.unwrap();

    // Only the last chunk is loaded: $4 and $5. $1, $2 and $3 are in the store.
    assert_eq!(initial_events.len(), 2);

    // Now, a read receipt on $2 arrives: its target event isn't loaded in
    // memory.
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_receipt(
                f.read_receipts()
                    .add(event_id!("$2"), own_user_id, ReceiptType::Read, ReceiptThread::Unthreaded)
                    .into_event(),
            ),
        )
        .await;

    assert_let_timeout!(Ok(_) = room_cache_updates.recv());

    // $2 isn't loaded, so the read-receipt backfill runs and loads the first
    // chunk from the store, which contains it. The counts must then be
    // recomputed against the newly loaded events: $3, $4 and $5 come after
    // $2.
    assert_let_timeout!(Duration::from_secs(2), Ok(_) = room_cache_updates.recv());

    assert_eq!(room.num_unread_messages(), 3);
}

/// Spiral's «Not translated» marker, the event type Spiral's apps pass to
/// `ClientBuilder::silent_event_types`.
const SPIRAL_TOOL_SKIPPED: &str = "com.spiral.tool.skipped";

/// A client that never notifies about Spiral's marker, as Spiral's apps build
/// it; `silent` false builds one with the defaults.
async fn spiral_client(server: &MatrixMockServer, silent: bool) -> matrix_sdk::Client {
    server
        .client_builder()
        .on_builder(move |builder| {
            if silent {
                builder.silent_event_types(vec![SPIRAL_TOOL_SKIPPED.to_owned()])
            } else {
                builder
            }
        })
        .build()
        .await
}

/// Syncs a marker that also @-mentions the user into a room set to «All
/// messages» (a room rule that notifies on every event, whatever its type),
/// after a message from Bob, and returns the room's counts: unread messages,
/// notifications, mentions.
async fn spiral_counts_after_a_marker(silent: bool) -> (u64, u64, u64) {
    let server = MatrixMockServer::new().await;
    let client = spiral_client(&server, silent).await;
    let own_user_id = client.user_id().unwrap().to_owned();

    let room_id = room_id!("!omelette:fromage.fr");
    let f = EventFactory::new().room(room_id).sender(User::Bob);

    let room = server.sync_joined_room(&client, room_id).await;
    let (room_event_cache, _drop_handles) =
        client.event_cache().unwrap().room(room_id).await.unwrap();
    let (_, mut room_cache_updates) = room_event_cache.subscribe().await.unwrap();
    assert!(room_cache_updates.is_empty());

    let push_rules = spiral_all_messages_push_rules(&own_user_id, room_id);
    let member_event =
        f.member(&own_user_id).membership(MembershipState::Join).event_id(event_id!("$member"));
    let marker = spiral_tool_skipped_marker("$2", "$1", Some(&own_user_id));

    server
        .mock_sync()
        .ok_and_run(&client, |builder| {
            builder.add_custom_global_account_data(push_rules);
            builder.add_joined_room(
                JoinedRoomBuilder::new(room_id)
                    .add_state_event(member_event)
                    .add_timeline_event(f.text_msg("bonjour").event_id(event_id!("$1")))
                    .add_timeline_event(marker),
            );
        })
        .await;

    assert_let_timeout!(Ok(_) = room_cache_updates.recv());

    (room.num_unread_messages(), room.num_unread_notifications(), room.num_unread_mentions())
}

/// Spiral: the marker is a silent type, so the message counts and the marker
/// — which only draws a line under it — counts as neither a notification nor
/// a mention, though it carries `m.mentions` for the user. (Unread: a pin,
/// upstream already leaves a custom type out of the unread count.)
#[async_test]
async fn test_spiral_tool_skipped_marker_counts_nothing() {
    let (unread, notifications, mentions) = spiral_counts_after_a_marker(true).await;

    assert_eq!(unread, 1, "the marker counted as unread");
    assert_eq!(notifications, 1, "the marker counted as a notification");
    assert_eq!(mentions, 0, "the marker counted as a mention");
}

/// Without `silent_event_types`, the same marker notifies and highlights,
/// as the spec says: the silence comes from the client's list alone.
#[async_test]
async fn test_without_silent_event_types_the_marker_notifies() {
    let (unread, notifications, mentions) = spiral_counts_after_a_marker(false).await;

    assert_eq!(unread, 1);
    assert_eq!(notifications, 2);
    assert_eq!(mentions, 1);
}

/// Spiral: the same room rule, asked directly — the push context every
/// other path uses (decryption, back-pagination, the notification client)
/// gives the marker no action at all, mention or not, and the message its
/// notify. Without the list, the marker notifies and highlights.
#[async_test]
async fn test_spiral_tool_skipped_marker_has_no_push_actions() {
    for silent in [true, false] {
        let server = MatrixMockServer::new().await;
        let client = spiral_client(&server, silent).await;
        let own_user_id = client.user_id().unwrap().to_owned();

        let room_id = room_id!("!omelette:fromage.fr");
        let f = EventFactory::new().room(room_id).sender(User::Bob);
        let push_rules = spiral_all_messages_push_rules(&own_user_id, room_id);
        let member_event =
            f.member(&own_user_id).membership(MembershipState::Join).event_id(event_id!("$member"));

        server
            .mock_sync()
            .ok_and_run(&client, |builder| {
                builder.add_custom_global_account_data(push_rules);
                builder
                    .add_joined_room(JoinedRoomBuilder::new(room_id).add_state_event(member_event));
            })
            .await;
        let room = client.get_room(room_id).unwrap();
        let push_context = room.push_context().await.unwrap().expect("a push context");

        let message = f.text_msg("bonjour").event_id(event_id!("$1")).into_raw_sync();
        assert!(push_context.for_event(&message).await.iter().any(|action| action.should_notify()));

        let marker = spiral_tool_skipped_marker("$2", "$1", Some(&own_user_id));
        let actions = push_context.for_event(&marker).await;
        if silent {
            assert!(actions.is_empty(), "the marker has push actions: {actions:?}");
        } else {
            assert!(actions.iter().any(|action| action.should_notify()));
            assert!(actions.iter().any(|action| action.is_highlight()));
        }
    }
}

/// Spiral: an encrypted event that decrypts to the marker is silent — the
/// type is read after decryption, not from `m.room.encrypted`. Without the
/// list, the same decrypted marker notifies.
#[cfg(feature = "e2e-encryption")]
#[async_test]
async fn test_spiral_encrypted_tool_skipped_marker_is_silent_once_decrypted() {
    use matrix_sdk_test::DEFAULT_TEST_ROOM_ID;
    use ruma::{
        events::{MessageLikeEventType, room::encrypted::OriginalSyncRoomEncryptedEvent},
        owned_event_id,
    };

    for silent in [true, false] {
        let server = MatrixMockServer::new().await;
        let client = spiral_client(&server, silent).await;
        let own_user_id = client.user_id().unwrap().to_owned();
        let room_id: &ruma::RoomId = *DEFAULT_TEST_ROOM_ID;

        server.mock_query_keys().ok().mount().await;
        let push_rules = spiral_all_messages_push_rules(&own_user_id, room_id);
        let member_event = EventFactory::new()
            .room(room_id)
            .member(&own_user_id)
            .membership(MembershipState::Join)
            .event_id(event_id!("$member"));
        server
            .mock_sync()
            .ok_and_run(&client, |builder| {
                builder.add_custom_global_account_data(push_rules);
                builder.add_joined_room(JoinedRoomBuilder::default().add_state_event(member_event));
            })
            .await;
        let room = client.get_room(room_id).unwrap();

        server.mock_room_state_encryption().encrypted().mount().await;
        assert!(room.latest_encryption_state().await.unwrap().is_encrypted());
        server.mock_get_members().ok(vec![]).mount().await;
        let (event_receiver, mock) = server
            .mock_room_send()
            .for_type(MessageLikeEventType::RoomEncrypted)
            .ok_with_capture(owned_event_id!("$marker"), own_user_id.clone());
        mock.expect(1).mount().await;

        room.send_raw(
            SPIRAL_TOOL_SKIPPED,
            serde_json::json!({
                "m.relates_to": { "rel_type": "m.reference", "event_id": "$1" },
                "com.spiral.tool.skipped": { "kinds": ["translate"] }
            }),
        )
        .with_transaction_id("marker".into())
        .await
        .unwrap();

        // The client encrypts as itself, and push rules never notify a
        // user's own events: hand the event over as the agent's. The
        // session still decrypts it (the trust requirement is "untrusted").
        let mut encrypted: serde_json::Value =
            serde_json::from_str(event_receiver.await.unwrap().json().get()).unwrap();
        encrypted["sender"] = "@agent-a:localhost".into();
        let encrypted = ruma::serde::Raw::new(&encrypted)
            .unwrap()
            .cast_unchecked::<OriginalSyncRoomEncryptedEvent>();
        let push_context = room.push_context().await.unwrap();
        let decrypted = room.decrypt_event(&encrypted, push_context.as_ref()).await.unwrap();

        assert_eq!(
            decrypted.raw().get_field::<String>("type").unwrap().as_deref(),
            Some(SPIRAL_TOOL_SKIPPED)
        );
        let actions = decrypted.push_actions().expect("push actions were computed");
        if silent {
            assert!(actions.is_empty(), "the decrypted marker has push actions: {actions:?}");
        } else {
            assert!(actions.iter().any(|action| action.should_notify()));
        }
    }
}

/// The server's default rules plus «All messages» for `room_id`.
fn spiral_all_messages_push_rules(
    own_user_id: &ruma::UserId,
    room_id: &ruma::RoomId,
) -> serde_json::Value {
    use ruma::{
        events::push_rules::PushRulesEventContent,
        push::{Action, NewPushRule, NewSimplePushRule, Ruleset},
    };

    let mut ruleset = Ruleset::server_default(own_user_id);
    ruleset
        .insert(
            NewPushRule::Room(NewSimplePushRule::new(room_id.to_owned(), vec![Action::Notify])),
            None,
            None,
        )
        .unwrap();
    serde_json::json!({ "type": "m.push_rules", "content": PushRulesEventContent::new(ruleset) })
}

/// An agent's cleartext marker under `parent`, @-mentioning `mentioned`.
fn spiral_tool_skipped_marker(
    event_id: &str,
    parent: &str,
    mentioned: Option<&ruma::UserId>,
) -> ruma::serde::Raw<ruma::events::AnySyncTimelineEvent> {
    let mut content = serde_json::json!({
        "m.relates_to": { "rel_type": "m.reference", "event_id": parent },
        "com.spiral.tool.skipped": { "kinds": ["translate"] }
    });
    if let Some(user_id) = mentioned {
        content["m.mentions"] = serde_json::json!({ "user_ids": [user_id] });
    }
    ruma::serde::Raw::new(&serde_json::json!({
        "type": SPIRAL_TOOL_SKIPPED,
        "event_id": event_id,
        "sender": "@agent-a:fromage.fr",
        "origin_server_ts": 1_700_000_000_000u64,
        "content": content
    }))
    .unwrap()
    .cast_unchecked()
}
