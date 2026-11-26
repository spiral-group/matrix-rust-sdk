// Copyright 2023 The Matrix.org Foundation C.I.C.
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

// Modified by the Spiral authors, 2026: tests that a thread root keeps its
// bundled summary until the whole thread is counted, after a restart too.

use std::{assert_matches, ops::Not as _, time::Duration};

use eyeball_im::VectorDiff;
use futures_util::StreamExt as _;
use matrix_sdk::{
    Client, ThreadingSupport, assert_let_timeout,
    sleep::sleep,
    test_utils::mocks::{
        MatrixMockServer, RoomContextResponseTemplate, RoomRelationsResponseTemplate,
    },
};
use matrix_sdk_test::{JoinedRoomBuilder, User, async_test, event_factory::EventFactory};
use matrix_sdk_ui::timeline::{
    EventSendState, RoomExt as _, TimelineBuilder, TimelineDetails, TimelineEventFocusThreadMode,
    TimelineEventItemId, TimelineFocus, VirtualTimelineItem,
};
use ruma::{
    MilliSecondsSinceUnixEpoch,
    api::client::receipt::create_receipt::v3::ReceiptType as SendReceiptType,
    event_id,
    events::{
        AnySyncTimelineEvent,
        poll::unstable_start::{
            NewUnstablePollStartEventContent, UnstablePollAnswer, UnstablePollStartContentBlock,
            UnstablePollStartEventContent,
        },
        receipt::{ReceiptThread, ReceiptType},
        room::{
            ImageInfo,
            message::{
                RedactedRoomMessageEventContent, Relation, ReplacementMetadata,
                RoomMessageEventContent, RoomMessageEventContentWithoutRelation,
            },
        },
        sticker::{StickerEventContent, StickerMediaSource},
    },
    owned_event_id, owned_mxc_uri, room_id, user_id,
};
use strass::assert_let;
use stream_assert::assert_pending;
use tokio::task::yield_now;

async fn client_with_threading_support(server: &MatrixMockServer) -> Client {
    server
        .client_builder()
        .on_builder(|builder| {
            builder.with_threading_support(ThreadingSupport::Enabled { with_subscriptions: false })
        })
        .build()
        .await
}

#[async_test]
async fn test_new_empty_thread() {
    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;

    let room_id = room_id!("!a:b.c");

    let thread_root_event_id = owned_event_id!("$root");

    let room = server.sync_joined_room(&client, room_id).await;

    let timeline = TimelineBuilder::new(&room)
        .with_focus(TimelineFocus::Thread { thread_id: thread_root_event_id })
        .build()
        .await
        .unwrap();

    let (items, mut timeline_stream) = timeline.subscribe().await;

    // At first, there are no items in the thread timeline.
    assert!(items.is_empty());
    assert_pending!(timeline_stream);
}

#[async_test]
async fn test_thread_backpagination() {
    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;

    let room_id = room_id!("!a:b.c");
    let sender_id = user_id!("@alice:b.c");

    let factory = EventFactory::new().room(room_id).sender(sender_id);

    let thread_root_event_id = owned_event_id!("$root");

    server
        .mock_room_event()
        .match_event_id()
        .ok(factory
            .text_msg("Thread root")
            .sender(sender_id)
            .event_id(&thread_root_event_id)
            .into())
        .mock_once()
        .mount()
        .await;

    let batch1 = vec![
        factory
            .text_msg("Threaded event 4")
            .event_id(event_id!("$4"))
            .in_thread_reply(&thread_root_event_id, event_id!("$2"))
            .into_raw(),
        factory
            .text_msg("Threaded event 3")
            .event_id(event_id!("$3"))
            .in_thread(&thread_root_event_id, event_id!("$2"))
            .into_raw(),
    ];

    let batch2 = vec![
        factory
            .text_msg("Threaded event 2")
            .event_id(event_id!("$2"))
            .in_thread(&thread_root_event_id, event_id!("$1"))
            .into_raw(),
        factory
            .text_msg("Threaded event 1")
            .event_id(event_id!("$1"))
            .in_thread(&thread_root_event_id, event_id!("$root"))
            .into_raw(),
    ];

    server
        .mock_room_relations()
        .match_target_event(thread_root_event_id.clone())
        .ok(RoomRelationsResponseTemplate::default().events(batch1).next_batch("next_batch"))
        .mock_once()
        .mount()
        .await;

    server
        .mock_room_relations()
        .match_target_event(thread_root_event_id.clone())
        .match_from("next_batch")
        .ok(RoomRelationsResponseTemplate::default().events(batch2))
        .mock_once()
        .mount()
        .await;

    let room = server.sync_joined_room(&client, room_id).await;

    let timeline = TimelineBuilder::new(&room)
        .with_focus(TimelineFocus::Thread { thread_id: thread_root_event_id.clone() })
        .build()
        .await
        .unwrap();

    let (items, mut timeline_stream) = timeline.subscribe().await;

    // At first, there are no items at all.
    assert!(items.is_empty());
    assert_pending!(timeline_stream);

    // We start a first pagination.
    timeline.paginate_backwards(20).await.unwrap();

    // We receive the two events from the first batch, plus a date divider.
    assert_let_timeout!(Some(timeline_updates) = timeline_stream.next());
    assert_eq!(timeline_updates.len(), 3);

    {
        assert_let!(VectorDiff::PushBack { value } = &timeline_updates[0]);
        let event_item = value.as_event().unwrap();
        assert_eq!(event_item.content().as_message().unwrap().body(), "Threaded event 3");
        // In a threaded timeline, threads aren't using the reply fallback,
        // unless they're an actual reply to another thread event.
        assert!(event_item.content().in_reply_to().is_none());
    }

    {
        assert_let!(VectorDiff::PushBack { value } = &timeline_updates[1]);
        let event_item = value.as_event().unwrap();
        assert_eq!(event_item.content().as_message().unwrap().body(), "Threaded event 4");
        // But this one is an actual reply to another thread event, so it has
        // the replied-to event correctly set.
        assert_eq!(event_item.content().in_reply_to().unwrap().event_id, "$2");
    }

    let hit_start = timeline.paginate_backwards(100).await.unwrap();
    assert!(hit_start);

    assert_let_timeout!(Some(timeline_updates) = timeline_stream.next());

    // Remove date separator and insert a new one plus the remaining threaded
    // events and the thread root.
    assert_eq!(timeline_updates.len(), 3);

    // Check the timeline diffs
    assert_let!(VectorDiff::Insert { index: 1, value } = &timeline_updates[0]);
    let event_item = value.as_event().unwrap();
    assert_eq!(event_item.event_id().unwrap(), thread_root_event_id);
    assert!(event_item.content().in_reply_to().is_none());

    assert_let!(VectorDiff::Insert { index: 2, value } = &timeline_updates[1]);
    let event_item = value.as_event().unwrap();
    assert_eq!(event_item.event_id().unwrap(), "$1");
    assert!(event_item.content().in_reply_to().is_none());

    assert_let!(VectorDiff::Insert { index: 3, value } = &timeline_updates[2]);
    let event_item = value.as_event().unwrap();
    assert_eq!(event_item.event_id().unwrap(), "$2");
    assert!(event_item.content().in_reply_to().is_none());

    // Check the final items
    let items = timeline.items().await;

    assert_eq!(items.len(), 6);

    assert!(items[0].is_date_divider());

    assert_eq!(items[1].as_event().unwrap().content().as_message().unwrap().body(), "Thread root");

    assert_eq!(
        items[2].as_event().unwrap().content().as_message().unwrap().body(),
        "Threaded event 1"
    );
    assert_eq!(
        items[3].as_event().unwrap().content().as_message().unwrap().body(),
        "Threaded event 2"
    );
    assert_eq!(
        items[4].as_event().unwrap().content().as_message().unwrap().body(),
        "Threaded event 3"
    );
    assert_eq!(
        items[5].as_event().unwrap().content().as_message().unwrap().body(),
        "Threaded event 4"
    );
}

#[async_test]
async fn test_extract_bundled_thread_summary() {
    // A sync event that includes a bundled thread summary receives a
    // `ThreadSummary` in the associated timeline content.

    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;

    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;

    let timeline = room.timeline().await.unwrap();

    let (initial_items, mut stream) = timeline.subscribe().await;
    assert!(initial_items.is_empty());

    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let thread_event_id = event_id!("$thread_root");
    let latest_event_id = event_id!("$latest_event");

    let event = f
        .text_msg("thready thread mcthreadface")
        .with_bundled_thread_summary(
            f.text_msg("the last one!").event_id(latest_event_id).into(),
            42,
            false,
        )
        .event_id(thread_event_id);

    server.sync_room(&client, JoinedRoomBuilder::new(room_id).add_timeline_event(event)).await;

    assert_let_timeout!(Some(timeline_updates) = stream.next());
    // Message + day divider.
    assert_eq!(timeline_updates.len(), 2);

    // Check the timeline diffs.
    assert_let!(VectorDiff::PushBack { value } = &timeline_updates[0]);
    let event_item = value.as_event().unwrap();
    assert_eq!(event_item.event_id().unwrap(), thread_event_id);
    assert_let!(Some(summary) = event_item.content().thread_summary());

    // We get the latest event from the bundled thread summary.
    assert!(summary.latest_event.is_ready());
    assert_let!(TimelineDetails::Ready(latest_event) = summary.latest_event);
    assert_eq!(latest_event.content.as_message().unwrap().body(), "the last one!");
    assert_eq!(latest_event.sender, User::Alice);
    assert!(latest_event.sender_profile.is_unavailable());

    // We get the count from the bundled thread summary.
    assert_eq!(summary.num_replies, 42);

    assert_let!(VectorDiff::PushFront { value } = &timeline_updates[1]);
    assert!(value.is_date_divider());

    assert_pending!(stream);
}

#[async_test]
async fn test_redact_thread_root_keeps_thread_summary() {
    // Redacting the thread root must not hide the thread: the thread summary is
    // preserved on the redacted item.

    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;

    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;

    let timeline = room.timeline().await.unwrap();
    let (_, mut stream) = timeline.subscribe().await;

    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let thread_event_id = event_id!("$thread_root");
    let latest_event_id = event_id!("$latest_event");

    // `with_bundled_thread_summary` expects `Raw<AnySyncMessageLikeEvent>`, so
    // we cast from the more general `Raw<AnySyncTimelineEvent>`.
    let reply_event = f
        .text_msg("the last reply")
        .event_id(latest_event_id)
        .sender(User::Bob)
        .into_raw_sync()
        .cast_unchecked();

    // A thread root message, with a bundled thread summary.
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_timeline_event(
                f.text_msg("thread root").event_id(thread_event_id).with_bundled_thread_summary(
                    reply_event,
                    42,
                    false,
                ),
            ),
        )
        .await;

    assert_let_timeout!(Some(timeline_updates) = stream.next());
    // Message + day divider.
    assert_eq!(timeline_updates.len(), 2);

    assert_let!(VectorDiff::PushBack { value } = &timeline_updates[0]);
    let event_item = value.as_event().unwrap();
    assert_let!(Some(summary) = event_item.content().thread_summary());
    assert_eq!(summary.num_replies, 42);

    // Redact the thread root.
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.redaction(thread_event_id).sender(User::Alice)),
        )
        .await;

    assert_let_timeout!(Some(timeline_updates) = stream.next());
    assert_let!(VectorDiff::Set { index: 1, value } = &timeline_updates[0]);
    let event_item = value.as_event().unwrap();
    assert!(event_item.content().is_redacted());
    // The thread summary is preserved, so the thread stays accessible from the
    // main timeline.
    assert_let!(Some(summary) = event_item.content().thread_summary());
    assert_eq!(summary.num_replies, 42);

    assert_pending!(stream);
}

#[async_test]
async fn test_already_redacted_thread_root_keeps_bundled_thread_summary() {
    // A thread root that arrives in the timeline already redacted (e.g. after a
    // fresh sync or pagination) must keep its bundled thread summary, so that
    // the thread stays accessible from the main timeline.

    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;

    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;

    let timeline = room.timeline().await.unwrap();
    let (_, mut stream) = timeline.subscribe().await;

    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let thread_event_id = event_id!("$thread_root");
    let latest_event_id = event_id!("$latest_event");

    // `with_bundled_thread_summary` expects `Raw<AnySyncMessageLikeEvent>`, so
    // we cast from the more general `Raw<AnySyncTimelineEvent>`.
    let reply_event = f
        .text_msg("the last reply")
        .event_id(latest_event_id)
        .sender(User::Bob)
        .into_raw_sync()
        .cast_unchecked();

    // An already-redacted thread root, still carrying its bundled thread
    // summary in the unsigned section.
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_timeline_event(
                f.redacted(User::Alice, RedactedRoomMessageEventContent::new())
                    .event_id(thread_event_id)
                    .with_bundled_thread_summary(reply_event, 42, false),
            ),
        )
        .await;

    assert_let_timeout!(Some(timeline_updates) = stream.next());
    // Message + day divider.
    assert_eq!(timeline_updates.len(), 2);

    assert_let!(VectorDiff::PushBack { value } = &timeline_updates[0]);
    let event_item = value.as_event().unwrap();
    assert!(event_item.content().is_redacted());
    // The thread summary is preserved, so the thread stays accessible from the
    // main timeline.
    assert_let!(Some(summary) = event_item.content().thread_summary());
    assert_eq!(summary.num_replies, 42);

    assert_pending!(stream);
}

#[async_test]
async fn test_new_thread_reply_causes_thread_summary_update() {
    // A new thread reply received in sync will cause the thread root's thread
    // summary to be updated.

    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;

    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;

    let timeline = room.timeline().await.unwrap();

    let (initial_items, mut stream) = timeline.subscribe().await;
    assert!(initial_items.is_empty());

    // Start with a simple message, with no bundled thread info.
    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let thread_event_id = event_id!("$thread_root");

    let event = f.text_msg("thready thread mcthreadface").event_id(thread_event_id);

    server.sync_room(&client, JoinedRoomBuilder::new(room_id).add_timeline_event(event)).await;

    assert_let_timeout!(Some(timeline_updates) = stream.next());
    // Message + day divider.
    assert_eq!(timeline_updates.len(), 2);

    // Sanity check the timeline diffs.
    assert_let!(VectorDiff::PushBack { value } = &timeline_updates[0]);
    let event_item = value.as_event().unwrap();
    assert_eq!(event_item.event_id().unwrap(), thread_event_id);
    assert!(event_item.content().thread_summary().is_none());

    assert_let!(VectorDiff::PushFront { value } = &timeline_updates[1]);
    assert!(value.is_date_divider());

    // When I receive a threaded reply to this event,
    let reply_event_id = event_id!("$thread_reply");
    let event = f
        .text_msg("thread reply")
        .sender(User::Bob)
        .in_thread(thread_event_id, thread_event_id)
        .event_id(reply_event_id);

    server.sync_room(&client, JoinedRoomBuilder::new(room_id).add_timeline_event(event)).await;

    // The timeline sees the reply.
    assert_let_timeout!(Some(timeline_updates) = stream.next());
    assert_eq!(timeline_updates.len(), 2);

    assert_let!(VectorDiff::PushBack { value } = &timeline_updates[0]);
    let event_item = value.as_event().unwrap();
    assert_eq!(event_item.event_id().unwrap(), reply_event_id);
    assert!(event_item.content().thread_summary().is_none());
    assert_eq!(event_item.content().thread_root().as_deref(), Some(thread_event_id));
    // The replied-to event (thread root) doesn't have any thread summary info.
    let replied_to_details = value.as_event().unwrap().content().in_reply_to().unwrap().event;
    assert_let!(TimelineDetails::Ready(replied_to_event) = replied_to_details);
    assert!(replied_to_event.content.thread_summary().is_none());

    // And the thread root event receives a thread summary update.
    assert_let!(VectorDiff::Set { index: 1, value } = &timeline_updates[1]);
    let event_item = value.as_event().unwrap();
    assert_eq!(event_item.event_id().unwrap(), thread_event_id);
    assert!(event_item.content().thread_root().is_none());

    // The thread summary contains the detailed information about the latest
    // event.
    assert_let!(Some(summary) = event_item.content().thread_summary());
    assert!(summary.latest_event.is_ready());
    assert_let!(TimelineDetails::Ready(latest_event) = summary.latest_event);
    assert_eq!(latest_event.content.as_message().unwrap().body(), "thread reply");
    assert_eq!(latest_event.sender, User::Bob);
    assert!(latest_event.sender_profile.is_unavailable());

    // The thread summary contains the number of replies.
    assert_eq!(summary.num_replies, 1);

    assert_pending!(stream);

    // A new thread reply updates the number of replies in the thread.
    let another_reply_event_id = event_id!("$another_thread_reply");
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_timeline_event(
                f.text_msg("another thread reply")
                    .sender(User::Bob)
                    .in_thread(thread_event_id, reply_event_id)
                    .event_id(another_reply_event_id),
            ),
        )
        .await;

    assert_let_timeout!(Some(timeline_updates) = stream.next());
    assert_eq!(timeline_updates.len(), 3);

    // (Read receipt from Bob moves.)
    assert_let!(VectorDiff::Set { index: 2, .. } = &timeline_updates[0]);

    // Then we're seeing the new thread reply.
    assert_let!(VectorDiff::PushBack { value } = &timeline_updates[1]);
    let event_item = value.as_event().unwrap();
    assert_eq!(event_item.event_id().unwrap(), another_reply_event_id);
    assert!(event_item.content().thread_summary().is_none());
    assert_eq!(event_item.content().thread_root().as_deref(), Some(thread_event_id));

    // Then, we receive an update for the thread root itself, which now has an
    // up-to-date thread summary.
    assert_let!(VectorDiff::Set { index: 1, value } = &timeline_updates[2]);
    let event_item = value.as_event().unwrap();
    assert_eq!(event_item.event_id().unwrap(), thread_event_id);
    assert!(event_item.content().thread_root().is_none());

    assert_let!(Some(summary) = event_item.content().thread_summary());

    // The latest event has been updated.
    assert!(summary.latest_event.is_ready());
    assert_let!(TimelineDetails::Ready(latest_event) = summary.latest_event);
    assert_eq!(latest_event.content.as_message().unwrap().body(), "another thread reply");
    assert_eq!(latest_event.sender, User::Bob);
    assert!(latest_event.sender_profile.is_unavailable());

    // The number of replies has been updated.
    assert_eq!(summary.num_replies, 2);
}

#[async_test]
async fn test_thread_msg_edit_reflects_in_summary() {
    // A new message edit of a threaded reply received in sync (but after we
    // already had a thread) will cause the thread root's thread summary to be
    // updated with the latest content.

    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;

    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;

    let timeline = room
        .timeline_builder()
        .with_focus(TimelineFocus::Live { hide_threaded_events: true })
        .build()
        .await
        .unwrap();

    let (initial_items, mut stream) = timeline.subscribe().await;
    assert!(initial_items.is_empty());

    // Start with a message (with no bundled thread info), and a threaded reply
    // to it.
    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let thread_event_id = event_id!("$thread_root");
    let reply_event_id = event_id!("$thread_reply");

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(
                    f.text_msg("thready thread mcthreadface").event_id(thread_event_id),
                )
                .add_timeline_event(
                    f.text_msg("threaded reply")
                        .sender(User::Bob)
                        .in_thread(thread_event_id, thread_event_id)
                        .event_id(reply_event_id),
                ),
        )
        .await;

    assert_let_timeout!(Some(timeline_updates) = stream.next());
    //   thread root
    // + new implicit read receipt
    // + date divider
    // + new thread summary update from `RoomEventCacheUpdate`
    // = 4
    assert_eq!(timeline_updates.len(), 4);

    // Sanity check the timeline diffs.
    {
        assert_let!(VectorDiff::PushBack { value } = &timeline_updates[0]);
        let event_item = value.as_event().unwrap();
        assert_eq!(event_item.event_id().unwrap(), thread_event_id);
        // The thread summary is already here, because the Timeline eagerly
        // fetch it.
        assert_let!(Some(summary) = event_item.content().thread_summary());
        // but the in-thread event is not known yet!
        assert!(summary.latest_event.is_unavailable());
        // hence, zero replies!
        assert_eq!(summary.num_replies, 0);
        // And it only has the read receipt of its author.
        assert_eq!(event_item.read_receipts().len(), 1);

        // Then, a read-receipt "set" because Bob having sent a reply means he's
        // seen the thread root.
        assert_let!(VectorDiff::Set { index: 0, value } = &timeline_updates[1]);
        let event_item = value.as_event().unwrap();
        assert_eq!(event_item.event_id().unwrap(), thread_event_id);
        // Now, with Bob's read receipt.
        assert_eq!(event_item.read_receipts().len(), 2);

        // The date divider is added.
        assert_let!(VectorDiff::PushFront { value } = &timeline_updates[2]);
        assert!(value.is_date_divider());

        // The thread summary update (because the in-thread event is received).
        assert_let!(VectorDiff::Set { index: 1, value } = &timeline_updates[3]);
        let event_item = value.as_event().unwrap();
        assert_eq!(event_item.event_id().unwrap(), thread_event_id);
        assert_let!(Some(summary) = event_item.content().thread_summary());
        assert_let!(TimelineDetails::Ready(latest_event) = summary.latest_event);
        assert_eq!(
            latest_event.identifier,
            TimelineEventItemId::EventId(reply_event_id.to_owned())
        );
        assert_eq!(latest_event.content.as_message().unwrap().body(), "threaded reply");
        assert_eq!(summary.num_replies, 1);
    }

    // When I receive an edit to that event, via sync,
    let edit_reply_event_id = event_id!("$thread_reply_edit");

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_timeline_event(
                f.text_msg("*edited* threaded reply")
                    .edit(
                        reply_event_id,
                        RoomMessageEventContentWithoutRelation::text_plain("edited threaded reply"),
                    )
                    .sender(User::Bob)
                    .event_id(edit_reply_event_id),
            ),
        )
        .await;

    // The root message is updated.
    assert_let_timeout!(Some(timeline_updates) = stream.next());
    assert_eq!(timeline_updates.len(), 1);

    assert_let!(VectorDiff::Set { index: 1, value } = &timeline_updates[0]);
    let event_item = value.as_event().unwrap();
    assert_eq!(event_item.event_id().unwrap(), thread_event_id);
    assert_let!(Some(summary) = event_item.content().thread_summary());

    // The latest event has been updated.
    assert_let!(TimelineDetails::Ready(latest_event) = summary.latest_event);
    assert_eq!(
        latest_event.identifier,
        TimelineEventItemId::EventId(edit_reply_event_id.to_owned())
    );
    assert_eq!(latest_event.content.as_message().unwrap().body(), "edited threaded reply");

    // Still only one reply; it's been edited.
    assert_eq!(summary.num_replies, 1);

    // That's all, folks!
    assert_pending!(stream);
}

#[async_test]
async fn test_thread_poll_edit_reflects_in_summary() {
    // A new poll edit of a threaded reply received in sync (at the same time as
    // the original poll) will cause the thread root's thread summary to be
    // updated with the latest content.

    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;

    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;

    let timeline = room
        .timeline_builder()
        .with_focus(TimelineFocus::Live { hide_threaded_events: true })
        .build()
        .await
        .unwrap();

    let (initial_items, mut stream) = timeline.subscribe().await;
    assert!(initial_items.is_empty());

    // Have all the events, including the edit, arrive in the same sync.
    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let thread_event_id = event_id!("$thread_root");
    let reply_event_id = event_id!("$thread_reply");
    let edit_reply_event_id = event_id!("$thread_reply_edit");

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(
                    f.text_msg("thready thread mcthreadface").event_id(thread_event_id),
                )
                .add_timeline_event(
                    f.poll_start(
                        "What's your favorite colour? Red, green, or blue?",
                        "What's your favorite colour?",
                        vec!["Red", "Green", "Blue"],
                    )
                    .sender(User::Bob)
                    .in_thread(thread_event_id, thread_event_id)
                    .event_id(reply_event_id),
                )
                .add_timeline_event(
                    f.poll_edit(
                        reply_event_id,
                        // TODO: allow changing the fallback text too, in the event factory?
                        //"What's your favourite colour? Red, green, blue, or yellow?",
                        "What's your favourite colour?",
                        vec!["Red", "Green", "Blue", "Yellow"],
                    )
                    .sender(User::Bob)
                    .event_id(edit_reply_event_id),
                ),
        )
        .await;

    assert_let_timeout!(Some(timeline_updates) = stream.next());
    //   thread root
    // + new implicit read receipt
    // + date divider
    // + new thread summary update from `RoomEventCacheUpdate`
    // = 4
    assert_eq!(timeline_updates.len(), 4);

    assert_let!(VectorDiff::PushBack { value } = &timeline_updates[0]);
    let event_item = value.as_event().unwrap();
    assert_eq!(event_item.event_id().unwrap(), thread_event_id);
    // The thread root contains the thread summary (because it is eagerly
    // fetched).
    assert_let!(Some(summary) = event_item.content().thread_summary());
    // but the in-thread event is not known yet!
    assert!(summary.latest_event.is_unavailable());
    // hence, zero replies!
    assert_eq!(summary.num_replies, 0);
    // And it only has the read receipt of its author.
    assert_eq!(event_item.read_receipts().len(), 1);

    // Then, a read-receipt "set" because Bob having sent a reply means he's
    // seen the thread root.
    assert_let!(VectorDiff::Set { index: 0, value } = &timeline_updates[1]);
    let event_item = value.as_event().unwrap();
    assert_eq!(event_item.event_id().unwrap(), thread_event_id);
    // Now, with Bob's read receipt.
    assert_eq!(event_item.read_receipts().len(), 2);

    // The date divider is added.
    assert_let!(VectorDiff::PushFront { value } = &timeline_updates[2]);
    assert!(value.is_date_divider());

    // The thread summary update (because the in-thread event is received).
    assert_let!(VectorDiff::Set { index: 1, value } = &timeline_updates[3]);
    let event_item = value.as_event().unwrap();
    assert_eq!(event_item.event_id().unwrap(), thread_event_id);
    assert_let!(Some(summary) = event_item.content().thread_summary());
    assert_let!(TimelineDetails::Ready(latest_event) = summary.latest_event);
    assert_eq!(
        latest_event.identifier,
        TimelineEventItemId::EventId(edit_reply_event_id.to_owned())
    );
    assert_eq!(summary.num_replies, 1);

    let poll_results = latest_event.content.as_poll().unwrap().results();
    assert_eq!(poll_results.question, "What's your favourite colour?");
    assert_eq!(poll_results.answers.len(), 4);

    assert_eq!(summary.num_replies, 1);

    // That's all, folks!
    assert_pending!(stream);
}

#[async_test]
async fn test_thread_filtering_for_sync() {
    // Make sure that:
    //
    // - a live timeline that hides threaded events _will_ hide them (and only
    //   keep the summary)
    // - a live timeline that shows threaded events will show them
    // - a thread timeline will show the threaded events

    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;

    let room_id = room_id!("!a:b.c");
    let sender_id = user_id!("@alice:b.c");
    let thread_root_event_id = owned_event_id!("$root");
    let thread_event_id = owned_event_id!("$threaded_event");

    let room = server.sync_joined_room(&client, room_id).await;

    let filtered_timeline = room
        .timeline_builder()
        .with_focus(TimelineFocus::Live { hide_threaded_events: true })
        .build()
        .await
        .unwrap();

    let (_, mut filtered_timeline_stream) = filtered_timeline.subscribe().await;

    let timeline = room
        .timeline_builder()
        .with_focus(TimelineFocus::Live { hide_threaded_events: false })
        .build()
        .await
        .unwrap();

    let (_, mut timeline_stream) = timeline.subscribe().await;

    let thread_timeline = room
        .timeline_builder()
        .with_focus(TimelineFocus::Thread { thread_id: thread_root_event_id.clone() })
        .build()
        .await
        .unwrap();

    let (_, mut thread_timeline_stream) = thread_timeline.subscribe().await;

    let factory = EventFactory::new();
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(
                    factory
                        .text_msg("Thread root")
                        .sender(sender_id)
                        .event_id(&thread_root_event_id),
                )
                .add_timeline_event(
                    factory
                        .text_msg("Within thread")
                        .sender(sender_id)
                        .event_id(&thread_event_id)
                        .in_thread(&thread_root_event_id, &thread_root_event_id),
                ),
        )
        .await;

    // A live timeline hiding in-thread events should only contain the date
    // separator and the thread root, with the thread summary.
    {
        assert_let_timeout!(Some(timeline_updates) = filtered_timeline_stream.next());
        assert_eq!(timeline_updates.len(), 3);

        assert_let!(VectorDiff::PushBack { value } = &timeline_updates[0]);
        let event_item = value.as_event().unwrap();
        assert_eq!(event_item.event_id(), Some(thread_root_event_id.as_ref()));
        // The thread root contains the thread summary (because it is eagerly
        // fetched).
        assert_let!(Some(summary) = event_item.content().thread_summary());
        // but the in-thread event is not known yet!
        assert!(summary.latest_event.is_unavailable());
        // hence, zero replies!
        assert_eq!(summary.num_replies, 0);
        // And it only has the read receipt of its author.
        assert_eq!(event_item.read_receipts().len(), 1);

        assert_let!(VectorDiff::PushFront { value } = &timeline_updates[1]);
        assert!(value.is_date_divider());

        // The thread root receives a thread summary update (because the
        // in-thread event is received).
        assert_let!(VectorDiff::Set { index: 1, value } = &timeline_updates[2]);
        let event_item = value.as_event().unwrap();
        assert_eq!(event_item.event_id(), Some(thread_root_event_id.as_ref()));
        assert_let!(Some(summary) = event_item.content().thread_summary());
        // now the in-thread event is known!
        assert!(summary.latest_event.is_ready());
        assert_eq!(summary.num_replies, 1);
        // And it only has the read receipt of its author.
        assert_eq!(event_item.read_receipts().len(), 1);

        assert_pending!(filtered_timeline_stream);
    }

    // A non-filtered live timeline should contain all the items.
    {
        assert_let_timeout!(Some(timeline_updates) = timeline_stream.next());
        assert_eq!(timeline_updates.len(), 5);

        assert_let!(VectorDiff::PushBack { value } = &timeline_updates[0]);
        let event_item = value.as_event().unwrap();
        assert_eq!(event_item.event_id(), Some(thread_root_event_id.as_ref()));
        // The thread root contains the thread summary.
        assert_let!(Some(summary) = event_item.content().thread_summary());
        // but the in-thread event is not known yet!
        assert!(summary.latest_event.is_unavailable());
        // hence, zero replies!
        assert_eq!(summary.num_replies, 0);
        assert!(event_item.read_receipts().is_empty().not());

        // The read receipt from the author moves to the second item.
        assert_let!(VectorDiff::Set { index: 0, value } = &timeline_updates[1]);
        assert!(value.as_event().unwrap().read_receipts().is_empty());

        // The threaded event is pushed to the timeline.
        assert_let!(VectorDiff::PushBack { value } = &timeline_updates[2]);
        assert_eq!(value.as_event().unwrap().event_id(), Some(thread_event_id.as_ref()));

        assert_let!(VectorDiff::PushFront { value } = &timeline_updates[3]);
        assert!(value.is_date_divider());

        // Then the thread summary is updated on the thread root.
        //
        // Note this is a bit useless to have a thread summary in this case, but
        // better be safe, we don't know which usecases are for all
        // users.
        assert_let!(VectorDiff::Set { index: 1, value } = &timeline_updates[4]);
        let event_item = value.as_event().unwrap();
        assert_eq!(event_item.event_id(), Some(thread_root_event_id.as_ref()));
        assert_let!(Some(summary) = event_item.content().thread_summary());
        // now the in-thread event is known!
        assert!(summary.latest_event.is_ready());
        assert_eq!(summary.num_replies, 1);

        assert_pending!(timeline_stream);
    }

    // The threaded timeline should only contain the thread root and the
    // threaded event.
    {
        assert_let_timeout!(Some(timeline_updates) = thread_timeline_stream.next());
        assert_eq!(timeline_updates.len(), 4);

        assert_let!(VectorDiff::PushBack { value } = &timeline_updates[0]);
        let event_item = value.as_event().unwrap();
        assert_eq!(event_item.event_id(), Some(thread_root_event_id.as_ref()));
        // The thread root contains the thread summary.
        assert_let!(Some(summary) = event_item.content().thread_summary());
        // but the in-thread event is not known yet!
        assert!(summary.latest_event.is_unavailable());
        // hence, zero replies!
        assert_eq!(summary.num_replies, 0);
        assert!(event_item.read_receipts().is_empty().not());

        // The read receipt from the author moves to the second item.
        assert_let!(VectorDiff::Set { index: 0, value } = &timeline_updates[1]);
        assert!(value.as_event().unwrap().read_receipts().is_empty());

        // The threaded event is pushed to the timeline.
        assert_let!(VectorDiff::PushBack { value } = &timeline_updates[2]);
        assert_eq!(value.as_event().unwrap().event_id(), Some(thread_event_id.as_ref()));

        // Date divider is added.
        assert_let!(VectorDiff::PushFront { value } = &timeline_updates[3]);
        assert!(value.is_date_divider());

        assert_pending!(timeline_stream);
    }
}

#[async_test]
async fn test_thread_timeline_gets_related_events_from_sync() {
    // If a thread timeline receives a sync event related to an in-thread event,
    // it gets updated.

    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;

    let room_id = room_id!("!a:b.c");
    let sender_id = user_id!("@alice:b.c");
    let thread_root_event_id = owned_event_id!("$root");
    let threaded_event_id = event_id!("$threaded_event");

    let room = server.sync_joined_room(&client, room_id).await;

    let timeline = room
        .timeline_builder()
        .with_focus(TimelineFocus::Thread { thread_id: thread_root_event_id.clone() })
        .build()
        .await
        .unwrap();

    let (initial_items, mut stream) = timeline.subscribe().await;

    // At first, the timeline is empty.
    assert!(initial_items.is_empty());
    assert_pending!(stream);

    // After a sync with an in-thread event, the timeline receives an update.
    let f = EventFactory::new();
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_timeline_event(
                f.text_msg("Within thread")
                    .sender(sender_id)
                    .event_id(threaded_event_id)
                    .in_thread(&thread_root_event_id, threaded_event_id),
            ),
        )
        .await;

    assert_let_timeout!(Some(timeline_updates) = stream.next());
    assert_eq!(timeline_updates.len(), 2);

    assert_let!(VectorDiff::PushBack { value } = &timeline_updates[0]);
    let event_item = value.as_event().unwrap();
    assert_eq!(event_item.event_id(), Some(threaded_event_id));
    assert!(event_item.reactions().is_empty());

    assert_let!(VectorDiff::PushFront { value } = &timeline_updates[1]);
    assert!(value.is_date_divider());

    assert_pending!(stream);

    // When we get a reaction for the in-thread event, from sync, the timeline
    // gets updated, even though the reaction doesn't mention the thread
    // directly.
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.reaction(threaded_event_id, "👍").sender(sender_id)),
        )
        .await;

    assert_let_timeout!(Some(timeline_updates) = stream.next());
    assert_eq!(timeline_updates.len(), 1);
    assert_let!(VectorDiff::Set { index: 1, value } = &timeline_updates[0]);
    let event_item = value.as_event().unwrap();
    assert_eq!(event_item.event_id().unwrap(), threaded_event_id);
    assert!(event_item.reactions().is_empty().not());

    // If I open another timeline on the same thread, I still see the related
    // event.
    let other_timeline = room
        .timeline_builder()
        .with_focus(TimelineFocus::Thread { thread_id: thread_root_event_id })
        .build()
        .await
        .unwrap();

    let (initial_items, _thread_stream) = other_timeline.subscribe().await;

    assert_eq!(initial_items.len(), 2);

    // The date divider.
    assert!(initial_items[0].is_date_divider());

    // The threaded event with the reaction.
    let event_item = initial_items[1].as_event().unwrap();
    assert_eq!(event_item.event_id(), Some(threaded_event_id));
    assert!(event_item.reactions().is_empty().not());
}

#[async_test]
async fn test_thread_timeline_gets_local_echoes() {
    // If a thread timeline receives a local echo of an in-thread event, it gets
    // updated. If the event is a reaction, it gets updated too.

    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;

    let room_id = room_id!("!a:b.c");
    let thread_root_event_id = owned_event_id!("$root");
    let threaded_event_id = event_id!("$threaded_event");

    let room = server.sync_joined_room(&client, room_id).await;

    let timeline = room
        .timeline_builder()
        .with_focus(TimelineFocus::Thread { thread_id: thread_root_event_id.clone() })
        .build()
        .await
        .unwrap();

    let (initial_items, mut stream) = timeline.subscribe().await;

    // At first, the timeline is empty.
    assert!(initial_items.is_empty());
    assert_pending!(stream);

    // Start the timeline with an in-thread event.
    let f = EventFactory::new();
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_timeline_event(
                f.text_msg("hello world")
                    .sender(User::Alice)
                    .event_id(threaded_event_id)
                    .in_thread(&thread_root_event_id, threaded_event_id)
                    .server_ts(MilliSecondsSinceUnixEpoch::now()),
            ),
        )
        .await;

    // Sanity check: I receive the event and the date divider.
    assert_let_timeout!(Some(timeline_updates) = stream.next());
    assert_eq!(timeline_updates.len(), 2);

    // If I send a local echo for an in-thread event, the timeline receives an
    // update.
    let sent_event_id = event_id!("$sent_msg");
    server.mock_room_state_encryption().plain().mount().await;

    let (event_receiver, mock_builder) =
        server.mock_room_send().ok_with_capture(sent_event_id, User::Alice);
    mock_builder.mock_once().mount().await;

    timeline.send(RoomMessageEventContent::text_plain("hello to you too!").into()).await.unwrap();

    // I get the local echo for the in-thread event.
    assert_let_timeout!(Some(timeline_updates) = stream.next());
    assert_eq!(timeline_updates.len(), 1);

    assert_let!(VectorDiff::PushBack { value } = &timeline_updates[0]);
    let event_item = value.as_event().unwrap();
    assert!(event_item.is_local_echo());
    assert_matches!(event_item.send_state(), Some(EventSendState::NotSentYet { .. }));
    assert!(event_item.event_id().is_none());

    // The thread information is properly filled.
    let msglike = event_item.content().as_msglike().unwrap();
    assert_eq!(msglike.thread_root.as_ref(), Some(&thread_root_event_id));
    assert!(msglike.in_reply_to.is_none());

    // Then the local echo morphs into a sent local echo.
    assert_let_timeout!(Some(timeline_updates) = stream.next());
    assert_eq!(timeline_updates.len(), 1);

    // The local event is updated.
    assert_let!(VectorDiff::Set { index: 2, value } = &timeline_updates[0]);
    let event_item = value.as_event().unwrap();
    assert_eq!(event_item.event_id(), Some(sent_event_id));
    assert!(event_item.is_local_echo());
    assert_let!(Some(EventSendState::Sent { event_id }) = event_item.send_state());
    assert_eq!(event_id, sent_event_id);
    assert!(event_item.reactions().is_empty());

    // Then nothing else.
    assert_pending!(stream);

    // The raw event includes the correctly reply-to fallback.
    {
        let raw_event = event_receiver.await.unwrap();
        let event = raw_event.deserialize().unwrap();
        assert_let!(
            AnySyncTimelineEvent::MessageLike(
                ruma::events::AnySyncMessageLikeEvent::RoomMessage(event)
            ) = event
        );
        let event = event.as_original().unwrap();
        assert_let!(Some(Relation::Thread(thread)) = event.content.relates_to.clone());
        assert_eq!(thread.event_id, thread_root_event_id);
        assert!(thread.is_falling_back);
        // The reply-to fallback is set to the latest in-thread event, not the
        // thread root.
        assert_eq!(thread.in_reply_to.unwrap().event_id, threaded_event_id);
    }

    // If I send a reaction for the in-thread event, the timeline gets updated,
    // even though the reaction doesn't mention the thread directly.
    server.mock_room_send().ok(event_id!("$reaction_id")).mock_once().mount().await;
    timeline.toggle_reaction(&event_item.identifier(), "👍").await.unwrap();

    // Then I get the reaction as a local echo first.
    assert_let_timeout!(Some(timeline_updates) = stream.next());
    assert_eq!(timeline_updates.len(), 1);
    assert_let!(VectorDiff::Set { index: 2, value } = &timeline_updates[0]);
    let event_item = value.as_event().unwrap();
    assert_eq!(event_item.event_id().unwrap(), sent_event_id);
    assert!(event_item.reactions().is_empty().not());

    // Then as a remote echo.
    assert_let_timeout!(Some(timeline_updates) = stream.next());
    assert!(!timeline_updates.is_empty());

    // Sometimes, a double `VectorDiff::Set` is received because of another
    // update. Let's make the test reliable.
    for timeline_update in timeline_updates {
        assert_let!(VectorDiff::Set { index: 2, value } = timeline_update);
        let event_item = value.as_event().unwrap();
        assert_eq!(event_item.event_id().unwrap(), sent_event_id);
        assert!(event_item.reactions().is_empty().not());
    }

    // Then we're done.
    assert_pending!(stream);
}

#[async_test]
async fn test_thread_timeline_can_send_edit() {
    // If I send an edit to a threaded timeline, it just works (aka the system
    // to set the threaded relationship doesn't kick in, since there's already a
    // relationship).

    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;

    let room_id = room_id!("!a:b.c");
    let thread_root_event_id = owned_event_id!("$root");
    let threaded_event_id = event_id!("$threaded_event");

    let room = server.sync_joined_room(&client, room_id).await;

    let timeline = room
        .timeline_builder()
        .with_focus(TimelineFocus::Thread { thread_id: thread_root_event_id.clone() })
        .build()
        .await
        .unwrap();

    let (initial_items, mut stream) = timeline.subscribe().await;

    // At first, the timeline is empty.
    assert!(initial_items.is_empty());
    assert_pending!(stream);

    // Start the timeline with an in-thread event.
    let f = EventFactory::new();
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_timeline_event(
                f.text_msg("hello world")
                    .sender(User::Alice)
                    .event_id(threaded_event_id)
                    .in_thread(&thread_root_event_id, threaded_event_id)
                    .server_ts(MilliSecondsSinceUnixEpoch::now()),
            ),
        )
        .await;

    // Sanity check: I receive the event and the date divider.
    assert_let_timeout!(Some(timeline_updates) = stream.next());
    assert_eq!(timeline_updates.len(), 2);

    // If I send an edit to an in-thread event, the timeline receives an update.
    // Note: it's a bit far fetched to send an edit without using
    // `Timeline::edit()`, but since it's possible…
    let sent_event_id = event_id!("$sent_msg");
    server.mock_room_state_encryption().plain().mount().await;

    // No mock_once here: this endpoint may or may not be called, depending on
    // timing of the end of the test.
    server.mock_room_send().ok(sent_event_id).mount().await;

    timeline
        .send(
            RoomMessageEventContent::text_plain("bonjour monde")
                .make_replacement(ReplacementMetadata::new(threaded_event_id.to_owned(), None))
                .into(),
        )
        .await
        .unwrap();

    // I get the local echo for the in-thread event.
    assert_let_timeout!(Some(timeline_updates) = stream.next());
    assert_eq!(timeline_updates.len(), 1);

    assert_let!(VectorDiff::Set { index: 1, value } = &timeline_updates[0]);
    let event_item = value.as_event().unwrap();

    // The thread information is (still) present.
    let msglike = event_item.content().as_msglike().unwrap();
    assert_eq!(msglike.thread_root.as_ref(), Some(&thread_root_event_id));
    assert!(msglike.in_reply_to.is_none());

    // Text is eagerly updated.
    assert_eq!(msglike.as_message().unwrap().body(), "bonjour monde");

    // Then we're done.
    assert_pending!(stream);
}

#[async_test]
async fn test_send_sticker_thread() {
    // If I send a sticker to a threaded timeline, it just works (aka the system
    // to set the threaded relationship does kick in).

    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;

    let room_id = room_id!("!a:b.c");
    let thread_root_event_id = owned_event_id!("$root");
    let threaded_event_id = event_id!("$threaded_event");

    let room = server.sync_joined_room(&client, room_id).await;

    let timeline = room
        .timeline_builder()
        .with_focus(TimelineFocus::Thread { thread_id: thread_root_event_id.clone() })
        .build()
        .await
        .unwrap();

    let (initial_items, mut stream) = timeline.subscribe().await;

    // At first, the timeline is empty.
    assert!(initial_items.is_empty());
    assert_pending!(stream);

    // Start the timeline with an in-thread event.
    let f = EventFactory::new();
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_timeline_event(
                f.text_msg("hello world")
                    .sender(User::Alice)
                    .event_id(threaded_event_id)
                    .in_thread(&thread_root_event_id, threaded_event_id)
                    .server_ts(MilliSecondsSinceUnixEpoch::now()),
            ),
        )
        .await;

    // Sanity check: I receive the event and the date divider.
    assert_let_timeout!(Some(timeline_updates) = stream.next());
    assert_eq!(timeline_updates.len(), 2);

    server.mock_room_state_encryption().plain().mount().await;

    let sent_event_id = event_id!("$sent_msg");
    server.mock_room_send().ok(sent_event_id).mount().await;

    let media_src = owned_mxc_uri!("mxc://example.com/1");
    timeline
        .send(
            StickerEventContent::new("sticker!".to_owned(), ImageInfo::new(), media_src.clone())
                .into(),
        )
        .await
        .unwrap();

    // I get the local echo for the in-thread event.
    assert_let_timeout!(Some(timeline_updates) = stream.next());
    assert_eq!(timeline_updates.len(), 1);

    assert_let!(VectorDiff::PushBack { value } = &timeline_updates[0]);
    let event_item = value.as_event().unwrap();

    // The content matches what we expect.
    let sticker_item = event_item.content().as_sticker().unwrap();
    let content = sticker_item.content();
    assert_eq!(content.body, "sticker!");
    assert_let!(StickerMediaSource::Plain(plain) = content.source.clone());
    assert_eq!(plain, media_src);

    // Then we're done.
    assert_pending!(stream);
}

#[async_test]
async fn test_send_poll_thread() {
    // If I send a poll to a threaded timeline, it just works (aka the system to
    // set the threaded relationship does kick in).

    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;

    let room_id = room_id!("!a:b.c");
    let thread_root_event_id = owned_event_id!("$root");
    let threaded_event_id = event_id!("$threaded_event");

    let room = server.sync_joined_room(&client, room_id).await;

    let timeline = room
        .timeline_builder()
        .with_focus(TimelineFocus::Thread { thread_id: thread_root_event_id.clone() })
        .build()
        .await
        .unwrap();

    let (initial_items, mut stream) = timeline.subscribe().await;

    // At first, the timeline is empty.
    assert!(initial_items.is_empty());
    assert_pending!(stream);

    // Start the timeline with an in-thread event.
    let f = EventFactory::new();
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_timeline_event(
                f.text_msg("hello world")
                    .sender(User::Alice)
                    .event_id(threaded_event_id)
                    .in_thread(&thread_root_event_id, threaded_event_id)
                    .server_ts(MilliSecondsSinceUnixEpoch::now()),
            ),
        )
        .await;

    // Sanity check: I receive the event and the date divider.
    assert_let_timeout!(Some(timeline_updates) = stream.next());
    assert_eq!(timeline_updates.len(), 2);

    server.mock_room_state_encryption().plain().mount().await;

    let sent_event_id = event_id!("$sent_msg");
    server.mock_room_send().ok(sent_event_id).mount().await;

    timeline
        .send(
            UnstablePollStartEventContent::New(NewUnstablePollStartEventContent::plain_text(
                "let's vote",
                UnstablePollStartContentBlock::new(
                    "what day is it today?",
                    vec![
                        UnstablePollAnswer::new("0", "monday"),
                        UnstablePollAnswer::new("1", "friday"),
                    ]
                    .try_into()
                    .unwrap(),
                ),
            ))
            .into(),
        )
        .await
        .unwrap();

    // I get the local echo for the in-thread event.
    assert_let_timeout!(Some(timeline_updates) = stream.next());
    assert_eq!(timeline_updates.len(), 1);

    assert_let!(VectorDiff::PushBack { value } = &timeline_updates[0]);
    let event_item = value.as_event().unwrap();

    // The content is a poll.
    assert!(event_item.content().is_poll());

    // Then we're done.
    assert_pending!(stream);
}

#[async_test]
async fn test_sending_read_receipt_with_no_events_doesnt_unset_read_flag() {
    // If a thread timeline has no events, then marking it as read doesn't unset
    // the unread flag on the room.

    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;

    let room_id = room_id!("!a:b.c");
    let thread_root_event_id = owned_event_id!("$root");

    // Start with a room manually marked as unread.
    let f = EventFactory::new();
    let room = server
        .sync_room(&client, JoinedRoomBuilder::new(room_id).add_account_data(f.marked_unread(true)))
        .await;

    // Create a threaded timeline, with no events in it.
    let timeline = room
        .timeline_builder()
        .with_focus(TimelineFocus::Thread { thread_id: thread_root_event_id.clone() })
        .build()
        .await
        .unwrap();

    let (initial_items, mut stream) = timeline.subscribe().await;

    // Sanity check: the timeline is empty.
    assert!(initial_items.is_empty());
    assert_pending!(stream);

    // Try to mark the timeline as read. This should not unset the unread flag
    // on the room (if it tried to do so, the test would fail with a 404,
    // because the endpoint hasn't been set).
    let marked_as_read = timeline.mark_as_read(SendReceiptType::Read).await.unwrap();
    assert!(marked_as_read.not());
}

#[async_test]
async fn test_read_receipts() {
    // Threaded read receipts are correctly handled in a thread timeline.

    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;

    let room_id = room_id!("!a:b.c");
    let thread_root = owned_event_id!("$root");
    let receipt_thread = ReceiptThread::Thread(thread_root.clone());

    // Start with an empty room.
    let room = server.sync_joined_room(&client, room_id).await;

    // Create a threaded timeline, with no events in it.
    let timeline = room
        .timeline_builder()
        .with_focus(TimelineFocus::Thread { thread_id: thread_root.clone() })
        .build()
        .await
        .unwrap();

    let (initial_items, mut stream) = timeline.subscribe().await;

    // Sanity check: the timeline is empty.
    assert!(initial_items.is_empty());
    assert_pending!(stream);

    // Receive three events from the server.
    let f = EventFactory::new();
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(
                    f.text_msg("hey to you too!")
                        .sender(User::Alice)
                        .in_thread(&thread_root, &thread_root)
                        .event_id(event_id!("$1")),
                )
                .add_timeline_event(
                    f.text_msg("how's it going?")
                        .sender(User::Alice)
                        .in_thread(&thread_root, event_id!("$1"))
                        .event_id(event_id!("$2")),
                )
                .add_timeline_event(
                    f.text_msg("good, u?")
                        .sender(User::Bob)
                        .in_thread(&thread_root, event_id!("$2"))
                        .event_id(event_id!("$3")),
                ),
        )
        .await;

    // Sanity check: we receive the three events, plus a date divider.
    assert_let_timeout!(Some(timeline_updates) = stream.next());
    assert_eq!(timeline_updates.len(), 5);

    // Second event has Alice's implicit read receipt, third event has Bob's
    // implicit read receipt.
    {
        // Alice's event gets pushed back, first, with its own implicit read
        // receipt.
        assert_let!(VectorDiff::PushBack { value } = &timeline_updates[0]);
        let ev0 = value.as_event().unwrap();
        assert_eq!(ev0.event_id(), Some(event_id!("$1")));
        let rr = ev0.read_receipts();
        assert_eq!(rr.len(), 1);
        assert_eq!(rr[&User::Alice].thread, receipt_thread);

        // But then, as we're about to push another event from Alice, its read
        // receipt disappears from the first event. XXX wouldn't it be nice that
        // we didn't have this update?
        assert_let!(VectorDiff::Set { index: 0, value } = &timeline_updates[1]);
        let ev0 = value.as_event().unwrap();
        assert_eq!(ev0.event_id(), Some(event_id!("$1")));
        assert!(ev0.read_receipts().is_empty());

        // Second event has Alice's implicit read receipt.
        assert_let!(VectorDiff::PushBack { value } = &timeline_updates[2]);
        let ev1 = value.as_event().unwrap();
        assert_eq!(ev1.event_id(), Some(event_id!("$2")));
        let rr = ev1.read_receipts();
        assert_eq!(rr.len(), 1);
        assert_eq!(rr[&User::Alice].thread, receipt_thread);

        // Third event has Bob's implicit read receipt.
        assert_let!(VectorDiff::PushBack { value } = &timeline_updates[3]);
        let ev2 = value.as_event().unwrap();
        assert_eq!(ev2.event_id(), Some(event_id!("$3")));
        let rr = ev2.read_receipts();
        assert_eq!(rr.len(), 1);
        assert_eq!(rr[&User::Bob].thread, receipt_thread);

        assert_let!(VectorDiff::PushFront { value } = &timeline_updates[4]);
        assert!(value.is_date_divider());
    }

    // Receive a read receipt update:
    //
    // - an explicit read receipt for Alice on $3, which will move their read
    //   receipt to the latest event.
    // - an explicit read receipt for Bob on $3, which will not do anything
    //   (because of the implicit read receipt)
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_receipt(
                f.read_receipts()
                    .add(event_id!("$3"), User::Alice, ReceiptType::Read, receipt_thread.clone())
                    .add(event_id!("$3"), User::Bob, ReceiptType::Read, receipt_thread.clone())
                    .into_event(),
            ),
        )
        .await;

    assert_let_timeout!(Some(timeline_updates) = stream.next());
    assert_eq!(timeline_updates.len(), 2);

    // Alice's previous event is updated, and loses its read receipt.
    {
        assert_let!(VectorDiff::Set { index: 2, value } = &timeline_updates[0]);
        let event_item = value.as_event().unwrap();
        assert_eq!(event_item.event_id(), Some(event_id!("$2")));
        assert!(event_item.read_receipts().is_empty());
    }

    // Bob's event is updated, and it gets a read receipt for Alice.
    {
        assert_let!(VectorDiff::Set { index: 3, value } = &timeline_updates[1]);
        let event_item = value.as_event().unwrap();
        assert_eq!(event_item.event_id(), Some(event_id!("$3")));
        let rr = event_item.read_receipts();
        assert_eq!(rr.len(), 2);
        assert_eq!(rr[&User::Alice].thread, receipt_thread);
        assert_eq!(rr[&User::Bob].thread, receipt_thread);
    }
}

#[async_test]
async fn test_initial_read_receipts_are_correctly_populated() {
    // If there are initial read receipts in the store, they should be correctly
    // populated in the timeline.

    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;

    let room_id = room_id!("!a:b.c");
    let thread_root = owned_event_id!("$root");
    let receipt_thread = ReceiptThread::Thread(thread_root.clone());

    // Start with a room that has an event with some initial read receipts.
    //
    // It is sync'd _before_ the timeline is created, so the timeline will have
    // to load the receipts from the store.
    let f = EventFactory::new();
    let room = server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(
                    f.text_msg("hey to you too!")
                        .sender(User::Alice)
                        .in_thread(&thread_root, &thread_root)
                        .event_id(event_id!("$1")),
                )
                .add_receipt(
                    f.read_receipts()
                        .add(event_id!("$1"), User::Bob, ReceiptType::Read, receipt_thread.clone())
                        .into_event(),
                ),
        )
        .await;

    // Create a threaded timeline.
    let timeline = room
        .timeline_builder()
        .with_focus(TimelineFocus::Thread { thread_id: thread_root.clone() })
        .build()
        .await
        .unwrap();

    let (mut initial_items, mut stream) = timeline.subscribe().await;

    if initial_items.is_empty() {
        assert_let_timeout!(Some(timeline_updates) = stream.next());
        for up in timeline_updates {
            up.apply(&mut initial_items);
        }
    }

    // After stabilizing the timeline, we should see the initial read receipts
    // set as intended.
    assert_eq!(initial_items.len(), 2);
    let ev = initial_items[1].as_event().unwrap();
    assert_eq!(ev.event_id(), Some(event_id!("$1")));
    let rr = ev.read_receipts();
    assert_eq!(rr.len(), 2);
    assert_eq!(rr[&User::Alice].thread, receipt_thread);
    assert_eq!(rr[&User::Bob].thread, receipt_thread);
}

#[async_test]
async fn test_initial_read_receipts_compatibility_mode() {
    // If there are initial read receipts in the store, that are using the
    // "unthreaded" kind of receipt, then they're used as "main" receipts as
    // well.

    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;

    let room_id = room_id!("!a:b.c");

    // Start with a room that has an event with some initial read receipts.
    //
    // It is sync'd _before_ the timeline is created, so the timeline will have
    // to load the receipts from the store.
    let f = EventFactory::new();
    let room = server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(
                    f.text_msg("hello in main timeline")
                        .sender(User::Bob)
                        .event_id(event_id!("$0")),
                )
                .add_timeline_event(
                    f.text_msg("hello back in main timeline")
                        .sender(User::Alice)
                        .event_id(event_id!("$1")),
                )
                .add_receipt(
                    f.read_receipts()
                        .add(
                            event_id!("$1"),
                            User::Bob,
                            ReceiptType::Read,
                            ReceiptThread::Unthreaded,
                        )
                        .into_event(),
                ),
        )
        .await;

    // Create a main timeline.
    let timeline = room
        .timeline_builder()
        .with_focus(TimelineFocus::Live { hide_threaded_events: true })
        .build()
        .await
        .unwrap();

    let (mut initial_items, mut stream) = timeline.subscribe().await;

    // Wait for the initial items.
    if initial_items.is_empty() {
        assert_let_timeout!(Some(timeline_updates) = stream.next());
        for up in timeline_updates {
            up.apply(&mut initial_items);
        }
    }

    // After stabilizing the timeline, we should see the initial read receipts
    // set as intended.
    assert_eq!(initial_items.len(), 3);

    assert!(initial_items[0].is_date_divider());

    {
        let ev = initial_items[1].as_event().unwrap();
        assert_eq!(ev.event_id(), Some(event_id!("$0")));
        let rr = ev.read_receipts();
        assert!(rr.is_empty());
    }

    {
        let ev = initial_items[2].as_event().unwrap();
        assert_eq!(ev.event_id(), Some(event_id!("$1")));
        let rr = ev.read_receipts();
        assert_eq!(rr.len(), 2);
        assert!(rr.get(&User::Alice).is_some());
        assert!(rr.get(&User::Bob).is_some());
    }
}

#[async_test]
async fn test_send_read_receipts() {
    // Threaded read receipts can be sent from a thread timeline. Trying to send
    // a read receipt on an event that had one is a no-op.

    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;

    let user_id = client.user_id().unwrap();

    let room_id = room_id!("!a:b.c");
    let thread_root = owned_event_id!("$root");
    let receipt_thread = ReceiptThread::Thread(thread_root.clone());

    // Start with a room with some events.
    let f = EventFactory::new();
    let room = server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(
                    f.text_msg("hey to you too!")
                        .sender(User::Alice)
                        .in_thread(&thread_root, &thread_root)
                        .event_id(event_id!("$1")),
                )
                .add_timeline_event(
                    f.text_msg("how's it going?")
                        .sender(user_id)
                        .in_thread(&thread_root, event_id!("$1"))
                        .event_id(event_id!("$2")),
                )
                .add_timeline_event(
                    f.text_msg("good and you?")
                        .sender(User::Bob)
                        .in_thread(&thread_root, event_id!("$2"))
                        .event_id(event_id!("$3")),
                )
                .add_timeline_event(
                    f.text_msg("u there?")
                        .sender(User::Bob)
                        .in_thread(&thread_root, event_id!("$3"))
                        .event_id(event_id!("$4")),
                )
                // The server already has a real read receipt for the user on Alice's `$1`.
                .add_receipt(
                    f.read_receipts()
                        .add(event_id!("$1"), user_id, ReceiptType::Read, receipt_thread.clone())
                        .into_event(),
                ),
        )
        .await;

    // Create a threaded timeline.
    let timeline = room
        .timeline_builder()
        .with_focus(TimelineFocus::Thread { thread_id: thread_root.clone() })
        .build()
        .await
        .unwrap();

    let (mut initial_items, mut stream) = timeline.subscribe().await;

    // Either the initial timeline is not empty, or it will soon receive an
    // update from the event cache.
    if initial_items.is_empty() {
        assert_let_timeout!(Some(timeline_updates) = stream.next());
        for up in timeline_updates {
            up.apply(&mut initial_items);
        }
    }

    // Now that the timeline is populated, we can check the initial read
    // receipts. Note: 0 is the index of the date divider.
    let ev = initial_items[1].as_event().unwrap();
    assert_eq!(ev.event_id(), Some(event_id!("$1")));
    let rr = ev.read_receipts();
    assert_eq!(rr.len(), 1);
    assert_eq!(rr[&User::Alice].thread, receipt_thread);

    // The timeline doesn't include the read receipt for the current user, but
    // this is where it would be, if it did.
    let ev = initial_items[2].as_event().unwrap();
    assert_eq!(ev.event_id(), Some(event_id!("$2")));
    assert!(ev.read_receipts().is_empty());

    // Since the room has no `m.fully_read` event, the read marker falls back to
    // the normal read receipt.
    let ev = initial_items[3].as_virtual().unwrap();
    assert!(matches!(ev, VirtualTimelineItem::ReadMarker));

    let ev = initial_items[4].as_event().unwrap();
    assert_eq!(ev.event_id(), Some(event_id!("$3")));
    assert!(ev.read_receipts().is_empty());

    let ev = initial_items[5].as_event().unwrap();
    assert_eq!(ev.event_id(), Some(event_id!("$4")));
    let rr = ev.read_receipts();
    assert_eq!(rr.len(), 1);
    assert_eq!(rr[&User::Bob].thread, receipt_thread);

    // `$1` is already covered by the user's real read receipt, so sending one
    // there is a no-op.
    let did_send =
        timeline.send_single_receipt(SendReceiptType::Read, owned_event_id!("$1")).await.unwrap();
    assert!(did_send.not());

    // `$2` is the user's own event with their receipt is directly before it.
    // Also a no-op.
    let did_send =
        timeline.send_single_receipt(SendReceiptType::Read, owned_event_id!("$2")).await.unwrap();
    assert!(did_send.not());

    // But they can send it to a following event.
    server
        .mock_send_receipt(SendReceiptType::Read)
        .match_thread(ReceiptThread::Thread(thread_root.clone()))
        .match_event_id(event_id!("$3"))
        .ok()
        .mock_once()
        .mount()
        .await;

    let did_send =
        timeline.send_single_receipt(SendReceiptType::Read, owned_event_id!("$3")).await.unwrap();
    assert!(did_send);

    // At this point, the read receipts aren't optimistically updated.
    assert_pending!(stream);

    // Simulate a remote echo for the read receipt.
    {
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room_id).add_receipt(
                    f.read_receipts()
                        .add(event_id!("$3"), user_id, ReceiptType::Read, receipt_thread.clone())
                        .into_event(),
                ),
            )
            .await;

        // The timeline receives an update for the read receipt, but it won't
        // move it, since it doesn't signal our own read receipt.
        yield_now().await;
        assert_pending!(stream);
    }

    // And the user can mark the whole thread as read, which will send a read
    // receipt on the last event.
    server
        .mock_send_receipt(SendReceiptType::Read)
        .match_thread(ReceiptThread::Thread(thread_root.clone()))
        .match_event_id(event_id!("$4"))
        .ok()
        .mock_once()
        .mount()
        .await;

    let did_send = timeline.mark_as_read(SendReceiptType::Read).await.unwrap();
    assert!(did_send);

    // Simulate a remote echo for the read receipt.
    {
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room_id).add_receipt(
                    f.read_receipts()
                        .add(event_id!("$4"), user_id, ReceiptType::Read, receipt_thread.clone())
                        .into_event(),
                ),
            )
            .await;

        // The timeline receives an update for the read receipt, but it won't
        // move it, since it doesn't signal our own read receipt.
        yield_now().await;
        assert_pending!(stream);
    }

    // Trying to mark the thread as read again is a no-op.
    let did_send = timeline.mark_as_read(SendReceiptType::Read).await.unwrap();
    assert!(did_send.not());
}

#[async_test]
async fn test_send_read_receipt_moves_real_receipt_forward() {
    // Sending a read receipt for an unread message from someone else moves the
    // real receipt forward to it.

    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;

    let user_id = client.user_id().unwrap();

    let room_id = room_id!("!a:b.c");
    let thread_root = owned_event_id!("$root");
    let receipt_thread = ReceiptThread::Thread(thread_root.clone());

    let f = EventFactory::new();
    let room = server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(
                    f.text_msg("first")
                        .sender(User::Alice)
                        .in_thread(&thread_root, &thread_root)
                        .event_id(event_id!("$0")),
                )
                .add_timeline_event(
                    f.text_msg("second")
                        .sender(User::Alice)
                        .in_thread(&thread_root, event_id!("$0"))
                        .event_id(event_id!("$1")),
                )
                // The user's real read receipt currently sits on `$0`.
                .add_receipt(
                    f.read_receipts()
                        .add(event_id!("$0"), user_id, ReceiptType::Read, receipt_thread.clone())
                        .into_event(),
                ),
        )
        .await;

    let timeline = room
        .timeline_builder()
        .with_focus(TimelineFocus::Thread { thread_id: thread_root.clone() })
        .build()
        .await
        .unwrap();

    let (mut initial_items, mut stream) = timeline.subscribe().await;
    if initial_items.is_empty() {
        assert_let_timeout!(Some(timeline_updates) = stream.next());
        for up in timeline_updates {
            up.apply(&mut initial_items);
        }
    }

    // `$1` isn't the user's and is after the user's real receipt, so it's sent,
    // moving the real receipt forward from `$0` to `$1`.
    server
        .mock_send_receipt(SendReceiptType::Read)
        .match_thread(receipt_thread.clone())
        .match_event_id(event_id!("$1"))
        .ok()
        .mock_once()
        .mount()
        .await;

    let did_send =
        timeline.send_single_receipt(SendReceiptType::Read, owned_event_id!("$1")).await.unwrap();
    assert!(did_send);
}

#[async_test]
async fn test_send_read_receipt_with_only_own_events_is_a_no_op() {
    // Sending a read receipt is a no-op when the target and everything before
    // it are the user's own events, since a receipt is never sent to one of
    // those.

    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;

    let user_id = client.user_id().unwrap();

    let room_id = room_id!("!a:b.c");
    let thread_root = owned_event_id!("$root");

    let f = EventFactory::new();
    let room = server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(
                    f.text_msg("mine")
                        .sender(user_id)
                        .in_thread(&thread_root, &thread_root)
                        .event_id(event_id!("$1")),
                )
                .add_timeline_event(
                    f.text_msg("also mine")
                        .sender(user_id)
                        .in_thread(&thread_root, event_id!("$1"))
                        .event_id(event_id!("$2")),
                ),
        )
        .await;

    let timeline = room
        .timeline_builder()
        .with_focus(TimelineFocus::Thread { thread_id: thread_root.clone() })
        .build()
        .await
        .unwrap();

    let (mut initial_items, mut stream) = timeline.subscribe().await;
    if initial_items.is_empty() {
        assert_let_timeout!(Some(timeline_updates) = stream.next());
        for up in timeline_updates {
            up.apply(&mut initial_items);
        }
    }

    // Both the user's latest event and the one before it are the user's, so
    // both bail.
    let did_send =
        timeline.send_single_receipt(SendReceiptType::Read, owned_event_id!("$2")).await.unwrap();
    assert!(did_send.not());

    let did_send =
        timeline.send_single_receipt(SendReceiptType::Read, owned_event_id!("$1")).await.unwrap();
    assert!(did_send.not());
}

#[async_test]
async fn test_permalink_doesnt_listen_to_thread_sync() {
    let server = MatrixMockServer::new().await;

    let client = client_with_threading_support(&server).await;
    let event_cache = client.event_cache().unwrap();

    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;

    let f = EventFactory::new().sender(User::Alice).room(room_id);
    let thread_root = event_id!("$thread_root");
    let event = f
        .text_msg("hey to you too")
        .event_id(event_id!("$target"))
        .in_thread(thread_root, thread_root)
        .into_event();

    server
        .mock_room_event_context()
        .ok(RoomContextResponseTemplate::new(event))
        .mock_once()
        .mount()
        .await;

    let timeline = TimelineBuilder::new(&room)
        .with_focus(TimelineFocus::Event {
            target: owned_event_id!("$target"),
            num_context_events: 2,
            thread_mode: TimelineEventFocusThreadMode::Automatic { hide_threaded_events: true },
        })
        .build()
        .await
        .unwrap();

    // Sanity check.
    assert!(timeline.is_threaded());

    // Subscribe to the timeline changes.
    let (initial_items, mut stream) = timeline.subscribe().await;

    // Initially, it contains a date divider and the target event only.
    assert_eq!(initial_items.len(), 2);
    assert!(initial_items[0].is_date_divider());
    assert_eq!(initial_items[1].as_event().unwrap().event_id(), Some(event_id!("$target")));

    assert_pending!(stream);

    // If a back-pagination happens in the thread event cache, it should NOT be
    // reflected in the focused timeline.
    server
        .mock_room_relations()
        .match_target_event(thread_root.to_owned())
        .ok(RoomRelationsResponseTemplate::default()
            .events(vec![
                f.text_msg("a new threaded event")
                    .event_id(event_id!("$new_threaded"))
                    .in_thread(thread_root, event_id!("$new_threaded")),
            ])
            // Include a next-batch token to not have to mock /event for the root.
            .next_batch("next-batch"))
        .mock_once()
        .mount()
        .await;

    let (thread_event_cache, _drop_guards) =
        event_cache.thread(room_id, thread_root).await.unwrap();
    let outcome = thread_event_cache.pagination().run_backwards_once(42).await.unwrap();
    assert!(outcome.reached_start.not());

    sleep(Duration::from_millis(100)).await;

    // The stream should still be pending!
    assert_pending!(stream);
}

#[async_test]
async fn test_redacted_replied_to_is_updated() {
    // When we're in a thread, and the thread has one thread reply, and another
    // in-thread reply to the first threaded reply; if the first threaded reply
    // is redacted, the second in-thread reply should have its replied-to
    // information updated correctly.
    let server = MatrixMockServer::new().await;

    let client = client_with_threading_support(&server).await;

    let room_id = room_id!("!a:b.c");
    let f = EventFactory::new().sender(User::Alice).room(room_id);
    let thread_root = event_id!("$thread_root");
    let first_reply = event_id!("$first_reply");
    let second_reply = event_id!("$second_reply");

    let room = server.sync_joined_room(&client, room_id).await;

    let timeline = TimelineBuilder::new(&room)
        .with_focus(TimelineFocus::Thread { thread_id: thread_root.to_owned() })
        .build()
        .await
        .unwrap();

    // Subscribe to the timeline changes.
    let (initial_items, mut stream) = timeline.subscribe().await;
    assert!(initial_items.is_empty());
    assert_pending!(stream);

    // After syncing the initial thread content,
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(
                    f.text_msg("hey to you too!")
                        .event_id(first_reply)
                        .in_thread(thread_root, thread_root),
                )
                .add_timeline_event(
                    f.text_msg("how are you doing?")
                        .event_id(second_reply)
                        .in_thread_reply(thread_root, first_reply),
                ),
        )
        .await;

    // The timeline sees the new events.
    assert_let_timeout!(Some(timeline_updates) = stream.next());
    assert_eq!(timeline_updates.len(), 3);
    assert_let!(VectorDiff::PushBack { value } = &timeline_updates[0]);
    let ev1 = value.as_event().unwrap();
    assert_eq!(ev1.event_id(), Some(first_reply));

    assert_let!(VectorDiff::PushBack { value } = &timeline_updates[1]);
    let ev2 = value.as_event().unwrap();
    assert_eq!(ev2.event_id(), Some(second_reply));

    let msglike = ev2.content().as_msglike().unwrap();
    let in_reply_to = msglike.in_reply_to.as_ref().unwrap();
    assert_eq!(in_reply_to.event_id, first_reply);
    assert_let!(TimelineDetails::Ready(replied_to) = &in_reply_to.event);
    assert!(replied_to.content.is_message());

    assert_let!(VectorDiff::PushFront { value } = &timeline_updates[2]);
    assert!(value.is_date_divider());

    assert_pending!(stream);

    // When the first reply is redacted,
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.redaction(first_reply).event_id(event_id!("$redaction"))),
        )
        .await;

    // The timeline sees the redaction as a removal,
    assert_let_timeout!(Some(timeline_updates) = stream.next());
    assert_eq!(timeline_updates.len(), 3);

    // The first reply is being redacted by the `m.room.redaction` event the
    // thread timeline receives.
    assert_let!(VectorDiff::Set { index: 1, value } = &timeline_updates[0]);
    let ev1 = value.as_event().unwrap();
    assert_eq!(ev1.event_id(), Some(first_reply));

    // The second reply is being updated because the event it replies to has
    // been updated.
    assert_let!(VectorDiff::Set { index: 2, value } = &timeline_updates[1]);
    let ev2 = value.as_event().unwrap();
    assert_eq!(ev2.event_id(), Some(second_reply));
    let msglike = ev2.content().as_msglike().unwrap();
    let in_reply_to = msglike.in_reply_to.as_ref().unwrap();
    assert_eq!(in_reply_to.event_id, first_reply);
    assert_let!(TimelineDetails::Ready(replied_to_event) = &in_reply_to.event);
    assert!(replied_to_event.content.is_redacted());

    // Finally, the first reply is being removed.
    assert_let!(VectorDiff::Remove { index: 1 } = &timeline_updates[2]);

    assert_pending!(stream);
}

#[async_test]
async fn test_redaction_affects_thread_summary() {
    // When an in-thread event is being redacted, the thread summary of the root
    // will be correctly updated.

    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;

    let room_id = room_id!("!a:b.c");
    let f = EventFactory::new().room(room_id).sender(User::Alice);

    let thread_root = event_id!("$thread_root");
    let thread_reply = event_id!("$thread_reply");

    // Start with an initial sync with a thread root and a threaded reply.
    let room = server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.text_msg("thread root").event_id(thread_root))
                .add_timeline_event(
                    f.text_msg("thread reply")
                        .in_thread(thread_root, thread_root)
                        .event_id(thread_reply),
                ),
        )
        .await;

    // Create a main timeline.
    let timeline = room
        .timeline_builder()
        .with_focus(TimelineFocus::Live { hide_threaded_events: true })
        .build()
        .await
        .unwrap();

    let (mut initial_items, mut stream) = timeline.subscribe().await;

    // Wait for the timeline's state to stabilize.
    if initial_items.is_empty() {
        assert_let_timeout!(Some(timeline_updates) = stream.next());
        for up in timeline_updates {
            up.apply(&mut initial_items);
        }
    }

    assert_eq!(initial_items.len(), 2);
    assert!(initial_items[0].is_date_divider());

    // The root has a summary.
    let event_item = initial_items[1].as_event().unwrap();
    assert_eq!(event_item.event_id(), Some(thread_root));
    let summary = event_item.content().as_msglike().unwrap().thread_summary.as_ref().unwrap();
    assert_eq!(summary.num_replies, 1);
    assert_let!(TimelineDetails::Ready(embedded) = &summary.latest_event);
    assert_eq!(embedded.identifier, TimelineEventItemId::EventId(thread_reply.to_owned()));

    assert_pending!(stream);

    // We receive a redaction over sync for the one reply to the thread root.
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.redaction(thread_reply).event_id(event_id!("$redaction"))),
        )
        .await;

    // The thread summary has disappeared! Note: it is still `Some(_)` but all
    // data have been erased.
    assert_let_timeout!(Some(timeline_updates) = stream.next());
    assert_eq!(timeline_updates.len(), 1);

    // We receive this update.
    assert_let!(VectorDiff::Set { index: 1, value } = &timeline_updates[0]);
    let event_item = value.as_event().unwrap();
    assert_eq!(event_item.event_id(), Some(thread_root));
    assert_let!(Some(thread_summary) = &event_item.content().as_msglike().unwrap().thread_summary);
    assert_eq!(thread_summary.num_replies, 0);
    assert!(thread_summary.latest_event.is_unavailable());

    assert_pending!(stream);
}

/// The thread summary shown on `root` in `timeline`: replies and the body of
/// the latest one, if loaded.
async fn root_thread_summary(
    timeline: &matrix_sdk_ui::Timeline,
    root: &ruma::EventId,
) -> Option<(u32, Option<String>)> {
    timeline.items().await.iter().find_map(|item| {
        let event = item.as_event()?;
        (event.event_id() == Some(root)).then(|| {
            event.content().thread_summary().map(|summary| {
                let latest = match &summary.latest_event {
                    TimelineDetails::Ready(latest) => {
                        latest.content.as_message().map(|message| message.body().to_owned())
                    }
                    _ => None,
                };
                (summary.num_replies, latest)
            })
        })?
    })
}

/// Wait until the summary on `root` is `expected`.
async fn wait_for_root_thread_summary(
    timeline: &matrix_sdk_ui::Timeline,
    root: &ruma::EventId,
    expected: (u32, Option<&str>),
) {
    let expected = (expected.0, expected.1.map(ToOwned::to_owned));
    let mut last = None;
    for _ in 0..200 {
        last = root_thread_summary(timeline, root).await;
        if last.as_ref() == Some(&expected) {
            return;
        }
        sleep(Duration::from_millis(10)).await;
    }
    panic!("the thread root shows {last:?}, expected {expected:?}");
}

/// Open the thread of `root` the way a client does: a thread-focused
/// timeline, which creates the thread's event cache.
async fn open_thread(room: &matrix_sdk::Room, root: &ruma::EventId) -> matrix_sdk_ui::Timeline {
    TimelineBuilder::new(room)
        .with_focus(TimelineFocus::Thread { thread_id: root.to_owned() })
        .build()
        .await
        .unwrap()
}

/// An old thread opened on a device that has none of its replies: opening it
/// creates its `ThreadInfo` before anything was counted. That zero must not
/// hide the summary the server bundled with the root.
#[async_test]
async fn test_an_old_thread_opened_without_its_replies_keeps_the_bundled_summary() {
    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;
    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;
    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let root = event_id!("$root");

    let event = f.text_msg("an old thread").event_id(root).with_bundled_thread_summary(
        f.text_msg("the last one!").event_id(event_id!("$latest")).in_thread(root, root).into(),
        42,
        false,
    );
    server.sync_room(&client, JoinedRoomBuilder::new(room_id).add_timeline_event(event)).await;

    let _thread = open_thread(&room, root).await;
    let timeline = room.timeline().await.unwrap();

    wait_for_root_thread_summary(&timeline, root, (42, Some("the last one!"))).await;
}

/// Back-paginating an opened thread to its root counts its replies: the root
/// shows the count, not the stale one bundled before the last reply.
#[async_test]
async fn test_back_paginating_a_thread_to_its_root_counts_its_replies() {
    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;
    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;
    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let root = event_id!("$root");

    let event = f.text_msg("a thread").event_id(root).with_bundled_thread_summary(
        f.text_msg("reply 1").event_id(event_id!("$1")).in_thread(root, root).into(),
        1,
        false,
    );
    server.sync_room(&client, JoinedRoomBuilder::new(room_id).add_timeline_event(event)).await;
    let timeline = room.timeline().await.unwrap();
    wait_for_root_thread_summary(&timeline, root, (1, Some("reply 1"))).await;

    server
        .mock_room_relations()
        .match_target_event(root.to_owned())
        .ok(RoomRelationsResponseTemplate::default().events(vec![
            f.text_msg("reply 2")
                .event_id(event_id!("$2"))
                .in_thread(root, event_id!("$1"))
                .into_raw(),
            f.text_msg("reply 1").event_id(event_id!("$1")).in_thread(root, root).into_raw(),
        ]))
        .mock_once()
        .mount()
        .await;
    let thread = open_thread(&room, root).await;
    assert!(thread.paginate_backwards(20).await.unwrap(), "the whole thread is loaded");

    wait_for_root_thread_summary(&timeline, root, (2, Some("reply 2"))).await;
}

/// A back-pagination that stops short of the root has seen only part of the
/// thread: its count would be lower than the bundled one, so the root keeps
/// the bundled summary.
#[async_test]
async fn test_a_partial_thread_back_pagination_keeps_the_larger_bundled_count() {
    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;
    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;
    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let root = event_id!("$root");

    let event = f.text_msg("an old thread").event_id(root).with_bundled_thread_summary(
        f.text_msg("reply 41").event_id(event_id!("$41")).in_thread(root, event_id!("$40")).into(),
        42,
        false,
    );
    server.sync_room(&client, JoinedRoomBuilder::new(room_id).add_timeline_event(event)).await;
    let timeline = room.timeline().await.unwrap();
    wait_for_root_thread_summary(&timeline, root, (42, Some("reply 41"))).await;

    server
        .mock_room_relations()
        .match_target_event(root.to_owned())
        .ok(RoomRelationsResponseTemplate::default()
            .events(vec![
                f.text_msg("reply 42")
                    .event_id(event_id!("$42"))
                    .in_thread(root, event_id!("$41"))
                    .into_raw(),
                f.text_msg("reply 41")
                    .event_id(event_id!("$41"))
                    .in_thread(root, event_id!("$40"))
                    .into_raw(),
            ])
            .next_batch("more"))
        .mock_once()
        .mount()
        .await;
    let thread = open_thread(&room, root).await;
    assert!(!thread.paginate_backwards(2).await.unwrap(), "more of the thread is left");
    sleep(Duration::from_millis(100)).await;

    assert_eq!(root_thread_summary(&timeline, root).await, Some((42, Some("reply 41".to_owned()))));
}

/// A thread that is really empty — opened, nothing in it, no bundled
/// summary — still reads zero replies, before and after paginating it.
#[async_test]
async fn test_an_empty_thread_reads_zero_replies() {
    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;
    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;
    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let root = event_id!("$root");

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.text_msg("not a thread yet").event_id(root)),
        )
        .await;
    let thread = open_thread(&room, root).await;
    let timeline = room.timeline().await.unwrap();
    wait_for_root_thread_summary(&timeline, root, (0, None)).await;

    server
        .mock_room_relations()
        .match_target_event(root.to_owned())
        .ok(RoomRelationsResponseTemplate::default())
        .mock_once()
        .mount()
        .await;
    assert!(thread.paginate_backwards(20).await.unwrap());
    sleep(Duration::from_millis(100)).await;
    assert_eq!(root_thread_summary(&timeline, root).await, Some((0, None)));
}

/// Clearing the event cache forgets the replies a thread's count was
/// computed from, but keeps its `ThreadInfo`: the zero left behind is not a
/// count, and the bundled summary received again shows.
#[async_test]
async fn test_a_cleared_event_cache_does_not_hide_a_bundled_summary() {
    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;
    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;
    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let root = event_id!("$root");

    // A reply syncs into an opened thread: it is counted.
    let _thread = open_thread(&room, root).await;
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.text_msg("a thread").event_id(root))
                .add_timeline_event(
                    f.text_msg("reply 1").event_id(event_id!("$1")).in_thread(root, root),
                ),
        )
        .await;
    let thread_info =
        client.event_cache().unwrap().thread_info(room_id, root).await.unwrap().unwrap();
    assert_eq!(thread_info.number_of_replies, 1);

    // Everything is forgotten (an ignored user, a cache clear).
    client.event_cache().unwrap().clear_all_rooms().await.unwrap();

    // The root comes back with the server's summary. (Its latest event is
    // bundled without a thread relation so that the event cache, which
    // stores it, does not count it as a reply: the open thread would
    // otherwise recount from it, which is not what this test is about.)
    let timeline = room.timeline().await.unwrap();
    let event = f.text_msg("a thread").event_id(root).with_bundled_thread_summary(
        f.text_msg("reply 7").event_id(event_id!("$7")).into(),
        7,
        false,
    );
    server.sync_room(&client, JoinedRoomBuilder::new(room_id).add_timeline_event(event)).await;

    wait_for_root_thread_summary(&timeline, root, (7, Some("reply 7"))).await;
}

/// A back-pagination to the root that finds the stored count unchanged still
/// replaces the bundled summary the root was showing: here the server's
/// summary is stale, and every reply has since gone.
#[async_test]
async fn test_a_whole_thread_pagination_replaces_a_stale_bundled_summary() {
    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;
    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;
    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let root = event_id!("$root");

    // The server says two replies, but the thread has none left (its
    // bundled latest event carries no thread relation, so it is no reply).
    let event = f.text_msg("a thread").event_id(root).with_bundled_thread_summary(
        f.text_msg("reply 1").event_id(event_id!("$1")).into(),
        2,
        false,
    );
    server.sync_room(&client, JoinedRoomBuilder::new(room_id).add_timeline_event(event)).await;
    let thread = open_thread(&room, root).await;
    let timeline = room.timeline().await.unwrap();
    wait_for_root_thread_summary(&timeline, root, (2, Some("reply 1"))).await;

    server
        .mock_room_relations()
        .match_target_event(root.to_owned())
        .ok(RoomRelationsResponseTemplate::default())
        .mock_once()
        .mount()
        .await;
    assert!(thread.paginate_backwards(20).await.unwrap(), "the whole thread is loaded");

    wait_for_root_thread_summary(&timeline, root, (0, None)).await;
}

/// Stores a test can hand to a second client, to restart the app.
fn shared_store_config() -> matrix_sdk::store::StoreConfig {
    matrix_sdk::store::StoreConfig::new(
        matrix_sdk::cross_process_lock::CrossProcessLockConfig::multi_process("thread-summary"),
    )
    .state_store(matrix_sdk_base::store::MemoryStore::new())
    .event_cache_store(std::sync::Arc::new(matrix_sdk_base::event_cache::store::MemoryStore::new()))
}

async fn client_with_threading_support_and_stores(
    server: &MatrixMockServer,
    store_config: matrix_sdk::store::StoreConfig,
) -> Client {
    server
        .client_builder()
        .on_builder(|builder| {
            builder
                .with_threading_support(ThreadingSupport::Enabled { with_subscriptions: false })
                .store_config(store_config)
        })
        .build()
        .await
}

/// An old thread opened on a device that has none of its replies, then the
/// app restarts: the root comes back from the store, which keeps no bundled
/// relations, and the thread's `ThreadInfo` still counts zero replies. The
/// root must show the server's summary, not an empty one.
#[async_test]
async fn test_an_opened_old_thread_keeps_its_bundled_summary_after_a_restart() {
    let server = MatrixMockServer::new().await;
    let store_config = shared_store_config();
    let client = client_with_threading_support_and_stores(&server, store_config.clone()).await;
    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;
    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let root = event_id!("$root");

    let event = f.text_msg("an old thread").event_id(root).with_bundled_thread_summary(
        f.text_msg("the last one!").event_id(event_id!("$latest")).in_thread(root, root).into(),
        42,
        false,
    );
    server.sync_room(&client, JoinedRoomBuilder::new(room_id).add_timeline_event(event)).await;
    let thread = open_thread(&room, root).await;
    let timeline = room.timeline().await.unwrap();
    wait_for_root_thread_summary(&timeline, root, (42, Some("the last one!"))).await;

    drop((timeline, thread, room));
    drop(client);
    let client = client_with_threading_support_and_stores(&server, store_config).await;
    let room = client.get_room(room_id).expect("the room is in the state store");
    let timeline = room.timeline().await.unwrap();

    wait_for_root_thread_summary(&timeline, root, (42, Some("the last one!"))).await;
}

/// A thread root never opened on this device, after a restart: it comes
/// back from the store without its bundled relations, and must still show
/// the server's summary.
#[async_test]
async fn test_a_thread_root_keeps_its_bundled_summary_after_a_restart() {
    let server = MatrixMockServer::new().await;
    let store_config = shared_store_config();
    let client = client_with_threading_support_and_stores(&server, store_config.clone()).await;
    let room_id = room_id!("!a:b.c");
    server.sync_joined_room(&client, room_id).await;
    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let root = event_id!("$root");

    let event = f.text_msg("a thread").event_id(root).with_bundled_thread_summary(
        f.text_msg("reply 3").event_id(event_id!("$3")).in_thread(root, event_id!("$2")).into(),
        3,
        false,
    );
    server.sync_room(&client, JoinedRoomBuilder::new(room_id).add_timeline_event(event)).await;

    drop(client);
    let client = client_with_threading_support_and_stores(&server, store_config).await;
    let room = client.get_room(room_id).expect("the room is in the state store");
    let timeline = room.timeline().await.unwrap();

    wait_for_root_thread_summary(&timeline, root, (3, Some("reply 3"))).await;
}

/// A reply arriving over sync in a long thread this device has none of:
/// one reply on the device is no count of the thread, but it is newer than
/// the server's summary, so the root shows the server's count plus that one,
/// with the new reply as the latest one.
#[async_test]
async fn test_a_reply_over_sync_adds_to_the_bundled_count() {
    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;
    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;
    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let root = event_id!("$root");

    let event = f.text_msg("an old thread").event_id(root).with_bundled_thread_summary(
        f.text_msg("reply 42").event_id(event_id!("$42")).in_thread(root, event_id!("$41")).into(),
        42,
        false,
    );
    server.sync_room(&client, JoinedRoomBuilder::new(room_id).add_timeline_event(event)).await;
    let timeline = room.timeline().await.unwrap();
    wait_for_root_thread_summary(&timeline, root, (42, Some("reply 42"))).await;

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_timeline_event(
                f.text_msg("reply 43").event_id(event_id!("$43")).in_thread(root, event_id!("$42")),
            ),
        )
        .await;

    wait_for_root_thread_summary(&timeline, root, (43, Some("reply 43"))).await;
    sleep(Duration::from_millis(100)).await;
    assert_eq!(root_thread_summary(&timeline, root).await, Some((43, Some("reply 43".to_owned()))));
}

/// The only reply of a thread is redacted while the thread isn't counted
/// whole: the summary the server bundled with the root counted it, so it no
/// longer may, and the root must not keep showing a reply.
#[async_test]
async fn test_a_redacted_reply_leaves_the_bundled_count() {
    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;
    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;
    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let root = event_id!("$root");
    let reply = event_id!("$r1");

    let event = f.text_msg("a thread").event_id(root).with_bundled_thread_summary(
        f.text_msg("reply 1").event_id(reply).in_thread(root, root).into(),
        1,
        false,
    );
    server.sync_room(&client, JoinedRoomBuilder::new(room_id).add_timeline_event(event)).await;
    let _thread = open_thread(&room, root).await;
    let timeline = room.timeline().await.unwrap();
    wait_for_root_thread_summary(&timeline, root, (1, Some("reply 1"))).await;

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.redaction(reply).event_id(event_id!("$redaction"))),
        )
        .await;

    wait_for_root_thread_summary(&timeline, root, (0, None)).await;
}

/// A root the server serves again without a thread summary, where it
/// bundles relations (a limited sync, a back-pagination), has no thread any
/// more (every reply gone): the summary stored from an earlier copy must not
/// outlive it.
#[async_test]
async fn test_a_root_served_without_a_thread_summary_forgets_the_stored_one() {
    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;
    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;
    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let root = event_id!("$root");

    // The bundled latest event carries no thread relation, so the event
    // cache, which stores it, does not count it as a reply.
    let event = f.text_msg("a thread").event_id(root).with_bundled_thread_summary(
        f.text_msg("reply 2").event_id(event_id!("$2")).into(),
        2,
        false,
    );
    server.sync_room(&client, JoinedRoomBuilder::new(room_id).add_timeline_event(event)).await;
    let timeline = room.timeline().await.unwrap();
    wait_for_root_thread_summary(&timeline, root, (2, Some("reply 2"))).await;

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .set_timeline_limited()
                .set_timeline_prev_batch("gap")
                .add_timeline_event(f.text_msg("a thread").event_id(root))
                .add_timeline_event(f.text_msg("something else").event_id(event_id!("$other"))),
        )
        .await;

    wait_for_root_thread_summary(&timeline, root, (0, None)).await;
    let thread_info =
        client.event_cache().unwrap().thread_info(room_id, root).await.unwrap().unwrap();
    assert_eq!(thread_info.bundled_summary, None);
}

/// A thread counted whole, then a limited sync leaves a gap in it: the
/// replies in the gap are not on the device, so its count is partial again
/// and the larger summary the server bundles with the root wins.
#[async_test]
async fn test_a_gap_in_a_whole_thread_makes_its_count_partial() {
    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;
    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;
    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let root = event_id!("$root");

    let reply = |n: u32| {
        f.text_msg(format!("reply {n}"))
            .event_id(ruma::EventId::parse(format!("${n}")).unwrap())
            .in_thread(root, root)
    };
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.text_msg("a thread").event_id(root))
                .add_timeline_event(reply(1))
                .add_timeline_event(reply(2)),
        )
        .await;

    // The thread is counted whole: two replies.
    server
        .mock_room_relations()
        .match_target_event(root.to_owned())
        .ok(RoomRelationsResponseTemplate::default()
            .events(vec![reply(2).into_raw(), reply(1).into_raw()]))
        .mock_once()
        .mount()
        .await;
    let thread = open_thread(&room, root).await;
    assert!(thread.paginate_backwards(20).await.unwrap(), "the whole thread is loaded");
    let timeline = room.timeline().await.unwrap();
    wait_for_root_thread_summary(&timeline, root, (2, Some("reply 2"))).await;

    // A limited sync skips replies 3 and 4, and brings the root again with
    // the server's summary of five replies, and reply 5.
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .set_timeline_limited()
                .set_timeline_prev_batch("gap")
                .add_timeline_event(
                    f.text_msg("a thread").event_id(root).with_bundled_thread_summary(
                        reply(5).into(),
                        5,
                        false,
                    ),
                )
                .add_timeline_event(reply(5)),
        )
        .await;

    wait_for_root_thread_summary(&timeline, root, (5, Some("reply 5"))).await;
    let thread_info =
        client.event_cache().unwrap().thread_info(room_id, root).await.unwrap().unwrap();
    assert!(!thread_info.all_replies_counted);
}

/// A thread opened before its root arrives holds its `ThreadInfo` in memory
/// without the summary the room then stores for the root. The thread's next
/// write (a reply here) must not put that older `ThreadInfo` back over the
/// stored summary: after a restart, the root still shows it.
#[async_test]
async fn test_a_thread_write_keeps_the_bundled_summary_stored_meanwhile() {
    let server = MatrixMockServer::new().await;
    let store_config = shared_store_config();
    let client = client_with_threading_support_and_stores(&server, store_config.clone()).await;
    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;
    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let root = event_id!("$root");

    let thread = open_thread(&room, root).await;

    let event = f.text_msg("an old thread").event_id(root).with_bundled_thread_summary(
        f.text_msg("reply 42").event_id(event_id!("$42")).in_thread(root, event_id!("$41")).into(),
        42,
        false,
    );
    server.sync_room(&client, JoinedRoomBuilder::new(room_id).add_timeline_event(event)).await;
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_timeline_event(
                f.text_msg("reply 43").event_id(event_id!("$43")).in_thread(root, event_id!("$42")),
            ),
        )
        .await;
    let timeline = room.timeline().await.unwrap();
    wait_for_root_thread_summary(&timeline, root, (43, Some("reply 43"))).await;

    drop((timeline, thread, room));
    drop(client);
    let client = client_with_threading_support_and_stores(&server, store_config).await;
    let room = client.get_room(room_id).expect("the room is in the state store");
    let timeline = room.timeline().await.unwrap();

    wait_for_root_thread_summary(&timeline, root, (43, Some("reply 43"))).await;
}

/// Wait until the root shows `expected` replies, whatever the latest one.
async fn wait_for_root_reply_count(
    timeline: &matrix_sdk_ui::Timeline,
    root: &ruma::EventId,
    expected: u32,
) {
    let mut last = None;
    for _ in 0..200 {
        last = root_thread_summary(timeline, root).await;
        if last.as_ref().is_some_and(|(count, _)| *count == expected) {
            return;
        }
        sleep(Duration::from_millis(10)).await;
    }
    panic!("the thread root shows {last:?}, expected {expected} replies");
}

/// A reply in `root`'s thread, sent at `ts`.
fn reply_at(
    f: &EventFactory,
    root: &ruma::EventId,
    n: u32,
    ts: u64,
) -> matrix_sdk_test::event_factory::EventBuilder<RoomMessageEventContent> {
    f.text_msg(format!("reply {n}"))
        .event_id(ruma::EventId::parse(format!("$r{n}")).unwrap())
        .in_thread(root, root)
        .server_ts(ts)
}

/// The root, sent before its replies, comes in one batch with them and
/// with the server's summary of those very replies: none is newer than the
/// summary's latest reply, so the count is the server's, not more.
#[async_test]
async fn test_a_root_and_its_replies_in_one_batch_count_each_reply_once() {
    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;
    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;
    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let root = event_id!("$root");

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(
                    f.text_msg("a thread")
                        .event_id(root)
                        .server_ts(1000)
                        .with_bundled_thread_summary(reply_at(&f, root, 3, 4000).into(), 3, false),
                )
                .add_timeline_event(reply_at(&f, root, 1, 2000))
                .add_timeline_event(reply_at(&f, root, 2, 3000))
                .add_timeline_event(reply_at(&f, root, 3, 4000)),
        )
        .await;
    let timeline = room.timeline().await.unwrap();

    wait_for_root_thread_summary(&timeline, root, (3, Some("reply 3"))).await;
    sleep(Duration::from_millis(100)).await;
    assert_eq!(root_thread_summary(&timeline, root).await, Some((3, Some("reply 3".to_owned()))));
}

/// A reply the server's summary counted, received over sync and then
/// redacted, comes out of that summary's count.
#[async_test]
async fn test_redacting_a_reply_from_sync_lowers_the_bundled_count() {
    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;
    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;
    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let root = event_id!("$root");

    // Reply 3 is only in the server's summary.
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(
                    f.text_msg("a thread")
                        .event_id(root)
                        .server_ts(1000)
                        .with_bundled_thread_summary(reply_at(&f, root, 3, 4000).into(), 3, false),
                )
                .add_timeline_event(reply_at(&f, root, 1, 2000))
                .add_timeline_event(reply_at(&f, root, 2, 3000)),
        )
        .await;
    let timeline = room.timeline().await.unwrap();
    wait_for_root_reply_count(&timeline, root, 3).await;

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_timeline_event(
                f.redaction(event_id!("$r1")).event_id(event_id!("$redaction")).server_ts(5000),
            ),
        )
        .await;

    // Reply 3, only in the server's summary, is still the latest.
    wait_for_root_thread_summary(&timeline, root, (2, Some("reply 3"))).await;
}

/// A thread cache that holds the root's bundled summary in memory must not
/// write it back after the server served the root without one: the next
/// reply finds the summary forgotten, and the count is the replies here.
#[async_test]
async fn test_a_forgotten_bundled_summary_stays_forgotten_in_an_open_thread() {
    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;
    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;
    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let root = event_id!("$root");

    let _thread = open_thread(&room, root).await;
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_timeline_event(
                f.text_msg("a thread").event_id(root).server_ts(1000).with_bundled_thread_summary(
                    reply_at(&f, root, 5, 5000).into(),
                    5,
                    false,
                ),
            ),
        )
        .await;
    // A reply: the thread cache writes its `ThreadInfo`, the bundle with it.
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_timeline_event(reply_at(&f, root, 6, 6000)),
        )
        .await;
    let timeline = room.timeline().await.unwrap();
    wait_for_root_reply_count(&timeline, root, 6).await;

    // The server serves the root again, without a thread summary.
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .set_timeline_limited()
                .set_timeline_prev_batch("gap")
                .add_timeline_event(f.text_msg("a thread").event_id(root).server_ts(1000))
                .add_timeline_event(f.text_msg("something else").event_id(event_id!("$other"))),
        )
        .await;
    // Another reply: the thread cache writes its `ThreadInfo` again.
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_timeline_event(reply_at(&f, root, 7, 7000)),
        )
        .await;

    // Replies 5 (stored with the first root), 6 and 7.
    wait_for_root_reply_count(&timeline, root, 3).await;
    let thread_info =
        client.event_cache().unwrap().thread_info(room_id, root).await.unwrap().unwrap();
    assert_eq!(thread_info.bundled_summary, None);
}

/// A thread counted whole, then the server serves its root with a summary
/// counting more replies than the device has: some came in without this
/// device seeing them, so the count is partial again and the server's
/// wins, also after the thread cache's next write.
#[async_test]
async fn test_a_larger_fresh_bundled_summary_reopens_a_whole_thread_count() {
    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;
    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;
    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let root = event_id!("$root");

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.text_msg("a thread").event_id(root).server_ts(1000))
                .add_timeline_event(reply_at(&f, root, 1, 2000))
                .add_timeline_event(reply_at(&f, root, 2, 3000)),
        )
        .await;
    server
        .mock_room_relations()
        .match_target_event(root.to_owned())
        .ok(RoomRelationsResponseTemplate::default().events(vec![
            reply_at(&f, root, 2, 3000).into_raw(),
            reply_at(&f, root, 1, 2000).into_raw(),
        ]))
        .mock_once()
        .mount()
        .await;
    let thread = open_thread(&room, root).await;
    assert!(thread.paginate_backwards(20).await.unwrap(), "the whole thread is loaded");
    let timeline = room.timeline().await.unwrap();
    wait_for_root_reply_count(&timeline, root, 2).await;

    // The root again, with the server's summary of five replies; nothing
    // in the thread itself comes with it.
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .set_timeline_limited()
                .set_timeline_prev_batch("gap")
                .add_timeline_event(
                    f.text_msg("a thread")
                        .event_id(root)
                        .server_ts(1000)
                        .with_bundled_thread_summary(reply_at(&f, root, 5, 5000).into(), 5, false),
                )
                .add_timeline_event(f.text_msg("something else").event_id(event_id!("$other"))),
        )
        .await;
    let timeline = room.timeline().await.unwrap();
    // The server's latest reply is newer than any here: it is the preview.
    wait_for_root_thread_summary(&timeline, root, (5, Some("reply 5"))).await;

    // A reply: the thread cache writes its `ThreadInfo`, and must not mark
    // the count whole again.
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_timeline_event(reply_at(&f, root, 6, 6000)),
        )
        .await;
    wait_for_root_thread_summary(&timeline, root, (6, Some("reply 6"))).await;
    let thread_info =
        client.event_cache().unwrap().thread_info(room_id, root).await.unwrap().unwrap();
    assert!(!thread_info.all_replies_counted);
}

/// A live sync that isn't limited carries no bundled relations (Synapse
/// bundles them only with a limited timeline): a root in it without a
/// thread summary says nothing about its thread, and the stored summary
/// stays.
#[async_test]
async fn test_a_root_in_a_live_sync_keeps_the_stored_bundled_summary() {
    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;
    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;
    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let root = event_id!("$root");

    // The bundled latest event carries no thread relation, so the event
    // cache, which stores it, does not count it as a reply.
    let event = f.text_msg("a thread").event_id(root).with_bundled_thread_summary(
        f.text_msg("reply 2").event_id(event_id!("$2")).into(),
        2,
        false,
    );
    server.sync_room(&client, JoinedRoomBuilder::new(room_id).add_timeline_event(event)).await;
    let timeline = room.timeline().await.unwrap();
    wait_for_root_thread_summary(&timeline, root, (2, Some("reply 2"))).await;

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.text_msg("a thread").event_id(root))
                .add_timeline_event(f.text_msg("something else").event_id(event_id!("$other"))),
        )
        .await;

    sleep(Duration::from_millis(100)).await;
    let thread_info =
        client.event_cache().unwrap().thread_info(room_id, root).await.unwrap().unwrap();
    assert_eq!(thread_info.bundled_summary.map(|bundled| bundled.num_replies), Some(2));
    wait_for_root_thread_summary(&timeline, root, (2, Some("reply 2"))).await;
}

/// A redaction that can't be applied (it isn't canonical JSON: a float in
/// its content) leaves the reply in place, so the reply stays in the
/// server's count too.
#[async_test]
async fn test_a_redaction_that_cannot_apply_leaves_the_bundled_count() {
    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;
    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;
    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let root = event_id!("$root");

    // Reply 4 is only in the server's summary.
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(
                    f.text_msg("a thread")
                        .event_id(root)
                        .server_ts(1000)
                        .with_bundled_thread_summary(reply_at(&f, root, 4, 5000).into(), 4, false),
                )
                .add_timeline_event(reply_at(&f, root, 1, 2000))
                .add_timeline_event(reply_at(&f, root, 2, 3000)),
        )
        .await;
    let timeline = room.timeline().await.unwrap();
    wait_for_root_reply_count(&timeline, root, 4).await;

    let redaction: ruma::serde::Raw<AnySyncTimelineEvent> =
        f.redaction(event_id!("$r1")).event_id(event_id!("$redaction")).server_ts(6000).into_raw();
    let mut redaction = serde_json::to_value(&redaction).unwrap();
    redaction["content"]["not_canonical"] = serde_json::json!(1.5);
    let redaction: ruma::serde::Raw<AnySyncTimelineEvent> =
        ruma::serde::Raw::new(&redaction).unwrap().cast_unchecked();
    server.sync_room(&client, JoinedRoomBuilder::new(room_id).add_timeline_event(redaction)).await;

    sleep(Duration::from_millis(100)).await;
    let thread_info =
        client.event_cache().unwrap().thread_info(room_id, root).await.unwrap().unwrap();
    assert_eq!(thread_info.bundled_summary.map(|bundled| bundled.num_replies), Some(4));
    wait_for_root_reply_count(&timeline, root, 4).await;
}

/// The server's latest reply, received over sync too, is redacted: the
/// preview moves to the latest reply left, not to the redacted one.
#[async_test]
async fn test_redacting_the_bundled_latest_reply_moves_the_preview() {
    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;
    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;
    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let root = event_id!("$root");

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(
                    f.text_msg("a thread")
                        .event_id(root)
                        .server_ts(1000)
                        .with_bundled_thread_summary(reply_at(&f, root, 3, 4000).into(), 3, false),
                )
                .add_timeline_event(reply_at(&f, root, 1, 2000))
                .add_timeline_event(reply_at(&f, root, 2, 3000))
                .add_timeline_event(reply_at(&f, root, 3, 4000)),
        )
        .await;
    let timeline = room.timeline().await.unwrap();
    wait_for_root_thread_summary(&timeline, root, (3, Some("reply 3"))).await;

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_timeline_event(
                f.redaction(event_id!("$r3")).event_id(event_id!("$redaction")).server_ts(5000),
            ),
        )
        .await;

    wait_for_root_thread_summary(&timeline, root, (2, Some("reply 2"))).await;
}

/// The server's latest reply is also the latest reply here, and it is
/// edited: the preview is the edited reply, not the text from before the
/// edit.
#[async_test]
async fn test_an_edit_of_the_bundled_latest_reply_shows_in_the_preview() {
    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;
    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;
    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let root = event_id!("$root");

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(
                    f.text_msg("a thread")
                        .event_id(root)
                        .server_ts(1000)
                        .with_bundled_thread_summary(reply_at(&f, root, 2, 3000).into(), 2, false),
                )
                .add_timeline_event(reply_at(&f, root, 1, 2000))
                .add_timeline_event(reply_at(&f, root, 2, 3000)),
        )
        .await;
    let timeline = room.timeline().await.unwrap();
    wait_for_root_thread_summary(&timeline, root, (2, Some("reply 2"))).await;

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_timeline_event(
                f.text_msg("* edited reply 2")
                    .edit(
                        event_id!("$r2"),
                        RoomMessageEventContentWithoutRelation::text_plain("edited reply 2"),
                    )
                    .event_id(event_id!("$edit"))
                    .server_ts(4000),
            ),
        )
        .await;

    wait_for_root_thread_summary(&timeline, root, (2, Some("edited reply 2"))).await;
    sleep(Duration::from_millis(100)).await;
    assert_eq!(
        root_thread_summary(&timeline, root).await,
        Some((2, Some("edited reply 2".to_owned())))
    );
}

/// A reply the server's summary counted is redacted, and then the room's
/// timeline is built again while the room cache still holds the root with
/// that summary in memory: the root shows the count after the redaction,
/// not the in-memory summary from before it.
#[async_test]
async fn test_a_rebuilt_timeline_keeps_the_count_after_a_redaction() {
    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;
    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;
    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let root = event_id!("$root");

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(
                    f.text_msg("a thread")
                        .event_id(root)
                        .server_ts(1000)
                        .with_bundled_thread_summary(reply_at(&f, root, 2, 3000).into(), 2, false),
                )
                .add_timeline_event(reply_at(&f, root, 1, 2000))
                .add_timeline_event(reply_at(&f, root, 2, 3000)),
        )
        .await;
    let timeline = room.timeline().await.unwrap();
    wait_for_root_thread_summary(&timeline, root, (2, Some("reply 2"))).await;

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_timeline_event(
                f.redaction(event_id!("$r2")).event_id(event_id!("$redaction")).server_ts(5000),
            ),
        )
        .await;
    wait_for_root_thread_summary(&timeline, root, (1, Some("reply 1"))).await;

    // The first timeline keeps the room cache, and the root in it, alive.
    let rebuilt = room.timeline().await.unwrap();

    wait_for_root_thread_summary(&rebuilt, root, (1, Some("reply 1"))).await;
    sleep(Duration::from_millis(100)).await;
    assert_eq!(root_thread_summary(&rebuilt, root).await, Some((1, Some("reply 1".to_owned()))));
}

/// A reply newer than the server's summary arrives over sync, the app
/// restarts, and the reply is redacted while no thread cache is in memory:
/// the stored count, the live timeline and a rebuilt one all drop it.
#[async_test]
async fn test_a_newer_reply_redacted_after_a_restart_leaves_the_count() {
    let server = MatrixMockServer::new().await;
    let store_config = shared_store_config();
    let client = client_with_threading_support_and_stores(&server, store_config.clone()).await;
    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;
    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let root = event_id!("$root");

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_timeline_event(
                f.text_msg("a thread").event_id(root).server_ts(1000).with_bundled_thread_summary(
                    reply_at(&f, root, 2, 3000).into(),
                    2,
                    false,
                ),
            ),
        )
        .await;
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_timeline_event(reply_at(&f, root, 3, 4000)),
        )
        .await;
    let timeline = room.timeline().await.unwrap();
    wait_for_root_thread_summary(&timeline, root, (3, Some("reply 3"))).await;

    drop((timeline, room));
    drop(client);
    let client = client_with_threading_support_and_stores(&server, store_config).await;
    let room = client.get_room(room_id).expect("the room is in the state store");
    let timeline = room.timeline().await.unwrap();
    wait_for_root_reply_count(&timeline, root, 3).await;

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_timeline_event(
                f.redaction(event_id!("$r3")).event_id(event_id!("$redaction")).server_ts(5000),
            ),
        )
        .await;

    // Reply 2, the server's latest, is the latest left.
    wait_for_root_thread_summary(&timeline, root, (2, Some("reply 2"))).await;
    let thread_info =
        client.event_cache().unwrap().thread_info(room_id, root).await.unwrap().unwrap();
    assert_eq!(thread_info.summary().num_replies, 2);
    let rebuilt = room.timeline().await.unwrap();
    wait_for_root_thread_summary(&rebuilt, root, (2, Some("reply 2"))).await;
}

/// The same as the test above, but another thread of the room has a cache in
/// memory when the reply is redacted. A thread cache finds any event of the
/// room in the store, so the redaction must still go to the reply's own
/// thread, not to the other one.
#[async_test]
async fn test_a_newer_reply_redacted_after_a_restart_leaves_the_count_beside_another_thread() {
    let server = MatrixMockServer::new().await;
    let store_config = shared_store_config();
    let client = client_with_threading_support_and_stores(&server, store_config.clone()).await;
    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;
    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let root = event_id!("$root");
    let other = event_id!("$other");

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(
                    f.text_msg("a thread")
                        .event_id(root)
                        .server_ts(1000)
                        .with_bundled_thread_summary(reply_at(&f, root, 2, 3000).into(), 2, false),
                )
                .add_timeline_event(f.text_msg("another thread").event_id(other).server_ts(1500)),
        )
        .await;
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_timeline_event(reply_at(&f, root, 3, 4000)),
        )
        .await;
    let timeline = room.timeline().await.unwrap();
    wait_for_root_thread_summary(&timeline, root, (3, Some("reply 3"))).await;

    drop((timeline, room));
    drop(client);
    let client = client_with_threading_support_and_stores(&server, store_config).await;
    let room = client.get_room(room_id).expect("the room is in the state store");
    let timeline = room.timeline().await.unwrap();
    wait_for_root_reply_count(&timeline, root, 3).await;

    // A reply in the other thread gives it a thread cache.
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_timeline_event(
                f.text_msg("other reply")
                    .event_id(event_id!("$other_reply"))
                    .in_thread(other, other)
                    .server_ts(4500),
            ),
        )
        .await;
    wait_for_root_reply_count(&timeline, other, 1).await;

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_timeline_event(
                f.redaction(event_id!("$r3")).event_id(event_id!("$redaction")).server_ts(5000),
            ),
        )
        .await;

    wait_for_root_thread_summary(&timeline, root, (2, Some("reply 2"))).await;
    let thread_info =
        client.event_cache().unwrap().thread_info(room_id, root).await.unwrap().unwrap();
    assert_eq!(thread_info.summary().num_replies, 2);
    let rebuilt = room.timeline().await.unwrap();
    wait_for_root_thread_summary(&rebuilt, root, (2, Some("reply 2"))).await;
}

/// Upstream now routes a reaction to a thread root, and an edit of it, into
/// that thread (`ed136c696`). Neither is a reply: the summary the server
/// bundled with the root stays. (A limited sync resets the room's timeline,
/// so the root isn't there to look at afterwards.)
#[async_test]
async fn test_a_reaction_and_an_edit_of_a_thread_root_keep_its_bundled_summary() {
    let server = MatrixMockServer::new().await;
    let client = client_with_threading_support(&server).await;
    let room_id = room_id!("!a:b.c");
    let room = server.sync_joined_room(&client, room_id).await;
    let f = EventFactory::new().room(room_id).sender(User::Alice);
    let root = event_id!("$root");

    let event = f.text_msg("an old thread").event_id(root).with_bundled_thread_summary(
        f.text_msg("reply 42").event_id(event_id!("$42")).in_thread(root, event_id!("$41")).into(),
        42,
        false,
    );
    server.sync_room(&client, JoinedRoomBuilder::new(room_id).add_timeline_event(event)).await;
    let timeline = room.timeline().await.unwrap();
    wait_for_root_thread_summary(&timeline, root, (42, Some("reply 42"))).await;

    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.reaction(root, "👍").event_id(event_id!("$reaction")))
                .add_timeline_event(
                    f.text_msg("* an old thread, edited")
                        .edit(
                            root,
                            RoomMessageEventContentWithoutRelation::text_plain(
                                "an old thread, edited",
                            ),
                        )
                        .event_id(event_id!("$edit")),
                ),
        )
        .await;
    sleep(Duration::from_millis(100)).await;
    assert_eq!(root_thread_summary(&timeline, root).await, Some((42, Some("reply 42".to_owned()))));
}
