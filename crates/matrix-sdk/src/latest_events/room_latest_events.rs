// Copyright 2025 The Matrix.org Foundation C.I.C.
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

// Modified by the Spiral authors, 2026: a room showing no latest event is
// back-paginated first; a back-pagination that failed is retried after the next
// sync, a few times at most; the client's latest event state and message
// types, the latter as the room takes them.

use std::{
    collections::HashMap,
    ops::{ControlFlow, Not as _},
    sync::{
        Arc, Weak,
        atomic::{self, AtomicBool},
    },
    time::Duration,
};

use matrix_sdk_base::RoomInfoNotableUpdateReasons;
use matrix_sdk_common::{executor::spawn, timeout::timeout};
use ruma::{EventId, OwnedEventId, UserId, events::room::power_levels::RoomPowerLevels};
use tokio::sync::{OnceCell, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock};
use tracing::{Instrument as _, Span, debug, error, instrument, warn};

use super::{
    LatestEvent, filter_timeline_event,
    latest_event::{IsLatestEventValueNone, NeedMoreEvents, With},
};
use crate::{
    Room,
    event_cache::{
        BackPaginationOutcome, EventCache, EventCacheError, RoomEventCache,
        back_pagination_queue::{self, BackPaginationRequest, BackPaginationStopReason},
    },
    room::WeakRoom,
    send_queue::RoomSendQueueUpdate,
};

/// Type holding the [`LatestEvent`] for a room and for all its threads.
#[derive(Debug)]
pub(super) struct RoomLatestEvents {
    /// The state of this type.
    state: Arc<RwLock<RoomLatestEventsState>>,
}

impl RoomLatestEvents {
    /// Create a new [`RoomLatestEvents`].
    pub fn new(
        weak_room: WeakRoom,
        event_cache: &EventCache,
    ) -> With<Self, IsLatestEventValueNone> {
        let latest_event_with = Self::create_latest_event(&weak_room, None);

        With::map(latest_event_with, |for_the_room| Self {
            state: Arc::new(RwLock::new(RoomLatestEventsState {
                for_the_room,
                per_thread: HashMap::new(),
                weak_room,
                event_cache: event_cache.clone(),
                room_event_cache: OnceCell::new(),
                waiting_for_a_sync_to_refill: Arc::new(AtomicBool::new(false)),
            })),
        })
    }

    fn create_latest_event(
        weak_room: &WeakRoom,
        thread_id: Option<&EventId>,
    ) -> With<LatestEvent, IsLatestEventValueNone> {
        LatestEvent::new(weak_room, thread_id)
    }

    /// Lock this type with shared read access, and return an owned lock guard.
    pub async fn read(&self) -> RoomLatestEventsReadGuard {
        RoomLatestEventsReadGuard { inner: self.state.clone().read_owned().await }
    }

    /// Lock this type with exclusive write access, and return an owned lock
    /// guard.
    pub async fn write(&self) -> RoomLatestEventsWriteGuard {
        RoomLatestEventsWriteGuard { inner: self.state.clone().write_owned().await }
    }
}

/// The state of [`RoomLatestEvents`].
#[derive(Debug)]
struct RoomLatestEventsState {
    /// The latest event of the room.
    for_the_room: LatestEvent,

    /// The latest events for each thread.
    per_thread: HashMap<OwnedEventId, LatestEvent>,

    /// The event cache.
    event_cache: EventCache,

    /// The room event cache (lazily-loaded).
    room_event_cache: OnceCell<RoomEventCache>,

    /// The (weak) room.
    ///
    /// It used to to get the power-levels of the user for this room when
    /// computing the latest events.
    weak_room: WeakRoom,

    /// Whether a retry of a failed back-pagination of the room is waiting for
    /// a sync.
    waiting_for_a_sync_to_refill: Arc<AtomicBool>,
}

/// The owned lock guard returned by [`RoomLatestEvents::read`].
pub(super) struct RoomLatestEventsReadGuard {
    inner: OwnedRwLockReadGuard<RoomLatestEventsState>,
}

impl RoomLatestEventsReadGuard {
    /// Get the [`LatestEvent`] for the room.
    pub fn for_room(&self) -> &LatestEvent {
        &self.inner.for_the_room
    }

    /// Get the [`LatestEvent`] for the thread if it exists.
    pub fn for_thread(&self, thread_id: &EventId) -> Option<&LatestEvent> {
        self.inner.per_thread.get(thread_id)
    }

    #[cfg(test)]
    pub fn per_thread(&self) -> &HashMap<OwnedEventId, LatestEvent> {
        &self.inner.per_thread
    }

    #[cfg(test)]
    pub fn is_waiting_for_a_sync_to_refill(&self) -> bool {
        self.inner.waiting_for_a_sync_to_refill.load(atomic::Ordering::Acquire)
    }
}

/// The owned lock guard returned by [`RoomLatestEvents::write`].
pub(super) struct RoomLatestEventsWriteGuard {
    inner: OwnedRwLockWriteGuard<RoomLatestEventsState>,
}

impl RoomLatestEventsWriteGuard {
    /// Check whether this [`RoomLatestEvents`] has a latest event for a
    /// particular thread.
    pub fn has_thread(&self, thread_id: &EventId) -> bool {
        self.inner.per_thread.contains_key(thread_id)
    }

    /// Create the [`LatestEvent`] for thread `thread_id` and insert it in this
    /// [`RoomLatestEvents`].
    pub fn create_and_insert_latest_event_for_thread(&mut self, thread_id: &EventId) {
        let latest_event_with =
            RoomLatestEvents::create_latest_event(&self.inner.weak_room, Some(thread_id));

        self.inner.per_thread.insert(thread_id.to_owned(), With::inner(latest_event_with));
    }

    /// Forget the thread `thread_id`.
    pub fn forget_thread(&mut self, thread_id: &EventId) {
        self.inner.per_thread.remove(thread_id);
    }

    /// Update the latest events for the room and its threads, based on the
    /// event cache data.
    pub async fn update_with_event_cache(&mut self) {
        self.update_with_event_cache_after_failed_refills(0).await;
    }

    /// [`Self::update_with_event_cache`], after `failed_refills` refills of
    /// the room failed in a row.
    async fn update_with_event_cache_after_failed_refills(&mut self, failed_refills: u8) {
        // Get the power levels of the user for the current room if the
        // `WeakRoom` is still valid.
        //
        // Get it once for all the updates of all the latest events for this
        // room (be the room and its threads).
        let Some(room) = self.inner.weak_room.get() else {
            // No room? Let's stop the update.
            error!(room = ?self.inner.weak_room, "Room is unknown");

            return;
        };
        let own_user_id = room.own_user_id();
        let power_levels = room.power_levels().await.ok();
        let state = Arc::downgrade(OwnedRwLockWriteGuard::rwlock(&self.inner));

        let inner = &mut *self.inner;
        let for_the_room = &mut inner.for_the_room;
        let per_thread = &mut inner.per_thread;

        // Lazy-load the `RoomEventCache`.
        let room_event_cache = match inner
            .room_event_cache
            .get_or_try_init(|| async {
                // It's fine to drop the `EventCacheDropHandles` here as the
                // caller (`LatestEventState`) owns a clone of the `EventCache`.
                let (room_event_cache, _drop_handles) =
                    inner.event_cache.room(room.room_id()).await?;

                Ok::<RoomEventCache, EventCacheError>(room_event_cache)
            })
            .await
        {
            Ok(room_event_cache) => room_event_cache,
            Err(err) => {
                error!(room_id = ?room.room_id(), ?err, "Failed to fetch the `RoomEventCache`");
                return;
            }
        };

        // A gap was reached without finding a latest event, so back-paginate
        // the room's history in the background until a suitable event
        // surfaces. A room showing no latest event is refilled first: one
        // still showing one, e.g. kept across a clear of its cache, can wait.
        if let NeedMoreEvents::Yes = for_the_room
            .update_with_event_cache(room_event_cache, own_user_id, power_levels.as_ref())
            .await
        {
            let priority = if for_the_room.has_no_value().await {
                back_pagination_queue::Priority::High
            } else {
                back_pagination_queue::Priority::Normal
            };

            Self::back_paginate_for_candidate(
                &room,
                &inner.event_cache,
                own_user_id,
                power_levels.as_ref(),
                priority,
                Refill {
                    state,
                    waiting_for_a_sync: inner.waiting_for_a_sync_to_refill.clone(),
                    failed_refills,
                },
            );
        }

        // The latest events of the threads are computed from the room's
        // events too, so they never need more events than the room does: the
        // room's back-pagination refills them.
        for latest_event in per_thread.values_mut() {
            latest_event
                .update_with_event_cache(room_event_cache, own_user_id, power_levels.as_ref())
                .await;
        }
    }

    /// Update the latest events for the room and its threads, based on the send
    /// queue update.
    pub async fn update_with_send_queue(&mut self, send_queue_update: &RoomSendQueueUpdate) {
        // Get the power levels of the user for the current room if the
        // `WeakRoom` is still valid.
        //
        // Get it once for all the updates of all the latest events for this
        // room (be the room and its threads).
        let Some(room) = self.inner.weak_room.get() else {
            // No room? Let's stop the update.
            return;
        };
        let own_user_id = room.own_user_id();
        let power_levels = room.power_levels().await.ok();

        let inner = &mut *self.inner;
        let for_the_room = &mut inner.for_the_room;
        let per_thread = &mut inner.per_thread;

        // Lazy-load the `RoomEventCache`.
        let room_event_cache = match inner
            .room_event_cache
            .get_or_try_init(|| async {
                // It's fine to drop the `EventCacheDropHandles` here as the
                // caller (`LatestEventState`) owns a clone of the `EventCache`.
                let (room_event_cache, _drop_handles) =
                    inner.event_cache.room(room.room_id()).await?;

                Ok::<RoomEventCache, EventCacheError>(room_event_cache)
            })
            .await
        {
            Ok(room_event_cache) => room_event_cache,
            Err(err) => {
                error!(room_id = ?room.room_id(), ?err, "Failed to fetch the `RoomEventCache`");
                return;
            }
        };

        for_the_room
            .update_with_send_queue(
                send_queue_update,
                room_event_cache,
                own_user_id,
                power_levels.as_ref(),
            )
            .await;

        for latest_event in per_thread.values_mut() {
            latest_event
                .update_with_send_queue(
                    send_queue_update,
                    room_event_cache,
                    own_user_id,
                    power_levels.as_ref(),
                )
                .await;
        }
    }

    /// Update the latest events for the room and its threads, based on the room
    /// info.
    pub async fn update_with_room_info(&mut self, reasons: RoomInfoNotableUpdateReasons) {
        // Get the state of the current room if the `WeakRoom` is still valid.
        let Some(room) = self.inner.weak_room.get() else {
            // No room? Let's stop the update.
            return;
        };

        self.inner.for_the_room.update_with_room_info(room, reasons).await;
    }

    /// Back-paginate the room until a suitable latest-event candidate is loaded
    /// into memory or the start of the timeline is reached.
    ///
    /// Enqueues a request at `priority` on the shared [`BackPaginationQueue`],
    /// with a stop predicate that fires as soon as a freshly loaded batch
    /// contains a suitable latest-event candidate. No-ops if automatic
    /// backpagination is disabled.
    ///
    /// Nobody awaits the events it loads, as they emit an event cache update
    /// which will trigger a recomputation. If the request fails (e.g. the
    /// server can't be reached), the latest events are recomputed after the
    /// next sync, at most [`MAX_REFILL_RETRIES`] times in a row.
    ///
    /// [`BackPaginationQueue`]: crate::event_cache::BackPaginationQueue
    #[instrument(skip_all, fields(room_id = %room.room_id(), ?priority))]
    fn back_paginate_for_candidate(
        room: &Room,
        event_cache: &EventCache,
        own_user_id: &UserId,
        power_levels: Option<&RoomPowerLevels>,
        priority: back_pagination_queue::Priority,
        refill: Refill,
    ) {
        let Some(queue) = event_cache.back_pagination_queue() else {
            return;
        };

        let own_user_id = own_user_id.to_owned();
        let power_levels = power_levels.cloned();
        // SPIRAL: the client's latest event state and message types.
        let state_types = room.client().base_client().latest_event_state_types();
        let message_types = room.client().base_client().latest_event_message_types_in(room);

        // This filters each batch to spot a candidate and `Builder::new_remote`
        // filters the same events again when it computes the value afterwards.
        // That second pass can't be skipped though as an event's edits are
        // newer than it and a stop condition only ever sees the batch it just
        // loaded.
        let stop = move |outcome: &BackPaginationOutcome| {
            let found = outcome.events.iter().any(|event| {
                // SPIRAL: with the client's latest event state and message
                // types.
                filter_timeline_event(
                    event,
                    None,
                    &own_user_id,
                    power_levels.as_ref(),
                    &state_types,            // SPIRAL
                    message_types.of(event), // SPIRAL
                )
                .is_break()
            });

            if found { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
        };

        debug!("started backfill request for latest events");

        let handle = match queue.enqueue(BackPaginationRequest {
            room_id: room.room_id().to_owned(),
            priority,
            consumer: back_pagination_queue::Consumer::LatestEvent,
            stop: Box::new(stop),
            batch_size: back_pagination_queue::BATCH_SIZE,
            max_batches: None,
        }) {
            Ok(handle) => handle,
            Err(err) => {
                warn!("couldn't enqueue a latest-event backfill request: {err}");
                return;
            }
        };

        let weak_client = room.client().downgrade();

        // Holding the handle lets the request run to completion.
        spawn(
            async move {
                if handle.join().await.reason != BackPaginationStopReason::Failed {
                    return;
                }

                if refill.failed_refills >= MAX_REFILL_RETRIES {
                    warn!("the latest-event backfill failed, giving up");
                    return;
                }

                // Retry once a sync has gone through, i.e. once the server can
                // be reached again. One retry at a time waits for it.
                let Some(waiting) = WaitingForASync::start(&refill.waiting_for_a_sync) else {
                    return;
                };

                loop {
                    let Some(client) = weak_client.get() else {
                        // No sync will ever come.
                        return;
                    };
                    let next_sync = client.inner.sync_beat.listen();
                    drop(client);

                    // Check every now and then whether the client is still
                    // alive, as a dropped client never notifies a sync.
                    if timeout(next_sync, CLIENT_CHECK_INTERVAL).await.is_ok() {
                        break;
                    }
                }

                drop(waiting);

                let Some(state) = refill.state.upgrade() else {
                    return;
                };

                debug!("retrying the latest-event backfill after a sync");

                RoomLatestEventsWriteGuard { inner: state.write_owned().await }
                    .update_with_event_cache_after_failed_refills(refill.failed_refills + 1)
                    .await;
            }
            .instrument(Span::current()),
        );
    }
}

/// How many times in a row a failed latest-event backfill is retried, each
/// time after the next sync.
const MAX_REFILL_RETRIES: u8 = 3;

/// How often a retry waiting for a sync checks whether the client is still
/// alive.
#[cfg(not(test))]
const CLIENT_CHECK_INTERVAL: Duration = Duration::from_secs(60);
#[cfg(test)]
const CLIENT_CHECK_INTERVAL: Duration = Duration::from_millis(50);

/// What a latest-event backfill needs to be retried if it fails.
struct Refill {
    /// The state to recompute the latest events of.
    state: Weak<RwLock<RoomLatestEventsState>>,

    /// Whether a retry of the room's backfill is waiting for a sync.
    waiting_for_a_sync: Arc<AtomicBool>,

    /// How many backfills of the room failed in a row before this one.
    failed_refills: u8,
}

/// Marks a retry of a room's backfill as waiting for a sync, until dropped.
struct WaitingForASync<'a>(&'a AtomicBool);

impl<'a> WaitingForASync<'a> {
    /// Mark a retry as waiting, unless another one is already.
    fn start(waiting: &'a AtomicBool) -> Option<Self> {
        waiting.swap(true, atomic::Ordering::AcqRel).not().then_some(Self(waiting))
    }
}

impl Drop for WaitingForASync<'_> {
    fn drop(&mut self) {
        self.0.store(false, atomic::Ordering::Release);
    }
}

#[cfg(all(test, not(target_family = "wasm")))]
mod tests {
    use std::{ops::ControlFlow, time::Duration};

    use assert_matches::assert_matches;
    use matrix_sdk_base::{
        RoomState,
        cross_process_lock::CrossProcessLockConfig,
        event_cache::{
            Event, Gap,
            store::{EventCacheStore, MemoryStore},
        },
        linked_chunk::{ChunkIdentifier, LinkedChunkId, Position, Update},
        store::StoreConfig,
    };
    use matrix_sdk_test::{JoinedRoomBuilder, async_test, event_factory::EventFactory};
    use ruma::{
        EventId, MilliSecondsSinceUnixEpoch, RoomId, event_id,
        events::room::message::RoomMessageEventContent, room_id, user_id,
    };
    use tokio::time::timeout;

    use super::{RoomLatestEvents, With};
    use crate::{
        Client, assert_let_timeout,
        event_cache::{
            BackPaginationOutcome, RFindMapOutcome, RoomEventCache,
            back_pagination_queue::{
                BackPaginationRequest, BackPaginationStopReason, Consumer, Priority,
            },
        },
        latest_events::LatestEventValue,
        room::WeakRoom,
        test_utils::mocks::{MatrixMockServer, RoomMessagesResponseTemplate},
    };

    /// A client with automatic back-pagination, on top of `event_cache_store`.
    async fn client_with_store(
        server: &MatrixMockServer,
        event_cache_store: MemoryStore,
    ) -> Client {
        client_with_store_and_back_pagination(server, event_cache_store, true).await
    }

    /// A client on top of `event_cache_store`, with automatic back-pagination
    /// if `back_pagination`.
    async fn client_with_store_and_back_pagination(
        server: &MatrixMockServer,
        event_cache_store: MemoryStore,
        back_pagination: bool,
    ) -> Client {
        server
            .client_builder()
            .on_builder(move |builder| {
                builder.with_enable_automatic_back_pagination(back_pagination).store_config(
                    StoreConfig::new(CrossProcessLockConfig::MultiProcess {
                        holder_name: "foo".to_owned(),
                    })
                    .event_cache_store(event_cache_store),
                )
            })
            .build()
            .await
    }

    /// A client with automatic back-pagination whose `room_id` has a single
    /// gap: no events in memory (so no candidate), but a token to paginate
    /// from.
    async fn client_with_a_gap(server: &MatrixMockServer, room_id: &RoomId) -> Client {
        let event_cache_store = MemoryStore::new();

        // A linked chunk with a single gap: no events in memory (so no
        // candidate), but a token to paginate from. Set up directly so no sync
        // (and thus no competing read-receipt pagination) races the backfill.
        event_cache_store
            .handle_linked_chunk_updates(
                LinkedChunkId::Room(room_id),
                vec![Update::NewGapChunk {
                    previous: None,
                    new: ChunkIdentifier::new(0),
                    next: None,
                    gap: Gap { token: "prev_batch".to_owned() },
                }],
            )
            .await
            .unwrap();

        client_with_store(server, event_cache_store).await
    }

    /// A client with automatic back-pagination whose `room_id` is stored as
    /// two chunks: `older` then `last`. Only `last` gets loaded in memory.
    async fn client_with_two_chunks(
        server: &MatrixMockServer,
        room_id: &RoomId,
        older: Vec<Event>,
        last: Vec<Event>,
    ) -> Client {
        let event_cache_store = MemoryStore::new();

        event_cache_store
            .handle_linked_chunk_updates(
                LinkedChunkId::Room(room_id),
                vec![
                    Update::NewItemsChunk {
                        previous: None,
                        new: ChunkIdentifier::new(0),
                        next: None,
                    },
                    Update::PushItems {
                        at: Position::new(ChunkIdentifier::new(0), 0),
                        items: older,
                    },
                    Update::NewItemsChunk {
                        previous: Some(ChunkIdentifier::new(0)),
                        new: ChunkIdentifier::new(1),
                        next: None,
                    },
                    Update::PushItems {
                        at: Position::new(ChunkIdentifier::new(1), 0),
                        items: last,
                    },
                ],
            )
            .await
            .unwrap();

        let client = client_with_store(server, event_cache_store).await;
        client.base_client().get_or_create_room(room_id, RoomState::Joined);

        client
    }

    /// Wait until the room has shrunk enough for `event_id` to leave memory.
    async fn wait_until_unloaded(room_event_cache: &RoomEventCache, event_id: &EventId) {
        timeout(Duration::from_secs(1), async {
            while room_event_cache
                .events()
                .await
                .unwrap()
                .iter()
                .any(|event| event.event_id() == Some(event_id))
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the room should have shrunk");
    }

    /// When no latest-event candidate is present in memory, but one exists
    /// behind a gap, `update_with_event_cache` back-paginates to surface it.
    #[async_test]
    async fn test_update_with_event_cache_backfills_for_a_candidate() {
        let room_id = room_id!("!r0");
        let sender = user_id!("@bob:example.org");

        let server = MatrixMockServer::new().await;
        let client = client_with_a_gap(&server, room_id).await;

        client.base_client().get_or_create_room(room_id, RoomState::Joined);

        let event_cache = client.event_cache().unwrap();

        // A displayable message lives behind the gap.
        let f = EventFactory::new().room(room_id).sender(sender);
        server
            .mock_room_messages()
            .match_from("prev_batch")
            .ok(RoomMessagesResponseTemplate::default()
                .events(vec![f.text_msg("hello").event_id(event_id!("$1"))]))
            .mock_once()
            .mount()
            .await;

        let weak_room = WeakRoom::new(client.downgrade(), room_id.to_owned());
        let room_latest_events = RoomLatestEvents::new(weak_room, event_cache);

        // No candidate in memory yet.
        assert_matches!(
            room_latest_events.read().await.for_room().get().await,
            LatestEventValue::None
        );

        let mut updates = event_cache.subscribe_to_room_generic_updates();

        room_latest_events.write().await.update_with_event_cache().await;

        // The backfill runs in the background; wait for the events it loads,
        // then recompute as the update it emits would.
        assert_let_timeout!(Ok(_) = updates.recv());

        room_latest_events.write().await.update_with_event_cache().await;

        // The backfill surfaced the message; the latest event resolved to it.
        assert_matches!(
            room_latest_events.read().await.for_room().get().await,
            LatestEventValue::Remote(_)
        );
    }

    /// SPIRAL: an event of a client's own type that came in the clear is no
    /// candidate in an encrypted room: the backfill goes on past it.
    #[async_test]
    async fn test_a_backfill_goes_past_a_clear_latest_event_message_type() {
        let room_id = room_id!("!r0");
        let f = EventFactory::new().room(room_id).sender(user_id!("@bob:example.org"));

        let server = MatrixMockServer::new().await;
        let client = client_with_a_gap(&server, room_id).await;
        client.base_client().set_latest_event_message_types(vec![
            matrix_sdk_base::latest_event_state_types::LatestEventMessageType {
                event_type: "com.example.move".to_owned(),
                accepts: None,
            },
        ]);
        // Not by a sync, which would start a backfill of its own.
        let room = client.base_client().get_or_create_room(room_id, RoomState::Joined);
        let encryption =
            ruma::serde::Raw::new(&serde_json::json!({ "algorithm": "m.megolm.v1.aes-sha2" }))
                .unwrap()
                .deserialize_as_unchecked()
                .unwrap();
        room.update_room_info(|mut info| {
            info.mark_encryption_state_synced();
            info.set_encryption_event(Some(encryption));
            (info, matrix_sdk_base::RoomInfoNotableUpdateReasons::empty())
        })
        .await;
        assert!(room.encryption_state().is_encrypted());

        // In the user's own name: the backfill for read receipts ends there, so
        // only the latest event's own goes on.
        let forged = ruma::serde::Raw::new(&serde_json::json!({
            "type": "com.example.move",
            "event_id": "$forged",
            "room_id": room_id,
            "sender": client.user_id().unwrap(),
            "origin_server_ts": 1,
            "content": {},
        }))
        .unwrap()
        .cast_unchecked::<ruma::events::AnyTimelineEvent>();
        server
            .mock_room_messages()
            .match_from("prev_batch")
            .ok(RoomMessagesResponseTemplate::default().end_token("older").events(vec![forged]))
            .mock_once()
            .mount()
            .await;
        server
            .mock_room_messages()
            .match_from("older")
            .ok(RoomMessagesResponseTemplate::default()
                .events(vec![f.text_msg("hello").event_id(event_id!("$message"))]))
            .mock_once()
            .mount()
            .await;

        // One update alone, so no second one starts another backfill.
        let _room_latest_events = latest_events_of(&client, room_id).await;
        wait_for_paginations(&server, 2).await;
    }

    /// A client whose `rooms` are joined and each hold a message from Bob, its
    /// latest event, `$<index of the room>`.
    async fn client_with_bob_messages(
        server: &MatrixMockServer,
        rooms: &[&RoomId],
        back_pagination: bool,
    ) -> Client {
        let bob = user_id!("@bob:example.org");
        let rooms = rooms.iter().map(|room_id| (*room_id, bob)).collect::<Vec<_>>();

        client_with_messages(server, &rooms, back_pagination).await
    }

    /// A client whose `rooms` are joined and each hold a message from the given
    /// sender, its latest event, `$<index of the room>`.
    async fn client_with_messages(
        server: &MatrixMockServer,
        rooms: &[(&RoomId, &ruma::UserId)],
        back_pagination: bool,
    ) -> Client {
        let event_cache_store = MemoryStore::new();

        for (index, &(room_id, sender)) in rooms.iter().enumerate() {
            let event_id = EventId::parse(format!("${index}")).unwrap();

            event_cache_store
                .handle_linked_chunk_updates(
                    LinkedChunkId::Room(room_id),
                    vec![
                        Update::NewItemsChunk {
                            previous: None,
                            new: ChunkIdentifier::new(0),
                            next: None,
                        },
                        Update::PushItems {
                            at: Position::new(ChunkIdentifier::new(0), 0),
                            items: vec![
                                EventFactory::new()
                                    .room(room_id)
                                    .sender(sender)
                                    .text_msg("hello")
                                    .event_id(&event_id)
                                    .into_event(),
                            ],
                        },
                    ],
                )
                .await
                .unwrap();
        }

        let client =
            client_with_store_and_back_pagination(server, event_cache_store, back_pagination).await;

        for (room_id, _) in rooms {
            client.base_client().get_or_create_room(room_id, RoomState::Joined);
        }

        client
    }

    /// The latest events of `room_id`, computed once.
    async fn latest_events_of(client: &Client, room_id: &RoomId) -> RoomLatestEvents {
        let weak_room = WeakRoom::new(client.downgrade(), room_id.to_owned());
        let room_latest_events =
            With::inner(RoomLatestEvents::new(weak_room, client.event_cache().unwrap()));
        room_latest_events.write().await.update_with_event_cache().await;

        room_latest_events
    }

    /// Ignore `users` in a sync, and wait for the event cache to clear
    /// `room_id`.
    async fn ignore(
        server: &MatrixMockServer,
        client: &Client,
        room_id: &RoomId,
        users: &[&ruma::UserId],
    ) {
        let (room_event_cache, _drop_handles) =
            client.event_cache().unwrap().room(room_id).await.unwrap();
        let ignored_user_list =
            EventFactory::new().ignored_user_list(users.iter().map(|user| (*user).to_owned()));

        server
            .mock_sync()
            .ok_and_run(client, |sync_builder| {
                sync_builder.add_global_account_data(ignored_user_list);
            })
            .await;

        timeout(Duration::from_secs(1), async {
            while !room_event_cache.events().await.unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the room should have been cleared");
    }

    /// The number of back-paginations the server has received.
    async fn count_paginations(server: &MatrixMockServer) -> usize {
        server
            .server()
            .received_requests()
            .await
            .unwrap_or_default()
            .iter()
            .filter(|request| request.url.path().ends_with("/messages"))
            .count()
    }

    /// Wait until the server has received `count` back-paginations.
    async fn wait_for_paginations(server: &MatrixMockServer, count: usize) {
        timeout(Duration::from_secs(10), async {
            while count_paginations(server).await < count {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("the server should have received {count} paginations"));
    }

    /// A refill that fails keeps the latest event, doesn't retry until a sync
    /// goes through, then retries a bounded number of times.
    #[async_test]
    async fn test_a_failed_refill_keeps_the_value_and_is_retried_after_syncs() {
        let room_id = room_id!("!r0");

        let server = MatrixMockServer::new().await;
        let client = client_with_bob_messages(&server, &[room_id], true).await;
        server.mock_room_messages().error500().mount().await;

        let room_latest_events = latest_events_of(&client, room_id).await;

        ignore(&server, &client, room_id, &[user_id!("@carol:example.org")]).await;
        room_latest_events.write().await.update_with_event_cache().await;

        // The refill fails, and isn't retried as long as nothing syncs.
        wait_for_paginations(&server, 1).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(count_paginations(&server).await, 1);

        // Each sync retries it, up to the limit.
        for paginations in 2..=4 {
            server.mock_sync().ok_and_run(&client, |_| {}).await;
            wait_for_paginations(&server, paginations).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        server.mock_sync().ok_and_run(&client, |_| {}).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(count_paginations(&server).await, 4, "the refill is retried endlessly");
        assert!(!room_latest_events.read().await.is_waiting_for_a_sync_to_refill());

        // Once it has given up, a fresh update starts over, retries included.
        room_latest_events.write().await.update_with_event_cache().await;
        wait_for_paginations(&server, 5).await;
        tokio::time::sleep(Duration::from_millis(100)).await;

        server.mock_sync().ok_and_run(&client, |_| {}).await;
        wait_for_paginations(&server, 6).await;

        // Bob's message has been kept all along.
        assert_eq!(
            room_latest_events.read().await.for_room().get().await.event_id().as_deref(),
            Some(event_id!("$0"))
        );
    }

    /// A retry waiting for a sync stops waiting once the client is dropped, as
    /// no sync will ever come.
    #[async_test]
    async fn test_a_retry_waiting_for_a_sync_ends_with_the_client() {
        let room_id = room_id!("!r0");

        let server = MatrixMockServer::new().await;
        let client = client_with_bob_messages(&server, &[room_id], true).await;
        server.mock_room_messages().error500().mount().await;

        let room_latest_events = latest_events_of(&client, room_id).await;
        client.event_cache().unwrap().clear_all_rooms().await.unwrap();
        room_latest_events.write().await.update_with_event_cache().await;

        // The refill fails: its retry waits for a sync.
        wait_for_paginations(&server, 1).await;
        timeout(Duration::from_secs(1), async {
            while !room_latest_events.read().await.is_waiting_for_a_sync_to_refill() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the retry should wait for a sync");

        // The client is gone, e.g. signed out while offline: the retry ends.
        drop(client);

        timeout(Duration::from_secs(1), async {
            while room_latest_events.read().await.is_waiting_for_a_sync_to_refill() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the retry should have ended with the client");
    }

    /// A latest-event and a read-receipt back-pagination of the same room, at
    /// the same priority, each run until their own stop condition.
    #[async_test]
    async fn test_latest_event_and_read_receipt_backfills_keep_their_stop_conditions() {
        let room_id = room_id!("!r0");
        let f = EventFactory::new().room(room_id).sender(user_id!("@bob:example.org"));

        let server = MatrixMockServer::new().await;
        let client = client_with_a_gap(&server, room_id).await;
        client.base_client().get_or_create_room(room_id, RoomState::Joined);

        // The latest-event candidate comes first, the receipt's target after.
        server
            .mock_room_messages()
            .match_from("prev_batch")
            .with_delay(Duration::from_millis(200))
            .ok(RoomMessagesResponseTemplate::default()
                .end_token("older")
                .events(vec![f.text_msg("hello").event_id(event_id!("$candidate"))]))
            .expect(1)
            .mount()
            .await;
        server
            .mock_room_messages()
            .match_from("older")
            .ok(RoomMessagesResponseTemplate::default()
                .events(vec![f.text_msg("read").event_id(event_id!("$target"))]))
            .expect(1)
            .mount()
            .await;

        let queue = client.event_cache().unwrap().back_pagination_queue().unwrap();
        let stop_on = |event_id: &'static EventId| {
            Box::new(move |outcome: &BackPaginationOutcome| {
                if outcome.events.iter().any(|event| event.event_id() == Some(event_id)) {
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(())
                }
            })
        };
        let request = |consumer, stop| BackPaginationRequest {
            room_id: room_id.to_owned(),
            priority: Priority::Normal,
            consumer,
            stop,
            batch_size: 10,
            max_batches: None,
        };

        let latest_event = queue
            .enqueue(request(Consumer::LatestEvent, stop_on(event_id!("$candidate"))))
            .unwrap();
        let read_receipt =
            queue.enqueue(request(Consumer::ReadReceipt, stop_on(event_id!("$target")))).unwrap();

        assert_eq!(latest_event.join().await.reason, BackPaginationStopReason::StopConditionMet);
        assert_eq!(read_receipt.join().await.reason, BackPaginationStopReason::StopConditionMet);

        // The receipt's target has been loaded too.
        server.verify_and_reset().await;
    }

    /// Without automatic back-pagination, a cleared room keeps its latest
    /// event, unless it's from a user who has just been ignored.
    #[async_test]
    async fn test_update_with_event_cache_without_back_pagination_after_a_clear() {
        let room_id = room_id!("!r0");

        let server = MatrixMockServer::new().await;
        let client = client_with_bob_messages(&server, &[room_id], false).await;
        server
            .mock_room_messages()
            .ok(RoomMessagesResponseTemplate::default())
            .never()
            .mount()
            .await;

        let room_latest_events = latest_events_of(&client, room_id).await;

        // Carol is ignored: Bob's message is kept.
        ignore(&server, &client, room_id, &[user_id!("@carol:example.org")]).await;
        room_latest_events.write().await.update_with_event_cache().await;

        assert_eq!(
            room_latest_events.read().await.for_room().get().await.event_id().as_deref(),
            Some(event_id!("$0"))
        );

        // Bob is ignored: his message is erased.
        ignore(&server, &client, room_id, &[user_id!("@bob:example.org")]).await;
        room_latest_events.write().await.update_with_event_cache().await;

        assert_matches!(
            room_latest_events.read().await.for_room().get().await,
            LatestEventValue::None
        );
    }

    /// A room that hit the start of its timeline doesn't know where its start
    /// is anymore once its cache is cleared.
    #[async_test]
    async fn test_rfind_map_event_until_gap_by_reports_a_gap_after_a_clear() {
        let room_id = room_id!("!r0");

        let server = MatrixMockServer::new().await;
        let client = client_with_bob_messages(&server, &[room_id], true).await;
        let event_cache = client.event_cache().unwrap();
        let (room_event_cache, _drop_handles) = event_cache.room(room_id).await.unwrap();

        let no_candidate = |_: &Event| None::<()>;

        // The only chunk is loaded: the room hits its start.
        assert!(room_event_cache.pagination().run_backwards_once(30).await.unwrap().reached_start);
        assert_matches!(
            room_event_cache.rfind_map_event_until_gap_by(10, no_candidate).await,
            Ok(RFindMapOutcome::ReachedStart)
        );

        event_cache.clear_all_rooms().await.unwrap();

        assert_matches!(
            room_event_cache.rfind_map_event_until_gap_by(10, no_candidate).await,
            Ok(RFindMapOutcome::ReachedGap)
        );
    }

    /// Many rooms cleared at once are refilled a few at a time, without
    /// waiting for a prev-batch token they've had already.
    #[async_test]
    async fn test_refills_of_cleared_rooms_are_bounded() {
        let rooms = [
            room_id!("!r0"),
            room_id!("!r1"),
            room_id!("!r2"),
            room_id!("!r3"),
            room_id!("!r4"),
            room_id!("!r5"),
        ];

        let server = MatrixMockServer::new().await;
        let client = client_with_bob_messages(&server, &rooms, true).await;
        server
            .mock_room_messages()
            .with_delay(Duration::from_millis(600))
            .ok(RoomMessagesResponseTemplate::default())
            .mount()
            .await;

        let mut all_latest_events = Vec::new();
        for room_id in rooms {
            all_latest_events.push(latest_events_of(&client, room_id).await);
        }

        client.event_cache().unwrap().clear_all_rooms().await.unwrap();

        for room_latest_events in &all_latest_events {
            room_latest_events.write().await.update_with_event_cache().await;
        }

        // At most 3 back-paginations run at once, and they start right away.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(count_paginations(&server).await, 3);

        wait_for_paginations(&server, rooms.len()).await;

        // Every room has kept its latest event.
        for (index, room_latest_events) in all_latest_events.iter().enumerate() {
            assert_eq!(
                room_latest_events.read().await.for_room().get().await.event_id(),
                Some(EventId::parse(format!("${index}")).unwrap())
            );
        }
    }

    /// A room that erased its latest event is refilled before the rooms that
    /// kept theirs.
    #[async_test]
    async fn test_a_room_without_a_latest_event_is_refilled_first() {
        let bob = user_id!("@bob:example.org");
        let dave = user_id!("@dave:example.org");
        let dave_room = room_id!("!dave");
        let rooms = [
            (room_id!("!r0"), bob),
            (room_id!("!r1"), bob),
            (room_id!("!r2"), bob),
            (room_id!("!r3"), bob),
            (dave_room, dave),
        ];

        let server = MatrixMockServer::new().await;
        let client = client_with_messages(&server, &rooms, true).await;
        server
            .mock_room_messages()
            .with_delay(Duration::from_millis(300))
            .ok(RoomMessagesResponseTemplate::default())
            .mount()
            .await;

        let mut all_latest_events = Vec::new();
        for (room_id, _) in rooms {
            all_latest_events.push(latest_events_of(&client, room_id).await);
        }

        // Dave's message is erased, Bob's are kept. The rooms keeping theirs
        // are enqueued first.
        ignore(&server, &client, dave_room, &[dave]).await;

        for room_latest_events in &all_latest_events {
            room_latest_events.write().await.update_with_event_cache().await;
        }

        assert_matches!(
            all_latest_events[4].read().await.for_room().get().await,
            LatestEventValue::None
        );

        // 3 refills start right away. Once one ends, Dave's room is refilled
        // before the last room keeping its latest event.
        wait_for_paginations(&server, 4).await;

        let fourth = server
            .server()
            .received_requests()
            .await
            .unwrap()
            .into_iter()
            .filter(|request| request.url.path().ends_with("/messages"))
            .nth(3)
            .map(|request| request.url.path().to_owned())
            .unwrap();
        assert!(fourth.contains("!dave"), "{fourth} was refilled before `!dave`");
    }

    /// The latest events of threads are kept across a clear, and refilled too.
    #[async_test]
    async fn test_thread_latest_events_are_kept_and_refilled_after_a_clear() {
        let room_id = room_id!("!r0");
        let thread_id = event_id!("$thread");

        let server = MatrixMockServer::new().await;
        let client = client_with_bob_messages(&server, &[room_id], true).await;
        let f = EventFactory::new().room(room_id).sender(user_id!("@alice:example.org"));
        server
            .mock_room_messages()
            .ok(RoomMessagesResponseTemplate::default().events(vec![
                f.text_msg("newer").event_id(event_id!("$newer")),
                f.text_msg("hello").sender(user_id!("@bob:example.org")).event_id(event_id!("$0")),
            ]))
            .mock_once()
            .mount()
            .await;

        let weak_room = WeakRoom::new(client.downgrade(), room_id.to_owned());
        let room_latest_events = RoomLatestEvents::new(weak_room, client.event_cache().unwrap());
        room_latest_events.write().await.create_and_insert_latest_event_for_thread(thread_id);
        room_latest_events.write().await.update_with_event_cache().await;

        let thread_value = async || {
            room_latest_events.read().await.for_thread(thread_id).unwrap().get().await.event_id()
        };
        assert_eq!(thread_value().await.as_deref(), Some(event_id!("$0")));

        let event_cache = client.event_cache().unwrap();
        let mut updates = event_cache.subscribe_to_room_generic_updates();
        event_cache.clear_all_rooms().await.unwrap();
        while updates.try_recv().is_ok() {}

        room_latest_events.write().await.update_with_event_cache().await;

        // Kept while the room is refilled…
        assert_eq!(thread_value().await.as_deref(), Some(event_id!("$0")));

        // … then recomputed from the refilled room.
        assert_let_timeout!(Ok(_) = updates.recv());
        room_latest_events.write().await.update_with_event_cache().await;

        assert_eq!(thread_value().await.as_deref(), Some(event_id!("$newer")));
    }

    /// An invite is kept while the room is an invite, but not once the room
    /// has been joined and has no events yet.
    #[async_test]
    async fn test_an_invite_is_not_kept_once_the_room_is_joined() {
        let room_id = room_id!("!r0");

        let server = MatrixMockServer::new().await;
        let client = client_with_a_gap(&server, room_id).await;
        server.mock_room_messages().error500().mount().await;

        let room = client.base_client().get_or_create_room(room_id, RoomState::Invited);
        room.update_room_info(|mut info| {
            info.set_latest_event(LatestEventValue::RemoteInvite {
                event_id: None,
                timestamp: MilliSecondsSinceUnixEpoch::now(),
                inviter: None,
            });
            (info, Default::default())
        })
        .await;

        let weak_room = WeakRoom::new(client.downgrade(), room_id.to_owned());
        let room_latest_events = RoomLatestEvents::new(weak_room, client.event_cache().unwrap());

        // The room is an invite: the invite is kept.
        room_latest_events.write().await.update_with_event_cache().await;
        assert_matches!(
            room_latest_events.read().await.for_room().get().await,
            LatestEventValue::RemoteInvite { .. }
        );

        // The room is joined, with only a gap: the invite is erased.
        room.update_room_info(|mut info| {
            info.mark_as_joined();
            (info, Default::default())
        })
        .await;
        room_latest_events.write().await.update_with_event_cache().await;
        assert_matches!(
            room_latest_events.read().await.for_room().get().await,
            LatestEventValue::None
        );
    }

    /// A room without a single event, e.g. after its cache was cleared, is
    /// back-paginated for a candidate. When that back-pagination finds no
    /// event at all, it doesn't trigger another one: there's no endless loop.
    #[async_test]
    async fn test_update_with_event_cache_backfills_an_empty_room_without_looping() {
        let room_id = room_id!("!r0");

        let server = MatrixMockServer::new().await;
        let client = client_with_store(&server, MemoryStore::new()).await;
        client.base_client().get_or_create_room(room_id, RoomState::Joined);

        // The room has no events, all the way to its start.
        server.mock_room_messages().ok(RoomMessagesResponseTemplate::default()).mount().await;

        let count_paginations = async || {
            server
                .server()
                .received_requests()
                .await
                .unwrap_or_default()
                .iter()
                .filter(|request| request.url.path().ends_with("/messages"))
                .count()
        };

        let event_cache = client.event_cache().unwrap();
        let weak_room = WeakRoom::new(client.downgrade(), room_id.to_owned());
        let room_latest_events = RoomLatestEvents::new(weak_room, event_cache);

        room_latest_events.write().await.update_with_event_cache().await;

        // The backfill runs in the background.
        timeout(Duration::from_secs(10), async {
            while count_paginations().await == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the empty room should have been back-paginated");

        // Once it's over, nothing paginates the room anymore.
        tokio::time::sleep(Duration::from_millis(500)).await;
        let paginations = count_paginations().await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(count_paginations().await, paginations, "the empty room is paginated endlessly");

        assert_matches!(
            room_latest_events.read().await.for_room().get().await,
            LatestEventValue::None
        );
    }

    /// The stored chunks read past the in-memory ones are capped.
    #[async_test]
    async fn test_rfind_map_event_until_gap_by_reads_at_most_max_stored_chunks() {
        let room_id = room_id!("!r0");
        let f = EventFactory::new().room(room_id).sender(user_id!("@bob:example.org"));

        // Chunks: [$0 (candidate)] [$1] [$2], only the last one is in memory.
        let event_cache_store = MemoryStore::new();
        let mut updates = Vec::new();
        for (i, event_id) in
            [event_id!("$0"), event_id!("$1"), event_id!("$2")].into_iter().enumerate()
        {
            let chunk = ChunkIdentifier::new(i as u64);
            updates.push(Update::NewItemsChunk {
                previous: i.checked_sub(1).map(|p| ChunkIdentifier::new(p as u64)),
                new: chunk,
                next: None,
            });
            updates.push(Update::PushItems {
                at: Position::new(chunk, 0),
                items: vec![f.text_msg("hello").event_id(event_id).into_event()],
            });
        }
        event_cache_store
            .handle_linked_chunk_updates(LinkedChunkId::Room(room_id), updates)
            .await
            .unwrap();

        let server = MatrixMockServer::new().await;
        let client = client_with_store(&server, event_cache_store).await;
        client.base_client().get_or_create_room(room_id, RoomState::Joined);
        let (room_event_cache, _drop_handles) =
            client.event_cache().unwrap().room(room_id).await.unwrap();

        let is_candidate =
            |event: &Event| (event.event_id() == Some(event_id!("$0"))).then_some(());

        for (max_stored_chunks, expected_found) in [(0, false), (1, false), (2, true)] {
            let outcome = room_event_cache
                .rfind_map_event_until_gap_by(max_stored_chunks, is_candidate)
                .await
                .unwrap();

            if expected_found {
                assert_matches!(outcome, RFindMapOutcome::Found(()));
            } else {
                assert_matches!(outcome, RFindMapOutcome::ReachedLimit);
            }
        }
    }

    /// A candidate in a stored chunk that's not in memory, as after a shrink,
    /// is used as is: no backfill, which would otherwise be unloaded by the
    /// next shrink and requested again, endlessly.
    #[async_test]
    async fn test_update_with_event_cache_uses_a_stored_candidate_without_backfilling() {
        let room_id = room_id!("!r0");
        let f = EventFactory::new().room(room_id).sender(user_id!("@bob:example.org"));

        // A candidate in the older chunk, and only a reaction in the last one.
        let server = MatrixMockServer::new().await;
        let client = client_with_two_chunks(
            &server,
            room_id,
            vec![f.text_msg("hello").event_id(event_id!("$1")).into_event()],
            vec![f.reaction(event_id!("$1"), "+1").event_id(event_id!("$2")).into_event()],
        )
        .await;

        let event_cache = client.event_cache().unwrap();
        let (_room_event_cache, _drop_handles) = event_cache.room(room_id).await.unwrap();

        let weak_room = WeakRoom::new(client.downgrade(), room_id.to_owned());
        let room_latest_events = RoomLatestEvents::new(weak_room, event_cache);

        let mut updates = event_cache.subscribe_to_room_generic_updates();
        room_latest_events.write().await.update_with_event_cache().await;

        assert!(
            timeout(Duration::from_millis(100), updates.recv()).await.is_err(),
            "the latest event was backfilled despite a stored candidate"
        );
        assert_eq!(
            room_latest_events.read().await.for_room().get().await.event_id().as_deref(),
            Some(event_id!("$1"))
        );
    }

    /// A newer event brought by a pagination into an older chunk becomes the
    /// latest event, even if the room shrank before it was computed.
    #[async_test]
    async fn test_update_with_event_cache_finds_a_paginated_event_after_a_shrink() {
        let room_id = room_id!("!r0");
        let f = EventFactory::new().room(room_id).sender(user_id!("@bob:example.org"));

        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;

        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room_id)
                    .add_timeline_event(f.text_msg("hello").event_id(event_id!("$1"))),
            )
            .await;

        let event_cache = client.event_cache().unwrap();
        let (room_event_cache, _drop_handles) = event_cache.room(room_id).await.unwrap();
        let (_, subscriber) = room_event_cache.subscribe().await.unwrap();

        let weak_room = WeakRoom::new(client.downgrade(), room_id.to_owned());
        let room_latest_events = RoomLatestEvents::new(weak_room, event_cache);
        room_latest_events.write().await.update_with_event_cache().await;

        // A limited sync: a gap, then only a reaction. `$X`, newer than `$1`,
        // is in the gap.
        server
            .mock_room_messages()
            .match_from("gap")
            .ok(RoomMessagesResponseTemplate::default()
                .events(vec![f.text_msg("sent while away").event_id(event_id!("$X"))]))
            .mount()
            .await;
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room_id)
                    .set_timeline_limited()
                    .set_timeline_prev_batch("gap")
                    .add_timeline_event(
                        f.reaction(event_id!("$1"), "+1").event_id(event_id!("$r")),
                    ),
            )
            .await;

        // A pagination fills the gap, then the room shrinks before the latest
        // event gets computed.
        room_event_cache.pagination().run_backwards_once(30).await.unwrap();
        drop(subscriber);
        wait_until_unloaded(&room_event_cache, event_id!("$X")).await;

        room_latest_events.write().await.update_with_event_cache().await;

        assert_eq!(
            room_latest_events.read().await.for_room().get().await.event_id().as_deref(),
            Some(event_id!("$X")),
            "the paginated event didn't become the latest event"
        );
    }

    /// An edit of an event that's not in memory anymore still edits the latest
    /// event, without a backfill.
    #[async_test]
    async fn test_update_with_event_cache_applies_an_edit_of_an_unloaded_event() {
        let room_id = room_id!("!r0");
        let f = EventFactory::new().room(room_id).sender(user_id!("@bob:example.org"));

        // The original in the older chunk, and only its edit in the last one.
        let server = MatrixMockServer::new().await;
        let client = client_with_two_chunks(
            &server,
            room_id,
            vec![f.text_msg("hello").event_id(event_id!("$1")).into_event()],
            vec![
                f.text_msg("* hello edited")
                    .edit(
                        event_id!("$1"),
                        RoomMessageEventContent::text_plain("hello edited").into(),
                    )
                    .event_id(event_id!("$edit"))
                    .into_event(),
            ],
        )
        .await;

        let weak_room = WeakRoom::new(client.downgrade(), room_id.to_owned());
        let room_latest_events = RoomLatestEvents::new(weak_room, client.event_cache().unwrap());
        room_latest_events.write().await.update_with_event_cache().await;

        assert_eq!(
            room_latest_events.read().await.for_room().get().await.event_id().as_deref(),
            Some(event_id!("$edit")),
            "the edit didn't become the latest event"
        );
    }

    /// A left room isn't back-paginated for a latest-event candidate.
    #[async_test]
    async fn test_update_with_event_cache_skips_backfill_for_left_room() {
        let room_id = room_id!("!r0");

        let server = MatrixMockServer::new().await;
        let client = client_with_a_gap(&server, room_id).await;

        client.base_client().get_or_create_room(room_id, RoomState::Left);

        server
            .mock_room_messages()
            .ok(RoomMessagesResponseTemplate::default())
            .never()
            .mount()
            .await;

        let weak_room = WeakRoom::new(client.downgrade(), room_id.to_owned());
        let room_latest_events = RoomLatestEvents::new(weak_room, client.event_cache().unwrap());

        let mut updates = client.event_cache().unwrap().subscribe_to_room_generic_updates();

        room_latest_events.write().await.update_with_event_cache().await;

        // Nothing is enqueued, so no events get loaded.
        assert!(timeout(Duration::from_millis(100), updates.recv()).await.is_err());
    }
}
