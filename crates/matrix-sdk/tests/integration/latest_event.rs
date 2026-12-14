// Modified by the Spiral authors, 2026: tests that a cache clear after an
// ignored user list change keeps or recomputes the latest events.

use std::time::Duration;

use assert_matches::assert_matches;
use matrix_sdk::{
    Client,
    cross_process_lock::CrossProcessLockConfig,
    latest_events::LatestEventValue,
    linked_chunk::{ChunkIdentifier, LinkedChunkId, Position, Update},
    store::StoreConfig,
    test_utils::mocks::{MatrixMockServer, RoomMessagesResponseTemplate},
};
use matrix_sdk_base::event_cache::store::{EventCacheStore, MemoryStore};
use matrix_sdk_test::{TestRoom, User, async_test, event_factory::EventFactory};
use ruma::{EventId, event_id};
use stream_assert::assert_pending;
use tokio::{task::yield_now, time::timeout};

/// A client with automatic back-pagination, whose default room holds a message
/// from Alice, then a message from Bob.
async fn client_with_alice_then_bob(
    server: &MatrixMockServer,
    event_alice: &EventId,
    event_bob: &EventId,
) -> Client {
    let room_id = TestRoom::Default;
    let event_factory = EventFactory::new().default_room();

    let event_cache_store = MemoryStore::new();
    event_cache_store
        .handle_linked_chunk_updates(
            LinkedChunkId::Room(room_id.into()),
            vec![
                Update::NewItemsChunk { previous: None, new: ChunkIdentifier::new(0), next: None },
                Update::PushItems {
                    at: Position::new(ChunkIdentifier::new(0), 0),
                    items: vec![
                        event_factory
                            .text_msg("A")
                            .sender(User::Alice)
                            .event_id(event_alice)
                            .into(),
                        event_factory.text_msg("B").sender(User::Bob).event_id(event_bob).into(),
                    ],
                },
            ],
        )
        .await
        .unwrap();

    server
        .client_builder()
        .on_builder(move |builder| {
            builder.with_enable_automatic_back_pagination(true).store_config(
                StoreConfig::new(CrossProcessLockConfig::MultiProcess {
                    holder_name: "foo".to_owned(),
                })
                .event_cache_store(event_cache_store),
            )
        })
        .build()
        .await
}

#[async_test]
async fn test_latest_event_is_recomputed_when_a_user_is_ignored() {
    let room_id = TestRoom::Default;
    let bob = User::Bob;
    let event_alice = event_id!("$ev0");
    let event_bob = event_id!("$ev1");
    let event_factory = EventFactory::new().default_room();

    let server = MatrixMockServer::new().await;
    let client = client_with_alice_then_bob(&server, event_alice, event_bob).await;

    // Create the room.
    let _room = server.sync_default_joined_room(&client).await;

    // Listen to the latest event to get updates.
    let mut latest_event_stream = client
        .latest_events()
        .await
        .unwrap()
        .listen_and_subscribe_to_room(room_id.into())
        .await
        .unwrap()
        .unwrap();

    // In some configurations, this makes the test non-flaky.
    yield_now().await;

    // The latest event is the one from Bob.
    assert_matches!(
        latest_event_stream.next_now().await,
        LatestEventValue::Remote(event) => {
            assert_eq!(event.event_id(), Some(event_bob));
        }
    );

    // Once Bob is ignored, the server leaves his events out. It answers slowly
    // enough for the erased value to be observed before the recomputed one.
    server
        .mock_room_messages()
        .with_delay(Duration::from_millis(300))
        .ok(RoomMessagesResponseTemplate::default()
            .events(vec![event_factory.text_msg("A").sender(User::Alice).event_id(event_alice)]))
        .mock_once()
        .mount()
        .await;

    // Let's ignore Bob now.
    server
        .mock_sync()
        .ok_and_run(&client, |sync_builder| {
            sync_builder.add_global_account_data(event_factory.ignored_user_list([bob.into()]));
        })
        .await;

    // The room has been cleared: Bob's event, the latest one, isn't shown
    // anymore.
    assert_matches!(latest_event_stream.next().await, Some(LatestEventValue::None));

    // The room is back-paginated, and the latest event is recomputed to the
    // newest event that isn't Bob's.
    assert_matches!(
        timeout(Duration::from_secs(10), latest_event_stream.next()).await,
        Ok(Some(LatestEventValue::Remote(event))) => {
            assert_eq!(event.event_id(), Some(event_alice));
        }
    );
}

#[async_test]
async fn test_latest_event_is_kept_until_recomputed_when_another_user_is_ignored() {
    let room_id = TestRoom::Default;
    let event_alice = event_id!("$ev0");
    let event_bob = event_id!("$ev1");
    let event_factory = EventFactory::new().default_room();

    let server = MatrixMockServer::new().await;
    let client = client_with_alice_then_bob(&server, event_alice, event_bob).await;

    // Create the room.
    let room = server.sync_default_joined_room(&client).await;

    // Listen to the latest event to get updates.
    let mut latest_event_stream = client
        .latest_events()
        .await
        .unwrap()
        .listen_and_subscribe_to_room(room_id.into())
        .await
        .unwrap()
        .unwrap();

    // In some configurations, this makes the test non-flaky.
    yield_now().await;

    // The latest event is the one from Bob.
    assert_matches!(
        latest_event_stream.next_now().await,
        LatestEventValue::Remote(event) => {
            assert_eq!(event.event_id(), Some(event_bob));
        }
    );

    // Carol has sent nothing: the server returns the room as it was.
    server
        .mock_room_messages()
        .ok(RoomMessagesResponseTemplate::default().events(vec![
            event_factory.text_msg("B").sender(User::Bob).event_id(event_bob),
            event_factory.text_msg("A").sender(User::Alice).event_id(event_alice),
        ]))
        .mock_once()
        .mount()
        .await;

    // Let's ignore Carol.
    server
        .mock_sync()
        .ok_and_run(&client, |sync_builder| {
            sync_builder
                .add_global_account_data(event_factory.ignored_user_list([User::Carol.into()]));
        })
        .await;

    // Wait for the back-pagination to refill the cleared room.
    let (room_event_cache, _drop_handles) =
        client.event_cache().unwrap().room(room_id.into()).await.unwrap();
    timeout(Duration::from_secs(10), async {
        loop {
            let paginated = server
                .server()
                .received_requests()
                .await
                .unwrap_or_default()
                .iter()
                .any(|request| request.url.path().ends_with("/messages"));

            if paginated && !room_event_cache.events().await.unwrap().is_empty() {
                break;
            }

            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the cleared room should have been back-paginated");

    // Let the latest event be recomputed from the refilled room.
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Bob's event has never been erased, neither while the room was being
    // refilled, nor once the latest event has been recomputed.
    assert_pending!(latest_event_stream);
    assert_matches!(
        latest_event_stream.next_now().await,
        LatestEventValue::Remote(event) => {
            assert_eq!(event.event_id(), Some(event_bob));
        }
    );
    assert_eq!(room.latest_event().event_id().as_deref(), Some(event_bob));
}
