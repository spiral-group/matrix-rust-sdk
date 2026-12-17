// Copyright 2026 the Spiral authors.
//
// SPDX-License-Identifier: Apache-2.0
//
// The rule of `spiral_app_state::clear_action_counts` where `spiral_apps.rs`
// hands a post's events to the apps: the live feed, the relations read and the
// notifications; and of `post_opening`, for a post in a timeline.
// Encrypted events here are real ones: Alice's device encrypts, Bob's decrypts.

use std::{
    sync::{Arc, Condvar, Mutex},
    time::Duration,
};

use matrix_sdk::{
    Client, EncryptionState, Room as SdkRoom,
    ruma::{
        EventId, device_id,
        events::{
            AnySyncStateEvent, AnySyncTimelineEvent, AnyTimelineEvent, AnyToDeviceEvent,
            room::message::RoomMessageEventContent,
        },
        room_id,
        serde::Raw,
        user_id,
    },
    test_utils::{
        client::MockClientBuilder,
        mocks::{
            MatrixMockServer, RoomContextResponseTemplate, RoomMessagesResponseTemplate,
            RoomRelationsResponseTemplate,
        },
    },
};
use matrix_sdk_base::deserialized_responses::TimelineEvent;
use matrix_sdk_common::cross_process_lock::CrossProcessLockConfig;
use matrix_sdk_test::{JoinedRoomBuilder, event_factory::EventFactory};
use matrix_sdk_ui::{
    notification_client as sdk,
    timeline::{EventTimelineItem, TimelineReadReceiptTracking},
};
use serde_json::{Value, json};
use spiral_app_state::{ENCRYPTED_EVENT_TYPE, EVENT_TYPE};
use wiremock::{
    Mock, ResponseTemplate,
    matchers::{method, path, path_regex},
};

use super::{
    SpiralEventListener, SpiralObservedEvent, SpiralPostOpening, checked_push, known_encryption,
    read_with_relations, spiral_post_opening,
};
use crate::{
    client::{Client as AppClient, NotificationProcessSetup},
    notification::{
        BatchNotificationResult, NotificationClient, NotificationItemsRequest, NotificationStatus,
    },
    room::Room,
    task_handle::TaskHandle,
    timeline::{
        LazyTimelineItemProvider, Timeline,
        configuration::{DateDividerMode, TimelineConfiguration, TimelineFilter, TimelineFocus},
    },
};

/// A type the rule doesn't speak of: it arrives whatever the room, after
/// everything that was synced before it.
const OTHER_TYPE: &str = "com.example.after";
const ALICE: &str = "@alice:example.org";
const ROOM: &str = "!game:example.org";

const SOON: Duration = Duration::from_secs(5);

/// What a listener was told, and a gate that can hold it inside a call.
#[derive(Default)]
struct Told {
    events: Mutex<Vec<SpiralObservedEvent>>,
    is_held: Mutex<bool>,
    released: Condvar,
}

impl Told {
    fn all(&self) -> Vec<SpiralObservedEvent> {
        self.events.lock().unwrap().clone()
    }

    /// The IDs told of, in order, less the copies of one told of before.
    fn ids(&self) -> Vec<String> {
        let mut ids = Vec::new();
        for event in self.all() {
            if !ids.contains(&event.event_id) {
                ids.push(event.event_id);
            }
        }
        ids
    }

    async fn until(&self, wanted: impl Fn(&SpiralObservedEvent) -> bool) -> SpiralObservedEvent {
        tokio::time::timeout(SOON, async {
            loop {
                if let Some(event) = self.all().into_iter().rfind(|event| wanted(event)) {
                    return event;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("not told of the event; told of {:?}", self.ids()))
    }

    fn hold(&self, is_held: bool) {
        *self.is_held.lock().unwrap() = is_held;
        self.released.notify_all();
    }
}

struct Listener(Arc<Told>);

impl SpiralEventListener for Listener {
    fn on_events(&self, events: Vec<SpiralObservedEvent>) {
        self.0.events.lock().unwrap().extend(events);
        let _held =
            self.0.released.wait_while(self.0.is_held.lock().unwrap(), |held| *held).unwrap();
    }
}

async fn listen(room: &SdkRoom) -> (Arc<Told>, Arc<TaskHandle>) {
    let told = Arc::new(Told::default());
    let observer = Room::new(room.clone(), None).spiral_event_observer().await.unwrap();
    let types = [EVENT_TYPE, ENCRYPTED_EVENT_TYPE, OTHER_TYPE].map(ToOwned::to_owned).to_vec();
    let handle = observer.subscribe(types, Box::new(Listener(told.clone()))).await.unwrap();
    (told, handle)
}

fn event(event_type: &str, event_id: &str, content: &Value) -> Value {
    json!({
        "type": event_type,
        "event_id": event_id,
        "sender": ALICE,
        "origin_server_ts": 1_700_000_000_000u64,
        "content": content
    })
}

fn move_content() -> Value {
    json!({
        "m.relates_to": { "rel_type": "m.reference", "event_id": "$post" },
        "m.mentions": { "user_ids": ["@example:localhost", "@bob:example.org"] },
        "seq": 1,
        "op": { "set": { "path": "votes.alice", "value": "a" } }
    })
}

/// An action in the clear: what a server can write with Alice's name on it.
fn clear_move(event_id: &str) -> Value {
    event(EVENT_TYPE, event_id, &move_content())
}

fn encryption_state() -> Value {
    let mut state =
        event("m.room.encryption", "$encryption", &json!({ "algorithm": "m.megolm.v1.aes-sha2" }));
    state["state_key"] = "".into();
    state
}

fn after(event_id: &str) -> Value {
    event(OTHER_TYPE, event_id, &json!({}))
}

fn redaction_of(event_id: &str) -> Value {
    let mut redaction = event("m.room.redaction", "$redaction", &json!({ "redacts": event_id }));
    redaction["redacts"] = event_id.into();
    redaction
}

fn raw<T>(event: &Value) -> Raw<T> {
    Raw::new(event).unwrap().cast_unchecked()
}

async fn sync(server: &MatrixMockServer, client: &Client, events: &[Value]) {
    let room =
        events.iter().fold(JoinedRoomBuilder::new(room_id!("!game:example.org")), |room, e| {
            room.add_timeline_event(raw::<AnySyncTimelineEvent>(e))
        });
    server.sync_room(client, room).await;
}

/// A joined room whose encryption this device knows as `encryption`.
async fn room_of(
    server: &MatrixMockServer,
    client: &Client,
    encryption: EncryptionState,
) -> SdkRoom {
    let room_id = room_id!("!game:example.org");
    let mut joined = JoinedRoomBuilder::new(room_id);
    if encryption.is_encrypted() {
        let factory = EventFactory::new().room(room_id).sender(user_id!("@alice:example.org"));
        joined = joined.add_state_event(factory.room_encryption());
    }
    let room = server.sync_room(client, joined).await;
    if matches!(encryption, EncryptionState::NotEncrypted) {
        let _plain = server.mock_room_state_encryption().plain().mount_as_scoped().await;
        room.request_encryption_state().await.unwrap();
    }
    assert_eq!(format!("{:?}", room.encryption_state()), format!("{encryption:?}"));
    room
}

async fn client_in(encryption: EncryptionState) -> (MatrixMockServer, Client, SdkRoom) {
    let server = MatrixMockServer::new().await;
    let client = one_process(server.client_builder()).build().await;
    let room = room_of(&server, &client, encryption).await;
    (server, client, room)
}

/// The app's `Client` wants a session delegate under the multi-process lock
/// the mock builder takes by default.
fn one_process(builder: MockClientBuilder) -> MockClientBuilder {
    builder.on_builder(|builder| {
        builder.cross_process_store_config(CrossProcessLockConfig::SingleProcess)
    })
}

/// A client on `stores`, as one process of the app opens them.
async fn process_on(server: &MatrixMockServer, stores: &std::path::Path) -> Client {
    one_process(server.client_builder())
        .on_builder(|builder| builder.sqlite_store(stores, None))
        .build()
        .await
}

/// Alice and Bob in an encrypted room, each knowing the other's device;
/// Bob's stores are in `bobs_stores`.
pub(crate) async fn alice_and_bob(
    bobs_stores: &std::path::Path,
) -> (MatrixMockServer, SdkRoom, Client, SdkRoom) {
    let server = MatrixMockServer::new().await;
    server.mock_crypto_endpoints_preset().await;
    let alice = server
        .client_builder_for_crypto_end_to_end(user_id!("@alice:example.org"), device_id!("ALICE"))
        .build()
        .await;
    let bob = bobs_client(&server, bobs_stores).await;
    server.exchange_e2ee_identities(&alice, &bob).await;
    let alices_room = room_of(&server, &alice, EncryptionState::Encrypted).await;
    let bobs_room = room_of(&server, &bob, EncryptionState::Encrypted).await;
    let members = EventFactory::new().room(room_id!("!game:example.org"));
    server
        .mock_get_members()
        .ok(vec![
            members.member(user_id!("@alice:example.org")).into_raw(),
            members.member(user_id!("@bob:example.org")).into_raw(),
        ])
        .mount()
        .await;
    (server, alices_room, bob, bobs_room)
}

async fn bobs_client(server: &MatrixMockServer, stores: &std::path::Path) -> Client {
    let bob = user_id!("@bob:example.org");
    one_process(server.client_builder_for_crypto_end_to_end(bob, device_id!("BOB")))
        .on_builder(|builder| builder.sqlite_store(stores, None))
        .build()
        .await
}

/// Alice's move as her device encrypts it, and the key it can be read with.
async fn encrypted_move(
    server: &MatrixMockServer,
    alices_room: &SdkRoom,
    event_id: &str,
) -> (Value, Raw<AnyToDeviceEvent>) {
    sent_encrypted(server, alices_room, event_id, EVENT_TYPE, move_content()).await
}

/// An event as Alice's device encrypts it, and the key it can be read with:
/// her first, as later ones are sent under the same key.
pub(crate) async fn sent_encrypted(
    server: &MatrixMockServer,
    alices_room: &SdkRoom,
    event_id: &str,
    event_type: &str,
    content: Value,
) -> (Value, Raw<AnyToDeviceEvent>) {
    let alice = user_id!("@alice:example.org");
    let (_key_guard, key) = server.mock_capture_put_to_device(alice).await;
    let sent = sent_encrypted_again(server, alices_room, event_id, event_type, content).await;
    (sent, key.await.deserialize_as_unchecked::<Raw<AnyToDeviceEvent>>().unwrap())
}

/// An event as Alice's device encrypts it, under a key already sent.
pub(crate) async fn sent_encrypted_again(
    server: &MatrixMockServer,
    alices_room: &SdkRoom,
    event_id: &str,
    event_type: &str,
    content: Value,
) -> Value {
    let event_id = EventId::parse(event_id).unwrap();
    let (sent, mock) =
        server.mock_room_send().ok_with_capture(&event_id, user_id!("@alice:example.org"));
    let _send_guard = mock.mock_once().mount_as_scoped().await;

    alices_room.send_raw(event_type, content).await.unwrap();

    let sent = sent.await.unwrap().deserialize_as_unchecked::<Value>().unwrap();
    assert_eq!(sent["type"], ENCRYPTED_EVENT_TYPE);
    sent
}

async fn sync_key(server: &MatrixMockServer, client: &Client, key: Raw<AnyToDeviceEvent>) {
    server
        .mock_sync()
        .ok_and_run(client, |builder| {
            builder.add_to_device_event(key.deserialize_as_unchecked().unwrap());
        })
        .await;
}

#[tokio::test]
async fn the_feed_drops_a_clear_action_in_an_encrypted_room() {
    let (server, client, room) = client_in(EncryptionState::Encrypted).await;
    // One the cache holds before anyone listens, and one that comes live.
    sync(&server, &client, &[clear_move("$early"), after("$after1")]).await;
    let (told, _handle) = listen(&room).await;
    sync(&server, &client, &[clear_move("$live"), after("$after2")]).await;

    told.until(|event| event.event_id == "$after2").await;
    assert_eq!(told.ids(), ["$after1", "$after2"]);
}

/// Already redacted changes nothing: it would explain away a number the
/// server itself withholds.
#[tokio::test]
async fn the_feed_drops_a_clear_action_that_comes_redacted() {
    let (server, client, room) = client_in(EncryptionState::Encrypted).await;
    let (told, _handle) = listen(&room).await;
    let mut redacted = clear_move("$forged");
    redacted["content"] = json!({});
    redacted["unsigned"] = json!({ "redacted_because": redaction_of("$forged") });
    sync(&server, &client, &[redacted, after("$after")]).await;

    told.until(|event| event.event_id == "$after").await;
    assert_eq!(told.ids(), ["$after"]);
}

/// The channel under the feed holds 32 updates: past that, the feed reads the
/// cache again, by the same rule.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_feed_drops_a_clear_action_in_an_encrypted_room_after_a_lag() {
    let (server, client, room) = client_in(EncryptionState::Encrypted).await;
    let (told, _handle) = listen(&room).await;
    told.hold(true);
    sync(&server, &client, &[after("$first")]).await;
    told.until(|event| event.event_id == "$first").await;
    sync(&server, &client, &[clear_move("$forged")]).await;
    for number in 0..40 {
        sync(&server, &client, &[after(&format!("$after{number}"))]).await;
    }
    told.hold(false);

    told.until(|event| event.event_id == "$after39").await;
    let ids = told.ids();
    assert_eq!(ids.len(), 41, "everything else arrives: {ids:?}");
    assert!(!ids.contains(&"$forged".to_owned()));
    assert!(told.all().len() > 41, "the cache was read again");
}

#[tokio::test]
async fn the_feed_keeps_a_clear_action_in_a_clear_room() {
    let (server, client, room) = client_in(EncryptionState::NotEncrypted).await;
    sync(&server, &client, &[clear_move("$early")]).await;
    let (told, _handle) = listen(&room).await;
    let mut redacted = clear_move("$redacted");
    redacted["content"] = json!({});
    redacted["unsigned"] = json!({ "redacted_because": redaction_of("$redacted") });
    sync(&server, &client, &[clear_move("$live"), redacted]).await;

    told.until(|event| event.event_id == "$redacted").await;
    assert_eq!(told.ids(), ["$early", "$live", "$redacted"]);
}

/// The room's encryption isn't known and the server doesn't answer: the
/// subscription stands and gives everything else; the action held back comes
/// once the room turns out to be clear.
#[tokio::test]
async fn the_feed_holds_a_clear_action_back_until_the_room_is_known() {
    let (server, client, room) = client_in(EncryptionState::Unknown).await;
    sync(&server, &client, &[clear_move("$early"), after("$after1")]).await;
    let (told, _handle) = listen(&room).await;
    sync(&server, &client, &[after("$after2")]).await;
    told.until(|event| event.event_id == "$after2").await;
    assert_eq!(told.ids(), ["$after1", "$after2"]);

    server.mock_room_state_encryption().plain().mount().await;
    sync(&server, &client, &[after("$after3")]).await;
    told.until(|event| event.event_id == "$early").await;
}

/// Nothing else comes in the room: the server is asked again all the same.
#[tokio::test]
async fn the_feed_asks_again_for_what_it_holds_back_in_a_quiet_room() {
    let (server, client, room) = client_in(EncryptionState::Unknown).await;
    sync(&server, &client, &[clear_move("$early"), after("$after")]).await;
    let refused = server.mock_room_state_encryption().error500().expect(1..);
    let refused = refused.mount_as_scoped().await;
    let (told, _handle) = listen(&room).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(told.ids(), ["$after"]);
    drop(refused);

    server.mock_room_state_encryption().plain().mount().await;
    told.until(|event| event.event_id == "$early").await;
}

#[tokio::test]
async fn the_feed_drops_what_it_held_back_once_the_room_is_known_encrypted() {
    let (server, client, room) = client_in(EncryptionState::Unknown).await;
    server.mock_room_state_encryption().encrypted().mount().await;
    sync(&server, &client, &[clear_move("$early"), after("$after1")]).await;
    let (told, _handle) = listen(&room).await;
    sync(&server, &client, &[after("$after2")]).await;

    told.until(|event| event.event_id == "$after2").await;
    assert!(room.encryption_state().is_encrypted());
    assert_eq!(told.ids(), ["$after1", "$after2"]);
}

/// A move sent as every client sends it counts, though its key came late.
#[tokio::test]
async fn a_late_key_still_delivers_the_action() {
    let stores = tempfile::tempdir().unwrap();
    let (server, alices_room, bob, bobs_room) = alice_and_bob(stores.path()).await;
    let (sent, key) = encrypted_move(&server, &alices_room, "$move").await;
    let (told, _handle) = listen(&bobs_room).await;

    sync(&server, &bob, &[sent]).await;
    let unread = told.until(|event| event.event_id == "$move").await;
    assert!(unread.is_utd);
    assert_eq!(unread.event_type, ENCRYPTED_EVENT_TYPE);

    sync_key(&server, &bob, key).await;
    let read = told.until(|event| event.event_type == EVENT_TYPE).await;
    assert_eq!(read.event_id, "$move");
    assert!(!read.is_utd);
}

/// A legal deletion of a move Bob read: the post still hears of it, live and
/// after the app starts again and reads it from the disk.
#[tokio::test]
async fn a_redacted_decrypted_action_still_arrives_live_and_from_the_store() {
    let stores = tempfile::tempdir().unwrap();
    let (server, alices_room, bob, bobs_room) = alice_and_bob(stores.path()).await;
    let (sent, key) = encrypted_move(&server, &alices_room, "$move").await;
    sync_key(&server, &bob, key).await;
    let (told, handle) = listen(&bobs_room).await;
    sync(&server, &bob, &[sent]).await;
    told.until(|event| event.event_type == EVENT_TYPE).await;

    sync(&server, &bob, &[redaction_of("$move")]).await;
    let is_redacted_move = |event: &SpiralObservedEvent| {
        event.event_id == "$move"
            && event.event_type == EVENT_TYPE
            && event.event_json.contains("redacted_because")
    };
    told.until(is_redacted_move).await;

    drop((handle, bobs_room, bob));
    let bob = bobs_client(&server, stores.path()).await;
    let bobs_room = bob.get_room(room_id!("!game:example.org")).expect("the room is in the store");
    assert!(bobs_room.encryption_state().is_encrypted());
    let (told, _handle) = listen(&bobs_room).await;
    told.until(is_redacted_move).await;
}

async fn serve_post(server: &MatrixMockServer, relations: &[Value]) {
    let in_room = |event: &Value| {
        let mut event = event.clone();
        event["room_id"] = "!game:example.org".into();
        event
    };
    let post = in_room(&event(
        "m.room.message",
        "$post",
        &json!({ "msgtype": "com.spiral.app", "body": "Where to?" }),
    ));
    server
        .mock_room_event()
        .expect_any_access_token()
        .ok(TimelineEvent::from_plaintext(raw(&post)))
        .mount()
        .await;
    let chunk: Vec<Raw<AnyTimelineEvent>> =
        relations.iter().map(|event| raw(&in_room(event))).collect();
    server
        .mock_room_relations()
        .expect_any_access_token()
        .ok(RoomRelationsResponseTemplate::default().events(chunk))
        .mount()
        .await;
}

async fn read_post(room: &SdkRoom) -> Result<Vec<String>, crate::error::ClientError> {
    let post = EventId::parse("$post").unwrap();
    let read = tokio::time::timeout(
        SOON,
        read_with_relations(room, &post, None, Duration::from_millis(500)),
    )
    .await
    .expect("the read ends")?;
    Ok(read
        .relations_json
        .iter()
        .map(|json| serde_json::from_str::<Value>(json).unwrap()["event_id"].to_string())
        .collect())
}

/// The forged move is left out, the real one, decrypted, is not.
#[tokio::test]
async fn a_relations_read_drops_a_clear_action() {
    let stores = tempfile::tempdir().unwrap();
    let (server, alices_room, bob, bobs_room) = alice_and_bob(stores.path()).await;
    let (sent, key) = encrypted_move(&server, &alices_room, "$move").await;
    sync_key(&server, &bob, key).await;
    serve_post(&server, &[clear_move("$forged"), sent, after("$other")]).await;

    assert_eq!(read_post(&bobs_room).await.unwrap(), [r#""$move""#, r#""$other""#]);
}

#[tokio::test]
async fn a_relations_read_keeps_a_clear_action_in_a_clear_room() {
    let (server, _client, room) = client_in(EncryptionState::NotEncrypted).await;
    serve_post(&server, &[clear_move("$m1"), clear_move("$m2")]).await;
    assert_eq!(read_post(&room).await.unwrap(), [r#""$m1""#, r#""$m2""#]);
}

/// The state is asked for when the read needs it, and known after.
#[tokio::test]
async fn a_relations_read_learns_the_rooms_encryption() {
    let (server, _client, room) = client_in(EncryptionState::Unknown).await;
    server.mock_room_state_encryption().plain().mount().await;
    serve_post(&server, &[clear_move("$m1")]).await;
    assert_eq!(read_post(&room).await.unwrap(), [r#""$m1""#]);
}

/// No answer about the room is no answer about the post: the read fails, at
/// its bound when the server says nothing, so the app shows its failed read
/// rather than «nobody moved» or a spinner for ever.
#[tokio::test]
async fn a_relations_read_fails_when_the_rooms_encryption_cannot_be_read() {
    let (server, _client, room) = client_in(EncryptionState::Unknown).await;
    serve_post(&server, &[clear_move("$m1")]).await;
    {
        let _refused = server.mock_room_state_encryption().error500().mount_as_scoped().await;
        read_post(&room).await.unwrap_err();
    }
    let _silent = server
        .mock_room_state_encryption()
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(60)))
        .mount_as_scoped()
        .await;
    read_post(&room).await.unwrap_err();
    assert!(known_encryption(&room, Duration::from_millis(50)).await.is_err());
}

/// One that reads as an action here is refused like any other, and the one
/// that doesn't is an action to no reader either.
#[tokio::test]
async fn a_relations_read_gives_no_action_that_names_its_type_twice() {
    let twice = |first: &str, second: &str, event_id: &str| {
        let event = clear_move(event_id).to_string();
        let once = format!(r#""type":"{EVENT_TYPE}""#);
        assert_eq!(event.matches(&once).count(), 1);
        event.replace(&once, &format!(r#""type":"{first}","type":"{second}""#))
    };
    let chunk = [
        clear_move("$once").to_string(),
        twice(OTHER_TYPE, EVENT_TYPE, "$last"),
        twice(EVENT_TYPE, OTHER_TYPE, "$first"),
        twice(EVENT_TYPE, EVENT_TYPE, "$both"),
    ];
    let (all, ids_in_encrypted) = (["$once", "$last", "$first", "$both"], ["$first"]);
    for (encryption, ids, actions) in [
        (EncryptionState::Encrypted, &ids_in_encrypted[..], &[][..]),
        (EncryptionState::NotEncrypted, &all[..], &["$once"][..]),
    ] {
        let (server, _client, room) = client_in(encryption).await;
        // As bytes: no JSON value keeps a member twice.
        let body = format!(r#"{{"chunk":[{}]}}"#, chunk.join(","));
        Mock::given(method("GET"))
            .and(path_regex("/relations/"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(body, "application/json"))
            .with_priority(1)
            .mount(server.server())
            .await;
        serve_post(&server, &[]).await;

        let post = EventId::parse("$post").unwrap();
        let read = read_with_relations(&room, &post, None, SOON).await.unwrap().relations_json;
        let read_ids: Vec<_> = read
            .iter()
            .map(|json| serde_json::from_str::<Value>(json).unwrap()["event_id"].clone())
            .collect();
        assert_eq!(read_ids, ids);
        let read: Vec<_> = read
            .iter()
            .filter_map(|json| spiral_app_state::parse_action(json, "$post"))
            .map(|action| action.event_id().to_owned())
            .collect();
        assert_eq!(read, actions);
    }
}

/// Nothing is asked, so nothing can fail, for a post with no clear action.
#[tokio::test]
async fn a_relations_read_with_no_clear_action_asks_nothing() {
    let (server, _client, room) = client_in(EncryptionState::Unknown).await;
    serve_post(&server, &[after("$other")]).await;
    assert_eq!(read_post(&room).await.unwrap(), [r#""$other""#]);
}

/// The notification client an app makes on `client`.
async fn app_notifications(client: &Client) -> Arc<NotificationClient> {
    let app = AppClient::new(client.clone(), None, None, None).await.unwrap();
    Arc::new(app).notification_client(NotificationProcessSetup::MultipleProcesses).await.unwrap()
}

/// A request as an app writes it: its fields are closed to this module.
fn request(room_id: &str, event_id: &str) -> NotificationItemsRequest {
    let mut written = Vec::new();
    <String as uniffi::Lower<crate::UniFfiTag>>::write(room_id.to_owned(), &mut written);
    let event_ids = vec![event_id.to_owned()];
    <Vec<String> as uniffi::Lower<crate::UniFfiTag>>::write(event_ids, &mut written);
    <NotificationItemsRequest as uniffi::Lift<crate::UniFfiTag>>::try_read(&mut &written[..])
        .unwrap()
}

/// Every sliding sync finds `found` in `room_id`, whose state it gives as
/// `state`, and the key `late` with the encryption sync the notification client
/// runs for an event it can't read. Without the encryption event in `state`,
/// the room passes for a clear one: the server left it out, or lied.
async fn serve_sync(
    server: &MatrixMockServer,
    room_id: &str,
    state: &[Value],
    found: &[&Value],
    late: Option<Raw<AnyToDeviceEvent>>,
) -> wiremock::MockGuard {
    let found = json!({
        "pos": "1",
        "rooms": { room_id: { "initial": true, "required_state": state, "timeline": found } }
    });
    let keys = json!({
        "pos": "1",
        "extensions": { "to_device": { "next_batch": "1", "events": Vec::from_iter(late) } }
    });
    let answer = move |request: &wiremock::Request| {
        let asked: Value = request.body_json().unwrap();
        let is_for_keys = asked["conn_id"] == "encryption";
        ResponseTemplate::new(200).set_body_json(if is_for_keys { &keys } else { &found })
    };
    Mock::given(method("POST"))
        .and(path("/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"))
        .respond_with(answer)
        .mount_as_scoped(server.server())
        .await
}

/// What the app hears of a push of `event`, asked for alone and in a batch.
async fn synced_pushes(
    server: &MatrixMockServer,
    client: &Client,
    state: &[Value],
    event: &Value,
    late: Option<Raw<AnyToDeviceEvent>>,
) -> [NotificationStatus; 2] {
    let event_id = event["event_id"].as_str().unwrap();
    let notifications = app_notifications(client).await;
    let _sync = serve_sync(server, ROOM, state, &[event], late).await;
    let alone = notifications.get_notification(ROOM.to_owned(), event_id.to_owned()).await.unwrap();
    let mut batch = notifications.get_notifications(vec![request(ROOM, event_id)]).await.unwrap();
    let Some(BatchNotificationResult::Ok { status: in_batch }) = batch.remove(event_id) else {
        panic!("the batch doesn't have the event");
    };
    [alone, in_batch]
}

/// [`synced_pushes`], and what it hears when the sync doesn't find the event
/// and `/context` does, which takes a room the app knows.
async fn pushes(
    server: &MatrixMockServer,
    client: &Client,
    event: &Value,
    late: Option<Raw<AnyToDeviceEvent>>,
) -> [NotificationStatus; 3] {
    let [alone, in_batch] = synced_pushes(server, client, &[], event, late).await;

    let mut in_room = event.clone();
    in_room["room_id"] = ROOM.into();
    let _sync = serve_sync(server, ROOM, &[], &[], None).await;
    let _context = server
        .mock_room_event_context()
        .expect_any_access_token()
        .ok(RoomContextResponseTemplate::new(TimelineEvent::from_plaintext(raw(&in_room))))
        .mount_as_scoped()
        .await;
    let event_id = event["event_id"].as_str().unwrap().to_owned();
    let fetched =
        app_notifications(client).await.get_notification(ROOM.to_owned(), event_id).await.unwrap();

    [alone, in_batch, fetched]
}

fn assert_none_told(statuses: impl IntoIterator<Item = NotificationStatus>) {
    for status in statuses {
        assert!(matches!(status, NotificationStatus::EventFilteredOut));
    }
}

/// The app's own store knows better than the server's answer to a push.
#[tokio::test]
async fn a_clear_action_in_an_encrypted_room_is_filtered_out() {
    let (server, client, _room) = client_in(EncryptionState::Encrypted).await;
    server.mock_room_state_encryption().plain().mount().await;
    assert_none_told(pushes(&server, &client, &clear_move("$forged"), None).await);
}

/// The server says the room is encrypted, which the app hasn't heard yet.
#[tokio::test]
async fn a_clear_action_in_a_room_the_server_says_is_encrypted_is_filtered_out() {
    let (server, client, _room) = client_in(EncryptionState::NotEncrypted).await;
    let state = [encryption_state()];
    assert_none_told(synced_pushes(&server, &client, &state, &clear_move("$forged"), None).await);
}

/// The notification process read its rooms before the app wrote that this one
/// is encrypted.
#[tokio::test]
async fn a_clear_action_in_a_room_encrypted_since_the_process_began_is_filtered_out() {
    let stores = tempfile::tempdir().unwrap();
    let server = MatrixMockServer::new().await;
    let app = process_on(&server, stores.path()).await;
    room_of(&server, &app, EncryptionState::NotEncrypted).await;

    let process = process_on(&server, stores.path()).await;
    room_of(&server, &app, EncryptionState::Encrypted).await;
    let as_it_began = process.get_room(room_id!("!game:example.org")).unwrap();
    assert!(matches!(as_it_began.encryption_state(), EncryptionState::NotEncrypted));

    server.mock_room_state_encryption().plain().mount().await;
    assert_none_told(pushes(&server, &process, &clear_move("$forged"), None).await);
}

/// The notification process began before the app knew the room at all.
#[tokio::test]
async fn a_clear_action_in_a_room_joined_since_the_process_began_is_filtered_out() {
    let stores = tempfile::tempdir().unwrap();
    let server = MatrixMockServer::new().await;
    let process = process_on(&server, stores.path()).await;
    let app = process_on(&server, stores.path()).await;
    room_of(&server, &app, EncryptionState::Encrypted).await;
    assert!(process.get_room(room_id!("!game:example.org")).is_none());

    server.mock_room_state_encryption().plain().mount().await;
    assert_none_told(synced_pushes(&server, &process, &[], &clear_move("$forged"), None).await);
}

/// One event asked for in two rooms, as two pushes can: it must count in both.
#[tokio::test]
async fn a_clear_action_asked_for_in_a_clear_room_too_is_filtered_out() {
    let (server, client, _room) = client_in(EncryptionState::Encrypted).await;
    let clear_room = "!clear:example.org";
    let joined = JoinedRoomBuilder::new(room_id!("!clear:example.org"));
    let room = server.sync_room(&client, joined).await;
    server.mock_room_state_encryption().plain().mount().await;
    room.request_encryption_state().await.unwrap();

    let notifications = app_notifications(&client).await;
    let _sync = serve_sync(&server, clear_room, &[], &[&clear_move("$move")], None).await;
    for (rooms, is_told) in [(vec![clear_room], true), (vec![clear_room, ROOM], false)] {
        let requests = rooms.into_iter().map(|room_id| request(room_id, "$move")).collect();
        let mut batch = notifications.get_notifications(requests).await.unwrap();
        let Some(BatchNotificationResult::Ok { status }) = batch.remove("$move") else {
            panic!("the batch doesn't have the event");
        };
        assert_eq!(matches!(status, NotificationStatus::Event { .. }), is_told);
    }
}

/// A room nothing on this device knows is as the server's answer has it: the
/// state the sync brings, or the state `/context`'s room is asked for.
#[tokio::test]
async fn a_push_goes_by_the_servers_answer_only_when_the_app_does_not_know_the_room() {
    for (state, is_told) in [(vec![], true), (vec![encryption_state()], false)] {
        let (server, client, _room) = client_in(EncryptionState::Unknown).await;
        let asked = server.mock_room_state_encryption();
        if state.is_empty() { asked.plain() } else { asked.encrypted() }.mount().await;

        let event = clear_move("$move");
        for status in synced_pushes(&server, &client, &state, &event, None).await {
            assert_eq!(matches!(status, NotificationStatus::Event { .. }), is_told);
        }
        let [_, _, fetched] = pushes(&server, &client, &event, None).await;
        assert_eq!(matches!(fetched, NotificationStatus::Event { .. }), is_told);
    }
}

#[tokio::test]
async fn a_clear_action_in_a_clear_room_is_still_pushed() {
    let (server, client, _room) = client_in(EncryptionState::NotEncrypted).await;
    server.mock_room_state_encryption().plain().mount().await;
    assert_all_told(pushes(&server, &client, &clear_move("$move"), None).await);
}

/// A disk that can't be read loses no push of a room both others call clear.
#[tokio::test]
async fn a_clear_action_in_a_clear_room_is_pushed_without_the_disk() {
    let stores = tempfile::tempdir().unwrap();
    let server = MatrixMockServer::new().await;
    let client = process_on(&server, stores.path()).await;
    room_of(&server, &client, EncryptionState::NotEncrypted).await;
    server.mock_room_state_encryption().plain().mount().await;

    let room_id = room_id!("!game:example.org");
    let move_id = EventId::parse("$move").unwrap();
    let setup = sdk::NotificationProcessSetup::MultipleProcesses;
    let notifications = sdk::NotificationClient::new(client.clone(), setup).await.unwrap();
    let _sync = serve_sync(&server, ROOM, &[], &[&clear_move("$move")], None).await;
    let status = notifications.get_notification(room_id, &move_id).await.unwrap();

    client.state_store().close().await.unwrap();
    let one = matrix_sdk_base::store::RoomLoadSettings::One(room_id.to_owned());
    client.state_store().get_room_infos(&one).await.unwrap_err();
    let status = checked_push(&client, room_id, status).await;
    assert!(matches!(status, sdk::NotificationStatus::Event(..)));
}

/// Every way in tells the app of the move, decrypted.
fn assert_all_told(statuses: [NotificationStatus; 3]) {
    for (way, status) in ["the sliding sync", "a batch", "/context"].into_iter().zip(statuses) {
        let NotificationStatus::Event { item } = status else {
            panic!("{way} tells the app nothing of the move");
        };
        assert_eq!(serde_json::from_str::<Value>(&item.raw_event).unwrap()["type"], EVENT_TYPE);
    }
}

/// The key is already here, so the sliding sync itself decrypts the event.
#[tokio::test]
async fn an_encrypted_action_the_sync_decrypts_is_still_pushed() {
    let stores = tempfile::tempdir().unwrap();
    let (server, alices_room, bob, _bobs_room) = alice_and_bob(stores.path()).await;
    let state = server.mock_room_state_encryption().expect_any_access_token();
    state.encrypted().mount().await;
    let (sent, key) = encrypted_move(&server, &alices_room, "$move").await;
    sync_key(&server, &bob, key).await;
    assert_all_told(pushes(&server, &bob, &sent, None).await);
}

/// The key comes after the event: the notification client decrypts it.
#[tokio::test]
async fn an_encrypted_action_the_client_decrypts_itself_is_still_pushed() {
    let stores = tempfile::tempdir().unwrap();
    let (server, alices_room, bob, _bobs_room) = alice_and_bob(stores.path()).await;
    let state = server.mock_room_state_encryption().expect_any_access_token();
    state.encrypted().mount().await;
    let (sent, key) = encrypted_move(&server, &alices_room, "$move").await;
    assert_all_told(pushes(&server, &bob, &sent, Some(key)).await);
}

// Whether a post opens: the timeline's fact, and the room's encryption now.

async fn timeline_of(room: &SdkRoom) -> Arc<Timeline> {
    Room::new(room.clone(), None)
        .timeline_with_configuration(TimelineConfiguration {
            focus: TimelineFocus::Live { hide_threaded_events: false },
            filter: TimelineFilter::All,
            internal_id_prefix: None,
            date_divider_mode: DateDividerMode::Daily,
            track_read_receipts: TimelineReadReceiptTracking::Disabled,
            report_utds: false,
        })
        .await
        .unwrap()
}

/// The one item of the timeline `wanted` is said of, once it is there.
async fn row(
    timeline: &Timeline,
    wanted: impl Fn(&EventTimelineItem) -> bool,
) -> EventTimelineItem {
    tokio::time::timeout(SOON, async {
        loop {
            let items = timeline.inner.items().await;
            if let Some(item) =
                items.iter().filter_map(|item| item.as_event()).find(|item| wanted(item))
            {
                return item.clone();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the row is there")
}

fn has_id(event_id: &str) -> impl Fn(&EventTimelineItem) -> bool {
    move |item| item.event_id().is_some_and(|id| id == event_id)
}

fn body(item: &EventTimelineItem) -> Option<&str> {
    item.content().as_message().map(|message| message.body())
}

/// What both apps ask of a post's card.
fn opening(item: &EventTimelineItem, room: &SdkRoom) -> SpiralPostOpening {
    let came_in_clear = LazyTimelineItemProvider(Arc::new(item.clone())).came_in_clear();
    spiral_post_opening(came_in_clear, room.encryption_state())
}

fn post_content(body: &str) -> Value {
    json!({ "msgtype": "com.spiral.app", "body": body })
}

fn edit_content(of: &str, body: &str) -> Value {
    let mut edit = post_content(body);
    edit["m.new_content"] = post_content(body);
    edit["m.relates_to"] = json!({ "rel_type": "m.replace", "event_id": of });
    edit
}

const POST_TYPE: &str = "m.room.message";

#[tokio::test]
async fn a_clear_post_waits_for_the_rooms_encryption_and_closes_when_it_is_on() {
    let (server, client, room) = client_in(EncryptionState::Unknown).await;
    let timeline = timeline_of(&room).await;
    sync(&server, &client, &[event(POST_TYPE, "$post", &post_content("Where to?"))]).await;
    let post = row(&timeline, has_id("$post")).await;
    assert_eq!(opening(&post, &room), SpiralPostOpening::RoomNotKnown);

    server.mock_room_state_encryption().plain().mount().await;
    room.request_encryption_state().await.unwrap();
    assert_eq!(opening(&post, &room), SpiralPostOpening::Opens);

    let turned_on = JoinedRoomBuilder::new(room.room_id())
        .add_state_event(raw::<AnySyncStateEvent>(&encryption_state()));
    server.sync_room(&client, turned_on).await;
    let post = row(&timeline, has_id("$post")).await;
    assert_eq!(opening(&post, &room), SpiralPostOpening::SentInClear);
}

/// A server can put a post of anybody's into the room, or a new version of one
/// they did send.
#[tokio::test]
async fn in_an_encrypted_room_only_what_came_encrypted_opens() {
    let stores = tempfile::tempdir().unwrap();
    let (server, alices_room, bob, bobs_room) = alice_and_bob(stores.path()).await;
    let timeline = timeline_of(&bobs_room).await;
    let real = post_content("Where to?");
    let (real, key) = sent_encrypted(&server, &alices_room, "$real", POST_TYPE, real).await;
    sync_key(&server, &bob, key).await;
    let forged_edit = event(POST_TYPE, "$forged_edit", &edit_content("$real", "Forged"));
    let forged = event(POST_TYPE, "$forged", &post_content("Forged"));
    sync(&server, &bob, &[real, forged_edit, forged]).await;

    let forged = row(&timeline, has_id("$forged")).await;
    assert_eq!(opening(&forged, &bobs_room), SpiralPostOpening::SentInClear);
    let real = row(&timeline, has_id("$real")).await;
    assert_eq!(body(&real), Some("Where to?"), "the last good version stays");
    assert_eq!(opening(&real, &bobs_room), SpiralPostOpening::Opens);

    // An encrypted version of a clear post: what the card shows is what its
    // sender encrypted.
    let edit = edit_content("$forged", "Alice's own");
    let edit = sent_encrypted_again(&server, &alices_room, "$edit", POST_TYPE, edit).await;
    sync(&server, &bob, &[edit]).await;
    let edited = row(&timeline, |item| body(item) == Some("Alice's own")).await;
    assert_eq!(edited.event_id().unwrap(), "$forged");
    assert_eq!(opening(&edited, &bobs_room), SpiralPostOpening::Opens);
}

/// A clear post with an encrypted version in an encrypted room, as Bob's
/// timeline shows it.
async fn clear_post_with_an_encrypted_version(
    stores: &std::path::Path,
) -> (MatrixMockServer, Client, SdkRoom, Arc<Timeline>) {
    let (server, alices_room, bob, bobs_room) = alice_and_bob(stores).await;
    let timeline = timeline_of(&bobs_room).await;
    let edit = edit_content("$post", "Alice's own");
    let (edit, key) = sent_encrypted(&server, &alices_room, "$edit", POST_TYPE, edit).await;
    sync_key(&server, &bob, key).await;
    let post = event(POST_TYPE, "$post", &post_content("In clear"));
    sync(&server, &bob, &[post, edit]).await;
    let edited = row(&timeline, |item| body(item) == Some("Alice's own")).await;
    assert_eq!(opening(&edited, &bobs_room), SpiralPostOpening::Opens);
    (server, bob, bobs_room, timeline)
}

/// A clear version after the encrypted one is dropped, live and when the
/// timeline is built anew from the cache, which holds the post before both.
#[tokio::test]
async fn a_clear_version_after_an_encrypted_one_never_runs() {
    let stores = tempfile::tempdir().unwrap();
    let (server, bob, room, timeline) = clear_post_with_an_encrypted_version(stores.path()).await;

    let forged = event(POST_TYPE, "$forged_edit", &edit_content("$post", "Forged"));
    sync(&server, &bob, &[forged, event(POST_TYPE, "$last", &post_content("Last"))]).await;
    row(&timeline, has_id("$last")).await;
    let live = row(&timeline, has_id("$post")).await;
    assert_eq!(body(&live), Some("Alice's own"));
    assert_eq!(opening(&live, &room), SpiralPostOpening::Opens);

    drop(timeline);
    let timeline = timeline_of(&room).await;
    let rebuilt = row(&timeline, has_id("$post")).await;
    assert_eq!(body(&rebuilt), Some("Alice's own"));
    assert_eq!(opening(&rebuilt, &room), SpiralPostOpening::Opens);
}

/// A timeline that meets the post after its versions, paginating back, takes
/// the last of them, the clear one, and refuses it: another answer than the
/// live one, and the safe one.
#[tokio::test]
async fn a_clear_post_met_after_its_versions_goes_by_the_last_one() {
    let stores = tempfile::tempdir().unwrap();
    let (server, alices_room, bob, room) = alice_and_bob(stores.path()).await;
    let timeline = timeline_of(&room).await;
    let edit = edit_content("$post", "Alice's own");
    let (edit, key) = sent_encrypted(&server, &alices_room, "$edit", POST_TYPE, edit).await;
    sync_key(&server, &bob, key).await;
    let forged = event(POST_TYPE, "$forged_edit", &edit_content("$post", "Forged"));
    let mut versions =
        JoinedRoomBuilder::new(room.room_id()).set_timeline_prev_batch("before".to_owned());
    for version in [edit, forged, event(POST_TYPE, "$last", &post_content("Last"))] {
        versions = versions.add_timeline_event(raw::<AnySyncTimelineEvent>(&version));
    }
    server.sync_room(&bob, versions).await;
    row(&timeline, has_id("$last")).await;

    let mut post = event(POST_TYPE, "$post", &post_content("In clear"));
    post["room_id"] = ROOM.into();
    let older =
        RoomMessagesResponseTemplate::default().events(vec![raw::<AnyTimelineEvent>(&post)]);
    server.mock_room_messages().expect_any_access_token().ok(older).mock_once().mount().await;
    timeline.inner.paginate_backwards(20).await.unwrap();

    let post = row(&timeline, has_id("$post")).await;
    assert_eq!(body(&post), Some("Forged"));
    assert_eq!(opening(&post, &room), SpiralPostOpening::SentInClear);
}

/// The encrypted version deleted: what is left of the post came in the clear.
#[tokio::test]
async fn a_clear_post_whose_encrypted_version_is_deleted_never_runs_in_clear() {
    let stores = tempfile::tempdir().unwrap();
    let (server, bob, room, timeline) = clear_post_with_an_encrypted_version(stores.path()).await;

    let last = event(POST_TYPE, "$last", &post_content("Last"));
    sync(&server, &bob, &[redaction_of("$edit"), last]).await;
    row(&timeline, has_id("$last")).await;
    let live = row(&timeline, has_id("$post")).await;
    assert_eq!(body(&live), Some("Alice's own"));
    assert_eq!(opening(&live, &room), SpiralPostOpening::Opens);

    drop(timeline);
    let timeline = timeline_of(&room).await;
    let rebuilt = row(&timeline, has_id("$post")).await;
    assert_eq!(body(&rebuilt), Some("In clear"));
    assert_eq!(opening(&rebuilt, &room), SpiralPostOpening::SentInClear);
}

/// It shows no post yet, and is no clear one once its key comes.
#[tokio::test]
async fn a_post_whose_key_is_late_is_never_a_clear_one() {
    let stores = tempfile::tempdir().unwrap();
    let (server, alices_room, bob, bobs_room) = alice_and_bob(stores.path()).await;
    let timeline = timeline_of(&bobs_room).await;
    let content = post_content("Where to?");
    let (sent, key) = sent_encrypted(&server, &alices_room, "$post", POST_TYPE, content).await;

    sync(&server, &bob, &[sent]).await;
    let unread = row(&timeline, has_id("$post")).await;
    assert!(unread.content().is_unable_to_decrypt());
    assert_eq!(opening(&unread, &bobs_room), SpiralPostOpening::Opens);

    sync_key(&server, &bob, key).await;
    let read = row(&timeline, |item| body(item) == Some("Where to?")).await;
    assert_eq!(opening(&read, &bobs_room), SpiralPostOpening::Opens);
}

#[tokio::test]
async fn a_post_being_sent_opens() {
    for encryption in [EncryptionState::Encrypted, EncryptionState::Unknown] {
        let (_server, _client, room) = client_in(encryption).await;
        let timeline = timeline_of(&room).await;
        let content: RoomMessageEventContent =
            serde_json::from_value(post_content("Where to?")).unwrap();
        timeline.inner.send(content.into()).await.unwrap();
        let sent = row(&timeline, |item| body(item) == Some("Where to?")).await;
        assert!(sent.is_local_echo());
        assert_eq!(opening(&sent, &room), SpiralPostOpening::Opens);
    }
}
