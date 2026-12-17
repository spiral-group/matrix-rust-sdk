// Copyright 2026 the Spiral authors.
//
// SPDX-License-Identifier: Apache-2.0
//
// SPIRAL (Brief 0066, ADR-0007): the three FFI additions an Interactive Post
// needs and upstream does not expose.
//
// 1. The timeline must let the post through `default_event_filter`, which drops
//    an `m.room.message` whose `msgtype` it does not know. An Interactive Post
//    IS a message — the same kind of thing as a photo — so it travels as
//    `m.room.message` with `msgtype: com.spiral.app` and a `body` that every
//    other client can render. The ACTION type is a custom event and
//    deliberately NOT let through: actions are read via relations, never
//    rendered as rows. Upstream's filter drops them for free, but not once
//    redacted, so `spiral_event_filter` drops every action itself. That holds
//    for an action sent in a room that isn't encrypted, or one whose decrypted
//    copy this device's event cache still holds. A device that never decrypted
//    it, or cleared its cache so a refetch brings it back, holds a redacted
//    `m.room.encrypted` with nothing left to tell but its redaction: the app
//    redacts a lost write with `spiral_app_state::LOST_WRITE_REDACTION_REASON`,
//    and the filter drops such an event when its own sender redacted it so
//    (`is_lost_write`), whether it meets the event already redacted or holds it
//    as an undecryptable row when the redaction arrives.
// 2. A client must be able to collect every action related to a post no matter
//    how far back the post is. `Room::load_or_fetch_event_with_relations`
//    exists in `matrix-sdk`; upstream's UniFFI export (26.10) returns typed
//    events that cannot carry custom content, so this file exports it as
//    `spiral_load_or_fetch_event_with_relations`, returning raw (decrypted)
//    event JSON — the same shape the client already parses for `com.spiral.*`
//    from `debugInfo.originalJSON`.
// 3. A client must learn, live, that an action has arrived. Because (1) keeps
//    actions out of the timeline, no `TimelineDiff` is ever produced for one,
//    so there is nothing to observe up there. `subscribe_to_events_of_type`
//    listens to the ROOM EVENT CACHE instead, which sits below the timeline's
//    filter and above decryption.
//
// Why the event cache and not the timeline: the cache is populated by
// `response_processors::timeline`, which collects every event with no type
// filtering at all, and stores it already decrypted. The timeline's filter
// runs several frames later, on a consumer of that same cache. Subscribing
// underneath it therefore sees what the timeline is not allowed to show.
//
// The property that decided it: the cache RE-EMITS an event once a late room
// key arrives (`event_cache::redecryptor` replaces the UTD and broadcasts a
// `Set` diff with `EventsOrigin::Cache`). An action that could not be
// decrypted on arrival is therefore not lost, which a timeline-based signal
// could never offer — the filter discards it before anything can notice.
//
// The fold over actions is not here, nor in the timeline: `matrix-sdk-ui`'s
// `AggregationKind` is a closed enum and this fork stays upstream-shaped in the
// timeline (Brief 0063 posture). It is the pure crate `spiral-app-state`,
// beside the timeline, which `spiral_app_state.rs` exports (I2, W9 § 7).

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
    time::Duration,
};

use eyeball_im::VectorDiff;
use matrix_sdk::{
    Client as SdkClient, EncryptionState, QueueWedgeError as SdkQueueWedgeError, Room as SdkRoom,
    encryption::LocalTrust,
    event_cache::{EventsOrigin, RoomEventCache, RoomEventCacheUpdate, TimelineVectorDiffs},
    ruma::{
        EventId, OwnedDeviceId, OwnedEventId, OwnedTransactionId, RoomId, UserId,
        events::{
            AnyMessageLikeEventContent, AnySyncMessageLikeEvent, AnySyncTimelineEvent,
            SyncMessageLikeEvent, relation::RelationType,
        },
        room_version_rules::RoomVersionRules,
    },
};
use matrix_sdk_base::{event_cache::Event as CachedEvent, store::RoomLoadSettings};
use matrix_sdk_common::{SendOutsideWasm, SyncOutsideWasm};
use matrix_sdk_ui::notification_client::{
    NotificationItem, NotificationItemsRequest, NotificationStatus, RawNotificationEvent,
};
use spiral_app_state::{PostOpening, RoomEncryption, clear_action_counts, post_opening};
use tokio::sync::broadcast::error::RecvError;
use tracing::{error, warn};

use crate::{
    client::Client,
    error::{ClientError, QueueWedgeError},
    room::Room,
    runtime::get_runtime_handle,
    task_handle::TaskHandle,
    timeline::LazyTimelineItemProvider,
    utils::AsyncRuntimeDropped,
};

/// The Interactive Post message type. Rendered inline as a timeline row.
///
/// A `msgtype` rather than an event type, so a post is a MESSAGE: the room
/// list, push rules and every other client's fallback rendering all work on
/// `m.room.message` without being taught anything. Only the timeline filter
/// has to be told, because it allows a closed set of msgtypes.
pub(crate) const APP_MSGTYPE: &str = "com.spiral.app";
/// A generated Interactive Post the owner has not published yet: the CODE,
/// as an ordinary message in the owner's DM thread with the agent (Brief
/// 0066 step 6). A message rather than its own event type so it travels
/// the same path a post does — filter, timeline item, row — and so a
/// client that does not know it still shows its `body`.
pub(crate) const DRAFT_MSGTYPE: &str = "com.spiral.app.draft";
/// The agent's «generating» marker (notebook § 5.71): sent into the thread
/// the moment the model is asked for a draft, shown by the client as a card
/// where the draft will land. Only the filter needs to know it — it reaches
/// the client as `MessageType::Other` with its `body`.
pub(crate) const GENERATING_MSGTYPE: &str = "com.spiral.app.generating";
/// A client-rendered notice (Brief 0073): the server sends the facts under
/// the `com.spiral.notice` key, the client the words in the reader's
/// language. Reaches the client as `MessageType::Other` with its `data`.
pub(crate) const NOTICE_MSGTYPE: &str = "com.spiral.notice";

/// Timeline filter for the Spiral fork: upstream's default plus the
/// Interactive Post types, the agent-tools fallback
/// (`spiral_agents::is_agent_tools_fallback`) and the «Not translated»
/// marker ([`tool_skipped_marker_filter`]), less every Interactive Post
/// action ([`is_app_action`]). Compose, never patch `default_event_filter`.
///
/// Both timeline-builder arms the client uses (`All` and `EventFilter`)
/// must go through this — the client's live room timeline arrives via
/// `EventFilter`, and a post that only passes `All` never shows in chat
/// (device day run 4, 2026-09-13, for the session events).
pub(crate) fn spiral_event_filter(event: &AnySyncTimelineEvent, rules: &RoomVersionRules) -> bool {
    if let Some(is_shown) = tool_skipped_marker_filter(event) {
        return is_shown;
    }
    if is_app_action(event) || is_lost_write(event) {
        return false;
    }
    matrix_sdk_ui::timeline::default_event_filter(event, rules)
        || is_spiral_app_post(event)
        || crate::spiral_agents::is_agent_tools_fallback(event)
}

/// The «Not translated» marker's event type
/// (`DESIGNS/skipped-translation-marker.md`). The apps also pass it to
/// `ClientBuilder::silent_event_types`, so it never notifies.
pub(crate) const TOOL_SKIPPED_EVENT_TYPE: &str = "com.spiral.tool.skipped";

/// What the filter does with the «Not translated» marker, or `None` for any
/// other event.
///
/// The marker is a cleartext message-like event an agent sends under a
/// message its translation Tool skipped, referencing it with `m.reference`.
/// Let through like the tools fallback, it reaches the apps as a timeline
/// item (`MsgLikeKind::Other`) whose raw JSON carries the parent and the
/// `kinds`; the apps draw no row for it, only a line under the parent, after
/// their own trust check. Upstream already keeps a custom type out of the
/// latest event and the unread count.
///
/// A redacted marker is dropped: it has nothing left to say, and upstream's
/// filter would show it as a «Message deleted» row — a moderator removing an
/// agent's recent messages would stack those rows up for everyone. The type
/// survives redaction, so it is still recognised.
fn tool_skipped_marker_filter(event: &AnySyncTimelineEvent) -> Option<bool> {
    let AnySyncTimelineEvent::MessageLike(message_like) = event else {
        return None;
    };
    if message_like.event_type().to_string() != TOOL_SKIPPED_EVENT_TYPE {
        return None;
    }
    Some(message_like.original_content().is_some())
}

/// Whether this is an Interactive Post action, redacted or not.
///
/// An action is never a row: the apps read actions through relations and
/// the event cache (the top of this file). Upstream's filter drops one as a
/// custom type it does not know, but lets it through once redacted, as a
/// «Message deleted» row — and the app redacts every move or vote it lost,
/// so a few votes stacked those rows up under the post. The type survives
/// redaction, so a redacted action is still recognised.
///
/// Only where the action's type is known here: the room isn't encrypted,
/// or this device's event cache still holds the decrypted copy. A device
/// that never decrypted it, or cleared its cache so a refetch brings it
/// back from the server, holds a redacted `m.room.encrypted` with empty
/// content, which only its redaction's reason tells from any other deleted
/// message: [`is_lost_write`].
///
/// A redacted POST is left to upstream: it is an `m.room.message` with no
/// `msgtype` left, a deleted message like any other.
fn is_app_action(event: &AnySyncTimelineEvent) -> bool {
    matches!(event, AnySyncTimelineEvent::MessageLike(message_like)
        if message_like.event_type().to_string() == spiral_app_state::EVENT_TYPE)
}

/// Whether this is a lost move or vote its own sender redacted, met as a
/// redacted `m.room.encrypted`: the redaction carries
/// [`spiral_app_state::LOST_WRITE_REDACTION_REASON`], names this event and
/// comes from its own sender
/// ([`spiral_app_state::is_lost_write_redaction_by`]). A moderator's removal, a
/// redaction with no reason (every one made before the rule) or another, and
/// any other type still show. A redacted action is already [`is_app_action`].
///
/// Met already redacted (a phone that was offline, a new phone, a back
/// pagination) or redacted live while held as an undecryptable row: the event
/// cache replaces the held event with its redacted copy and the timeline asks
/// this filter again.
fn is_lost_write(event: &AnySyncTimelineEvent) -> bool {
    let AnySyncTimelineEvent::MessageLike(AnySyncMessageLikeEvent::RoomEncrypted(
        SyncMessageLikeEvent::Redacted(redacted),
    )) = event
    else {
        return false;
    };
    spiral_app_state::is_lost_write_redaction_by(
        spiral_app_state::ENCRYPTED_EVENT_TYPE,
        redacted.event_id.as_str(),
        redacted.sender.as_str(),
        redacted.unsigned.redacted_because.json().get(),
    )
}

/// Whether this is an Interactive Post.
///
/// Reads the `msgtype` off the original content. A redacted post has no
/// content and is not one: there is nothing left to run.
fn is_spiral_app_post(event: &AnySyncTimelineEvent) -> bool {
    let AnySyncTimelineEvent::MessageLike(message_like) = event else {
        return false;
    };

    let Some(AnyMessageLikeEventContent::RoomMessage(content)) = message_like.original_content()
    else {
        return false;
    };

    let msgtype = content.msgtype.msgtype();
    msgtype == APP_MSGTYPE
        || msgtype == DRAFT_MSGTYPE
        || msgtype == GENERATING_MSGTYPE
        || msgtype == NOTICE_MSGTYPE
}

/// Relation type filter for
/// [`Room::spiral_load_or_fetch_event_with_relations`].
#[derive(Clone, Copy, Debug, uniffi::Enum)]
pub enum RelationTypeFilter {
    /// `m.reference` — what Interactive Post actions use.
    Reference,
    /// `m.annotation` (reactions).
    Annotation,
    /// `m.replace` (edits).
    Replacement,
    /// `m.thread`.
    Thread,
}

impl From<RelationTypeFilter> for RelationType {
    fn from(filter: RelationTypeFilter) -> Self {
        match filter {
            RelationTypeFilter::Reference => RelationType::Reference,
            RelationTypeFilter::Annotation => RelationType::Annotation,
            RelationTypeFilter::Replacement => RelationType::Replacement,
            RelationTypeFilter::Thread => RelationType::Thread,
        }
    }
}

/// An event plus every event related to it, as raw (decrypted) JSON.
#[derive(Clone, Debug, uniffi::Record)]
pub struct SpiralEventWithRelations {
    /// The target event, as it would appear in `/sync` (no `room_id`).
    pub event_json: String,
    /// The related events, in the order the server / cache returned them.
    /// The caller must order by `origin_server_ts` before folding.
    pub relations_json: Vec<String>,
}

#[matrix_sdk_ffi_macros::export]
impl Room {
    /// Load `event_id` and every event that relates to it, from the event
    /// cache when possible and from the homeserver otherwise (paginating the
    /// `/relations` endpoint until exhausted).
    ///
    /// `filter` narrows the relations by type; `None` returns all of them.
    /// Both the target and the relations are returned decrypted, as raw
    /// event JSON, so a caller can read custom content the typed FFI
    /// `TimelineEvent` cannot represent.
    ///
    /// An Interactive Post action a server could have written itself is left
    /// out: one that came in the clear, unless the room is known not to be
    /// encrypted (`spiral_app_state::clear_action_counts`). When one came and
    /// the room's encryption isn't known yet, it is asked of the server
    /// first; without an answer within 10 s the whole read fails, for a list
    /// with a move missing would read as complete.
    ///
    /// Named apart from upstream's typed `load_or_fetch_event_with_relations`
    /// (26.10), which cannot carry custom content.
    pub async fn spiral_load_or_fetch_event_with_relations(
        &self,
        event_id: String,
        filter: Option<RelationTypeFilter>,
    ) -> Result<SpiralEventWithRelations, ClientError> {
        let event_id = EventId::parse(event_id)?;
        read_with_relations(&self.inner, &event_id, filter, ENCRYPTION_READ_BOUND).await
    }

    /// A live view of this room's event cache, for observing event types the
    /// timeline filter drops.
    ///
    /// Holding the returned observer — and the [`TaskHandle`] its `subscribe`
    /// hands back — keeps this room's events loaded in memory: the cache only
    /// shrinks itself when it has no subscribers. That is deliberate rather
    /// than incidental, because a re-decrypted event is only broadcast if it
    /// is still in memory. Subscribe when a room is opened, drop when it
    /// closes; do NOT hold one for every room at once.
    pub async fn spiral_event_observer(&self) -> Result<Arc<SpiralEventObserver>, ClientError> {
        let client = self.inner.client();
        let event_cache = client
            .event_cache()
            .ok_or_else(|| ClientError::from_str("The event cache is disabled", None))?;
        let (cache, _drop_handles) = event_cache.room(self.inner.room_id()).await?;
        Ok(Arc::new(SpiralEventObserver { room: self.inner.clone(), cache }))
    }
}

/// [`Room::spiral_load_or_fetch_event_with_relations`], waiting at most
/// `encryption_bound` for the room's encryption state when it needs it.
async fn read_with_relations(
    room: &SdkRoom,
    event_id: &EventId,
    filter: Option<RelationTypeFilter>,
    encryption_bound: Duration,
) -> Result<SpiralEventWithRelations, ClientError> {
    let filter = filter.map(|f| vec![RelationType::from(f)]);
    let (event, relations) =
        room.load_or_fetch_event_with_relations(event_id, filter, None).await?;

    let encryption = if relations.iter().any(is_clear_action) {
        known_encryption(room, encryption_bound).await?
    } else {
        room_encryption(room)
    };

    let event_json = event.into_raw().json().get().to_owned();
    let relations_json = relations
        .into_iter()
        .filter(|event| !is_refused_action(event, encryption))
        .map(|event| event.into_raw().json().get().to_owned())
        .collect();

    Ok(SpiralEventWithRelations { event_json, relations_json })
}

/// How long a read of a post waits for the server to say whether the room is
/// encrypted, when this device doesn't know it.
pub(crate) const ENCRYPTION_READ_BOUND: Duration = Duration::from_secs(10);

/// What this device knows of the room's encryption now.
pub(crate) fn room_encryption(room: &SdkRoom) -> RoomEncryption {
    as_rule_takes_it(room.encryption_state())
}

fn as_rule_takes_it(state: EncryptionState) -> RoomEncryption {
    match state {
        EncryptionState::NotEncrypted => RoomEncryption::NotEncrypted,
        EncryptionState::Unknown => RoomEncryption::Unknown,
        // Encrypted, its state events too or not.
        _ => RoomEncryption::Encrypted,
    }
}

/// The room's encryption, asked of the server when this device doesn't know
/// it; an error when it is still not known after `bound`.
pub(crate) async fn known_encryption(
    room: &SdkRoom,
    bound: Duration,
) -> Result<RoomEncryption, ClientError> {
    tokio::time::timeout(bound, room.request_encryption_state()).await.map_err(|_| {
        ClientError::from_str("The room's encryption state could not be read in time", None)
    })??;
    match room_encryption(room) {
        RoomEncryption::Unknown => {
            Err(ClientError::from_str("The room's encryption state is not known", None))
        }
        known => Ok(known),
    }
}

/// The rule of [`clear_action_counts`] for an event of a room whose
/// encryption is `encryption`.
pub(crate) fn counts_as_it_came(event: &CachedEvent, encryption: RoomEncryption) -> bool {
    clear_action_counts(event.encryption_info().is_some(), encryption)
}

/// Whether a post runs, by how it came and by its room's encryption.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralPostOpening {
    /// It runs.
    Opens,
    /// It came in the clear, and this device doesn't know yet whether the room
    /// is encrypted: the card waits as it does while loading, and the post
    /// neither runs nor is refused.
    RoomNotKnown,
    /// It came in the clear in an encrypted room, where a server can write one
    /// with anybody's name on it: it doesn't run.
    SentInClear,
}

impl From<PostOpening> for SpiralPostOpening {
    fn from(opening: PostOpening) -> Self {
        match opening {
            PostOpening::Opens => Self::Opens,
            PostOpening::RoomNotKnown => Self::RoomNotKnown,
            PostOpening::SentInClear => Self::SentInClear,
        }
    }
}

/// Whether a post, or a draft of one, runs: `came_in_clear` is its timeline
/// item's (`LazyTimelineItemProvider::came_in_clear`), `encryption` the room's
/// now (`RoomInfo.encryption_state`). Ask it again when either changes. Posts
/// and their moves go by the same rule.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_opening(came_in_clear: bool, encryption: EncryptionState) -> SpiralPostOpening {
    post_opening(came_in_clear, as_rule_takes_it(encryption)).into()
}

#[matrix_sdk_ffi_macros::export]
impl LazyTimelineItemProvider {
    /// Whether what this item shows came in the clear: false while it is being
    /// sent from here, and for one this device couldn't decrypt. An edit
    /// applied to the item counts as what it shows: an encrypted one shows
    /// what its sender encrypted, and one in the clear is never applied to an
    /// encrypted item.
    pub fn came_in_clear(&self) -> bool {
        !self.0.is_local_echo()
            && !self.0.content().is_unable_to_decrypt()
            && self.0.encryption_info().is_none()
    }
}

/// [`spiral_post_opening`] for a post read as an event of a room whose
/// encryption is `encryption`. One this device couldn't decrypt is typed
/// `m.room.encrypted`.
pub(crate) fn opening_as_it_came(event: &CachedEvent, encryption: RoomEncryption) -> PostOpening {
    let came_in_clear = event.encryption_info().is_none()
        && event.kind.event_type().as_deref() != Some(spiral_app_state::ENCRYPTED_EVENT_TYPE);
    post_opening(came_in_clear, encryption)
}

/// Whether this is an Interactive Post action, redacted or not, that this
/// device did not decrypt. One it couldn't decrypt is none: it is typed
/// `m.room.encrypted`, and comes again once it can be.
fn is_clear_action(event: &CachedEvent) -> bool {
    event.encryption_info().is_none()
        && event.kind.event_type().as_deref() == Some(spiral_app_state::EVENT_TYPE)
}

/// Whether this is an action no app may hear of: the server's own word, as
/// far as this device can tell. Dropped where Rust hands events out, so no
/// app can forget to ask.
pub(crate) fn is_refused_action(event: &CachedEvent, encryption: RoomEncryption) -> bool {
    is_clear_action(event) && !counts_as_it_came(event, encryption)
}

/// A notification of an event of `room_id` as the app hears of it: one of an
/// action that doesn't count is filtered out. `client` is the app's own.
pub(crate) async fn checked_push(
    client: &SdkClient,
    room_id: &RoomId,
    status: NotificationStatus,
) -> NotificationStatus {
    if let NotificationStatus::Event(item) = &status
        && is_clear_action_push(item)
        && !clear_action_counts(false, push_encryption(client, room_id, item).await)
    {
        return NotificationStatus::EventFilteredOut;
    }
    status
}

/// [`checked_push`] for each event of `requests`. One asked for in several
/// rooms must count in each: which room it is in is the server's word.
pub(crate) async fn checked_pushes<E>(
    client: &SdkClient,
    requests: &[NotificationItemsRequest],
    mut statuses: BTreeMap<OwnedEventId, Result<NotificationStatus, E>>,
) -> BTreeMap<OwnedEventId, Result<NotificationStatus, E>> {
    for request in requests {
        for event_id in &request.event_ids {
            if let Some((event_id, result)) = statuses.remove_entry(event_id) {
                let result = match result {
                    Ok(status) => Ok(checked_push(client, &request.room_id, status).await),
                    error => error,
                };
                statuses.insert(event_id, result);
            }
        }
    }
    statuses
}

/// Whether a notification is of an action this device did not decrypt.
fn is_clear_action_push(item: &NotificationItem) -> bool {
    let RawNotificationEvent::Timeline(raw) = &item.raw_event else {
        return false;
    };
    !item.was_decrypted
        && raw.get_field::<String>("type").ok().flatten().as_deref()
            == Some(spiral_app_state::EVENT_TYPE)
}

/// The encryption of a notified room: encrypted as soon as anything says so,
/// clear when something does and nothing says otherwise.
///
/// * `item` has it from the server alone: the notification client starts from
///   an empty store, so a server that leaves the encryption state out passes an
///   encrypted room for a clear one.
/// * `client` knows its rooms as they were on the disk when it was made, and as
///   it synced them since. A notification process syncs nothing, so it misses
///   what the app wrote after that: a new room, or one encrypted meanwhile.
/// * The disk is read for that, when neither says the room is encrypted. When
///   it can't be read, the push goes by the other two: a server can't make that
///   read fail, and a move in a clear room must still be told of.
async fn push_encryption(
    client: &SdkClient,
    room_id: &RoomId,
    item: &NotificationItem,
) -> RoomEncryption {
    let asked = match item.is_room_encrypted {
        Some(true) => RoomEncryption::Encrypted,
        Some(false) => RoomEncryption::NotEncrypted,
        None => RoomEncryption::Unknown,
    };
    let loaded =
        client.get_room(room_id).map_or(RoomEncryption::Unknown, |room| room_encryption(&room));
    if [asked, loaded].contains(&RoomEncryption::Encrypted) {
        return RoomEncryption::Encrypted;
    }

    let room = RoomLoadSettings::One(room_id.to_owned());
    let stored = match client.state_store().get_room_infos(&room).await {
        Ok(rooms) => rooms
            .first()
            .map_or(RoomEncryption::Unknown, |room| as_rule_takes_it(room.encryption_state())),
        Err(error) => {
            warn!(?error, "could not read the notified room from the store");
            RoomEncryption::Unknown
        }
    };
    if stored == RoomEncryption::Encrypted {
        RoomEncryption::Encrypted
    } else if [asked, loaded, stored].contains(&RoomEncryption::NotEncrypted) {
        RoomEncryption::NotEncrypted
    } else {
        RoomEncryption::Unknown
    }
}

/// Tries of a send under a fixed transaction id: more than the client's
/// backoff fits in its 15 minutes of waits (0.5 s doubling to 60 s), so for
/// a client without a `max_retry_time` that cap, not this number, ends the
/// tries. A client that caps each wait shorter runs out of these first.
const IDEMPOTENT_SEND_ATTEMPTS: usize = 25;

/// The transaction id of a post's write the person made, as the
/// `spiral-app-state` crate prepares it (`PreparedWrite::transaction_id`);
/// the FFI test `a_first_send_whose_answer_was_lost_counts_once` sends one
/// the crate prepared, so the two can't drift apart unnoticed.
const WRITE_TRANSACTION_ID_PREFIX: &str = "spiral-write-";

/// The whole of a write's send, preparation included (Olm key claims took
/// about 16 s on Android on 2026-12-09). The shell's bridge gives up on a
/// write after `LIMITS.writeTimeoutMs = 30_000`
/// (`spiral-app-shell/src/shell/protocol.ts`, used by `withTimeout` in
/// `src/shell/runtime.ts`), counted from the post's request. The send
/// answers before it, with 1 s left for the bridge, so the host's answer
/// reaches the post first; the two move together.
///
/// It counts from when the host started on the write ([`SpiralWriteStart`]),
/// so the time the write waited before its send counts too; without a start,
/// from the send's own start.
///
/// Reaching it stops waiting: the send's future is dropped, so no further
/// try starts, but a request already at the server is not taken back (an
/// HTTP request can't be, and the server finishes a `PUT /send` whose client
/// went away). So it answers [`RawSendError::MaybeSent`], unless no try's
/// request may have been taken (`write_failure`): cut while waiting between
/// tries that all failed to connect, it is «not sent».
pub(crate) const WRITE_SEND_BOUND: Duration = Duration::from_secs(29);

/// Each try of a write's send, so that a try whose answer was lost leaves
/// room for another within [`WRITE_SEND_BOUND`].
const WRITE_TRY_TIMEOUT: Duration = Duration::from_millis(1_500);

/// The longest wait between a write's tries (the waits start at 0.5 s and
/// double, as the client's backoff does; this caps each wait, not their sum).
/// The tries are the FFI's own (`Room::try_write`), so that each try's
/// failure is seen.
const WRITE_RETRY_WAIT: Duration = Duration::from_secs(1);

/// How a write's send is tried and bounded: [`WRITE_LIMITS`], shorter in
/// tests.
#[derive(Clone, Copy, Debug)]
struct WriteLimits {
    bound: Duration,
    try_timeout: Duration,
    retry_wait: Duration,
    attempts: usize,
}

const WRITE_LIMITS: WriteLimits = WriteLimits {
    bound: WRITE_SEND_BOUND,
    try_timeout: WRITE_TRY_TIMEOUT,
    retry_wait: WRITE_RETRY_WAIT,
    attempts: IDEMPOTENT_SEND_ATTEMPTS,
};

/// When the host started on a post's write, for its send's bound: the host's
/// `apply` of the write (`started_at`) and the time it calls the send
/// (`now_s`), both seconds of the monotonic clock `SpiralPostTouches` is
/// stamped with, which counts the time the phone sleeps:
/// `SystemClock.elapsedRealtime()` on Android, `CLOCK_MONOTONIC` on iOS (the
/// clock of `ContinuousClock`, in seconds since one fixed instant of it). The
/// bound ends at `started_at` plus 29 s. A pair that isn't two times (finite,
/// at or above zero) with `now_s` at or after `started_at` counts as starting
/// now.
#[derive(Clone, Copy, Debug, PartialEq, uniffi::Record)]
pub struct SpiralWriteStart {
    pub started_at: f64,
    pub now_s: f64,
}

/// What is left of `bound` for a write the host started at `start`; none
/// when nothing is.
fn write_bound(bound: Duration, start: Option<SpiralWriteStart>) -> Option<Duration> {
    let is_time = |at: f64| at.is_finite() && at >= 0.0;
    let waited = start
        .filter(|start| is_time(start.started_at) && is_time(start.now_s))
        .map(|start| start.now_s - start.started_at)
        .filter(|waited| *waited >= 0.0)
        .unwrap_or(0.0);
    let waited = Duration::try_from_secs_f64(waited).ok()?;
    bound.checked_sub(waited).filter(|left| !left.is_zero())
}

/// What one failed try of a write's send tells of the event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FailedTry {
    /// The try's request may have reached the server and been taken: every
    /// failure but one that never opened a connection (DNS, a refused or
    /// unreachable host, a failed TLS handshake: nothing of the request was
    /// written), the server's refusal (a 4xx answer), or an error before any
    /// request (a local one, an encryption refusal).
    may_be_taken: bool,
    /// Whether another try may follow: with the wait the server asked for
    /// (a 429's `retry_after`), or none for the backoff's own.
    again: Option<Option<Duration>>,
}

/// How a failed try of a write's send went: whether its request may have
/// been taken, and whether to try again.
///
/// Only `reqwest::Error::is_connect` tells a request that was never written.
/// A try the per-try timeout cut may have reached the server even while it
/// was still connecting, as the timeout doesn't say where it was; so may one
/// whose connection broke after it opened. A failure of preparation's own
/// requests (members, keys) is judged the same way, as nothing tells it from
/// the event's.
fn failed_try(error: &matrix_sdk::Error) -> FailedTry {
    match error {
        matrix_sdk::Error::Http(error) => failed_http_try(error),
        // Before any request of this try, or no request at all: an
        // encryption refusal, the store, the content.
        _ => FailedTry { may_be_taken: false, again: None },
    }
}

fn failed_http_try(error: &matrix_sdk::HttpError) -> FailedTry {
    use matrix_sdk::{
        HttpError,
        ruma::api::error::{ErrorKind, RetryAfter},
    };

    match error {
        HttpError::Reqwest(error) => {
            FailedTry { may_be_taken: !error.is_connect(), again: Some(None) }
        }
        HttpError::Api(_) => match error.as_client_api_error() {
            // The server answered, and refused: it took nothing.
            Some(api) if api.status_code.is_client_error() => {
                let again = match api.error_kind() {
                    Some(ErrorKind::LimitExceeded(limit)) => {
                        Some(limit.retry_after.as_ref().and_then(|after| match after {
                            RetryAfter::Delay(delay) => Some(*delay),
                            RetryAfter::DateTime(at) => {
                                at.duration_since(std::time::SystemTime::now()).ok()
                            }
                        }))
                    }
                    _ => None,
                };
                FailedTry { may_be_taken: false, again }
            }
            // A 5xx, a gateway's included: the server behind it may have
            // taken it.
            Some(api) if api.status_code.is_server_error() => {
                FailedTry { may_be_taken: true, again: Some(None) }
            }
            // An answer that can't be read: it may have said «taken».
            _ => FailedTry { may_be_taken: true, again: None },
        },
        // The request couldn't be built: nothing went out.
        HttpError::IntoHttp(_) => FailedTry { may_be_taken: false, again: None },
        // The server answered 401 and the token's refresh failed: the event
        // was refused.
        HttpError::RefreshToken(_) => FailedTry { may_be_taken: false, again: None },
        HttpError::Cached(error) => failed_http_try(error),
    }
}

/// What the tries of a write's send have shown so far.
#[derive(Debug, Default)]
struct WriteTries {
    /// A try's request may have been taken.
    may_be_taken: bool,
    /// A try is under way: cut now, its request may still reach the server.
    under_way: bool,
}

/// A write's send that failed with `error`, or was cut at its bound (none):
/// whether it may have reached the server, counting the calls before this
/// one (`tries` starts from the caller's `may_have_sent`).
///
/// «Not sent» only when no try's request may have been taken, in this call
/// or an earlier one: every try failed to connect, was refused by the server
/// (4xx) or failed before its request, and the bound didn't cut a try under
/// way. Once any try may have been taken, [`RawSendError::MaybeSent`],
/// whatever the later tries met: a first try whose answer was lost, then
/// connect errors, may have been sent. A resend under the same transaction ID
/// sends it once either way. An encryption refusal keeps its own variant
/// ([`send_failure`]).
fn write_failure(tries: &WriteTries, error: Option<matrix_sdk::Error>) -> RawSendError {
    match error {
        None if tries.may_be_taken || tries.under_way => RawSendError::MaybeSent,
        None => RawSendError::Generic {
            msg: "the write's bound passed before any try could connect".to_owned(),
            details: None,
        },
        Some(error) => send_failure(error, tries.may_be_taken),
    }
}

/// A send's `error`, for a send under a transaction ID that a try, in this
/// call or an earlier one, `may_have_sent`: then every failure but an
/// encryption refusal is [`RawSendError::MaybeSent`], never «not sent». An
/// encryption refusal is decided on this device before any request, and is
/// answered as itself: the host lets the write go, and an event a try may
/// have made counts if it lands (the contract on [`RawSendError::MaybeSent`]).
fn send_failure(error: matrix_sdk::Error, may_have_sent: bool) -> RawSendError {
    match RawSendError::from(error) {
        RawSendError::Generic { .. } if may_have_sent => RawSendError::MaybeSent,
        refusal => refusal,
    }
}

/// Why a raw send (`send_raw_returning_event_id`) was refused.
///
/// A raw send bypasses the send queue, so a failure that the queue would
/// park as a wedged item — and the client would offer to resolve — arrived
/// here as an opaque `ClientError::Generic` whose only trace of the reason
/// was a `Debug` string. The three encryption refusals are now the same
/// classification the send queue makes (`QueueWedgeError::from(&Error)`),
/// so a client can resolve them the same way. Outside the send queue there is
/// no send handle to resend, so the resolve ends in the SDK calls Element's
/// own resends end in, without the resend: [`Room::ignore_device_trust`]
/// (`Device::set_local_trust(LocalTrust::Ignored)` for each device named; per
/// device, for every room) and [`Room::withdraw_verification`]
/// (`UserIdentity::withdraw_verification`; per user, for every room). Then
/// the caller sends again itself.
#[derive(Debug, thiserror::Error, uniffi::Error)]
pub enum RawSendError {
    /// A verified user — the sender included — has devices not signed by
    /// their identity. User ID → device IDs. Resolved by
    /// [`Room::ignore_device_trust`] with this map («Send anyway»).
    #[error("a verified user has devices they did not sign")]
    InsecureDevices { user_device_map: HashMap<String, Vec<String>> },
    /// A user this device had verified has a new identity. Resolved by
    /// [`Room::withdraw_verification`] with these users, or by verifying them
    /// again.
    #[error("a previously verified user has a new identity")]
    IdentityViolations { users: Vec<String> },
    /// This device is not cross-signed, or cross-signing is not set up. Only
    /// the person's own verification resolves it: there is no send anyway.
    #[error("own verification is required")]
    CrossVerificationRequired,
    /// A write's send (`spiral-write-`) may have been sent: a try's request
    /// may have reached the server (a try cut by its timeout or by the bound,
    /// [`WRITE_SEND_BOUND`], 29 s from the host's start; a connection that
    /// broke after it opened; a 5xx), whatever the later tries met (see
    /// `write_failure`), or an earlier call said so (`may_have_sent`). When
    /// every try of every call failed to connect (DNS, a refused or
    /// unreachable host: offline), the send is `Generic`, «not sent». The
    /// event may land later. Not «not sent»: answering the post `unavailable`
    /// would make its retry a second move.
    ///
    /// # The host's contract for a post's write (both apps)
    ///
    /// A write the person made is sent under its own transaction ID
    /// (`SpiralPreparedWrite::transaction_id`) and kept on the way
    /// (`SpiralPendingWrite`, among the pending writes every `prepare_write`,
    /// `echo_state` and settle call takes, its `seq` held) until its event is
    /// known or the app lets it go. Letting a write go means: out of the
    /// pending writes, its echo gone at the next fold, its `seq` free again,
    /// nothing kept of it.
    ///
    /// 1. **Sent.** The send answers the event: answer the post as sent; the
    ///    write is known by its event ID (`settle_own_write` when it is back).
    /// 2. **Not sent** (`Generic`): answer the post `unavailable` and let the
    ///    write go.
    /// 3. **Refused by encryption** (`InsecureDevices`, `IdentityViolations`,
    ///    `CrossVerificationRequired`), on a first send: answer the post
    ///    `rejected` at once and let the write go. It is never sent again: the
    ///    person taps again once the room is resolved. No question, no sheet,
    ///    no «move didn't count» line. Show the room's line instead, on every
    ///    refused move, one at a time per room: a new one replaces the one
    ///    shown. Nothing is compared (users, devices) and nothing said is
    ///    remembered. It names the room, never the move, and its one action,
    ///    «Review», opens Element's own resolve screen, the path a draft's
    ///    refused send already takes. There «Send anyway» for unsigned devices
    ///    ends in [`Room::ignore_device_trust`], and for a changed identity the
    ///    person withdraws the verification ([`Room::withdraw_verification`])
    ///    or verifies again; for `CrossVerificationRequired` the person
    ///    verifies this session, with no send anyway. Either way the person's
    ///    next moves in the room go through until a new change appears. The
    ///    refusal says who (users and devices); its words are the app's.
    /// 4. **May have been sent** (`MaybeSent`): answer the post as for a write
    ///    sent, keep the write on the way, and mark it maybe sent.
    /// 5. **Send it again** later (on reconnect, within the post's session)
    ///    under the same transaction ID with `may_have_sent = true`: the server
    ///    returns the one event if it took it and makes it once otherwise. Such
    ///    a send answers the event (1), `MaybeSent` again (4), or an encryption
    ///    refusal, never «not sent».
    /// 6. **A write marked maybe sent that encryption refuses** stops being
    ///    sent: let it go, with nothing said (the post was answered as sent;
    ///    the room's line, step 3, is shown as for any refusal). The room
    ///    decides: if its event landed, it counts when it arrives, as any
    ///    action the room holds; if not, the move the post showed is gone when
    ///    the fold reads the room, silently. This is the one known silent case.
    ///    The same holds when one call's try lost its answer and a later try of
    ///    that call was refused: the post was answered `rejected`, and an event
    ///    of it that landed appears when it arrives.
    /// 7. **Its event returns.** After every absorb (the live feed, any read),
    ///    ask `SpiralAppPostState::settle_returned_write` for each write on the
    ///    way whose event ID the app doesn't know, and do as the outcome says
    ///    (`Landed` counts, nothing told; a lost one is sent again once or
    ///    refused with the line, as `settle_own_write` answers). A copy under
    ///    the same transaction ID after the first is `Duplicate`: redacted, no
    ///    move. A write the app let go is never asked about.
    ///
    /// A refusal no longer depends on whether the reader touched the post:
    /// in the swap, the apps' `recentTouch` (Android `SpiralPostActivation`,
    /// iOS `SpiralAppSession`) becomes `SpiralPostTouches::is_recent(now)`.
    ///
    /// The promise lasts as long as the process: the writes on the way are
    /// in memory, and a send cut during its preparation never lands if the
    /// app dies. Reopened, the post reads its state from the room, which
    /// shows what was sent.
    #[error("the write may have been sent")]
    MaybeSent,
    /// Anything else: the request, the network, the content.
    #[error("{msg}")]
    Generic { msg: String, details: Option<String> },
}

impl From<matrix_sdk::Error> for RawSendError {
    fn from(error: matrix_sdk::Error) -> Self {
        match QueueWedgeError::from(SdkQueueWedgeError::from(&error)) {
            QueueWedgeError::InsecureDevices { user_device_map } => {
                Self::InsecureDevices { user_device_map }
            }
            QueueWedgeError::IdentityViolations { users } => Self::IdentityViolations { users },
            QueueWedgeError::CrossVerificationRequired => Self::CrossVerificationRequired,
            QueueWedgeError::ExpiredAccessToken
            | QueueWedgeError::MissingMediaContent
            | QueueWedgeError::InvalidMimeType { .. }
            | QueueWedgeError::GenericApiError { .. } => {
                // Every other failure as the FFI would have reported it —
                // an API error keeps its errcode in the message.
                let client_error = ClientError::from(error);
                let details = match &client_error {
                    ClientError::Generic { details, .. }
                    | ClientError::MatrixApi { details, .. } => details.clone(),
                    ClientError::ContentScanner { .. } => None,
                };
                Self::Generic { msg: client_error.to_string(), details }
            }
        }
    }
}

impl Room {
    /// [`Room::send_raw_returning_event_id`], with a write's send tried and
    /// bounded by `limits` ([`WRITE_LIMITS`] but in tests).
    async fn send_raw_within(
        &self,
        event_type: String,
        content: String,
        transaction_id: Option<String>,
        limits: WriteLimits,
        start: Option<SpiralWriteStart>,
        may_have_sent: bool,
    ) -> Result<String, RawSendError> {
        let content_json: serde_json::Value =
            serde_json::from_str(&content).map_err(|e| RawSendError::Generic {
                msg: format!("Failed to parse JSON: {e}"),
                details: Some(format!("{e:?}")),
            })?;

        let is_write =
            transaction_id.as_deref().is_some_and(|id| id.starts_with(WRITE_TRANSACTION_ID_PREFIX));
        // A fresh transaction ID makes a new event: what an earlier call may
        // have sent says nothing of it.
        let may_have_sent = may_have_sent && transaction_id.is_some();
        let bound = write_bound(limits.bound, start);
        if is_write && bound.is_none() {
            // The shell has given up on it already: nothing is sent now.
            return Err(if may_have_sent {
                RawSendError::MaybeSent
            } else {
                RawSendError::Generic {
                    msg: "the write's bound had passed before its send".to_owned(),
                    details: None,
                }
            });
        }
        let transaction_id = transaction_id.map(OwnedTransactionId::from);
        if let (Some(transaction_id), Some(bound)) = (&transaction_id, bound.filter(|_| is_write)) {
            let mut tries = WriteTries { may_be_taken: may_have_sent, under_way: false };
            // Dropping the tries at the bound starts no further try, but takes
            // back no request already at the server.
            let sent = tokio::time::timeout(
                bound,
                self.try_write(&event_type, &content_json, transaction_id, limits, &mut tries),
            )
            .await;
            return match sent {
                Ok(Ok(event_id)) => Ok(event_id),
                Ok(Err(error)) => Err(write_failure(&tries, Some(error))),
                Err(_) => Err(write_failure(&tries, None)),
            };
        }

        let mut send = self.inner.send_raw(&event_type, content_json);
        if let Some(transaction_id) = &transaction_id {
            let config = self.inner.client().request_config().retry_limit(IDEMPOTENT_SEND_ATTEMPTS);
            send = send.with_transaction_id(transaction_id).with_request_config(config);
        }
        match send.await {
            Ok(sent) => Ok(sent.response.event_id.to_string()),
            Err(error) => Err(send_failure(error, may_have_sent)),
        }
    }

    /// A write's send, tried here rather than by the client, so that every
    /// try's failure is seen ([`failed_try`]) and `tries` says whether any may
    /// have been taken: up to `limits.attempts` tries of `limits.try_timeout`
    /// each, every one under `transaction_id`, with the client's waits between
    /// them (0.5 s doubling, each capped at `limits.retry_wait`; a 429's
    /// `retry_after` as the server asks). A try is the whole send, its
    /// preparation included.
    async fn try_write(
        &self,
        event_type: &str,
        content: &serde_json::Value,
        transaction_id: &OwnedTransactionId,
        limits: WriteLimits,
        tries: &mut WriteTries,
    ) -> Result<String, matrix_sdk::Error> {
        let config =
            self.inner.client().request_config().retry_limit(1).timeout(limits.try_timeout);
        let mut wait = Duration::from_millis(500).min(limits.retry_wait);
        let mut attempt = 1;
        loop {
            tries.under_way = true;
            let sent = self
                .inner
                .send_raw(event_type, content.clone())
                .with_transaction_id(transaction_id)
                .with_request_config(config)
                .await;
            tries.under_way = false;
            let error = match sent {
                Ok(sent) => return Ok(sent.response.event_id.to_string()),
                Err(error) => error,
            };
            let failed = failed_try(&error);
            tries.may_be_taken |= failed.may_be_taken;
            match failed.again {
                Some(after) if attempt < limits.attempts => {
                    tokio::time::sleep(after.unwrap_or(wait)).await;
                    wait = wait.saturating_mul(2).min(limits.retry_wait);
                    attempt += 1;
                }
                _ => return Err(error),
            }
        }
    }
}

#[matrix_sdk_ffi_macros::export]
impl Room {
    /// `send_raw`, returning the event id the server assigned, and saying
    /// WHY when encryption refused the recipients.
    ///
    /// A caller that wants to START a thread on what it just sent needs
    /// the id — the thread's root is named by it (Brief 0066 step 6: the
    /// request for an Interactive Post is the root, the drafts are the
    /// replies). `send_raw` throws the id away; this one keeps it.
    ///
    /// With `transaction_id` (a post's write names the one its
    /// `SpiralPendingWrite` carries: `SpiralPreparedWrite`'s for a write the
    /// person made, `SpiralWriteOutcome::Resend`'s for a resend), every try
    /// goes under it, in this
    /// call and in any later one: the server keeps one event however often
    /// it is tried, and a retry after a lost answer returns that event's id.
    ///
    /// How long it is tried depends on the id:
    /// - a write's (`spiral-write-`): the whole call, preparation included,
    ///   answers within [`WRITE_SEND_BOUND`] (29 s) of `start`, the host's
    ///   start on the write (none: the call's own start), before the shell's
    ///   bridge gives up at 30 s. Past it, or when the tries fail and any of
    ///   them may have reached the server, [`RawSendError::MaybeSent`]: the
    ///   send may still land, and a later try of the app's own under the same
    ///   id returns the one event if the server took it. When no try may have
    ///   (every one failed to connect, or was refused with a 4xx), the error is
    ///   «not sent» (`Generic`, or an encryption refusal). A start already 29 s
    ///   back sends nothing and answers `Generic`;
    /// - a resend's (`spiral-resend-`), or any other: network failures are
    ///   tried again until the client's own backoff gives up, after 15 minutes
    ///   of waits between tries, each try also taking up to the request
    ///   timeout. `start` is not used.
    ///
    /// Without it, the send is the client's as before: a fresh transaction
    /// id, the client's retries.
    ///
    /// `may_have_sent`: an earlier call under the same `transaction_id`
    /// answered [`RawSendError::MaybeSent`] (or the app holds the write as
    /// maybe sent). Then this call never answers «not sent»: any failure but
    /// an encryption refusal is `MaybeSent`, as a try of that earlier call may
    /// have made the event; an encryption refusal stops the write, which the
    /// host lets go with nothing said. It is an argument rather than a field
    /// of `start` because a lost write's resend is sent without a start.
    /// Ignored without a `transaction_id`. The host's steps are on
    /// [`RawSendError::MaybeSent`].
    #[uniffi::method(default(transaction_id = None, start = None, may_have_sent = false))]
    pub async fn send_raw_returning_event_id(
        &self,
        event_type: String,
        content: String,
        transaction_id: Option<String>,
        start: Option<SpiralWriteStart>,
        may_have_sent: bool,
    ) -> Result<String, RawSendError> {
        self.send_raw_within(
            event_type,
            content,
            transaction_id,
            WRITE_LIMITS,
            start,
            may_have_sent,
        )
        .await
    }

    /// Set the local trust of the given devices to `LocalTrust::Ignored`, so
    /// the next send shares its room key with them despite their owner not
    /// having signed them — the user's answer to
    /// [`RawSendError::InsecureDevices`].
    ///
    /// `ignore_device_trust_and_resend` without the resend: a raw send has no
    /// send-queue item to resend, and the caller sends again itself.
    pub async fn ignore_device_trust(
        &self,
        devices: HashMap<String, Vec<String>>,
    ) -> Result<(), ClientError> {
        let encryption = self.inner.client().encryption();

        for (user_id, device_ids) in devices {
            let user_id = UserId::parse(user_id)?;

            for device_id in device_ids {
                let device_id: OwnedDeviceId = device_id.into();

                if let Some(device) = encryption.get_device(&user_id, &device_id).await? {
                    device.set_local_trust(LocalTrust::Ignored).await?;
                }
            }
        }

        Ok(())
    }

    /// Withdraw the verification of the given users, so a changed identity
    /// no longer blocks sending — the user's answer to
    /// [`RawSendError::IdentityViolations`].
    ///
    /// `withdraw_verification_and_resend` without the resend, for the same
    /// reason as [`Self::ignore_device_trust`].
    pub async fn withdraw_verification(&self, user_ids: Vec<String>) -> Result<(), ClientError> {
        let encryption = self.inner.client().encryption();

        for user_id in user_ids {
            let user_id = UserId::parse(user_id)?;

            if let Some(identity) = encryption.get_user_identity(&user_id).await? {
                identity.withdraw_verification().await?;
            }
        }

        Ok(())
    }
}

/// Why an observed event was delivered.
#[derive(Clone, Copy, Debug, uniffi::Enum)]
pub enum SpiralEventOrigin {
    /// It arrived in a `/sync` response.
    Sync,
    /// It arrived through back-pagination.
    Pagination,
    /// The cache produced it rather than the network: the initial snapshot, or
    /// an event that has just been re-decrypted because its room key finally
    /// arrived. Either way the caller may already hold this `event_id` and
    /// must treat the delivery as an upsert, not as a new event.
    Cache,
}

impl From<EventsOrigin> for SpiralEventOrigin {
    fn from(origin: EventsOrigin) -> Self {
        match origin {
            EventsOrigin::Sync => Self::Sync,
            EventsOrigin::Pagination => Self::Pagination,
            EventsOrigin::Cache => Self::Cache,
        }
    }
}

/// One observed event, as raw (decrypted) JSON.
#[derive(Clone, Debug, uniffi::Record)]
pub struct SpiralObservedEvent {
    /// Stable key. The same event may be delivered more than once — on
    /// re-decryption, on a duplicate sync, after a lag reset — so callers
    /// upsert on this rather than appending.
    pub event_id: String,
    /// The `type` field, e.g. `com.spiral.app.action`.
    pub event_type: String,
    /// The event as it would appear in `/sync` (no `room_id`), decrypted
    /// unless `is_utd`.
    pub event_json: String,
    /// `origin_server_ts`. Deliveries are NOT ordered by it, so a caller that
    /// folds these must sort first.
    pub timestamp: Option<u64>,
    pub origin: SpiralEventOrigin,
    /// True while this event is still an undecryptable `m.room.encrypted`.
    /// The SDK will deliver it again, decrypted, if the key arrives — as long
    /// as the subscription is still alive.
    pub is_utd: bool,
}

/// Receives events of the requested types as they reach the room.
#[matrix_sdk_ffi_macros::export(callback_interface)]
pub trait SpiralEventListener: SendOutsideWasm + SyncOutsideWasm {
    /// Called with a batch of matching events. May repeat an `event_id`
    /// already delivered; see [`SpiralObservedEvent::event_id`].
    fn on_events(&self, events: Vec<SpiralObservedEvent>);
}

/// A type-filtered view over one room's event cache.
#[derive(uniffi::Object)]
pub struct SpiralEventObserver {
    room: AsyncRuntimeDropped<SdkRoom>,
    cache: RoomEventCache,
}

#[matrix_sdk_ffi_macros::export]
impl SpiralEventObserver {
    /// Deliver every cached event whose `type` is in `event_types`, then every
    /// later one, until the returned handle is dropped.
    ///
    /// Matching is exact, not a prefix: pass every type you want.
    ///
    /// An Interactive Post action that came in the clear is never delivered
    /// in an encrypted room: a server could have written it
    /// (`spiral_app_state::clear_action_counts`). While this device doesn't
    /// know whether the room is encrypted, one is held back and the server is
    /// asked, again at each later update and, between updates, ever more
    /// rarely; everything else is delivered, an update at most 10 s late for
    /// the question. Once the room is known not
    /// to be encrypted, the cached events are delivered again, with those held
    /// back.
    pub async fn subscribe(
        &self,
        event_types: Vec<String>,
        listener: Box<dyn SpiralEventListener>,
    ) -> Result<Arc<TaskHandle>, ClientError> {
        // `subscribe` hands back the snapshot and the stream under one lock,
        // so an event cannot slip between them.
        let (initial, mut subscriber) = self.cache.subscribe().await?;

        // The snapshot goes out BEFORE the task is spawned. Upstream learned
        // this the hard way in `Timeline::add_listener` (#3535): spawn first
        // and a listener can be handed an update for state it has not been
        // given yet.
        let feed = Feed { room: self.room.clone(), event_types, listener };
        let mut holds_back = feed.deliver(&initial, SpiralEventOrigin::Cache);

        let cache = self.cache.clone();
        let mut retry_in = FIRST_HELD_BACK_RETRY;

        Ok(Arc::new(TaskHandle::new(get_runtime_handle().spawn(async move {
            loop {
                // Tried again at every update, and while there is none, until
                // the room's encryption is known: a sync that brings an update
                // usually brings it too.
                if holds_back
                    && let Ok(encryption) =
                        known_encryption(&feed.room, ENCRYPTION_READ_BOUND).await
                {
                    holds_back = false;
                    if encryption == RoomEncryption::NotEncrypted {
                        match cache.events().await {
                            Ok(events) => {
                                feed.deliver(&events, SpiralEventOrigin::Cache);
                            }
                            Err(error) => {
                                error!(?error, "could not re-read the room event cache");
                                break;
                            }
                        }
                    }
                }

                let update = tokio::select! {
                    update = subscriber.recv() => update,
                    () = tokio::time::sleep(retry_in), if holds_back => {
                        retry_in = (retry_in * 2).min(LAST_HELD_BACK_RETRY);
                        continue;
                    }
                };

                match update {
                    Ok(RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs {
                        diffs,
                        origin,
                    })) => {
                        holds_back |= feed.deliver(&events_from_diffs(diffs), origin.into());
                    }

                    // Read markers, membership and ephemeral events carry no
                    // timeline event for us to match on.
                    Ok(_) => {}

                    Err(RecvError::Lagged(skipped)) => {
                        // The channel holds 32 updates. Falling behind loses
                        // events outright, so re-read the cache rather than
                        // carry on with a hole.
                        warn!(skipped, "lagged behind the room event cache; re-reading it");

                        match cache.events().await {
                            Ok(events) => {
                                holds_back |= feed.deliver(&events, SpiralEventOrigin::Cache);
                            }
                            Err(error) => {
                                error!(
                                    ?error,
                                    "could not re-read the room event cache after a lag"
                                );
                                break;
                            }
                        }
                    }

                    Err(RecvError::Closed) => break,
                }
            }
        }))))
    }
}

/// The waits between two questions about the room's encryption while an action
/// is held back and nothing else happens: each twice the one before.
const FIRST_HELD_BACK_RETRY: Duration = Duration::from_secs(2);
const LAST_HELD_BACK_RETRY: Duration = Duration::from_secs(60);

/// One subscription's listener, and what it is told.
struct Feed {
    room: AsyncRuntimeDropped<SdkRoom>,
    event_types: Vec<String>,
    listener: Box<dyn SpiralEventListener>,
}

impl Feed {
    /// Hand the listener the events of its types. Whether an action in the
    /// clear was held back because the room's encryption isn't known yet.
    fn deliver(&self, events: &[CachedEvent], origin: SpiralEventOrigin) -> bool {
        let encryption = room_encryption(&self.room);
        let batch = matching_events(events, &self.event_types, origin, encryption);
        if !batch.is_empty() {
            self.listener.on_events(batch);
        }
        encryption == RoomEncryption::Unknown && events.iter().any(is_clear_action)
    }
}

/// Pull every event a batch of diffs carries.
///
/// `Set` matters as much as the additions: it is how the cache announces that
/// an event it already held has changed — in practice, that a UTD has just
/// been decrypted. Dropping it would silently lose exactly the events this
/// subscription exists to recover. The removal-shaped diffs carry no event.
fn events_from_diffs(diffs: Vec<VectorDiff<CachedEvent>>) -> Vec<CachedEvent> {
    let mut events = Vec::new();

    for diff in diffs {
        match diff {
            VectorDiff::Append { values } | VectorDiff::Reset { values } => events.extend(values),
            VectorDiff::PushBack { value }
            | VectorDiff::PushFront { value }
            | VectorDiff::Insert { value, .. }
            | VectorDiff::Set { value, .. } => events.push(value),
            VectorDiff::Clear
            | VectorDiff::PopBack
            | VectorDiff::PopFront
            | VectorDiff::Remove { .. }
            | VectorDiff::Truncate { .. } => {}
        }
    }

    events
}

/// Keep the events whose type was asked for, as the FFI record, less the
/// actions [`is_refused_action`] drops in a room of `encryption`.
///
/// An event with no id is dropped: the caller's only way to deduplicate a
/// re-delivery is the id, so one without it cannot be handled safely.
fn matching_events(
    events: &[CachedEvent],
    event_types: &[String],
    origin: SpiralEventOrigin,
    encryption: RoomEncryption,
) -> Vec<SpiralObservedEvent> {
    events
        .iter()
        .filter(|event| !is_refused_action(event, encryption))
        .filter_map(|event| {
            let event_type = event.kind.event_type()?;
            if !event_types.iter().any(|wanted| wanted == &event_type) {
                return None;
            }

            Some(SpiralObservedEvent {
                event_id: event.event_id()?.to_string(),
                event_type,
                event_json: event.raw().json().get().to_owned(),
                timestamp: event.timestamp().map(|ts| ts.0.into()),
                origin,
                is_utd: event.kind.is_utd(),
            })
        })
        .collect()
}

#[cfg(test)]
#[path = "spiral_clear_action_tests.rs"]
pub(crate) mod clear_action_tests;

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use eyeball_im::VectorDiff;
    use matrix_sdk::{
        encryption::OlmError,
        ruma::{
            events::AnySyncTimelineEvent, owned_device_id, owned_user_id,
            room_version_rules::RoomVersionRules, serde::Raw,
        },
    };
    use matrix_sdk_base::{
        crypto::SessionRecipientCollectionError, event_cache::Event as CachedEvent,
    };
    use spiral_app_state::{
        EVENT_TYPE as ACTION_EVENT_TYPE, LOST_WRITE_REDACTION_REASON, RoomEncryption,
    };

    use super::{
        APP_MSGTYPE, GENERATING_MSGTYPE, NOTICE_MSGTYPE, RawSendError, SpiralEventOrigin,
        TOOL_SKIPPED_EVENT_TYPE, events_from_diffs, matching_events, spiral_event_filter,
    };

    fn cached(event_type: &str, event_id: &str) -> CachedEvent {
        CachedEvent::from_plaintext(
            Raw::new(&serde_json::json!({
                "type": event_type,
                "event_id": event_id,
                "sender": "@alice:spiral.md",
                "origin_server_ts": 1_700_000_000_000u64,
                "content": { "seq": 1 }
            }))
            .expect("valid raw event")
            .cast_unchecked(),
        )
    }

    fn wanted() -> Vec<String> {
        vec![ACTION_EVENT_TYPE.to_owned()]
    }

    fn raw_event(event_type: &str) -> AnySyncTimelineEvent {
        serde_json::from_value::<Raw<AnySyncTimelineEvent>>(serde_json::json!({
            "type": event_type,
            "event_id": "$event_1",
            "sender": "@agent:spiral.md",
            "origin_server_ts": 1_700_000_000_000u64,
            "content": { "app_id": "poll", "sha256": "abc" }
        }))
        .expect("valid raw event")
        .deserialize()
        .expect("deserialises")
    }

    /// A post as it travels: a message, with a body every other client can
    /// render and the artifact's details beside it.
    fn raw_message(msgtype: &str) -> AnySyncTimelineEvent {
        serde_json::from_value::<Raw<AnySyncTimelineEvent>>(serde_json::json!({
            "type": "m.room.message",
            "event_id": "$event_1",
            "sender": "@agent:spiral.md",
            "origin_server_ts": 1_700_000_000_000u64,
            "content": {
                "msgtype": msgtype,
                "body": "Where to?",
                "app_id": "poll",
                "sha256": "abc"
            }
        }))
        .expect("valid raw event")
        .deserialize()
        .expect("deserialises")
    }

    #[test]
    fn filter_should_pass_app_post_msgtype() {
        let rules = RoomVersionRules::V11;
        assert!(spiral_event_filter(&raw_message(APP_MSGTYPE), &rules));
    }

    #[test]
    fn filter_should_pass_the_generating_marker() {
        let rules = RoomVersionRules::V11;
        assert!(spiral_event_filter(&raw_message(GENERATING_MSGTYPE), &rules));
    }

    #[test]
    fn filter_should_pass_a_notice() {
        let rules = RoomVersionRules::V11;
        assert!(spiral_event_filter(&raw_message(NOTICE_MSGTYPE), &rules));
    }

    #[test]
    fn filter_should_drop_other_unknown_msgtypes() {
        // The arm is for OUR msgtype, not for unknown ones in general:
        // otherwise anyone's private message shape would render as a post.
        let rules = RoomVersionRules::V11;
        assert!(!spiral_event_filter(&raw_message("com.example.unknown"), &rules));
    }

    #[test]
    fn filter_should_drop_a_post_shaped_custom_event() {
        // The old shape. A post is a message now; a custom event carrying the
        // same fields is not one, and must not sneak in through the old door.
        let rules = RoomVersionRules::V11;
        assert!(!spiral_event_filter(&raw_event("com.spiral.app"), &rules));
    }

    #[test]
    fn filter_should_drop_action_type() {
        let rules = RoomVersionRules::V11;
        assert!(!spiral_event_filter(&raw_event(ACTION_EVENT_TYPE), &rules));
    }

    #[test]
    fn filter_should_drop_other_unknown_types() {
        let rules = RoomVersionRules::V11;
        assert!(!spiral_event_filter(&raw_event("com.example.unknown"), &rules));
    }

    /// The agent-tools fallback (Brief 0066 § 5.89): without it a room with
    /// no grant shows the owner nothing when their agent's tools change.
    #[test]
    fn filter_should_pass_the_agent_tools_fallback() {
        let rules = RoomVersionRules::V11;
        assert!(spiral_event_filter(&raw_event("com.spiral.tools.changed"), &rules));
    }

    /// Exact type, not a family: the state row's own type as a message, or a
    /// longer name, is somebody else's event.
    #[test]
    fn filter_should_drop_types_next_to_the_fallback() {
        let rules = RoomVersionRules::V11;
        assert!(!spiral_event_filter(&raw_event("com.spiral.tools"), &rules));
        assert!(!spiral_event_filter(&raw_event("com.spiral.tools.changed.v2"), &rules));
    }

    /// The «Not translated» marker (`DESIGNS/skipped-translation-marker.md`):
    /// the apps read it as a timeline item, like the tools fallback.
    #[test]
    fn filter_should_pass_the_tool_skipped_marker() {
        let rules = RoomVersionRules::V11;
        assert!(spiral_event_filter(&raw_event(TOOL_SKIPPED_EVENT_TYPE), &rules));
    }

    /// Exact type, not a family: a longer or shorter name is somebody
    /// else's event.
    #[test]
    fn filter_should_drop_types_next_to_the_marker() {
        let rules = RoomVersionRules::V11;
        assert!(!spiral_event_filter(&raw_event("com.spiral.tool.skipped.v2"), &rules));
        assert!(!spiral_event_filter(&raw_event("com.spiral.tool"), &rules));
    }

    /// A redacted marker draws nothing: upstream's filter would show it as
    /// a «Message deleted» row, and a moderator removing an agent's recent
    /// messages would stack those rows up for everyone.
    #[test]
    fn filter_should_drop_a_redacted_tool_skipped_marker() {
        let rules = RoomVersionRules::V11;
        let redacted = serde_json::from_value::<Raw<AnySyncTimelineEvent>>(serde_json::json!({
            "type": "com.spiral.tool.skipped",
            "event_id": "$marker",
            "sender": "@agent-a:spiral.md",
            "origin_server_ts": 1_700_000_000_000u64,
            "content": {},
            "unsigned": { "redacted_because": {
                "type": "m.room.redaction",
                "event_id": "$redaction",
                "sender": "@admin:spiral.md",
                "origin_server_ts": 1_700_000_000_001u64,
                "redacts": "$marker",
                "content": { "redacts": "$marker" }
            } }
        }))
        .expect("valid raw event")
        .deserialize()
        .expect("deserialises");

        assert!(!spiral_event_filter(&redacted, &rules));
    }

    /// An event as `/sync` brings it, or with its `room_id` as `/messages`
    /// does.
    fn shaped(mut event: serde_json::Value, room_id: Option<&str>) -> serde_json::Value {
        if let Some(room_id) = room_id {
            event["room_id"] = room_id.into();
        }
        event
    }

    fn text_json(event_id: &str, ts: u64, room_id: Option<&str>) -> serde_json::Value {
        shaped(
            serde_json::json!({
                "type": "m.room.message",
                "event_id": event_id,
                "sender": "@alice:spiral.md",
                "origin_server_ts": ts,
                "content": { "msgtype": "m.text", "body": "hi" }
            }),
            room_id,
        )
    }

    fn action_json(event_id: &str, ts: u64) -> serde_json::Value {
        serde_json::json!({
            "type": ACTION_EVENT_TYPE,
            "event_id": event_id,
            "sender": "@alice:spiral.md",
            "origin_server_ts": ts,
            "content": {
                "m.relates_to": { "rel_type": "m.reference", "event_id": "$post" },
                "seq": 2,
                "op": { "set": { "path": "votes.alice", "value": "b" } }
            }
        })
    }

    /// An action the app redacted after it lost: no content, its type kept.
    fn redacted_action_json(event_id: &str, ts: u64, room_id: Option<&str>) -> serde_json::Value {
        shaped(
            serde_json::json!({
                "type": ACTION_EVENT_TYPE,
                "event_id": event_id,
                "sender": "@alice:spiral.md",
                "origin_server_ts": ts,
                "content": {},
                "unsigned": { "redacted_because": {
                    "type": "m.room.redaction",
                    "event_id": format!("{event_id}-redaction"),
                    "sender": "@alice:spiral.md",
                    "origin_server_ts": ts + 1,
                    "redacts": event_id,
                    "content": { "redacts": event_id }
                } }
            }),
            room_id,
        )
    }

    fn timeline_event(json: serde_json::Value) -> AnySyncTimelineEvent {
        serde_json::from_value::<Raw<AnySyncTimelineEvent>>(json)
            .expect("valid raw event")
            .deserialize()
            .expect("deserialises")
    }

    /// An action this device can't decrypt: no key for its session.
    fn utd_json(event_id: &str, ts: u64) -> serde_json::Value {
        serde_json::json!({
            "type": "m.room.encrypted",
            "event_id": event_id,
            "sender": "@alice:spiral.md",
            "origin_server_ts": ts,
            "content": {
                "algorithm": "m.megolm.v1.aes-sha2",
                "ciphertext": "AwgAEnACgAkLmt6qF84IK++J7UDH2Za1YVchHyprqTqsg2yyOwAtHaZTwyNg37afzg8f3r9IsN9r4RNFg7MaZencUJe4qvELiDiopUjy5wYVDAtqdBzer5bWRD9ldxp1FLgbQvBcjkkywYjCsmsq6+hArLd9oAQZnGKn/qLxK5Ac+/S0j62LrOPFvW2T7+mWjZT7S5I8zpaM58pJoE",
                "device_id": "DEVICE",
                "sender_key": "peI8ru5dIq9t1GjoEO6hTimhXR5MhPj4dg5Ib7xuxKk",
                "session_id": "3Dl8n1uYSIKZ8D3K9jLDz5tVEoOHVAnSY5I7uyqtKhg"
            }
        })
    }

    /// A lost move or vote, redacted by the app, is no «Message deleted»
    /// row where its type is still known: the room isn't encrypted, or this
    /// device's event cache still holds the decrypted copy; in the shape a
    /// sync gives or a back pagination does (`room_id` beside it). One never
    /// decrypted, or refetched after a cache clear, is the known case below.
    #[test]
    fn filter_should_drop_a_redacted_action() {
        let rules = RoomVersionRules::V11;
        let synced = timeline_event(redacted_action_json("$a", 1, None));
        let paginated = timeline_event(redacted_action_json("$a", 1, Some("!game:spiral.md")));
        assert!(!spiral_event_filter(&synced, &rules));
        assert!(!spiral_event_filter(&paginated, &rules));
    }

    /// An action a device never decrypted, redacted by its own sender with
    /// the lost write's reason: what a phone that was offline, a new phone or
    /// a back pagination meets. Its redaction comes from `/sync` in the older
    /// shape (`redacts` beside the content) or v11's (`redacts` in it).
    fn lost_write_json(
        event_type: &str,
        redacter: &str,
        reason: Option<&str>,
        room_id: Option<&str>,
    ) -> serde_json::Value {
        let mut event = redacted_action_json("$lost", 1, room_id);
        event["type"] = event_type.into();
        let because = &mut event["unsigned"]["redacted_because"];
        because["sender"] = redacter.into();
        if let Some(reason) = reason {
            because["content"]["reason"] = reason.into();
        }
        event
    }

    /// No «Message deleted» row for a lost move a device meets already
    /// redacted as an `m.room.encrypted`, in the shape a sync gives or a back
    /// pagination does, under either room version's redaction.
    #[test]
    fn filter_should_drop_an_encrypted_event_its_sender_redacted_as_a_lost_write() {
        let reason = Some(LOST_WRITE_REDACTION_REASON);
        let synced = lost_write_json("m.room.encrypted", "@alice:spiral.md", reason, None);
        let paginated = lost_write_json(
            "m.room.encrypted",
            "@alice:spiral.md",
            reason,
            Some("!game:spiral.md"),
        );
        let mut older_shape = synced.clone();
        older_shape["unsigned"]["redacted_because"]["content"]
            .as_object_mut()
            .expect("the redaction's content")
            .remove("redacts");
        for rules in [RoomVersionRules::V10, RoomVersionRules::V11] {
            for event in [&synced, &paginated, &older_shape] {
                assert!(!spiral_event_filter(&timeline_event(event.clone()), &rules), "{event}");
            }
        }
    }

    /// Only the event's own sender hides it: a moderator's removal with the
    /// same reason still shows.
    #[test]
    fn filter_should_show_a_lost_write_reason_given_by_someone_else() {
        let rules = RoomVersionRules::V11;
        let event = lost_write_json(
            "m.room.encrypted",
            "@mod:spiral.md",
            Some(LOST_WRITE_REDACTION_REASON),
            None,
        );
        assert!(spiral_event_filter(&timeline_event(event), &rules));
    }

    /// Every redaction before this rule carries no reason, and a person's
    /// own deletion carries none or another: an encrypted event redacted so
    /// still shows as «Message deleted», as any deleted message does.
    #[test]
    fn filter_should_show_an_encrypted_event_redacted_without_the_reason() {
        let rules = RoomVersionRules::V11;
        for reason in [None, Some("spam"), Some("com.spiral.app.lost_write ")] {
            let event = lost_write_json("m.room.encrypted", "@alice:spiral.md", reason, None);
            assert!(spiral_event_filter(&timeline_event(event), &rules), "{reason:?}");
        }
    }

    /// The reason hides only what may have been a move: a text message
    /// redacted with it is still «Message deleted».
    #[test]
    fn filter_should_show_a_message_redacted_with_the_reason() {
        let rules = RoomVersionRules::V11;
        let event = lost_write_json(
            "m.room.message",
            "@alice:spiral.md",
            Some(LOST_WRITE_REDACTION_REASON),
            None,
        );
        assert!(spiral_event_filter(&timeline_event(event), &rules));
    }

    /// An undecryptable event that isn't redacted is upstream's, as before.
    #[test]
    fn filter_should_keep_an_undecryptable_event_that_is_not_redacted() {
        let rules = RoomVersionRules::V11;
        assert!(spiral_event_filter(&timeline_event(utd_json("$utd", 1)), &rules));
    }

    /// The rule is for the action alone: an action is still no row, and a
    /// deleted message, a post included (redacted, its `msgtype` is gone),
    /// is still upstream's «Message deleted».
    #[test]
    fn filter_should_keep_the_rest_as_it_was_beside_a_redacted_action() {
        let rules = RoomVersionRules::V11;
        assert!(!spiral_event_filter(&timeline_event(action_json("$a", 1)), &rules));
        let mut deleted = redacted_action_json("$m", 1, None);
        deleted["type"] = "m.room.message".into();
        assert!(spiral_event_filter(&timeline_event(deleted), &rules));
    }

    /// The event ids of the rows the FFI room's live timeline holds once a
    /// back pagination met a redacted action and syncs brought an action
    /// redacted later and one already redacted, on the `All` arm or the
    /// `EventFilter` arm.
    async fn rows_after_syncs_and_a_back_pagination(is_event_filter_arm: bool) -> Vec<String> {
        use std::time::Duration;

        use matrix_sdk::{
            ruma::{events::AnyTimelineEvent, room_id},
            test_utils::mocks::{MatrixMockServer, RoomMessagesResponseTemplate},
        };
        use matrix_sdk_test::JoinedRoomBuilder;
        use matrix_sdk_ui::timeline::{TimelineEventFilter, TimelineReadReceiptTracking};

        use crate::{
            room::Room,
            timeline::configuration::{
                DateDividerMode, TimelineConfiguration, TimelineFilter, TimelineFocus,
            },
        };

        let sync = |json: serde_json::Value| -> Raw<AnySyncTimelineEvent> {
            Raw::new(&json).expect("valid raw event").cast_unchecked()
        };
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let room_id = room_id!("!game:spiral.md");
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room_id)
                    .set_timeline_prev_batch("before".to_owned())
                    .add_timeline_event(sync(text_json("$m2", 2000, None))),
            )
            .await;
        server.mock_room_state_encryption().plain().mount().await;

        let room = Room::new(client.get_room(room_id).expect("the room is joined"), None);
        let filter = if is_event_filter_arm {
            TimelineFilter::EventFilter { filter: TimelineEventFilter::Exclude(vec![]) }
        } else {
            TimelineFilter::All
        };
        let timeline = room
            .timeline_with_configuration(TimelineConfiguration {
                focus: TimelineFocus::Live { hide_threaded_events: false },
                filter,
                internal_id_prefix: None,
                date_divider_mode: DateDividerMode::Daily,
                track_read_receipts: TimelineReadReceiptTracking::Disabled,
                report_utds: false,
            })
            .await
            .expect("the timeline builds");

        // A reload: the back pagination meets the action already redacted.
        let older: Vec<Raw<AnyTimelineEvent>> = [
            redacted_action_json("$a1", 1500, Some(room_id.as_str())),
            text_json("$m1", 1000, Some(room_id.as_str())),
        ]
        .iter()
        .map(|json| Raw::new(json).expect("valid raw event").cast_unchecked())
        .collect();
        server
            .mock_room_messages()
            .ok(RoomMessagesResponseTemplate::default().events(older))
            .mock_once()
            .mount()
            .await;
        timeline.inner.paginate_backwards(20).await.expect("the back pagination runs");

        // Live: an action the app redacts in the next sync, and one the
        // sync brings already redacted; `$m3` comes after both.
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room_id).add_timeline_event(sync(action_json("$a2", 2100))),
            )
            .await;
        let redaction = serde_json::json!({
            "type": "m.room.redaction",
            "event_id": "$r2",
            "sender": "@alice:spiral.md",
            "origin_server_ts": 2200,
            "redacts": "$a2",
            "content": { "redacts": "$a2" }
        });
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room_id)
                    .add_timeline_event(sync(redaction))
                    .add_timeline_event(sync(redacted_action_json("$a3", 2300, None)))
                    .add_timeline_event(sync(text_json("$m3", 2400, None))),
            )
            .await;

        // Events are handled in order: once `$m1` and `$m3` are rows, every
        // event before them was handled too.
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let rows: Vec<String> = timeline
                    .inner
                    .items()
                    .await
                    .iter()
                    .filter_map(|item| item.as_event()?.event_id().map(ToString::to_string))
                    .collect();
                if rows.iter().any(|id| id == "$m1") && rows.iter().any(|id| id == "$m3") {
                    return rows;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the messages are rows within 5 seconds")
    }

    /// The rows of a live timeline (`EventFilter` arm, as the apps build it)
    /// once a back pagination met `older` and one sync brought `synced`, in
    /// order; then, when `later` is given, one more sync with it. Waits for
    /// the text messages `$m1` (oldest) and `$m3` (last) to be rows. With
    /// `encrypted`, the room is an encrypted one.
    async fn rows_after(
        encrypted: bool,
        older: Vec<serde_json::Value>,
        synced: Vec<serde_json::Value>,
        later: Vec<serde_json::Value>,
    ) -> Vec<String> {
        use std::time::Duration;

        use matrix_sdk::{
            ruma::{events::AnyTimelineEvent, room_id},
            test_utils::mocks::{MatrixMockServer, RoomMessagesResponseTemplate},
        };
        use matrix_sdk_test::JoinedRoomBuilder;
        use matrix_sdk_ui::timeline::{TimelineEventFilter, TimelineReadReceiptTracking};

        use crate::{
            room::Room,
            timeline::configuration::{
                DateDividerMode, TimelineConfiguration, TimelineFilter, TimelineFocus,
            },
        };

        let sync = |json: &serde_json::Value| -> Raw<AnySyncTimelineEvent> {
            Raw::new(json).expect("valid raw event").cast_unchecked()
        };
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let room_id = room_id!("!game:spiral.md");
        let mut first = JoinedRoomBuilder::new(room_id)
            .set_timeline_prev_batch("before".to_owned())
            .add_timeline_event(sync(&text_json("$m2", 2000, None)));
        if encrypted {
            let factory = matrix_sdk_test::event_factory::EventFactory::new()
                .room(room_id)
                .sender(matrix_sdk::ruma::user_id!("@alice:spiral.md"));
            first = first.add_state_event(factory.room_encryption());
            server.mock_room_state_encryption().encrypted().mount().await;
        } else {
            server.mock_room_state_encryption().plain().mount().await;
        }
        server.sync_room(&client, first).await;

        let room = Room::new(client.get_room(room_id).expect("the room is joined"), None);
        if encrypted {
            assert!(
                room.latest_encryption_state().await.expect("the state").is_encrypted(),
                "the room is encrypted"
            );
        }
        let timeline = room
            .timeline_with_configuration(TimelineConfiguration {
                focus: TimelineFocus::Live { hide_threaded_events: false },
                filter: TimelineFilter::EventFilter {
                    filter: TimelineEventFilter::Exclude(vec![]),
                },
                internal_id_prefix: None,
                date_divider_mode: DateDividerMode::Daily,
                track_read_receipts: TimelineReadReceiptTracking::Disabled,
                report_utds: false,
            })
            .await
            .expect("the timeline builds");

        let older: Vec<Raw<AnyTimelineEvent>> = older
            .iter()
            .chain([&text_json("$m1", 1000, Some(room_id.as_str()))])
            .map(|json| Raw::new(json).expect("valid raw event").cast_unchecked())
            .collect();
        server
            .mock_room_messages()
            .ok(RoomMessagesResponseTemplate::default().events(older))
            .mock_once()
            .mount()
            .await;
        timeline.inner.paginate_backwards(20).await.expect("the back pagination runs");

        let mut builder = JoinedRoomBuilder::new(room_id);
        for event in &synced {
            builder = builder.add_timeline_event(sync(event));
        }
        if later.is_empty() {
            builder = builder.add_timeline_event(sync(&text_json("$m3", 2900, None)));
        }
        server.sync_room(&client, builder).await;
        if !later.is_empty() {
            let mut builder = JoinedRoomBuilder::new(room_id);
            for event in &later {
                builder = builder.add_timeline_event(sync(event));
            }
            builder = builder.add_timeline_event(sync(&text_json("$m3", 2900, None)));
            server.sync_room(&client, builder).await;
        }

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let rows: Vec<String> = timeline
                    .inner
                    .items()
                    .await
                    .iter()
                    .filter_map(|item| item.as_event()?.event_id().map(ToString::to_string))
                    .collect();
                if rows.iter().any(|id| id == "$m1") && rows.iter().any(|id| id == "$m3") {
                    return rows;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the messages are rows within 5 seconds")
    }

    /// A lost move met already redacted, as a back pagination or a sync
    /// brings it to a phone that never decrypted it, is no row; one redacted
    /// with no reason (every redaction before this rule) still is.
    #[tokio::test]
    async fn a_lost_write_met_redacted_is_no_row_live_or_back_paginated() {
        let reason = Some(LOST_WRITE_REDACTION_REASON);
        let alice = "@alice:spiral.md";
        // The event and what its redaction names, at both places.
        let rename = |event: &mut serde_json::Value, event_id: &str| {
            event["event_id"] = event_id.into();
            event["unsigned"]["redacted_because"]["redacts"] = event_id.into();
            event["unsigned"]["redacted_because"]["content"]["redacts"] = event_id.into();
        };
        let mut paginated =
            lost_write_json("m.room.encrypted", alice, reason, Some("!game:spiral.md"));
        rename(&mut paginated, "$lost1");
        paginated["origin_server_ts"] = 1500.into();
        let mut synced = lost_write_json("m.room.encrypted", alice, reason, None);
        rename(&mut synced, "$lost2");
        synced["origin_server_ts"] = 2100.into();
        let mut old_redaction = lost_write_json("m.room.encrypted", alice, None, None);
        rename(&mut old_redaction, "$old");
        old_redaction["origin_server_ts"] = 2200.into();
        let mut moderated = lost_write_json("m.room.encrypted", "@mod:spiral.md", reason, None);
        rename(&mut moderated, "$moderated");
        moderated["origin_server_ts"] = 2300.into();

        let rows =
            rows_after(false, vec![paginated], vec![synced, old_redaction, moderated], vec![])
                .await;
        assert_eq!(rows, ["$m1", "$m2", "$old", "$moderated", "$m3"]);
    }

    /// The live case, in an encrypted room: a phone holds a move it can't
    /// decrypt as a row (a UTD, no key for its session), then the move's own
    /// sender redacts it with the lost write's reason.
    /// The event cache replaces the held event with its redacted copy, the
    /// timeline asks the filter again, and the row goes. A UTD redacted live
    /// without the reason stays «Message deleted», as before.
    #[tokio::test]
    async fn a_utd_redacted_live_as_a_lost_write_leaves_no_row() {
        let redaction = |id: &str, redacts: &str, reason: Option<&str>| {
            let mut redaction = serde_json::json!({
                "type": "m.room.redaction",
                "event_id": id,
                "sender": "@alice:spiral.md",
                "origin_server_ts": 2200,
                "redacts": redacts,
                "content": { "redacts": redacts }
            });
            if let Some(reason) = reason {
                redaction["content"]["reason"] = reason.into();
            }
            redaction
        };
        let rows = rows_after(
            true,
            vec![],
            vec![utd_json("$utd", 2100), utd_json("$deleted", 2150)],
            vec![
                redaction("$r1", "$utd", Some(LOST_WRITE_REDACTION_REASON)),
                redaction("$r2", "$deleted", None),
            ],
        )
        .await;
        assert_eq!(rows, ["$m1", "$m2", "$deleted", "$m3"]);
    }

    /// Pins upstream: a lost write met redacted counts as no unread message
    /// (`marks_as_unread` skips a redacted event), beside a message that does.
    #[tokio::test]
    async fn a_lost_write_met_redacted_is_not_unread() {
        use matrix_sdk::{ruma::room_id, test_utils::mocks::MatrixMockServer};
        use matrix_sdk_test::JoinedRoomBuilder;

        let sync = |json: serde_json::Value| -> Raw<AnySyncTimelineEvent> {
            Raw::new(&json).expect("valid raw event").cast_unchecked()
        };
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let room_id = room_id!("!game:spiral.md");
        let room = server.sync_joined_room(&client, room_id).await;
        let (room_event_cache, _drop_handles) =
            client.event_cache().expect("an event cache").room(room_id).await.expect("its room");
        let (_, mut updates) = room_event_cache.subscribe().await.expect("subscribed");

        let lost = lost_write_json(
            "m.room.encrypted",
            "@alice:spiral.md",
            Some(LOST_WRITE_REDACTION_REASON),
            None,
        );
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room_id)
                    .add_timeline_event(sync(text_json("$m1", 1000, None)))
                    .add_timeline_event(sync(lost)),
            )
            .await;
        tokio::time::timeout(std::time::Duration::from_secs(5), updates.recv())
            .await
            .expect("the cache updates within 5 seconds")
            .expect("an update");

        assert_eq!(room.num_unread_messages(), 1, "the message alone");
    }

    /// Pins upstream: a lost write met redacted doesn't become the room's
    /// latest event (the builder skips a redacted event); the message before
    /// it stays the latest.
    #[tokio::test]
    async fn a_lost_write_met_redacted_is_not_the_latest_event() {
        use std::time::Duration;

        use matrix_sdk::{ruma::room_id, test_utils::mocks::MatrixMockServer};
        use matrix_sdk_test::JoinedRoomBuilder;

        let sync = |json: serde_json::Value| -> Raw<AnySyncTimelineEvent> {
            Raw::new(&json).expect("valid raw event").cast_unchecked()
        };
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let room_id = room_id!("!game:spiral.md");
        let room = server.sync_joined_room(&client, room_id).await;
        server.mock_room_state_encryption().plain().mount().await;
        let latest_events = client.latest_events().await.expect("latest events run");
        assert!(latest_events.listen_to_room(room_id).await.expect("listens"), "the room");

        let mut lost = lost_write_json(
            "m.room.encrypted",
            "@alice:spiral.md",
            Some(LOST_WRITE_REDACTION_REASON),
            None,
        );
        lost["origin_server_ts"] = 2000.into();
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room_id)
                    .add_timeline_event(sync(text_json("$m1", 1000, None)))
                    .add_timeline_event(sync(lost)),
            )
            .await;

        let latest = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(event_id) = room.latest_event().event_id() {
                    return event_id;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("a latest event within 5 seconds");
        // Both events came in one sync, so one computation decides; let any
        // later one land before reading again.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(latest.as_str(), "$m1");
        let settled = room.latest_event().event_id();
        assert_eq!(settled.as_deref().map(|id| id.as_str()), Some("$m1"));
    }

    const RESEND_TRANSACTION_ID: &str =
        "spiral-resend-122a5be009642048d54f4cb6a02ca4a70a848e26c576573393204f8154320164";

    /// A joined room whose resend PUT, under [`RESEND_TRANSACTION_ID`], loses
    /// the answers of its first `lost` tries (they come 3 s late, past the
    /// client's 1 s timeout; the server took them) and answers the rest at
    /// once with `answer`. The client's own config is `client`'s, timeout
    /// aside.
    async fn resend_room(
        client: matrix_sdk::config::RequestConfig,
        lost: u64,
        answer: wiremock::ResponseTemplate,
    ) -> (matrix_sdk::test_utils::mocks::MatrixMockServer, crate::room::Room) {
        use std::time::Duration;

        use matrix_sdk::{ruma::room_id, test_utils::mocks::MatrixMockServer};
        use wiremock::{
            Mock, ResponseTemplate,
            matchers::{method, path_regex},
        };

        let server = MatrixMockServer::new().await;
        let client = server
            .client_builder()
            .on_builder(|builder| builder.request_config(client.timeout(Duration::from_secs(1))))
            .build()
            .await;
        let room_id = room_id!("!game:spiral.md");
        server.sync_joined_room(&client, room_id).await;
        server.mock_room_state_encryption().plain().mount().await;
        let resend_path = format!(
            r"^/_matrix/client/v3/rooms/.*/send/com\.spiral\.app\.action/{RESEND_TRANSACTION_ID}$"
        );
        if lost > 0 {
            Mock::given(method("PUT"))
                .and(path_regex(resend_path.clone()))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_delay(Duration::from_secs(3))
                        .set_body_json(serde_json::json!({ "event_id": "$resent" })),
                )
                .up_to_n_times(lost)
                .with_priority(1)
                .mount(server.server())
                .await;
        }
        Mock::given(method("PUT"))
            .and(path_regex(resend_path))
            .respond_with(answer)
            .mount(server.server())
            .await;
        let room = crate::room::Room::new(client.get_room(room_id).expect("joined"), None);
        (server, room)
    }

    async fn resend(room: &crate::room::Room) -> Result<String, super::RawSendError> {
        room.send_raw_returning_event_id(
            ACTION_EVENT_TYPE.to_owned(),
            r#"{"seq":3}"#.to_owned(),
            Some(RESEND_TRANSACTION_ID.to_owned()),
            None,
            false,
        )
        .await
    }

    /// The paths of the sends that reached the server.
    async fn sends(server: &matrix_sdk::test_utils::mocks::MatrixMockServer) -> Vec<String> {
        server
            .server()
            .received_requests()
            .await
            .expect("requests are recorded")
            .into_iter()
            .filter(|request| request.url.path().contains("/send/"))
            .map(|request| request.url.path().to_owned())
            .collect()
    }

    fn all_under_the_resend_id(sends: &[String]) -> bool {
        sends.iter().all(|path| path.ends_with(&format!("/{RESEND_TRANSACTION_ID}")))
    }

    fn resent() -> wiremock::ResponseTemplate {
        wiremock::ResponseTemplate::new(200)
            .set_body_json(serde_json::json!({ "event_id": "$resent" }))
    }

    /// A lost write's resend goes under its transaction ID on every try: the
    /// first try's answer is lost (the server took it), the send tries again
    /// under the same ID and gets the event's ID, and a second call (the app
    /// asked again) goes under it too. The server keeps one event for it
    /// (Synapse's transaction cache, checked live).
    #[tokio::test]
    async fn a_resend_goes_under_its_transaction_id_on_every_try() {
        let client = matrix_sdk::config::RequestConfig::new().disable_retry();
        let (server, room) = resend_room(client, 1, resent()).await;

        assert_eq!(resend(&room).await.expect("the retry gets the answer"), "$resent");
        assert_eq!(resend(&room).await.expect("a second call too"), "$resent");

        let sends = sends(&server).await;
        assert!(sends.len() >= 3, "the lost try, its retry and the second call: {sends:?}");
        assert!(all_under_the_resend_id(&sends), "every try under the resend's ID: {sends:?}");
    }

    /// Three lost answers before the success: more tries than the apps'
    /// clients make on their own (`retry_limit(3)`, three tries in all), so
    /// the resend's own limit is what carries it.
    #[tokio::test]
    async fn a_resend_outlasts_the_clients_own_retries() {
        let client = matrix_sdk::config::RequestConfig::new().retry_limit(3);
        let (server, room) = resend_room(client, 3, resent()).await;

        assert_eq!(resend(&room).await.expect("the fourth try gets the answer"), "$resent");
        let sends = sends(&server).await;
        assert_eq!(sends.len(), 4, "three lost answers, then the one that came: {sends:?}");
        assert!(all_under_the_resend_id(&sends), "{sends:?}");
    }

    /// A refusal is no lost answer: a 403 under the resend's ID is not tried
    /// again.
    #[tokio::test]
    async fn a_refused_resend_is_tried_once() {
        let client = matrix_sdk::config::RequestConfig::new().disable_retry();
        let forbidden = wiremock::ResponseTemplate::new(403).set_body_json(
            serde_json::json!({ "errcode": "M_FORBIDDEN", "error": "not in the room" }),
        );
        let (server, room) = resend_room(client, 0, forbidden).await;

        assert!(resend(&room).await.is_err(), "the refusal is the answer");
        assert_eq!(sends(&server).await.len(), 1);
    }

    /// A homeserver's transaction cache, as Synapse keeps it per device: the
    /// first PUT under a transaction ID makes the event, every later one
    /// returns it (`synapse/rest/client/transactions.py`). The answers of the
    /// first `lost` PUTs come 3 s late, past the client's 1 s timeout: the
    /// server took them.
    struct Transactions {
        lost: usize,
        /// The status of every PUT after the lost ones, which makes no event;
        /// none: they are answered with the event.
        then: Option<u16>,
        puts: std::sync::atomic::AtomicUsize,
        /// `(transaction ID, content)` of every event made, in order.
        events: std::sync::Mutex<Vec<(String, serde_json::Value)>>,
    }

    #[derive(Clone)]
    struct Homeserver(std::sync::Arc<Transactions>);

    impl wiremock::Respond for Homeserver {
        fn respond(&self, request: &wiremock::Request) -> wiremock::ResponseTemplate {
            let put = self.0.puts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if put >= self.0.lost
                && let Some(status) = self.0.then
            {
                return wiremock::ResponseTemplate::new(status).set_body_json(
                    serde_json::json!({ "errcode": "M_UNKNOWN", "error": "not now" }),
                );
            }
            let path = request.url.path();
            let transaction_id = path.rsplit('/').next().expect("a path").to_owned();
            let content = serde_json::from_slice(&request.body).expect("a JSON body");
            let mut events = self.0.events.lock().expect("not poisoned");
            let at =
                events.iter().position(|(held, _)| *held == transaction_id).unwrap_or_else(|| {
                    events.push((transaction_id, content));
                    events.len() - 1
                });
            let answer = wiremock::ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({ "event_id": format!("$e{}", at + 1) }));
            if put < self.0.lost {
                answer.set_delay(std::time::Duration::from_secs(3))
            } else {
                answer
            }
        }
    }

    impl Homeserver {
        /// The events it holds, as the post reads them back.
        fn events(&self, sender: &str) -> Vec<String> {
            let events = self.0.events.lock().expect("not poisoned");
            events
                .iter()
                .enumerate()
                .map(|(at, (_, content))| {
                    serde_json::json!({
                        "type": ACTION_EVENT_TYPE, "event_id": format!("$e{}", at + 1),
                        "sender": sender, "origin_server_ts": 10 + at, "content": content,
                    })
                    .to_string()
                })
                .collect()
        }

        fn transaction_ids(&self) -> Vec<String> {
            let events = self.0.events.lock().expect("not poisoned");
            events.iter().map(|(transaction_id, _)| transaction_id.clone()).collect()
        }
    }

    /// A joined room on a [`Homeserver`] whose first answer is lost, and a
    /// client that makes no tries of its own: one call is one try unless the
    /// send goes under a transaction ID.
    async fn room_losing_the_first_answer()
    -> (matrix_sdk::test_utils::mocks::MatrixMockServer, crate::room::Room, Homeserver) {
        room_on(1, None).await
    }

    /// A joined room on a [`Homeserver`] that loses the first `lost` answers
    /// and answers the PUTs after them with `then`, if any.
    async fn room_on(
        lost: usize,
        then: Option<u16>,
    ) -> (matrix_sdk::test_utils::mocks::MatrixMockServer, crate::room::Room, Homeserver) {
        use std::time::Duration;

        use matrix_sdk::{
            config::RequestConfig, ruma::room_id, test_utils::mocks::MatrixMockServer,
        };
        use wiremock::{
            Mock,
            matchers::{method, path_regex},
        };

        let server = MatrixMockServer::new().await;
        let client = server
            .client_builder()
            .on_builder(|builder| {
                builder.request_config(
                    RequestConfig::new().disable_retry().timeout(Duration::from_secs(1)),
                )
            })
            .build()
            .await;
        let room_id = room_id!("!game:spiral.md");
        server.sync_joined_room(&client, room_id).await;
        server.mock_room_state_encryption().plain().mount().await;
        let homeserver = Homeserver(std::sync::Arc::new(Transactions {
            lost,
            then,
            puts: 0.into(),
            events: Vec::new().into(),
        }));
        Mock::given(method("PUT"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/send/com\.spiral\.app\.action/"))
            .respond_with(homeserver.clone())
            .mount(server.server())
            .await;
        let room = crate::room::Room::new(client.get_room(room_id).expect("joined"), None);
        (server, room, homeserver)
    }

    const POST: &str = "$post";
    const ME: &str = "@a:spiral.md";
    const INCR: &str = r#"{"incr":{"path":"n","by":1}}"#;

    /// A post where `n` is 1, and a write of the person's that adds one to
    /// it, prepared and built as the app does: its content and the pending
    /// write it keeps.
    fn a_post_and_a_write() -> (
        crate::spiral_app_state::SpiralAppPostState,
        String,
        crate::spiral_app_state::SpiralPendingWrite,
    ) {
        use crate::spiral_app_state::{
            SpiralAppPostState, SpiralPendingWrite, spiral_build_action,
        };

        let post = SpiralAppPostState::new(POST.to_owned(), ME.to_owned());
        let theirs = serde_json::json!({
            "type": ACTION_EVENT_TYPE, "event_id": "$0", "sender": "@b:spiral.md", "origin_server_ts": 1,
            "content": {"m.relates_to": {"rel_type": "m.reference", "event_id": POST}, "seq": 1, "op": {"incr": {"path": "n", "by": 1}}},
        });
        post.absorb(vec![theirs.to_string()]);
        let prepared = post.prepare_write(INCR.to_owned(), vec![]).expect("the write may go out");
        let content =
            spiral_build_action(POST.to_owned(), INCR.to_owned(), prepared.seq, None, vec![])
                .expect("the action is built");
        let write = SpiralPendingWrite {
            op_json: INCR.to_owned(),
            seq: prepared.seq,
            is_resend: false,
            transaction_id: prepared.transaction_id,
            mentions: vec![],
            answers: vec![],
        };
        (post, content, write)
    }

    /// The first send of a write the person made: its first try reaches the
    /// server and the answer is lost. Under the write's transaction ID the
    /// send tries again and gets the event, and a try of the app's own (the
    /// person resolved an encryption refusal) gets the same one: the server
    /// holds one event, and the post counts the move once.
    #[tokio::test]
    async fn a_first_send_whose_answer_was_lost_counts_once() {
        let (_server, room, homeserver) = room_losing_the_first_answer().await;
        let (post, content, write) = a_post_and_a_write();
        let send = || {
            room.send_raw_returning_event_id(
                ACTION_EVENT_TYPE.to_owned(),
                content.clone(),
                Some(write.transaction_id.clone()),
                None,
                false,
            )
        };

        let sent = send().await.expect("the retry under the write's ID gets the answer");
        assert_eq!(send().await.expect("the app's own try"), sent);
        assert_eq!(homeserver.transaction_ids(), std::slice::from_ref(&write.transaction_id));
        assert!(write.transaction_id.starts_with("spiral-write-"), "{}", write.transaction_id);

        post.absorb(homeserver.events(ME));
        assert_eq!(
            post.settle_own_write(sent, write, vec![]).expect("settled"),
            crate::spiral_app_state::SpiralWriteOutcome::Landed
        );
        assert_eq!(post.snapshot("en".to_owned()).state_json, r#"{"n":2}"#);
    }

    /// A joined room whose server answers a post's action only after
    /// `delay`, and a client as the apps build theirs: three tries, a
    /// request timeout well past the bound.
    async fn room_answering_after(
        delay: std::time::Duration,
    ) -> (matrix_sdk::test_utils::mocks::MatrixMockServer, crate::room::Room) {
        use std::time::Duration;

        use matrix_sdk::{
            config::RequestConfig, ruma::room_id, test_utils::mocks::MatrixMockServer,
        };
        use wiremock::{
            Mock, ResponseTemplate,
            matchers::{method, path_regex},
        };

        let server = MatrixMockServer::new().await;
        let client = server
            .client_builder()
            .on_builder(|builder| {
                builder.request_config(
                    RequestConfig::new().retry_limit(3).timeout(Duration::from_secs(30)),
                )
            })
            .build()
            .await;
        let room_id = room_id!("!game:spiral.md");
        server.sync_joined_room(&client, room_id).await;
        server.mock_room_state_encryption().plain().mount().await;
        Mock::given(method("PUT"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/send/com\.spiral\.app\.action/"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_delay(delay)
                    .set_body_json(serde_json::json!({ "event_id": "$late" })),
            )
            .mount(server.server())
            .await;
        let room = crate::room::Room::new(client.get_room(room_id).expect("joined"), None);
        (server, room)
    }

    /// The bound answers before the shell's bridge gives up on a write
    /// (`LIMITS.writeTimeoutMs`, 30 s, counted from the post's request), with
    /// 1 s left for the bridge.
    #[test]
    fn a_writes_bound_comes_before_the_shells_write_timeout() {
        let bound = super::WRITE_SEND_BOUND.as_secs_f64();
        assert!(bound <= 29.0, "{bound}");
        assert!(bound >= 28.0, "{bound}: a slow send needs the time");
    }

    /// A write's send, on a server that never answers, answers at its bound,
    /// and says the write may have been sent: never a failure the app takes
    /// the write back on.
    #[tokio::test]
    async fn a_writes_send_answers_at_its_bound_that_it_may_have_been_sent() {
        use std::time::{Duration, Instant};

        let (_server, room) = room_answering_after(Duration::from_secs(60)).await;
        let (_post, content, write) = a_post_and_a_write();
        let bound = Duration::from_secs(2);
        let started = Instant::now();
        let sent = tokio::time::timeout(
            Duration::from_secs(10),
            room.send_raw_within(
                ACTION_EVENT_TYPE.to_owned(),
                content,
                Some(write.transaction_id),
                super::WriteLimits { bound, ..super::WRITE_LIMITS },
                None,
                false,
            ),
        )
        .await
        .expect("the send answered within 10 s");
        let took = started.elapsed();
        assert!(matches!(sent, Err(super::RawSendError::MaybeSent)), "{sent:?}");
        assert!(took < bound + Duration::from_millis(500), "the send took {took:?}");
    }

    /// The bound only stops waiting: a request already at the server lands.
    /// Here the server takes the write's first try and answers it late; the
    /// call, cut at its bound before the answer, says it may have been sent,
    /// and the server holds the event. Sent again under the same transaction
    /// ID it is the one event: a post told «not sent» would have moved twice.
    #[tokio::test]
    async fn a_write_cut_at_its_bound_lands_and_is_sent_again_as_one_event() {
        use std::time::Duration;

        let (_server, room, homeserver) = room_losing_the_first_answer().await;
        let (post, content, write) = a_post_and_a_write();
        // Under the write's 1.5 s try and the 3 s late answer.
        let cut = room
            .send_raw_within(
                ACTION_EVENT_TYPE.to_owned(),
                content.clone(),
                Some(write.transaction_id.clone()),
                super::WriteLimits { bound: Duration::from_millis(1_200), ..super::WRITE_LIMITS },
                None,
                false,
            )
            .await;
        assert!(matches!(cut, Err(super::RawSendError::MaybeSent)), "{cut:?}");
        assert_eq!(
            homeserver.transaction_ids(),
            std::slice::from_ref(&write.transaction_id),
            "the cut send landed"
        );

        let sent = room
            .send_raw_returning_event_id(
                ACTION_EVENT_TYPE.to_owned(),
                content,
                Some(write.transaction_id.clone()),
                None,
                false,
            )
            .await
            .expect("sent again under its transaction ID");
        assert_eq!(sent, "$e1", "the event the cut send made");
        assert_eq!(homeserver.transaction_ids().len(), 1, "one event for one move");

        post.absorb(homeserver.events(ME));
        assert_eq!(
            post.settle_own_write(sent, write, vec![]).expect("settled"),
            crate::spiral_app_state::SpiralWriteOutcome::Landed
        );
        assert_eq!(post.snapshot("en".to_owned()).state_json, r#"{"n":2}"#);
    }

    /// The tries can run out before the bound: the first try reaches the
    /// server and its answer is lost, then every try meets a bad gateway.
    /// The send may have been sent, never «not sent», and a resend that meets
    /// the same says so again: the server holds the one event.
    #[tokio::test]
    async fn tries_run_out_after_a_lost_answer_and_the_write_may_have_been_sent() {
        use std::time::Duration;

        let (_server, room, homeserver) = room_on(1, Some(502)).await;
        let (_post, content, write) = a_post_and_a_write();
        let limits = super::WriteLimits {
            bound: Duration::from_secs(20),
            retry_wait: Duration::from_millis(100),
            attempts: 3,
            ..super::WRITE_LIMITS
        };
        let send = || {
            room.send_raw_within(
                ACTION_EVENT_TYPE.to_owned(),
                content.clone(),
                Some(write.transaction_id.clone()),
                limits,
                None,
                false,
            )
        };
        let started = std::time::Instant::now();
        let sent = send().await;
        assert!(matches!(sent, Err(super::RawSendError::MaybeSent)), "{sent:?}");
        assert!(started.elapsed() < limits.bound, "the tries ran out first");
        assert_eq!(homeserver.transaction_ids(), std::slice::from_ref(&write.transaction_id));

        let resent = send().await;
        assert!(matches!(resent, Err(super::RawSendError::MaybeSent)), "{resent:?}");
        assert_eq!(homeserver.transaction_ids().len(), 1, "one event for one move");
    }

    /// The server's definite refusal is «not sent».
    #[tokio::test]
    async fn a_write_the_server_refuses_is_not_sent() {
        let (_server, room, homeserver) = room_on(0, Some(403)).await;
        let (_post, content, write) = a_post_and_a_write();
        let sent = room
            .send_raw_returning_event_id(
                ACTION_EVENT_TYPE.to_owned(),
                content,
                Some(write.transaction_id),
                None,
                false,
            )
            .await;
        assert!(matches!(sent, Err(super::RawSendError::Generic { .. })), "{sent:?}");
        assert!(homeserver.transaction_ids().is_empty());
    }

    /// The way to a homeserver, which can be cut: until then it forwards
    /// every connection to the server; cut, nothing listens at its address,
    /// so every connect is refused, as for a phone with no network.
    struct Line {
        uri: String,
        forwarding: tokio::task::JoinHandle<()>,
        stalled: std::sync::Arc<std::sync::atomic::AtomicBool>,
    }

    impl Line {
        async fn to(server: &matrix_sdk::test_utils::mocks::MatrixMockServer) -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("a port");
            let uri = format!("http://{}", listener.local_addr().expect("an address"));
            let target = server.uri().trim_start_matches("http://").to_owned();
            let stalled = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let stalls = stalled.clone();
            let forwarding = tokio::spawn(async move {
                // Dropped with this task: every connection is cut with it.
                let mut connections = tokio::task::JoinSet::new();
                let mut held = Vec::new();
                while let Ok((mut inbound, _)) = listener.accept().await {
                    if stalls.load(std::sync::atomic::Ordering::SeqCst) {
                        // Held open and never read: nothing reaches the server.
                        held.push(inbound);
                        continue;
                    }
                    let target = target.clone();
                    connections.spawn(async move {
                        if let Ok(mut outbound) = tokio::net::TcpStream::connect(target).await {
                            _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                        }
                    });
                }
            });
            Self { uri, forwarding, stalled }
        }

        /// Stalled: every new connection is held and never answered, and
        /// nothing of it reaches the server, as on a network that swallows
        /// what is sent.
        fn stall(&self) {
            self.stalled.store(true, std::sync::atomic::Ordering::SeqCst);
        }

        /// Cut: the listener and every connection through it are gone.
        async fn cut(&mut self) {
            self.forwarding.abort();
            _ = (&mut self.forwarding).await;
        }
    }

    /// A joined room on a [`Homeserver`] as [`room_on`], reached through a
    /// [`Line`], by a client that opens a new connection for every request.
    async fn room_on_a_line(
        lost: usize,
    ) -> (matrix_sdk::test_utils::mocks::MatrixMockServer, crate::room::Room, Homeserver, Line)
    {
        use std::time::Duration;

        use matrix_sdk::{
            config::RequestConfig,
            ruma::room_id,
            test_utils::{client::MockClientBuilder, mocks::MatrixMockServer},
        };
        use wiremock::{
            Mock,
            matchers::{method, path_regex},
        };

        let server = MatrixMockServer::new().await;
        let line = Line::to(&server).await;
        let http = matrix_sdk::reqwest::Client::builder()
            .pool_max_idle_per_host(0)
            .build()
            .expect("an HTTP client");
        let client = MockClientBuilder::new(Some(&line.uri))
            .on_builder(|builder| {
                builder.http_client(http).request_config(
                    RequestConfig::new().disable_retry().timeout(Duration::from_secs(1)),
                )
            })
            .build()
            .await;
        let room_id = room_id!("!game:spiral.md");
        server.sync_joined_room(&client, room_id).await;
        server.mock_room_state_encryption().plain().mount().await;
        let homeserver = Homeserver(std::sync::Arc::new(Transactions {
            lost,
            then: None,
            puts: 0.into(),
            events: Vec::new().into(),
        }));
        Mock::given(method("PUT"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/send/com\.spiral\.app\.action/"))
            .respond_with(homeserver.clone())
            .mount(server.server())
            .await;
        let room = crate::room::Room::new(client.get_room(room_id).expect("joined"), None);
        // Its encryption is known before the line is cut: the send's own
        // request is the one that meets the cut.
        room.inner.latest_encryption_state().await.expect("the room's encryption");
        (server, room, homeserver, line)
    }

    /// Three quick tries, well within the bound.
    fn quick_tries() -> super::WriteLimits {
        super::WriteLimits {
            bound: std::time::Duration::from_secs(20),
            retry_wait: std::time::Duration::from_millis(100),
            attempts: 3,
            ..super::WRITE_LIMITS
        }
    }

    /// A tap with no network: every try fails to connect, so nothing reached
    /// the server, and the write is «not sent» once the tries run out.
    #[tokio::test]
    async fn a_write_that_never_connects_is_not_sent() {
        let (_server, room, homeserver, mut line) = room_on_a_line(0).await;
        let (_post, content, write) = a_post_and_a_write();
        line.cut().await;
        let limits = quick_tries();
        let started = std::time::Instant::now();
        let sent = room
            .send_raw_within(
                ACTION_EVENT_TYPE.to_owned(),
                content,
                Some(write.transaction_id),
                limits,
                None,
                false,
            )
            .await;
        assert!(matches!(sent, Err(super::RawSendError::Generic { .. })), "{sent:?}");
        assert!(started.elapsed() < limits.bound, "the tries ran out first");
        assert!(homeserver.transaction_ids().is_empty());
    }

    /// The bound can come while the send waits between tries that all failed
    /// to connect: nothing is under way and nothing reached the server, so it
    /// is «not sent» too.
    #[tokio::test]
    async fn a_bound_between_tries_that_never_connected_is_not_sent() {
        use std::time::Duration;

        let (_server, room, homeserver, mut line) = room_on_a_line(0).await;
        let (_post, content, write) = a_post_and_a_write();
        line.cut().await;
        let limits = super::WriteLimits {
            bound: Duration::from_millis(400),
            retry_wait: Duration::from_secs(5),
            ..super::WRITE_LIMITS
        };
        let sent = room
            .send_raw_within(
                ACTION_EVENT_TYPE.to_owned(),
                content,
                Some(write.transaction_id),
                limits,
                None,
                false,
            )
            .await;
        assert!(matches!(sent, Err(super::RawSendError::Generic { .. })), "{sent:?}");
        assert!(homeserver.transaction_ids().is_empty());
    }

    /// The first try reaches the server and its answer is lost; then the
    /// network goes, and every later try fails to connect. A try may have
    /// reached the server, so the write may have been sent, whatever the last
    /// try met: the server holds the event.
    #[tokio::test]
    async fn a_lost_answer_then_no_network_may_have_been_sent() {
        use std::{sync::atomic::Ordering, time::Duration};

        let (_server, room, homeserver, mut line) = room_on_a_line(1).await;
        let (_post, content, write) = a_post_and_a_write();
        let send = room.send_raw_within(
            ACTION_EVENT_TYPE.to_owned(),
            content,
            Some(write.transaction_id.clone()),
            quick_tries(),
            None,
            false,
        );
        let cut_after_the_first_put = async {
            while homeserver.0.puts.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            line.cut().await;
        };
        let (sent, ()) = tokio::join!(send, cut_after_the_first_put);
        assert!(matches!(sent, Err(super::RawSendError::MaybeSent)), "{sent:?}");
        assert_eq!(homeserver.transaction_ids(), std::slice::from_ref(&write.transaction_id));
    }

    /// The answer of the first call is lost, so it may have been sent; the
    /// app sends it again later, offline now, saying so. Every try of the
    /// resend fails to connect, but the server holds the first call's event:
    /// it may have been sent, never «not sent», and the same once the bound
    /// has passed before the resend.
    #[tokio::test]
    async fn a_lost_answer_then_a_cut_line_stays_maybe_sent() {
        use std::{sync::atomic::Ordering, time::Duration};

        let (_server, room, homeserver, mut line) = room_on_a_line(1).await;
        let (_post, content, write) = a_post_and_a_write();
        let send = |may_have_sent, start| {
            room.send_raw_within(
                ACTION_EVENT_TYPE.to_owned(),
                content.clone(),
                Some(write.transaction_id.clone()),
                quick_tries(),
                start,
                may_have_sent,
            )
        };
        let cut_after_the_first_put = async {
            while homeserver.0.puts.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            line.cut().await;
        };
        let (sent, ()) = tokio::join!(send(false, None), cut_after_the_first_put);
        assert!(matches!(sent, Err(super::RawSendError::MaybeSent)), "{sent:?}");

        let resent = send(true, None).await;
        assert!(matches!(resent, Err(super::RawSendError::MaybeSent)), "{resent:?}");
        let late = Some(super::SpiralWriteStart { started_at: 0.0, now_s: 60.0 });
        let resent_late = send(true, late).await;
        assert!(matches!(resent_late, Err(super::RawSendError::MaybeSent)), "{resent_late:?}");
        assert_eq!(homeserver.transaction_ids(), std::slice::from_ref(&write.transaction_id));
    }

    /// A 429 asks for a wait longer than what is left of the bound: the bound
    /// cuts the wait, no try is under way and the server took nothing, so it
    /// is «not sent».
    #[tokio::test]
    async fn a_rate_limit_wait_the_bound_cuts_is_not_sent() {
        use std::time::Duration;

        use wiremock::{
            Mock, ResponseTemplate,
            matchers::{method, path_regex},
        };

        let (server, room, homeserver, _line) = room_on_a_line(0).await;
        Mock::given(method("PUT"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/send/com\.spiral\.app\.action/"))
            .respond_with(ResponseTemplate::new(429).set_body_json(serde_json::json!({
                "errcode": "M_LIMIT_EXCEEDED",
                "error": "slow down",
                "retry_after_ms": 60_000,
            })))
            .with_priority(1)
            .expect(1)
            .mount(server.server())
            .await;
        let (_post, content, write) = a_post_and_a_write();
        let limits = super::WriteLimits { bound: Duration::from_millis(800), ..quick_tries() };
        let started = std::time::Instant::now();
        let sent = room
            .send_raw_within(
                ACTION_EVENT_TYPE.to_owned(),
                content,
                Some(write.transaction_id),
                limits,
                None,
                false,
            )
            .await;
        assert!(matches!(sent, Err(super::RawSendError::Generic { .. })), "{sent:?}");
        assert!(started.elapsed() < Duration::from_secs(5), "the bound cut the 60 s wait");
        assert!(homeserver.transaction_ids().is_empty());
    }

    /// A known limit: a try that its timeout cuts on a network that swallows
    /// what is sent never reached the server, yet nothing tells it from a try
    /// whose answer was lost (reqwest reports a timeout, not a connect
    /// error), so the write may have been sent. A connect the network drops
    /// is cut the same way.
    #[tokio::test]
    async fn a_try_its_timeout_cuts_before_any_server_saw_it_may_have_been_sent() {
        let (_server, room, homeserver, line) = room_on_a_line(0).await;
        let (_post, content, write) = a_post_and_a_write();
        line.stall();
        let limits = super::WriteLimits {
            try_timeout: std::time::Duration::from_millis(300),
            attempts: 2,
            ..quick_tries()
        };
        let sent = room
            .send_raw_within(
                ACTION_EVENT_TYPE.to_owned(),
                content,
                Some(write.transaction_id),
                limits,
                None,
                false,
            )
            .await;
        assert!(matches!(sent, Err(super::RawSendError::MaybeSent)), "{sent:?}");
        assert_eq!(homeserver.0.puts.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    /// Once a write may have been sent, in this call or an earlier one, every
    /// failure but an encryption refusal says so; an encryption refusal is
    /// the person's to answer either way.
    #[test]
    fn a_send_that_may_have_sent_is_never_not_sent() {
        use matrix_sdk::{Error, QueueWedgeError as SdkQueueWedgeError};

        let refused =
            || Error::SendQueueWedgeError(Box::new(SdkQueueWedgeError::CrossVerificationRequired));
        // Any failure that is «not sent» on its own.
        let offline = || Error::InsufficientData;
        assert!(matches!(
            super::send_failure(offline(), false),
            super::RawSendError::Generic { .. }
        ));
        assert!(matches!(super::send_failure(offline(), true), super::RawSendError::MaybeSent));
        assert!(matches!(
            super::send_failure(refused(), true),
            super::RawSendError::CrossVerificationRequired
        ));
        let taken = super::WriteTries { may_be_taken: true, under_way: false };
        assert!(matches!(
            super::write_failure(&taken, Some(refused())),
            super::RawSendError::CrossVerificationRequired
        ));
        assert!(matches!(
            super::write_failure(&taken, Some(offline())),
            super::RawSendError::MaybeSent
        ));
        assert!(matches!(super::write_failure(&taken, None), super::RawSendError::MaybeSent));
    }

    /// Which failures say a try's request may have been taken.
    #[test]
    fn only_a_connection_never_opened_or_a_refusal_took_nothing() {
        use matrix_sdk::{
            HttpError,
            reqwest::StatusCode,
            ruma::api::{
                client::uiaa::UiaaResponse,
                error::{Error, ErrorBody, ErrorKind, FromHttpResponseError, StandardErrorBody},
            },
        };

        let answered = |status: u16| {
            let body = StandardErrorBody::new(ErrorKind::Unknown, "no".to_owned());
            let error = Error::new(
                StatusCode::from_u16(status).expect("a status"),
                ErrorBody::Standard(body),
            );
            matrix_sdk::Error::Http(Box::new(HttpError::Api(Box::new(
                FromHttpResponseError::Server(UiaaResponse::MatrixError(error)),
            ))))
        };
        assert!(!super::failed_try(&answered(403)).may_be_taken);
        assert!(super::failed_try(&answered(403)).again.is_none());
        assert!(super::failed_try(&answered(502)).may_be_taken);
        assert!(super::failed_try(&answered(502)).again.is_some());
        assert!(!super::failed_try(&matrix_sdk::Error::InsufficientData).may_be_taken);
    }

    /// The bound counts from the host's start on the write, on the clock
    /// `SpiralPostTouches` is stamped with: a host that started 3 s before the
    /// send gets 26 s; a start that isn't one counts as now; a start 29 s
    /// back leaves nothing.
    #[test]
    fn a_writes_bound_counts_from_the_hosts_start() {
        use std::time::Duration;

        use super::{SpiralWriteStart, WRITE_SEND_BOUND, write_bound};

        let start = |started_at, now_s| Some(SpiralWriteStart { started_at, now_s });
        assert_eq!(
            write_bound(WRITE_SEND_BOUND, start(100.0, 103.0)),
            Some(Duration::from_secs(26))
        );
        assert_eq!(write_bound(WRITE_SEND_BOUND, None), Some(WRITE_SEND_BOUND));
        for (started_at, now_s) in
            [(f64::NAN, 103.0), (100.0, f64::INFINITY), (-1.0, 3.0), (103.0, 100.0)]
        {
            assert_eq!(
                write_bound(WRITE_SEND_BOUND, start(started_at, now_s)),
                Some(WRITE_SEND_BOUND),
                "{started_at} {now_s}"
            );
        }
        assert_eq!(write_bound(WRITE_SEND_BOUND, start(100.0, 129.0)), None);
        assert_eq!(write_bound(WRITE_SEND_BOUND, start(0.0, 1e300)), None);
    }

    /// Live: a host that started 3 s before a 4 s bound is cut 1 s into the
    /// send, and one that started past it sends nothing.
    #[tokio::test]
    async fn a_host_that_started_earlier_is_cut_that_much_sooner() {
        use std::time::{Duration, Instant};

        let (_server, room) = room_answering_after(Duration::from_secs(60)).await;
        let (_post, content, write) = a_post_and_a_write();
        let limits = super::WriteLimits { bound: Duration::from_secs(4), ..super::WRITE_LIMITS };
        let started = Instant::now();
        let sent = room
            .send_raw_within(
                ACTION_EVENT_TYPE.to_owned(),
                content.clone(),
                Some(write.transaction_id.clone()),
                limits,
                Some(super::SpiralWriteStart { started_at: 10.0, now_s: 13.0 }),
                false,
            )
            .await;
        let took = started.elapsed();
        assert!(matches!(sent, Err(super::RawSendError::MaybeSent)), "{sent:?}");
        assert!(took < Duration::from_millis(1_800), "the send took {took:?}");

        let (_server, room, homeserver) = room_losing_the_first_answer().await;
        let late = room
            .send_raw_within(
                ACTION_EVENT_TYPE.to_owned(),
                content,
                Some(write.transaction_id),
                limits,
                Some(super::SpiralWriteStart { started_at: 10.0, now_s: 14.0 }),
                false,
            )
            .await;
        assert!(matches!(late, Err(super::RawSendError::Generic { .. })), "{late:?}");
        assert!(homeserver.transaction_ids().is_empty(), "nothing was sent");
    }

    /// A resend keeps the long window: its answer, later than a write's
    /// bound, still comes back.
    #[tokio::test]
    async fn a_resends_send_is_not_cut_at_the_write_bound() {
        use std::time::Duration;

        let (_server, room) = room_answering_after(Duration::from_millis(2_000)).await;
        let sent = room
            .send_raw_within(
                ACTION_EVENT_TYPE.to_owned(),
                r#"{"seq":3}"#.to_owned(),
                Some(RESEND_TRANSACTION_ID.to_owned()),
                super::WriteLimits { bound: Duration::from_secs(1), ..super::WRITE_LIMITS },
                None,
                false,
            )
            .await;
        assert_eq!(sent.expect("the late answer comes back"), "$late");
    }

    /// The same, sent as the apps sent it before: a fresh transaction ID per
    /// call. The lost answer fails the call, the app's retry is a second
    /// event at the same `seq`, and the crate, seeing its own write lose to
    /// the first one, sends it again: the move counts twice.
    #[tokio::test]
    async fn without_its_transaction_id_a_retried_first_send_counts_twice() {
        let (_server, room, homeserver) = room_losing_the_first_answer().await;
        let (post, content, write) = a_post_and_a_write();
        let send = || {
            room.send_raw_returning_event_id(
                ACTION_EVENT_TYPE.to_owned(),
                content.clone(),
                None,
                None,
                false,
            )
        };

        assert!(send().await.is_err(), "the answer was lost");
        let sent = send().await.expect("the app's retry");
        assert_eq!(homeserver.transaction_ids().len(), 2, "two events for one move");

        post.absorb(homeserver.events(ME));
        let outcome = post.settle_own_write(sent, write, vec![]).expect("settled");
        assert!(
            matches!(outcome, crate::spiral_app_state::SpiralWriteOutcome::Resend { .. }),
            "{outcome:?}"
        );
    }

    /// What the apps saw: after a few votes, a reload showed a «Message
    /// deleted» row for every lost one.
    #[tokio::test]
    async fn a_redacted_action_is_no_row_live_or_back_paginated() {
        for is_event_filter_arm in [false, true] {
            let rows = rows_after_syncs_and_a_back_pagination(is_event_filter_arm).await;
            assert_eq!(rows, ["$m1", "$m2", "$m3"], "the EventFilter arm: {is_event_filter_arm}");
        }
    }

    #[test]
    fn filter_should_still_pass_ordinary_messages() {
        let rules = RoomVersionRules::V11;
        let event = serde_json::from_value::<Raw<AnySyncTimelineEvent>>(serde_json::json!({
            "type": "m.room.message",
            "event_id": "$event_2",
            "sender": "@alice:spiral.md",
            "origin_server_ts": 1_700_000_000_000u64,
            "content": { "msgtype": "m.text", "body": "hi" }
        }))
        .expect("valid raw event")
        .deserialize()
        .expect("deserialises");
        assert!(spiral_event_filter(&event, &rules));
    }

    #[test]
    fn observer_should_keep_only_the_requested_types() {
        let events = [cached(ACTION_EVENT_TYPE, "$a"), cached("m.room.message", "$b")];

        let matched = matching_events(
            &events,
            &wanted(),
            SpiralEventOrigin::Sync,
            RoomEncryption::NotEncrypted,
        );

        assert_eq!(matched.len(), 1);
        assert_eq!(matched[0].event_id, "$a");
        assert_eq!(matched[0].event_type, ACTION_EVENT_TYPE);
        assert!(!matched[0].is_utd);
        assert_eq!(matched[0].timestamp, Some(1_700_000_000_000));
    }

    #[test]
    fn observer_should_match_every_requested_type() {
        let events = [
            cached(ACTION_EVENT_TYPE, "$a"),
            cached("com.spiral.other", "$b"),
            cached("m.room.message", "$c"),
        ];
        let types = vec![ACTION_EVENT_TYPE.to_owned(), "com.spiral.other".to_owned()];

        let matched =
            matching_events(&events, &types, SpiralEventOrigin::Sync, RoomEncryption::NotEncrypted);

        assert_eq!(matched.len(), 2);
    }

    #[test]
    fn observer_should_match_the_type_exactly_not_by_prefix() {
        // A shorter type must not swallow a longer one that starts with it.
        // Asking for `com.spiral.app` must never hand back an action.
        let events = [cached(ACTION_EVENT_TYPE, "$a")];

        let matched = matching_events(
            &events,
            &["com.spiral.app".to_owned()],
            SpiralEventOrigin::Sync,
            RoomEncryption::NotEncrypted,
        );

        assert!(matched.is_empty());
    }

    #[test]
    fn observer_should_drop_an_event_without_an_id() {
        // Deduplicating a re-delivery is only possible by id, so an event
        // without one cannot be handed over safely.
        let no_id = CachedEvent::from_plaintext(
            Raw::new(&serde_json::json!({
                "type": ACTION_EVENT_TYPE,
                "sender": "@alice:spiral.md",
                "origin_server_ts": 1_700_000_000_000u64,
                "content": {}
            }))
            .expect("valid raw event")
            .cast_unchecked(),
        );

        assert!(
            matching_events(
                &[no_id],
                &wanted(),
                SpiralEventOrigin::Sync,
                RoomEncryption::NotEncrypted
            )
            .is_empty()
        );
    }

    #[test]
    fn diffs_should_carry_a_replaced_event() {
        // `Set` is how the cache announces that an event it already held has
        // changed — in practice that a UTD has just been decrypted. Losing it
        // would defeat the whole point of subscribing here.
        let diffs = vec![VectorDiff::Set { index: 0, value: cached(ACTION_EVENT_TYPE, "$a") }];

        let events = events_from_diffs(diffs);

        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event_id().expect("has an id"), "$a");
    }

    #[test]
    fn diffs_should_carry_appended_and_reset_events() {
        let diffs = vec![
            VectorDiff::Append { values: vec![cached(ACTION_EVENT_TYPE, "$a")].into() },
            VectorDiff::PushBack { value: cached(ACTION_EVENT_TYPE, "$b") },
            VectorDiff::PushFront { value: cached(ACTION_EVENT_TYPE, "$c") },
            VectorDiff::Insert { index: 0, value: cached(ACTION_EVENT_TYPE, "$d") },
            VectorDiff::Reset { values: vec![cached(ACTION_EVENT_TYPE, "$e")].into() },
        ];

        assert_eq!(events_from_diffs(diffs).len(), 5);
    }

    #[test]
    fn diffs_that_only_remove_should_carry_nothing() {
        let diffs = vec![
            VectorDiff::Clear,
            VectorDiff::PopBack,
            VectorDiff::PopFront,
            VectorDiff::Remove { index: 0 },
            VectorDiff::Truncate { length: 0 },
        ];

        assert!(events_from_diffs(diffs).is_empty());
    }

    fn refused(reason: SessionRecipientCollectionError) -> matrix_sdk::Error {
        matrix_sdk::Error::OlmError(Box::new(OlmError::SessionRecipientCollectionError(reason)))
    }

    /// The prod finding of 2026-10-02: an unsigned device of the sender
    /// themselves reached the client only as `Debug` text. It must arrive as
    /// the devices to resolve, keyed the way `ignore_device_trust` takes them.
    #[test]
    fn an_unsigned_device_of_a_verified_user_is_named() {
        let user = owned_user_id!("@emm2:spiral.md");
        let mut map = BTreeMap::new();
        map.insert(user, vec![owned_device_id!("VERIFY0266")]);

        let error = RawSendError::from(refused(
            SessionRecipientCollectionError::VerifiedUserHasUnsignedDevice(map),
        ));

        let RawSendError::InsecureDevices { user_device_map } = error else {
            panic!("expected InsecureDevices, got {error:?}");
        };
        assert_eq!(user_device_map.get("@emm2:spiral.md"), Some(&vec!["VERIFY0266".to_owned()]));
    }

    #[test]
    fn a_changed_identity_names_its_users() {
        let error = RawSendError::from(refused(
            SessionRecipientCollectionError::VerifiedUserChangedIdentity(vec![owned_user_id!(
                "@assistant-emm2:spiral.md"
            )]),
        ));

        let RawSendError::IdentityViolations { users } = error else {
            panic!("expected IdentityViolations, got {error:?}");
        };
        assert_eq!(users, vec!["@assistant-emm2:spiral.md".to_owned()]);
    }

    #[test]
    fn own_verification_is_one_reason_whichever_way_it_is_missing() {
        for reason in [
            SessionRecipientCollectionError::CrossSigningNotSetup,
            SessionRecipientCollectionError::SendingFromUnverifiedDevice,
        ] {
            let error = RawSendError::from(refused(reason));
            assert!(
                matches!(error, RawSendError::CrossVerificationRequired),
                "expected CrossVerificationRequired, got {error:?}"
            );
        }
    }

    /// Every other failure stays a failure, never a panic across the FFI.
    #[test]
    fn anything_else_is_generic() {
        let error =
            RawSendError::from(matrix_sdk::Error::UnknownError("the network went away".into()));

        let RawSendError::Generic { msg, .. } = error else {
            panic!("expected Generic, got {error:?}");
        };
        assert!(msg.contains("the network went away"), "{msg}");
    }
}

/// An encrypted upload: where the ciphertext lives and how to read it.
///
/// `file_json` is the `EncryptedFile` (v2) as the event will carry it —
/// `url`, `key`, `iv`, `hashes`, `v` — so a caller puts it into a message's
/// `file` field as is, and any client that can read an encrypted image can
/// read this.
#[derive(uniffi::Record)]
pub struct EncryptedUpload {
    pub mxc_uri: String,
    pub file_json: String,
}

#[matrix_sdk_ffi_macros::export]
impl Client {
    /// Encrypt `data` with a fresh attachment key, upload the ciphertext,
    /// and return what a message needs to reference it.
    ///
    /// The plain `upload_media` sends bytes as they are, which is wrong for
    /// an encrypted room: every media event there carries an `EncryptedFile`
    /// and the media itself is opaque to the server. The SDK does this for
    /// its own attachment sends; this exposes the same step on its own, for
    /// a caller that builds the message content itself — an Interactive
    /// Post's artifact (Brief 0066 step 6), which is not an image, a video
    /// or a file in the SDK's sense.
    pub async fn upload_encrypted_media(
        &self,
        data: Vec<u8>,
    ) -> Result<EncryptedUpload, ClientError> {
        let mut cursor = std::io::Cursor::new(data);
        let file = self.inner.upload_encrypted_file(&mut cursor).await?;
        let mxc_uri = file.url.to_string();
        let file_json = serde_json::to_string(&file)
            .map_err(|e| ClientError::Generic { msg: e.to_string(), details: None })?;
        Ok(EncryptedUpload { mxc_uri, file_json })
    }
}
