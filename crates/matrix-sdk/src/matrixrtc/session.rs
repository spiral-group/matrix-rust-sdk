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

//! The lifecycle of our own participation in a MatrixRTC session.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64},
    },
    time::Duration,
};

use matrix_sdk_base::{
    call_membership_lifetime::MAX_CALL_MEMBERSHIP_LIFETIME,
    deserialized_responses::{RawAnySyncOrStrippedState, RawSyncOrStrippedState},
};
use matrix_sdk_common::{
    executor::{JoinHandle, spawn},
    timeout::timeout,
};
use ruma::{
    EventId, MilliSecondsSinceUnixEpoch, OwnedDeviceId, OwnedEventId, OwnedUserId, UserId,
    api::{
        client::{
            delayed_events::{
                DelayParameters, delayed_state_event,
                update_delayed_event::{self, UpdateAction},
            },
            state::get_state_event_for_key,
        },
        error::ErrorKind,
    },
    events::{
        AnyToDeviceEvent, Mentions, StateEventType,
        relation::Reference,
        room::member::{MembershipState, RoomMemberEventContent},
        rtc::notification::{CallIntent, NotificationType, RtcNotificationEventContent},
    },
    serde::Raw,
};
use serde::Deserialize;
use serde_json::value::RawValue as RawJsonValue;
use tokio::sync::{Mutex, broadcast, oneshot};
use tracing::{debug, info, instrument, warn};

use super::{
    Error, Result,
    keys::{
        ENCRYPTION_KEYS_EVENT_TYPE, EncryptionKeysContent, ReceivedRtcEncryptionKey,
        RtcEncryptionKey, parse_received_key,
    },
    membership::{
        ActiveFocus, CALL_MEMBER_EVENT_TYPE, DEFAULT_MEMBERSHIP_EXPIRY, LiveKitFocus,
        RtcMembership, RtcMembershipContent, is_language_code, membership_id, membership_state_key,
        parse_membership, parse_own_membership,
    },
    transport::{LiveKitTransport, TransportCredentials},
};
use crate::{
    Room, RoomMemberships, RoomState, config::RequestConfig, event_handler::EventHandlerDropGuard,
};

/// How long a freshly created key stays valid for a joining participant before
/// we rotate instead of re-sharing. Mirrors Element Call's grace period.
const KEY_ROTATION_GRACE_PERIOD: Duration = Duration::from_secs(10);

/// How long we keep publishing with the previous key after distributing a new
/// one, so that receivers have time to install it.
const USE_KEY_DELAY: Duration = Duration::from_secs(1);

/// How long the server waits before publishing our leave event if we stop
/// heart-beating.
const DELAYED_LEAVE_TIMEOUT: Duration = Duration::from_secs(10);

/// How often the delayed leave event is restarted while we are in the call.
const DELAYED_LEAVE_HEARTBEAT: Duration = Duration::from_secs(5);

/// How long after a join an absent own membership is still "the echo has
/// not synced yet" rather than "the server wiped it".
const SELF_HEAL_ECHO_GRACE: Duration = Duration::from_secs(30);

/// How many times one membership refresh is retried before giving up on
/// this interval, and how long between attempts.
const REFRESH_RETRIES: u32 = 3;
const REFRESH_RETRY_DELAY: Duration = Duration::from_secs(10);

/// How often a session still owing its key to a peer tries again on its own.
/// Without this the owed round only ran on a `RoomInfo` change, so in a quiet
/// room a peer whose device keys landed a moment late stayed silent until
/// somebody sent a message or a receipt (pre-merge review 2026-09-08, SDK P2).
const OWED_KEY_RETRY_INTERVAL: Duration = Duration::from_secs(15);

/// How long one look-up of a call member's room membership may take. A
/// look-up is one small state request, and `memberships()` waits for it.
const MEMBER_LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);

/// How long the membership observer waits before looking a call member up
/// again after a failed look-up, doubling up to the maximum while the
/// failures last.
const MEMBER_LOOKUP_RETRY_MIN: Duration = Duration::from_secs(2);
const MEMBER_LOOKUP_RETRY_MAX: Duration = Duration::from_secs(60);

/// How long a failed reload of the member list waits before the next try,
/// doubling up to the maximum.
const MEMBER_LIST_RELOAD_RETRY_MIN: Duration = Duration::from_secs(2);
const MEMBER_LIST_RELOAD_RETRY_MAX: Duration = Duration::from_secs(60);

/// How long receivers should consider an outgoing call notification valid.
const NOTIFICATION_LIFETIME: Duration = Duration::from_secs(30);

/// The most people a ring names; a ring for more mentions the room instead.
///
/// The apps ring only a DM or a small private room (8 people or fewer) and
/// notify a bigger one without ringing. This ceiling is a guard against a
/// caller that rings a big room anyway: naming everyone there could take a
/// list of thousands and push the event past the homeserver's 64 KiB event
/// size limit, so the call would fail. 64 user IDs of the longest allowed
/// length (255 bytes) are about 16 KiB, well inside it. Above the ceiling the
/// ring keeps its type but mentions the room, as a notification does, so it
/// reaches only members whose push rules let the sender mention the room.
const MAX_RING_MENTIONS: usize = 64;

/// How long a ring may take to read the room's member list (`/members` when
/// the list isn't complete) before the join gives up with
/// [`Error::MembersUnavailable`], having sent nothing.
///
/// The read used to sit inside the apps' 15 s bound around the whole join,
/// so a slow member list read as "couldn't join". Ten seconds is plenty for
/// the list of a room small enough to ring (8 people or fewer) on a slow
/// mobile link, and short enough that a person at a dial tone gets an
/// honest "check your connection" rather than a long silence.
const MEMBER_READ_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a join may take, from its start until its ring STARTS (or,
/// without a ring, until its membership is published): transport discovery,
/// the member read and the membership PUT share this one deadline. Past it
/// the join answers [`Error::JoinTimedOut`], having rung nobody; a membership
/// the PUT may have published is withdrawn.
///
/// It holds the member read's own ten seconds plus room for the two other
/// round trips on a slow link.
///
/// What a join takes at most, with every bound below spent, which is what
/// the apps' own outer ceiling (40 s) must stay above:
/// - a failure answers within 33 s: the ring started at 20 s, ran out its 8 s,
///   then the 5 s wait for the withdrawal; a failure before the ring answers
///   within 25 s;
/// - a success answers within 35 s: the ring started at 20 s and took 8 s, the
///   waits for the delayed leave's staging 4 s and the first key round 3 s.
const JOIN_TIMEOUT: Duration = Duration::from_secs(20);

/// How long the ring request may take once it has started inside
/// [`JOIN_TIMEOUT`]. The deadline doesn't cut a ring that is out: on a slow
/// encrypted send it takes seconds and may already have rung, so cutting it
/// would answer "timed out" after the phones rang. A ring that answers in
/// time joins; one that doesn't is [`Error::RingUnconfirmed`] (it may have
/// rung) and its membership is withdrawn. In an encrypted room the request
/// shares the room key first (`/keys/query`, `/keys/claim`, to-device),
/// four round trips on a slow link.
const RING_SEND_TIMEOUT: Duration = Duration::from_secs(8);

/// How long a join waits for the staging of its delayed leave before it
/// answers. The staging runs in a task of its own and carries on past this:
/// a staging that lands late records its delay id in the joined state and
/// starts the heartbeat then (otherwise the leave the server holds would
/// fire ~10 s into the call and every peer would see us leave and come
/// back); one that lands after the call was left is cancelled.
const DELAYED_LEAVE_STAGING_TIMEOUT: Duration = Duration::from_secs(4);

/// Per attempt, a request of the clean-ups and the background staging,
/// which run in tasks nobody waits on: long enough for a slow mobile link,
/// short enough that one hung request doesn't keep a task alive for the
/// client's default 30 s.
const BACKGROUND_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a join waits for its first key round (the look-ups of call
/// members the store can't place, then distributing the key) before it
/// answers. The round runs in a task of its own and carries on past this;
/// by then the ring is out, so it never fails the join: a round that fails
/// leaves the peers it missed owed, and the owed-key retry tries again.
const FIRST_ROUND_WAIT: Duration = Duration::from_secs(3);

/// How long a join that failed waits for the withdrawal of what it may have
/// published before it answers. The withdrawal runs in a task of its own and
/// carries on past this; the wait only lets a caller that ends the call on a
/// failed join find the membership already gone in the common case.
const JOIN_WITHDRAW_WAIT: Duration = Duration::from_secs(5);

/// A request of the background withdrawal of an unfinished join (and of the
/// cancel of a delayed leave staged too late): at most three attempts of
/// [`BACKGROUND_REQUEST_TIMEOUT`] each. With a retry limit set the client
/// retries a rate limit, a server error, a network error and a timeout
/// alike, after its backoff or the server's `retry_after`. A withdrawal that
/// one 429 defeated would leave the membership standing for its whole
/// expiry (4 h), so it keeps the retries, bounded.
fn withdrawal_request_config() -> RequestConfig {
    RequestConfig::new().timeout(BACKGROUND_REQUEST_TIMEOUT).retry_limit(3)
}

/// The time bounds of a join, the constants above, and the delayed leave's
/// heartbeat; tests shorten them.
#[derive(Clone, Copy, Debug)]
struct JoinBounds {
    member_read: Duration,
    join: Duration,
    ring_send: Duration,
    staging: Duration,
    first_round: Duration,
    withdraw_wait: Duration,
    heartbeat: Duration,
}

impl Default for JoinBounds {
    fn default() -> Self {
        Self {
            member_read: MEMBER_READ_TIMEOUT,
            join: JOIN_TIMEOUT,
            ring_send: RING_SEND_TIMEOUT,
            staging: DELAYED_LEAVE_STAGING_TIMEOUT,
            first_round: FIRST_ROUND_WAIT,
            withdraw_wait: JOIN_WITHDRAW_WAIT,
            heartbeat: DELAYED_LEAVE_HEARTBEAT,
        }
    }
}

/// Why a session ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaveReason {
    /// The local user left the call.
    UserHungUp,
    /// We could not keep the session alive.
    Error,
}

/// How an outgoing call should notify room members.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RtcNotificationType {
    /// Ring with an audible sound.
    Ring,
    /// Display a visual notification without ringing.
    Notification,
}

impl From<RtcNotificationType> for NotificationType {
    fn from(value: RtcNotificationType) -> Self {
        match value {
            RtcNotificationType::Ring => Self::Ring,
            RtcNotificationType::Notification => Self::Notification,
        }
    }
}

/// The media intent advertised by a session membership and outgoing call
/// notification.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RtcCallIntent {
    /// Start as an audio call.
    Audio,
    /// Start as a video call.
    Video,
}

impl From<RtcCallIntent> for CallIntent {
    fn from(value: RtcCallIntent) -> Self {
        match value {
            RtcCallIntent::Audio => Self::Audio,
            RtcCallIntent::Video => Self::Video,
        }
    }
}

/// An update emitted by a joined [`MatrixRtcSession`].
#[derive(Clone, Debug)]
pub enum MatrixRtcUpdate {
    /// The set of remote participants changed.
    MembershipsChanged {
        /// All non-expired memberships, including our own.
        memberships: Vec<RtcMembership>,
    },

    /// Our own media key changed and must be used for outgoing media.
    OwnEncryptionKeyChanged {
        /// The key to encrypt with.
        key: RtcEncryptionKey,
    },

    /// A participant shared the key their media is encrypted with.
    EncryptionKeyReceived {
        /// The key and the participant it belongs to.
        key: ReceivedRtcEncryptionKey,
    },

    /// The session ended.
    Ended {
        /// Why the session ended.
        reason: LeaveReason,
    },
}

/// Configuration for joining a session.
#[derive(Clone, Debug)]
pub struct JoinConfiguration {
    /// Lifetime published in our membership.
    pub membership_expiry: Duration,

    /// Whether media is end-to-end encrypted. When `false`, no keys are
    /// generated or distributed.
    pub encrypt_media: bool,

    /// Optional notification sent after publishing the initial membership.
    pub notification_type: Option<RtcNotificationType>,

    /// Soft indication of whether the call starts as audio or video.
    pub call_intent: Option<RtcCallIntent>,

    /// The language this participant speaks and wants to hear, published in
    /// the membership under [`MEMBERSHIP_LANGUAGE_FIELD`].
    ///
    /// Written verbatim; a string that isn't shaped as a language code (1 to
    /// 35 ASCII letters, digits and `-`) counts as `None`. Change it while
    /// joined with [`MatrixRtcSession::update_language`].
    ///
    /// [`MEMBERSHIP_LANGUAGE_FIELD`]: super::membership::MEMBERSHIP_LANGUAGE_FIELD
    pub language: Option<String>,
}

impl Default for JoinConfiguration {
    fn default() -> Self {
        Self {
            membership_expiry: DEFAULT_MEMBERSHIP_EXPIRY,
            encrypt_media: true,
            notification_type: None,
            call_intent: None,
            language: None,
        }
    }
}

/// The fields of our membership that belong to the participant rather than
/// to the protocol: what every publish — the join, an intent or language
/// change, a refresh, a self-heal — must carry, and only the update that
/// owns a field may change it.
///
/// Kept together so a publish path cannot forget one: each of them reads
/// this whole value from the joined state.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct ParticipantFields {
    call_intent: Option<RtcCallIntent>,
    language: Option<String>,
}

/// What every reader takes as no language is never published
/// ([`is_language_code`]).
fn normalise_language(language: Option<String>) -> Option<String> {
    language.filter(|language| is_language_code(language))
}

/// Our participation in the MatrixRTC session of a room.
///
/// The session owns the protocol state: membership publication and expiry, the
/// delayed leave event, transport authorisation and media key distribution.
/// Callers receive typed updates and never touch Matrix events directly.
#[derive(Debug)]
pub struct MatrixRtcSession {
    room: Room,
    inner: Arc<SessionInner>,
}

#[derive(Debug)]
struct SessionInner {
    user_id: OwnedUserId,
    device_id: OwnedDeviceId,
    state: Mutex<SessionState>,
    /// Serialises membership reconciliation end to end.
    ///
    /// `state` cannot do this: reconciliation deliberately RELEASES it to
    /// distribute keys over the network and to wait out `USE_KEY_DELAY`. Two
    /// passes overlapping there (the observer task fires on every RoomInfo
    /// change while `join` runs one directly) could publish an older key's
    /// `OwnEncryptionKeyChanged` after a newer one, leaving the media layer on
    /// a superseded key with nothing to correct it.
    reconcile: Mutex<()>,
    /// Serialises every re-publish of our membership (intent and language
    /// changes, refreshes, the self-heal) without holding `state` across the
    /// homeserver request, so two of them cannot interleave and publish a
    /// stale copy of the other's field.
    membership_update: Mutex<()>,
    /// The room membership of call members the state store has no
    /// `m.room.member` event for (a lazy-loaded member list), looked up on
    /// the homeserver one user at a time: joined or not. The store wins
    /// whenever it has an event, so a later kick or leave from sync
    /// overrides what was looked up.
    looked_up_members: std::sync::Mutex<BTreeMap<OwnedUserId, bool>>,
    updates: broadcast::Sender<MatrixRtcUpdate>,
    /// Numbers each join, so the clean-up of an unfinished join can tell its
    /// own `Joining` from a later join's after a `leave()` in between.
    join_attempts: AtomicU64,
    join_bounds: JoinBounds,
    /// A join that was left while it joined found a newer join of this
    /// session under way and left its possibly published membership to it
    /// (same state key). Cleared when a later membership PUT replaces it;
    /// a newer join that ends without publishing withdraws it instead.
    stale_membership: AtomicBool,
    /// The attempt of a join dropped after it joined whose call is still
    /// joined, because the lock was busy when it was dropped
    /// ([`NO_DROPPED_JOIN`] when none). A join that finds that call takes it
    /// out instead of answering `Ok` as its duplicate.
    dropped_join: AtomicU64,
    /// The memberships this session has published, newest last (the last
    /// [`PUBLISHED_MEMBERSHIPS_KEPT`]). Found in the store under our state
    /// key while no join of this session is under way, each is ours and
    /// older than our latest: a withdrawal goes ahead over it. Only another
    /// handle's membership is one to leave standing.
    published_memberships: std::sync::Mutex<std::collections::VecDeque<OwnedEventId>>,
}

/// [`SessionInner::dropped_join`] when no dropped join's call waits.
const NO_DROPPED_JOIN: u64 = u64::MAX;

/// How many of its own membership event ids a session keeps: a call
/// re-publishes on each participant update and refresh, and only the last
/// few can still be what the store shows while a newer one's echo is on
/// its way.
const PUBLISHED_MEMBERSHIPS_KEPT: usize = 16;

/// What the withdrawal of a join dropped after it joined needs, once its
/// joined state is out of the session.
struct DroppedJoin {
    delay_id: Option<String>,
    membership_event_id: OwnedEventId,
    /// See [`JoinedState::replaced_membership_event_id`].
    replaced_membership_event_id: Option<OwnedEventId>,
}

#[derive(Debug, Default)]
enum SessionState {
    #[default]
    Idle,
    /// The network handshake of join attempt N is running and holds NO lock,
    /// so a hang-up, a roster read or the membership observer can proceed
    /// meanwhile. A `leave()` here takes the session back to `Idle`; the join
    /// sees that before its membership PUT and before its ring, and stops
    /// there, taking back what it published instead of installing it.
    Joining(u64),
    Joined(Box<JoinedState>),
}

#[derive(Debug)]
struct JoinedState {
    /// The join attempt this state belongs to, so a task of that join that
    /// answers late (the delayed leave's staging) can tell its call from a
    /// later one of the same session.
    attempt: u64,
    transport: LiveKitTransport,
    delay_id: Option<String>,
    /// The event id of our membership as last published, so a dropped
    /// join's withdrawal can tell ours from a newer one under our state key.
    membership_event_id: OwnedEventId,
    /// The live membership the room held under our state key when this
    /// join published, which ours replaced (an earlier call's, not yet
    /// expired). Until our echo syncs, the store still shows it: it is
    /// older than ours, not a newer one to leave standing.
    replaced_membership_event_id: Option<OwnedEventId>,
    /// Kept so a membership that a spuriously fired delayed leave wiped
    /// can be re-published with the same parameters.
    membership_expiry: Duration,
    membership_created_ts: MilliSecondsSinceUnixEpoch,
    /// Our own membership has been read back from the room at least once —
    /// the echo of the PUT has synced. Until then, "absent from the roster"
    /// means "not synced yet", not "wiped" (audit 2026-09-05, SDK P3): the
    /// self-heal used to republish on the very first reconciliation of
    /// every join — three extra requests, a moved `created_ts`, a second
    /// heartbeat — because `join()` reconciles before its own echo lands.
    own_membership_seen: bool,
    /// When the join completed, for the fallback below.
    joined_at: std::time::Instant,
    /// What every re-publish of our membership carries; see
    /// [`ParticipantFields`].
    participant: ParticipantFields,
    /// The `m.rtc.notification` this join sent, if it rang the room. Callers
    /// need it to observe MSC4310 decline events for their own ring.
    rtc_notification_event_id: Option<OwnedEventId>,
    own_key: Option<RtcEncryptionKey>,
    own_key_created_at: MilliSecondsSinceUnixEpoch,
    encrypt_media: bool,
    /// Every other participant we have shared our key with, keyed by LiveKit
    /// identity, with the `created_ts` of the membership we shared it under.
    /// A device that publishes a NEW `created_ts` — a renewal, or a leave
    /// and rejoin that the state observer coalesced into one change — needs
    /// the key again: its media layer may have been torn down in between,
    /// and nothing else will re-send it.
    known_memberships: BTreeMap<String, MilliSecondsSinceUnixEpoch>,
    /// Participants in `known_memberships` that the last distribution round
    /// did NOT reach — a device the crypto store had not seen yet (its
    /// `/keys/query` lands a sync or two after its membership), a device
    /// lookup error, or a to-device send the server refused. They are owed
    /// the key and are treated as joiners again on the next round; without
    /// this they were recorded as shared-with and heard silence for the rest
    /// of the call, because a round only runs when the roster changes.
    unshared_memberships: BTreeSet<String>,
    /// In-flight membership re-publish, if any. Single-flight AND tracked:
    /// see `synchronise_memberships`.
    republish: Option<JoinHandle<()>>,
    tasks: Vec<JoinHandle<()>>,
    /// Held for its `Drop`: uninstalls the to-device key handler with the
    /// joined state.
    _drop_guards: Vec<EventHandlerDropGuard>,
}

/// What a join in flight has put on the wire, for whoever has to take it
/// back.
#[derive(Debug, Default)]
struct JoinFootprint {
    /// The membership PUT went out. It may have been applied even when it
    /// failed or timed out on our side.
    membership_sent: bool,
    /// The membership's event id, once the PUT answered. An unfinished join
    /// withdraws the membership only while THIS event is still what the
    /// room holds under our state key: the FFI hands out one session per
    /// call, so a redial's fresh session may already have published its own
    /// by the time a slow first join comes back (audit 2026-09-05, SDK P2).
    membership_event_id: Option<OwnedEventId>,
    /// The live membership the room held under our state key before the
    /// PUT went out; see [`JoinedState::replaced_membership_event_id`].
    replaced_membership_event_id: Option<OwnedEventId>,
}

/// A join that hasn't been installed yet.
///
/// Unless disarmed, it takes back what the join put on the wire and returns
/// the session from this join's `Joining` to `Idle`: after a failure, after
/// a `leave()` while joining, and when the join's future is dropped (the
/// apps cancel a join that way). The clean-up runs in a task of its own, so
/// a caller that stops waiting cannot cut it short.
#[derive(Debug)]
struct UnfinishedJoin {
    armed: Option<(MatrixRtcSession, u64)>,
    footprint: JoinFootprint,
    /// The runtime the join runs on, for a clean-up started from `Drop`,
    /// which may run outside it.
    runtime: Option<tokio::runtime::Handle>,
}

impl UnfinishedJoin {
    fn new(session: MatrixRtcSession, attempt: u64) -> Self {
        Self {
            armed: Some((session, attempt)),
            footprint: JoinFootprint::default(),
            runtime: tokio::runtime::Handle::try_current().ok(),
        }
    }

    /// The join was installed: nothing to clean up.
    fn disarm(&mut self) {
        self.armed = None;
    }

    /// Start the clean-up and wait for it up to `wait`; it carries on in the
    /// background past that.
    async fn clean_up(mut self, wait: Duration) {
        let Some(task) = self.start_clean_up() else { return };
        if timeout(task, wait).await.is_err() {
            warn!(
                "Still withdrawing an unfinished join's membership; carrying on in the background"
            );
        }
    }

    fn start_clean_up(&mut self) -> Option<JoinHandle<()>> {
        let (session, attempt) = self.armed.take()?;
        let footprint = std::mem::take(&mut self.footprint);
        let runtime = self.runtime.clone().or_else(|| tokio::runtime::Handle::try_current().ok());
        let Some(runtime) = runtime else {
            warn!("No runtime to clean an unfinished join up on");
            return None;
        };
        Some(runtime.spawn(async move { session.abandon_join(attempt, footprint).await }))
    }
}

impl Drop for UnfinishedJoin {
    fn drop(&mut self) {
        let Some((session, attempt)) = &self.armed else { return };
        info!("A join was dropped before it finished; cleaning it up");
        // Back to `Idle` right here when the lock is free (it is never held
        // across an await), so a join retried the moment this one was
        // dropped joins instead of finding `Joining` until the clean-up task
        // runs. The task resets it otherwise.
        if let Ok(mut state) = session.inner.state.try_lock()
            && matches!(*state, SessionState::Joining(current) if current == *attempt)
        {
            *state = SessionState::Idle;
        }
        // Detached: nobody is left to wait for it.
        drop(self.start_clean_up());
    }
}

/// Fail with [`Error::JoinTimedOut`] once the join's `deadline` has passed.
fn check_deadline(deadline: std::time::Instant) -> Result<()> {
    if std::time::Instant::now() >= deadline { Err(Error::JoinTimedOut) } else { Ok(()) }
}

/// Run one step of a join, cut off at the join's `deadline` with
/// [`Error::JoinTimedOut`]. A step past the deadline doesn't start.
async fn within<T>(
    deadline: std::time::Instant,
    step: impl Future<Output = Result<T>>,
) -> Result<T> {
    check_deadline(deadline)?;
    let remaining = deadline.saturating_duration_since(std::time::Instant::now());
    timeout(step, remaining).await.map_err(|_| Error::JoinTimedOut)?
}

/// A join that is installed but hasn't answered yet. Unless disarmed, its
/// drop leaves the call that join joined (and only that one).
struct LeaveIfDropped {
    armed: Option<(MatrixRtcSession, u64)>,
    /// The runtime the join runs on, for a `Drop` that may run outside it.
    runtime: Option<tokio::runtime::Handle>,
}

impl LeaveIfDropped {
    fn new(session: MatrixRtcSession, attempt: u64) -> Self {
        Self {
            armed: Some((session, attempt)),
            runtime: tokio::runtime::Handle::try_current().ok(),
        }
    }

    fn disarm(&mut self) {
        self.armed = None;
    }
}

impl Drop for LeaveIfDropped {
    fn drop(&mut self) {
        let Some((session, attempt)) = self.armed.take() else { return };
        let Some(runtime) =
            self.runtime.clone().or_else(|| tokio::runtime::Handle::try_current().ok())
        else {
            warn!("A joined call's join was dropped outside a runtime; it stays joined");
            return;
        };
        info!("A join was dropped after joining; leaving the call");
        // Out of `Joined` right here when the lock is free (it is never held
        // across an await), as `UnfinishedJoin` does: a join retried the
        // moment this one was dropped then joins, instead of finding this
        // call joined, answering `Ok` as its duplicate, and being taken down
        // by the leave spawned for the dropped one. Only this attempt's call
        // is taken; a newer join's is never touched.
        let Ok(mut state) = session.inner.state.try_lock() else {
            // Busy: the call is taken out once the lock is free, by whichever
            // comes first, the task below or a join retried meanwhile, which
            // reads this and joins anew rather than answering `Ok`.
            session.inner.dropped_join.store(attempt, std::sync::atomic::Ordering::SeqCst);
            drop(runtime.spawn(async move { session.leave_dropped_join(attempt).await }));
            return;
        };
        // Left, or joined anew, already: nothing of this join's to leave.
        let Some(dropped) = session.take_dropped_join(&mut state, attempt) else { return };
        drop(state);
        drop(runtime.spawn(async move { session.withdraw_dropped_join(dropped).await }));
    }
}

impl Drop for JoinedState {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
        // A re-publish that outlived the session would resurrect the
        // membership after the leave event went out.
        if let Some(republish) = &self.republish {
            republish.abort();
        }
    }
}

impl MatrixRtcSession {
    /// Create a session for the given room.
    pub(crate) fn new(room: Room) -> Result<Self> {
        let client = room.client();
        let user_id = client.user_id().ok_or(Error::NotLoggedIn)?.to_owned();
        let device_id = client.device_id().ok_or(Error::NotLoggedIn)?.to_owned();
        // 256, not 64 (audit 2026-09-05, SDK P3): `MembershipsChanged` is
        // emitted on every RoomInfo change, and a main-actor consumer stalled
        // behind a burst of them used to lag past the one update it cannot
        // afford to miss.
        let (updates, _) = broadcast::channel(256);

        Ok(Self {
            room,
            inner: Arc::new(SessionInner {
                reconcile: Mutex::new(()),
                membership_update: Mutex::new(()),
                looked_up_members: Default::default(),
                join_attempts: AtomicU64::new(0),
                join_bounds: JoinBounds::default(),
                stale_membership: AtomicBool::new(false),
                dropped_join: AtomicU64::new(NO_DROPPED_JOIN),
                published_memberships: Default::default(),
                user_id,
                device_id,
                state: Mutex::new(SessionState::Idle),
                updates,
            }),
        })
    }

    /// The event id of the live membership the room currently holds under
    /// our state key, from the state store — `None` when nothing has synced
    /// or when what is there is a withdrawn (empty) one.
    ///
    /// A withdrawn one is left out because it is what an earlier call in
    /// this room leaves behind: read as "somebody else's membership", it
    /// would stop an unfinished join from withdrawing its own.
    async fn current_own_membership_event_id(&self) -> Option<OwnedEventId> {
        let state_key = membership_state_key(&self.inner.user_id, &self.inner.device_id);
        let event = self
            .room
            .get_state_event(StateEventType::from(CALL_MEMBER_EVENT_TYPE), &state_key)
            .await
            .ok()
            .flatten()?;
        let RawAnySyncOrStrippedState::Sync(raw) = event else { return None };
        let live = raw
            .get_field::<serde_json::Map<String, serde_json::Value>>("content")
            .ok()
            .flatten()
            .is_some_and(|content| !content.is_empty());
        if !live {
            return None;
        }
        raw.get_field::<OwnedEventId>("event_id").ok().flatten()
    }

    /// Another handle on this session, keeping it alive; for a clean-up that
    /// must outlive the caller's handle.
    fn strong_clone(&self) -> MatrixRtcSession {
        MatrixRtcSession { room: self.room.clone(), inner: self.inner.clone() }
    }

    /// Shorten the join's time bounds, for tests.
    #[cfg(test)]
    fn with_join_bounds(mut self, bounds: JoinBounds) -> Self {
        Arc::get_mut(&mut self.inner).expect("a fresh session has one handle").join_bounds = bounds;
        self
    }

    /// Subscribe to session updates.
    pub fn subscribe(&self) -> broadcast::Receiver<MatrixRtcUpdate> {
        self.inner.updates.subscribe()
    }

    /// The media key we currently encrypt with, if joined with encryption.
    ///
    /// For a subscriber that fell behind (`Lagged`) and may have missed an
    /// `OwnEncryptionKeyChanged`: encrypting with a key the peers no longer
    /// hold is silence for the rest of the call, so the FFI re-announces
    /// this after a lag (audit 2026-09-05, SDK P3).
    pub async fn own_encryption_key(&self) -> Option<RtcEncryptionKey> {
        match &*self.inner.state.lock().await {
            SessionState::Joined(joined) => joined.own_key.clone(),
            SessionState::Idle | SessionState::Joining(_) => None,
        }
    }

    /// The identity this client uses on the SFU.
    pub fn own_identity(&self) -> String {
        membership_id(&self.inner.user_id, &self.inner.device_id)
    }

    /// Whether we are currently joined.
    pub async fn is_joined(&self) -> bool {
        matches!(*self.inner.state.lock().await, SessionState::Joined(_))
    }

    /// The `m.rtc.notification` event this join sent, if it rang the room.
    ///
    /// Callers subscribe to MSC4310 decline events for this notification to
    /// learn that the callee refused the call.
    pub async fn rtc_notification_event_id(&self) -> Option<OwnedEventId> {
        match &*self.inner.state.lock().await {
            SessionState::Joined(joined) => joined.rtc_notification_event_id.clone(),
            SessionState::Idle | SessionState::Joining(_) => None,
        }
    }

    /// The memberships currently published in the room by its joined
    /// members, ours included.
    ///
    /// A membership counts only while its sender is joined to the room: a
    /// user who left, was kicked or was banned is not in the call, although
    /// their call membership stays in the room's state until it expires.
    ///
    /// A call member whose room membership the store does not hold (a
    /// lazy-loaded member list) is looked up on the homeserver first, each
    /// look-up bounded by a few seconds. If one still cannot be told, this
    /// fails with [`Error::UnknownCallMembers`] rather than answer with a
    /// call that may be missing them.
    pub async fn memberships(&self) -> Result<Vec<RtcMembership>> {
        let reading = self.read_call().await?;
        if reading.unknown_senders.is_empty() {
            return Ok(reading.memberships);
        }

        self.look_up_members(&reading.unknown_senders).await;

        let reading = self.read_call().await?;
        if !reading.unknown_senders.is_empty() {
            return Err(Error::UnknownCallMembers(reading.unknown_senders.len()));
        }
        Ok(reading.memberships)
    }

    /// Join the session.
    ///
    /// Joining twice is a no-op, so a duplicate call from a retrying caller
    /// cannot publish a second membership or a second key.
    ///
    /// The join is bounded in time: a ring's member read by
    /// [`MEMBER_READ_TIMEOUT`], everything up to the start of the ring (or,
    /// without one, the published membership) by [`JOIN_TIMEOUT`], and the
    /// steps after it by their own bounds; see [`JOIN_TIMEOUT`] for the
    /// totals. Nothing is
    /// published or rung once it has failed, once a [`Self::leave`] ran while
    /// it joined, or once its future was dropped; what it may already have
    /// published is withdrawn.
    ///
    /// # Errors
    ///
    /// - [`Error::MembersUnavailable`]: a ring could not read the room's
    ///   members; nothing was sent.
    /// - [`Error::JoinTimedOut`]: the join didn't start its ring in time; it
    ///   rang nobody, and a membership it may have published is withdrawn.
    /// - [`Error::RingUnconfirmed`]: the ring request didn't answer within
    ///   [`RING_SEND_TIMEOUT`]; it may have rung, and the membership is
    ///   withdrawn.
    /// - Any other error of a step that failed outright, with the same
    ///   withdrawal.
    ///
    /// A `leave()` while joining makes the join return `Ok(())` without
    /// joining.
    ///
    /// A join whose future was dropped after it joined, while the session
    /// was busy, may leave its call for the next join to take out: that
    /// call's one [`MatrixRtcUpdate::Ended`] then arrives while the next
    /// `join()` runs, before any update of the new call. It is the dropped
    /// call's, so a caller must not end the new call on an `Ended` it gets
    /// during or right after its `join()`.
    #[instrument(skip_all, fields(room_id = %self.room.room_id()))]
    pub async fn join(&self, mut configuration: JoinConfiguration) -> Result<()> {
        // Peers count no membership longer than the cap, and the refresh
        // runs at half the expiry: a longer one would lapse unrefreshed.
        configuration.membership_expiry =
            configuration.membership_expiry.min(MAX_CALL_MEMBERSHIP_LIFETIME);
        let (attempt, dropped) = {
            let mut state = self.inner.state.lock().await;
            // A join dropped after it joined, while the lock was busy, left
            // its call joined for a task to leave: that call is not the one
            // this join asks for, so it is taken out here and this one joins.
            let waiting = self.inner.dropped_join.load(std::sync::atomic::Ordering::SeqCst);
            let dropped = if waiting == NO_DROPPED_JOIN {
                None
            } else {
                self.take_dropped_join(&mut state, waiting)
            };
            match *state {
                SessionState::Joined(_) => {
                    debug!("Already joined, ignoring the duplicate join request");
                    return Ok(());
                }
                SessionState::Joining(_) => {
                    debug!("A join is already in progress, ignoring the duplicate request");
                    return Ok(());
                }
                SessionState::Idle => {
                    let attempt =
                        self.inner.join_attempts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    *state = SessionState::Joining(attempt);
                    (attempt, dropped)
                }
            }
        };
        if let Some(dropped) = dropped {
            // Runs after this join is `Joining`: it cancels the dropped
            // join's delayed leave and leaves the membership to this join.
            let session = self.strong_clone();
            drop(spawn(async move { session.withdraw_dropped_join(dropped).await }));
        }

        // Armed until the join is installed: the apps cancel a join by
        // dropping this future, and a drop mid-handshake used to leave the
        // session in `Joining` for good, every later join a silent no-op,
        // and a membership already published standing for its whole expiry.
        let mut unfinished = UnfinishedJoin::new(self.strong_clone(), attempt);

        // Everything below runs UNLOCKED: discovery, the member read, the
        // membership PUT and the notification are four network round-trips, and
        // holding the session lock across them made every other entry
        // point — `leave()` above all — wait them out. A user
        // hanging up during a slow handshake had to wait for the handshake.
        let joined =
            match self.perform_join(&configuration, attempt, &mut unfinished.footprint).await {
                Ok(Some(joined)) => joined,
                Ok(None) => {
                    unfinished.clean_up(self.inner.join_bounds.withdraw_wait).await;
                    return Ok(());
                }
                Err(error) => {
                    warn!("The join failed: {error}");
                    unfinished.clean_up(self.inner.join_bounds.withdraw_wait).await;
                    return Err(error);
                }
            };

        {
            let mut state = self.inner.state.lock().await;
            if !matches!(*state, SessionState::Joining(current) if current == attempt) {
                // `leave()` ran while we were joining. Its own teardown could
                // not reach a membership that did not exist yet, so undo ours.
                drop(state);
                warn!("The session was left while joining; withdrawing the membership");
                // Dropping the joined state stops its tasks first: the
                // heartbeat must not restart the delayed leave the clean-up
                // cancels.
                drop(joined);
                unfinished.clean_up(self.inner.join_bounds.withdraw_wait).await;
                return Ok(());
            }
            let mut joined = joined;
            // The first key round, in a task of its own: by now the ring is
            // out, so the join neither fails on it (the error is logged; a
            // round that fails leaves the peers it missed owed, for the
            // owed-key retry) nor waits for it past `FIRST_ROUND_WAIT`. It
            // is one of the call's tasks, so a `leave()` stops it: a key
            // sent after the hang-up would be for a call we're no longer in.
            let (first_round_done, first_round) = oneshot::channel();
            let session = self.weak_clone();
            joined.tasks.push(spawn(async move {
                let Some(session) = session.upgrade() else { return };
                session.first_key_round().await;
                let _ = first_round_done.send(());
            }));
            *state = SessionState::Joined(Box::new(joined));
            unfinished.disarm();
            // Joined, but the caller hasn't had the answer yet: a join
            // dropped during the waits below leaves the call it joined,
            // rather than standing joined until the app's own `leave()`.
            let mut answering = LeaveIfDropped::new(self.strong_clone(), attempt);
            // Our membership is the one under our state key now, and our
            // `leave()` withdraws it, a stale one included.
            self.inner.stale_membership.store(false, std::sync::atomic::Ordering::Relaxed);
            drop(state);

            info!("Joined the MatrixRTC session");

            // The delayed leave, staged in a task of its own and NOT one of
            // the call's tasks: one that lands after a `leave()` must still
            // be cancelled, or it fires 10 s later against whatever
            // membership holds our state key by then.
            let session = self.strong_clone();
            let staging = spawn(async move { session.stage_delayed_leave(attempt).await });
            let bounds = self.inner.join_bounds;
            if timeout(staging, bounds.staging).await.is_err() {
                info!("The delayed leave is still being staged; carrying on in the background");
            }
            if timeout(first_round, bounds.first_round).await.is_err() {
                info!("The first media key round is still running; carrying on in the background");
            }
            answering.disarm();
        }

        Ok(())
    }

    /// Stage the delayed leave of join `attempt`'s membership (MSC4140), sent
    /// once: a retry after an answer that got lost on the way would stage a
    /// second leave whose id we never learn. When it lands it goes to the
    /// joined state, and the heartbeat starts, whenever that is; if the call
    /// was left or joined anew meanwhile, or a re-publish staged its own
    /// leave, this one is cancelled instead.
    ///
    /// Best effort: a homeserver without MSC4140 support means the
    /// membership relies on its expiry and the self-heal instead.
    async fn stage_delayed_leave(&self, attempt: u64) {
        let config = RequestConfig::new().timeout(BACKGROUND_REQUEST_TIMEOUT).disable_retry();
        let staged_at = std::time::Instant::now();
        let delay_id = match self.schedule_delayed_leave_with(Some(config)).await {
            Ok(delay_id) => delay_id,
            Err(error) => {
                warn!("Could not schedule the delayed leave event: {error}");
                return;
            }
        };

        {
            let mut state = self.inner.state.lock().await;
            if let SessionState::Joined(joined) = &mut *state
                && joined.attempt == attempt
                && joined.delay_id.is_none()
            {
                joined.tasks.push(self.spawn_delayed_leave_heartbeat(delay_id.clone(), staged_at));
                joined.delay_id = Some(delay_id);
                return;
            }
        }

        info!("The delayed leave was staged after its call ended or moved on; cancelling it");
        if let Err(error) = self
            .update_delayed_event_with(
                delay_id,
                UpdateAction::Cancel,
                Some(withdrawal_request_config()),
            )
            .await
        {
            warn!("Could not cancel a delayed leave staged too late: {error}");
        }
    }

    /// The first participant list and key distribution of a join. Call
    /// members the store cannot place in the room are looked up first, so
    /// the first list and the first key include them; the membership
    /// observer retries the ones that fail.
    async fn first_key_round(&self) {
        match self.read_call().await {
            Ok(reading) if !reading.unknown_senders.is_empty() => {
                self.look_up_members(&reading.unknown_senders).await;
            }
            Ok(_) => {}
            Err(error) => warn!("Could not read the call after joining: {error}"),
        }
        if let Err(error) = self.synchronise_memberships().await {
            warn!("The first media key round failed; the owed-key retry tries again: {error}");
        }
    }

    /// Update the media intent advertised by our live membership.
    ///
    /// Intent belongs to this participant, not to the room: one participant
    /// may publish video while another remains audio-only.
    pub async fn update_call_intent(&self, call_intent: RtcCallIntent) -> Result<()> {
        self.update_participant_fields(|participant| participant.call_intent = Some(call_intent))
            .await
    }

    /// Update the language advertised by our live membership, under
    /// [`MEMBERSHIP_LANGUAGE_FIELD`]; `None` (or an empty string) removes it.
    ///
    /// Like [`Self::update_call_intent`], this re-publishes the membership
    /// with everything else unchanged: the same expiry window (the cached
    /// `created_ts` anchor, never a new one, so the change cannot read as a
    /// rejoin), the same transport and intent, and the staged delayed leave
    /// keeps beating. Setting the language it already has sends nothing.
    ///
    /// [`MEMBERSHIP_LANGUAGE_FIELD`]: super::membership::MEMBERSHIP_LANGUAGE_FIELD
    pub async fn update_language(&self, language: Option<String>) -> Result<()> {
        let language = normalise_language(language);
        self.update_participant_fields(move |participant| participant.language = language).await
    }

    /// Apply `change` to the participant fields of our live membership and
    /// re-publish it, unless the change changes nothing.
    async fn update_participant_fields(
        &self,
        change: impl FnOnce(&mut ParticipantFields),
    ) -> Result<()> {
        let _membership_update = self.inner.membership_update.lock().await;
        let (transport, expiry, created_ts, current) = {
            let state = self.inner.state.lock().await;
            let SessionState::Joined(joined) = &*state else {
                return Err(Error::NotJoined);
            };
            (
                joined.transport.clone(),
                joined.membership_expiry,
                joined.membership_created_ts,
                joined.participant.clone(),
            )
        };

        let mut updated = current.clone();
        change(&mut updated);
        if updated == current {
            return Ok(());
        }

        let membership_event_id =
            self.publish_membership(&transport, expiry, Some(created_ts), &updated).await?;

        let mut state = self.inner.state.lock().await;
        let SessionState::Joined(joined) = &mut *state else {
            // A leave raced the PUT. Withdraw the membership we may have
            // resurrected rather than leaving a ghost for the full expiry.
            drop(state);
            self.publish_leave().await?;
            return Ok(());
        };
        // Every writer of this field holds `membership_update`, so nothing
        // changed it while the PUT was out.
        joined.participant = updated;
        joined.membership_event_id = membership_event_id;

        Ok(())
    }

    /// The unlocked half of [`Self::join`]: everything that talks to the
    /// network, plus the background tasks the joined state owns.
    ///
    /// `None` when the session was left while joining. What it put on the
    /// wire is recorded in `footprint` as it goes, for the caller to take
    /// back when it fails, was left or is dropped.
    async fn perform_join(
        &self,
        configuration: &JoinConfiguration,
        attempt: u64,
        footprint: &mut JoinFootprint,
    ) -> Result<Option<JoinedState>> {
        let bounds = self.inner.join_bounds;
        let deadline = std::time::Instant::now() + bounds.join;
        let client = self.room.client();
        let transport = within(deadline, LiveKitTransport::discover(&client)).await?;
        let membership_created_ts = MilliSecondsSinceUnixEpoch::now();
        let participant = ParticipantFields {
            call_intent: configuration.call_intent,
            language: normalise_language(configuration.language.clone()),
        };

        // Installed BEFORE the membership is published (call audit
        // 2026-09-05, SDK F3): a peer that is already in the call — the
        // voice agent above all, which reacts to our membership on the same
        // host — answers the PUT with its key over to-device within an RTT,
        // and a key processed before the handler existed was gone: nothing
        // re-requests it, and the peer only re-sends on a roster change.
        // Dropping the guard on a failed join uninstalls the handler.
        let mut drop_guards = Vec::new();
        if configuration.encrypt_media
            && let Some(guard) = self.observe_encryption_keys()
        {
            drop_guards.push(guard);
        }

        // Whom the notification is for, resolved BEFORE the membership goes
        // on the wire: a ring may have to fetch the member list, and while
        // that is slow or failing a published membership would show peers,
        // the voice agent among them, a live call that rings nobody. If it
        // fails or runs past its bound the join fails here, with nothing to
        // withdraw.
        let notification = match configuration.notification_type {
            Some(notification_type) => Some((
                notification_type,
                self.notification_mentions_within(notification_type, deadline, bounds.member_read)
                    .await?,
            )),
            None => None,
        };

        // A hang-up during the member read stops the join before anything
        // is on the wire.
        if !self.is_still_joining(attempt).await {
            info!("The session was left while joining; publishing nothing");
            return Ok(None);
        }

        // From here on the membership may be on the wire, and a step that
        // fails below leaves it to the caller to take back (SDK F1): `join()`
        // returns `Err` and flips to `Idle`, after which `leave()` has nothing
        // to leave, so without that the room showed a live call for the whole
        // membership expiry (4 h) and the agent joined a call with no human
        // in it. A PUT that failed or timed out on OUR side may still have
        // been applied on the server, with no delayed leave staged yet
        // (pre-merge review 2026-09-08, SDK P2); the withdrawal of a
        // membership that never landed is a harmless empty write.
        check_deadline(deadline)?;
        // What the room holds under our state key before ours replaces it:
        // a withdrawal that finds it still there, our echo not synced yet,
        // is not looking at a newer membership.
        footprint.replaced_membership_event_id = self.current_own_membership_event_id().await;
        footprint.membership_sent = true;
        let membership_event_id = within(
            deadline,
            self.publish_membership(
                &transport,
                configuration.membership_expiry,
                None,
                &participant,
            ),
        )
        .await?;
        footprint.membership_event_id = Some(membership_event_id.clone());
        // Ours replaced whatever an earlier, left join of this session left
        // under the same state key.
        self.inner.stale_membership.store(false, std::sync::atomic::Ordering::Relaxed);

        let rtc_notification_event_id = match notification {
            Some((notification_type, mentions)) => {
                // The ring is the one step that can't be taken back: a
                // membership is withdrawn by a later write, a phone that rang
                // has rung. So it STARTS only while the join is still wanted:
                // within its deadline, and with no `leave()` since it
                // started. Otherwise nobody is rung, the join answers
                // `JoinTimedOut` (or `Ok` after a leave) and the caller
                // withdraws the membership. That is why `JoinTimedOut`
                // always means "nobody was rung".
                //
                // Once out, the request is not cut at the deadline: it runs
                // under its own `ring_send` bound, and a ring that answers
                // joins. One that fails or doesn't answer in time may have
                // rung; the join fails and the caller withdraws the
                // membership it rang for, so the others see a ring for a
                // call that has just ended.
                //
                // The residual window: a `leave()` or a dropped join while
                // the request is out can't unsend it either; a leave is seen
                // at the install below and the membership withdrawn.
                // Holding the session lock across the send would close the
                // window for `leave()` only, and would make a hang-up wait
                // for the send.
                if !self.is_still_joining(attempt).await {
                    info!("The session was left while joining; ringing nobody");
                    return Ok(None);
                }
                check_deadline(deadline)?;
                let ring = self.send_notification(
                    membership_event_id.clone(),
                    notification_type,
                    mentions,
                    configuration.call_intent,
                );
                match timeout(ring, bounds.ring_send).await {
                    Ok(result) => Some(result?),
                    Err(_) => {
                        warn!(
                            "The ring didn't answer within {:?}; it may have rung",
                            bounds.ring_send
                        );
                        return Err(Error::RingUnconfirmed);
                    }
                }
            }
            None => None,
        };

        // The delayed leave is staged once the join is installed, by
        // `stage_delayed_leave`, which records its id and starts the
        // heartbeat whenever it lands.
        let mut joined = JoinedState {
            attempt,
            transport,
            delay_id: None,
            membership_event_id: membership_event_id.clone(),
            replaced_membership_event_id: footprint.replaced_membership_event_id.clone(),
            membership_expiry: configuration.membership_expiry,
            membership_created_ts,
            own_membership_seen: false,
            joined_at: std::time::Instant::now(),
            participant,
            rtc_notification_event_id,
            own_key: None,
            own_key_created_at: MilliSecondsSinceUnixEpoch::now(),
            encrypt_media: configuration.encrypt_media,
            known_memberships: BTreeMap::new(),
            unshared_memberships: BTreeSet::new(),
            republish: None,
            tasks: Vec::new(),
            _drop_guards: drop_guards,
        };

        if configuration.encrypt_media {
            let key = RtcEncryptionKey::generate(0);
            joined.own_key = Some(key.clone());
            joined.own_key_created_at = MilliSecondsSinceUnixEpoch::now();
            let _ = self.inner.updates.send(MatrixRtcUpdate::OwnEncryptionKeyChanged { key });
        }

        joined.tasks.push(self.spawn_membership_observer());
        joined.tasks.push(self.spawn_membership_refresh(configuration.membership_expiry));
        if configuration.encrypt_media {
            joined.tasks.push(self.spawn_owed_key_retry());
        }

        Ok(Some(joined))
    }

    /// Whether join attempt `attempt` is still the session's join in
    /// progress: no `leave()` has run since it started.
    async fn is_still_joining(&self, attempt: u64) -> bool {
        matches!(*self.inner.state.lock().await, SessionState::Joining(current) if current == attempt)
    }

    /// [`Self::notification_mentions`], bounded: by the member read's own
    /// bound, past which the ring fails as [`Error::MembersUnavailable`],
    /// and by the join's `deadline` ([`Error::JoinTimedOut`]). A member list
    /// that can't be read at all is [`Error::MembersUnavailable`] too.
    async fn notification_mentions_within(
        &self,
        notification_type: RtcNotificationType,
        deadline: std::time::Instant,
        member_read: Duration,
    ) -> Result<Mentions> {
        check_deadline(deadline)?;
        let read_deadline = deadline.min(std::time::Instant::now() + member_read);
        let remaining = read_deadline.saturating_duration_since(std::time::Instant::now());
        match timeout(self.notification_mentions(notification_type), remaining).await {
            Ok(Ok(mentions)) => Ok(mentions),
            Ok(Err(error)) => {
                warn!("Could not read the room's members to ring them: {error}");
                Err(Error::MembersUnavailable)
            }
            Err(_) if read_deadline < deadline => {
                warn!("Reading the room's members to ring them took over {member_read:?}");
                Err(Error::MembersUnavailable)
            }
            Err(_) => Err(Error::JoinTimedOut),
        }
    }

    /// Take back what an unfinished join put on the wire, and return the
    /// session from that join's `Joining` to `Idle`. Runs in a task of its
    /// own; see [`UnfinishedJoin`].
    async fn abandon_join(&self, attempt: u64, footprint: JoinFootprint) {
        {
            let mut state = self.inner.state.lock().await;
            match &*state {
                SessionState::Joining(current) if *current == attempt => {
                    *state = SessionState::Idle;
                }
                SessionState::Idle => {}
                // A `leave()` and a new join of this session ran meanwhile.
                // That join publishes under the same state key, so a
                // withdrawal now could wipe ITS membership; its own PUT
                // replaces ours.
                SessionState::Joining(_) | SessionState::Joined(_) => {
                    if footprint.membership_sent {
                        info!(
                            "A newer join of this session took over; leaving the membership to it"
                        );
                        // If that join ends without publishing, it withdraws
                        // this one.
                        self.inner
                            .stale_membership
                            .store(true, std::sync::atomic::Ordering::Relaxed);
                    }
                    return;
                }
            }
        }

        let stale = self.inner.stale_membership.swap(false, std::sync::atomic::Ordering::Relaxed);
        if !footprint.membership_sent {
            if stale {
                info!("Withdrawing the membership an earlier, left join of this session left");
                if let Err(error) = self.publish_leave_with(Some(withdrawal_request_config())).await
                {
                    warn!("Could not withdraw an earlier join's membership: {error}");
                }
            }
            return;
        }

        // Only OUR membership is ours to withdraw. A redial through a fresh
        // session handle may have published its own under the same state key
        // while this join was in flight; wiping it would end the redial for
        // every peer and the agent. With no live membership in the store, or
        // ours not known because the PUT never answered, the withdrawal
        // proceeds — the residual is a redial whose PUT beat this one AND
        // whose echo has not synced, which the redial's own self-heal then
        // repairs. The membership ours replaced, still in the store because
        // our echo hasn't synced, is older, not newer: ours is withdrawn. So
        // is any this session published before (a dropped join's, which
        // left it to this one), whose echo synced before ours.
        if let Some(ours) = &footprint.membership_event_id
            && let Some(current) = self.current_own_membership_event_id().await
            && current != *ours
            && Some(&current) != footprint.replaced_membership_event_id.as_ref()
            && !self.published_by_this_session(&current)
        {
            info!(
                "A newer membership ({current}) replaced the unfinished join's ({ours}); leaving it standing"
            );
            return;
        }

        if let Err(error) = self.publish_leave_with(Some(withdrawal_request_config())).await {
            warn!("Could not withdraw the membership of an unfinished join: {error}");
        }
    }

    /// Leave the session.
    ///
    /// Leaving when not joined is a no-op so that a hang-up racing with a
    /// failed join cannot leave a stale membership behind.
    #[instrument(skip_all, fields(room_id = %self.room.room_id()))]
    pub async fn leave(&self) -> Result<()> {
        let mut state = self.inner.state.lock().await;
        let SessionState::Joined(joined) = std::mem::take(&mut *state) else {
            debug!("Not joined, ignoring the leave request");
            return Ok(());
        };
        drop(state);

        let delay_id = joined.delay_id.clone();
        // Dropping the joined state aborts every background task.
        drop(joined);

        self.withdraw_left(delay_id).await?;

        let _ = self.inner.updates.send(MatrixRtcUpdate::Ended { reason: LeaveReason::UserHungUp });

        info!("Left the MatrixRTC session");

        Ok(())
    }

    /// Take the call of join `attempt`, dropped after it joined, out of
    /// `state` when it is still joined: its tasks stop, the app hears that it
    /// ended (before any update of a join retried after it), and what its
    /// withdrawal needs is returned. Another attempt's call is never touched.
    fn take_dropped_join(&self, state: &mut SessionState, attempt: u64) -> Option<DroppedJoin> {
        // The mark goes either way: taken here, or by a `leave()` before.
        let _ = self.inner.dropped_join.compare_exchange(
            attempt,
            NO_DROPPED_JOIN,
            std::sync::atomic::Ordering::SeqCst,
            std::sync::atomic::Ordering::SeqCst,
        );
        if !matches!(&*state, SessionState::Joined(joined) if joined.attempt == attempt) {
            return None;
        }
        let SessionState::Joined(joined) = std::mem::take(state) else { return None };
        let dropped = DroppedJoin {
            delay_id: joined.delay_id.clone(),
            membership_event_id: joined.membership_event_id.clone(),
            replaced_membership_event_id: joined.replaced_membership_event_id.clone(),
        };
        // Dropping the joined state aborts every background task.
        drop(joined);
        let _ = self.inner.updates.send(MatrixRtcUpdate::Ended { reason: LeaveReason::UserHungUp });
        Some(dropped)
    }

    /// The leave of join `attempt`, dropped after it joined while the lock
    /// was busy: its call, unless a join retried meanwhile took it out.
    async fn leave_dropped_join(&self, attempt: u64) {
        let dropped = self.take_dropped_join(&mut *self.inner.state.lock().await, attempt);
        if let Some(dropped) = dropped {
            self.withdraw_dropped_join(dropped).await;
        }
    }

    /// Withdraw the membership of a join [`LeaveIfDropped`] already took out
    /// of the state. A join retried meanwhile publishes under the same state
    /// key, so with one under way this leaves the membership to it, as
    /// [`Self::abandon_join`] does, and only cancels the dropped join's
    /// delayed leave, which would otherwise fire on the retry's membership.
    ///
    /// With none under way, the room may still hold a newer membership under
    /// our state key (a retry's that landed first, or a redial's through
    /// another handle): as [`Self::abandon_join`] does, only our own is
    /// withdrawn. The membership ours replaced, still in the store because
    /// our echo hasn't synced, is older and doesn't count, nor does any this
    /// session published before. The residual is a newer membership of
    /// another handle whose echo hasn't synced yet.
    async fn withdraw_dropped_join(&self, dropped: DroppedJoin) {
        let DroppedJoin {
            delay_id,
            membership_event_id: ours,
            replaced_membership_event_id: replaced,
        } = dropped;
        let newer_join = match &*self.inner.state.lock().await {
            SessionState::Idle => false,
            SessionState::Joining(_) => {
                // If that join ends without publishing, it withdraws ours.
                self.inner.stale_membership.store(true, std::sync::atomic::Ordering::Relaxed);
                true
            }
            // Its membership PUT has already replaced ours.
            SessionState::Joined(_) => true,
        };
        let newer = if newer_join {
            info!("A newer join of this session took over; leaving the membership to it");
            true
        } else if let Some(current) = self.current_own_membership_event_id().await
            && current != ours
            && Some(&current) != replaced.as_ref()
            && !self.published_by_this_session(&current)
        {
            info!(
                "A newer membership ({current}) replaced the dropped join's ({ours}); leaving it standing"
            );
            true
        } else {
            false
        };
        if newer {
            if let Some(delay_id) = delay_id
                && let Err(error) = self
                    .update_delayed_event_with(
                        delay_id,
                        UpdateAction::Cancel,
                        Some(withdrawal_request_config()),
                    )
                    .await
            {
                warn!("Could not cancel a dropped join's delayed leave: {error}");
            }
            return;
        }
        match self.withdraw_left(delay_id).await {
            Ok(()) => info!("Left the MatrixRTC session of a dropped join"),
            Err(error) => warn!("Could not leave the call of a dropped join: {error}"),
        }
    }

    /// Withdraw the membership of a call already taken out of the state:
    /// fire its delayed leave `delay_id`, or send the leave directly.
    async fn withdraw_left(&self, delay_id: Option<String>) -> Result<()> {
        // Firing the pre-staged leave is the most reliable path when we have
        // one: the server publishes it even if our own send fails afterwards.
        //
        // Having none is not the same as having nothing to do, which is what
        // this used to assume. Staging is best effort — any failure at join
        // time (a homeserver without MSC4140, a 5xx, a rate limit, an expired
        // token) leaves `delay_id` as `None` — and the old `None => Ok(())`
        // arm then skipped the direct send too, so `leave()` published
        // nothing and still reported success. The membership stood for its
        // full expiry, peers kept rendering a participant who had hung up,
        // and the caller was told it had gone cleanly.
        match delay_id {
            Some(delay_id) => {
                if let Err(error) = self.update_delayed_event(delay_id, UpdateAction::Send).await {
                    warn!(
                        "Could not fire the delayed leave event, sending the leave directly: \
                         {error}"
                    );
                    self.publish_leave().await?;
                }
            }
            None => {
                debug!("No delayed leave was staged, sending the leave directly");
                self.publish_leave().await?;
            }
        }
        Ok(())
    }

    /// Obtain credentials for the SFU carrying this session.
    #[instrument(skip_all, fields(room_id = %self.room.room_id()))]
    pub async fn transport_credentials(&self) -> Result<TransportCredentials> {
        let transport = {
            let state = self.inner.state.lock().await;
            match &*state {
                SessionState::Joined(joined) => joined.transport.clone(),
                // A join still in flight has no credentials to hand out yet.
                SessionState::Idle | SessionState::Joining(_) => return Err(Error::NotJoined),
            }
        };

        TransportCredentials::request(
            &self.room.client(),
            &transport,
            self.room.room_id(),
            self.own_identity(),
        )
        .await
    }

    async fn publish_membership(
        &self,
        transport: &LiveKitTransport,
        expiry: Duration,
        created_ts: Option<MilliSecondsSinceUnixEpoch>,
        participant: &ParticipantFields,
    ) -> Result<OwnedEventId> {
        let mut content = RtcMembershipContent::new(
            &self.inner.user_id,
            &self.inner.device_id,
            ActiveFocus::oldest_membership(),
            vec![LiveKitFocus::new(
                transport.service_url.clone(),
                Some(self.room.room_id().to_string()),
            )],
            expiry,
            created_ts,
            participant.call_intent.map(Into::into),
        );
        content.language = participant.language.clone();

        let state_key = membership_state_key(&self.inner.user_id, &self.inner.device_id);

        let response = self
            .room
            .send_state_event_raw(
                CALL_MEMBER_EVENT_TYPE,
                &state_key,
                serde_json::to_value(&content).map_err(Error::Serialization)?,
            )
            .await
            .map_err(Error::from_sdk)?;

        {
            let mut published =
                self.inner.published_memberships.lock().unwrap_or_else(|e| e.into_inner());
            if published.len() == PUBLISHED_MEMBERSHIPS_KEPT {
                published.pop_front();
            }
            published.push_back(response.event_id.clone());
        }
        Ok(response.event_id)
    }

    /// Whether this session published `event_id` itself; see
    /// [`SessionInner::published_memberships`].
    fn published_by_this_session(&self, event_id: &EventId) -> bool {
        self.inner
            .published_memberships
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .any(|published| published == event_id)
    }

    async fn send_notification(
        &self,
        membership_event_id: OwnedEventId,
        notification_type: RtcNotificationType,
        mentions: Mentions,
        call_intent: Option<RtcCallIntent>,
    ) -> Result<OwnedEventId> {
        let mut content = RtcNotificationEventContent::new(
            MilliSecondsSinceUnixEpoch::now(),
            NOTIFICATION_LIFETIME,
            notification_type.into(),
        );
        content.mentions = Some(mentions);
        content.relates_to = Some(Reference::new(membership_event_id));
        content.call_intent = call_intent.map(Into::into);

        let result = self.room.send(content).await.map_err(Error::from_sdk)?;

        Ok(result.response.event_id)
    }

    /// Whom a call notification is for.
    ///
    /// A notification without ringing mentions the room. A ring names every
    /// joined member of the room but us and the room's service members
    /// (`io.element.functional_members`, see [`Room::human_member_ids`]).
    ///
    /// A ring names them because a room mention rang nobody when a plain
    /// member called. A ring in an encrypted room reaches the server as
    /// `m.room.encrypted`, which can't read its `m.mentions` and pushes it as
    /// an encrypted event; the receiving client decrypts it and evaluates its
    /// push rules on the real event. There, a room mention matches only
    /// `.m.rule.is_room_mention`, and
    /// `.org.matrix.msc4075.rule.rtc.invite_for_room` where the account's
    /// ruleset carries it; both need the sender to hold the room's
    /// notification power level, 50 by default. A named member matches
    /// `.m.rule.is_user_mention`, which doesn't look at the sender's power
    /// level.
    ///
    /// A ring that would name more than [`MAX_RING_MENTIONS`] people mentions
    /// the room instead, like a notification without ringing; see there.
    ///
    /// The member list is fetched if it isn't complete yet; sending in an
    /// encrypted room needs it anyway.
    async fn notification_mentions(
        &self,
        notification_type: RtcNotificationType,
    ) -> Result<Mentions> {
        match notification_type {
            RtcNotificationType::Ring => {}
            RtcNotificationType::Notification => return Ok(Mentions::with_room_mention()),
        }

        let mut user_ids =
            self.room.human_member_ids(RoomMemberships::JOIN).await.map_err(Error::from_sdk)?;
        user_ids.retain(|user_id| *user_id != self.inner.user_id);

        if user_ids.len() > MAX_RING_MENTIONS {
            warn!(
                "A ring for {} members names too many people, mentioning the room",
                user_ids.len()
            );
            return Ok(Mentions::with_room_mention());
        }

        Ok(Mentions::with_user_ids(user_ids))
    }

    async fn publish_leave(&self) -> Result<()> {
        self.publish_leave_with(None).await
    }

    /// [`Self::publish_leave`] with its own request config, or the client's.
    async fn publish_leave_with(&self, config: Option<RequestConfig>) -> Result<()> {
        let state_key = membership_state_key(&self.inner.user_id, &self.inner.device_id);

        let mut send = self.room.send_state_event_raw(
            CALL_MEMBER_EVENT_TYPE,
            &state_key,
            serde_json::json!({}),
        );
        if let Some(config) = config {
            send = send.with_request_config(config);
        }
        send.await.map_err(Error::from_sdk)?;

        Ok(())
    }

    async fn schedule_delayed_leave(&self) -> Result<String> {
        self.schedule_delayed_leave_with(None).await
    }

    /// [`Self::schedule_delayed_leave`] with its own request config, or the
    /// client's.
    async fn schedule_delayed_leave_with(&self, config: Option<RequestConfig>) -> Result<String> {
        let state_key = membership_state_key(&self.inner.user_id, &self.inner.device_id);
        let body = Raw::new(&serde_json::json!({})).map_err(Error::Serialization)?;

        let request = delayed_state_event::msc4140::Request::new_raw(
            self.room.room_id().to_owned(),
            state_key,
            StateEventType::from(CALL_MEMBER_EVENT_TYPE),
            DelayParameters::Timeout { timeout: DELAYED_LEAVE_TIMEOUT },
            body.cast_unchecked(),
        );

        let response = self
            .room
            .client()
            .send(request)
            .with_request_config(config)
            .await
            .map_err(Error::from_http)?;

        Ok(response.delay_id)
    }

    async fn update_delayed_event(&self, delay_id: String, action: UpdateAction) -> Result<()> {
        self.update_delayed_event_with(delay_id, action, None).await
    }

    /// [`Self::update_delayed_event`] with its own request config, or the
    /// client's.
    async fn update_delayed_event_with(
        &self,
        delay_id: String,
        action: UpdateAction,
        config: Option<RequestConfig>,
    ) -> Result<()> {
        let request = update_delayed_event::msc4140_v1::Request::new(delay_id, action);
        self.room
            .client()
            .send(request)
            .with_request_config(config)
            .await
            .map_err(Error::from_http)?;

        Ok(())
    }

    fn spawn_membership_observer(&self) -> JoinHandle<()> {
        let session = self.weak_clone();
        let room = self.room.clone();

        spawn(async move {
            let mut subscriber = room.subscribe_info();
            let mut look_ups = MemberLookups::new();
            let mut member_list = MemberListReload::default();
            member_list.reload_if_missing(&room);

            loop {
                // Every sync that touches the room updates its info, a kick
                // or a leave among them: a participant removed from the room
                // leaves the call here even though their call membership
                // stays. A look-up that failed is retried on a timer while it
                // keeps failing, in a quiet room too: nothing else would
                // bring that participant the key.
                let room_changed = match look_ups.retry_delay() {
                    None => match subscriber.next().await {
                        Some(_) => true,
                        None => break,
                    },
                    Some(delay) => tokio::select! {
                        changed = subscriber.next() => match changed {
                            Some(_) => true,
                            None => break,
                        },
                        () = matrix_sdk_common::sleep::sleep(delay) => false,
                    },
                };

                let Some(session) = session.upgrade() else { break };

                member_list.reload_if_missing(&room);
                if room_changed && let Err(error) = session.synchronise_memberships().await {
                    warn!("Could not process a MatrixRTC membership change: {error}");
                }

                // Call members the store cannot place in the room: look them
                // up, and once one is known reconcile again, so a joined one
                // gets the key without waiting for the room to change.
                if session.look_up_unknown_members(&mut look_ups).await
                    && let Err(error) = session.synchronise_memberships().await
                {
                    warn!("Could not process a looked-up MatrixRTC membership: {error}");
                }
            }
        })
    }

    /// Keep the delayed leave `delay_id` from firing. The server counts its
    /// delay from when it took the staging, which our answer may have
    /// reached long after: the first beat is timed from `staged_at`, when
    /// the staging was sent, and goes out at once when the answer took
    /// longer than a beat.
    fn spawn_delayed_leave_heartbeat(
        &self,
        delay_id: String,
        staged_at: std::time::Instant,
    ) -> JoinHandle<()> {
        let session = self.weak_clone();
        let heartbeat = self.inner.join_bounds.heartbeat;

        spawn(async move {
            let mut delay_id = delay_id;
            let mut next_beat = heartbeat.saturating_sub(staged_at.elapsed());
            loop {
                matrix_sdk_common::sleep::sleep(next_beat).await;
                next_beat = heartbeat;

                let Some(session) = session.upgrade() else { break };

                // A re-publish staged a fresh leave and started its own
                // heartbeat; this one would keep restarting a cancelled id,
                // read the `M_NOT_FOUND` as a fired leave, and restage a
                // second, competing one.
                {
                    let state = session.inner.state.lock().await;
                    let SessionState::Joined(joined) = &*state else { break };
                    if joined.delay_id.as_deref() != Some(delay_id.as_str()) {
                        debug!("The delayed leave event was replaced; stopping this heartbeat");
                        break;
                    }
                }

                if let Err(error) =
                    session.update_delayed_event(delay_id.clone(), UpdateAction::Restart).await
                {
                    // A single failed restart — a token-refresh 401 is enough —
                    // lets the delay elapse and the server publish the staged
                    // leave, consuming the delay id. A dead guard must not
                    // keep heart-beating a consumed id: stage a fresh one so
                    // the eventual hang-up still has a server-side leave, and
                    // let the membership observer heal the published leave.
                    warn!("Could not restart the delayed leave event, restaging: {error}");

                    // The new leave's delay runs from this send, as the
                    // first staging's does from `staged_at`.
                    let restaged_at = std::time::Instant::now();
                    match session.schedule_delayed_leave().await {
                        Ok(new_delay_id) => {
                            // The old one may still be armed — the restart
                            // failed on a transient, not because the leave
                            // had fired. Left standing it fires at its
                            // original deadline and wipes the membership
                            // the new one now guards; peers see a blip and
                            // the self-heal republishes (audit 2026-09-05,
                            // SDK P3). Best-effort: a consumed id answers
                            // `M_NOT_FOUND`, which is the outcome we want.
                            if let Err(error) = session
                                .update_delayed_event(delay_id.clone(), UpdateAction::Cancel)
                                .await
                            {
                                debug!(
                                    "The replaced delayed leave could not be cancelled: {error}"
                                );
                            }
                            let mut state = session.inner.state.lock().await;
                            let SessionState::Joined(joined) = &mut *state else { break };
                            // A republish may have staged ITS OWN leave (and
                            // started its own heartbeat) while this restage
                            // was in flight. Overwriting its id here left
                            // that leave armed with nobody beating it, and
                            // it wiped the fresh membership ~10 s later
                            // (pre-merge review 2026-09-08, SDK P2). The
                            // newer owner wins; this one retires.
                            if !restage_still_owns_the_leave(joined.delay_id.as_deref(), &delay_id)
                            {
                                drop(state);
                                debug!(
                                    "The delayed leave was replaced during the restage; \
                                     cancelling this one and stopping"
                                );
                                if let Err(error) = session
                                    .update_delayed_event(new_delay_id, UpdateAction::Cancel)
                                    .await
                                {
                                    debug!(
                                        "The superseded restage could not be cancelled: {error}"
                                    );
                                }
                                break;
                            }
                            joined.delay_id = Some(new_delay_id.clone());
                            delay_id = new_delay_id;
                            // The cancel above and the lock took time out of
                            // the new leave's first delay.
                            next_beat = heartbeat.saturating_sub(restaged_at.elapsed());
                        }
                        Err(error) => {
                            warn!("Could not restage the delayed leave event: {error}");
                        }
                    }
                }
            }
        })
    }

    /// A quiet-room retry for peers a distribution round did not reach.
    /// `synchronise_memberships` already treats them as owed (an unrotated
    /// round, never a rotation); this only makes sure it runs.
    fn spawn_owed_key_retry(&self) -> JoinHandle<()> {
        let session = self.weak_clone();

        spawn(async move {
            loop {
                matrix_sdk_common::sleep::sleep(OWED_KEY_RETRY_INTERVAL).await;

                let Some(session) = session.upgrade() else { break };
                let owes_anybody = {
                    let state = session.inner.state.lock().await;
                    match &*state {
                        SessionState::Joined(joined) => owes_a_key(&joined.unshared_memberships),
                        SessionState::Idle | SessionState::Joining(_) => break,
                    }
                };
                if !owes_anybody {
                    continue;
                }

                debug!("Retrying the media key for peers the last round did not reach");
                if let Err(error) = session.synchronise_memberships().await {
                    warn!("Could not retry the owed media key: {error}");
                }
            }
        })
    }

    fn spawn_membership_refresh(&self, expiry: Duration) -> JoinHandle<()> {
        let session = self.weak_clone();
        // Refresh well before the published expiry so a slow request cannot
        // let the membership lapse mid-call.
        let interval = expiry.mul_f32(0.5).max(Duration::from_secs(60));

        spawn(async move {
            loop {
                matrix_sdk_common::sleep::sleep(interval).await;

                let Some(session) = session.upgrade() else { break };

                // Re-anchor the window on now. Re-sending the ORIGINAL
                // `created_ts`, which this used to do, meant a refresh could
                // not move the deadline it exists to move: peers resolve the
                // absolute expiry as `(created_ts ?? origin_server_ts) +
                // expires`, so a fixed `created_ts` pins it to join time and
                // every call outlasting the expiry blipped out of the
                // participant list no matter how faithfully we refreshed.
                //
                // Stamping it — rather than dropping it to `None` and letting
                // `origin_server_ts` serve — is what makes the refresh
                // survive Synapse, which deduplicates a state write whose
                // content already matches the current state. With `None` the
                // second and every later refresh would be byte-identical to
                // the first, accepted, and change nothing.
                let created_ts = MilliSecondsSinceUnixEpoch::now();

                // Bounded retry (audit 2026-09-05, SDK P3): one failed
                // refresh — a token-refresh 401 is enough — used to put the
                // NEXT attempt exactly on the expiry deadline, and two put
                // it past it: peers dropped us, the agent ended the
                // session, the self-heal republished into a call that had
                // already ended for everyone else. A few quick retries
                // cover the transient; a persistent failure still logs and
                // waits for the next interval.
                //
                // The intent lock is taken per attempt, never across the
                // retry sleeps: held for the whole loop it blocked a camera
                // toggle for up to four PUTs' worth of retries (pre-merge
                // review 2026-09-08, SDK P2). Each attempt re-reads the
                // intent under the lock so a toggle that landed in between is
                // what gets refreshed, not a stale copy.
                let mut attempt = 0;
                loop {
                    let outcome = {
                        let _membership_update = session.inner.membership_update.lock().await;
                        let (transport, participant) = {
                            let state = session.inner.state.lock().await;
                            match &*state {
                                SessionState::Joined(joined) => {
                                    (joined.transport.clone(), joined.participant.clone())
                                }
                                SessionState::Idle | SessionState::Joining(_) => return,
                            }
                        };
                        session
                            .refresh_membership_once(&transport, expiry, created_ts, &participant)
                            .await
                    };
                    match outcome {
                        Ok(()) => break,
                        Err(error) if attempt < REFRESH_RETRIES => {
                            attempt += 1;
                            warn!(
                                "Could not refresh the MatrixRTC membership (attempt {attempt}), retrying: {error}"
                            );
                            matrix_sdk_common::sleep::sleep(REFRESH_RETRY_DELAY).await;
                        }
                        Err(error) => {
                            warn!("Could not refresh the MatrixRTC membership: {error}");
                            break;
                        }
                    }
                }
            }
        })
    }

    /// One refresh pass: re-anchor the expiry window, then remember the new
    /// anchor.
    ///
    /// The write-back is the half that used to be missing.
    /// `update_call_intent` republishes from the cached field, so a camera
    /// toggle after a refresh re-sent the JOIN-time stamp and rewound the
    /// resolved expiry by a whole refresh interval — leaving the membership
    /// riding on a single PUT landing exactly on time, which is the failure
    /// the refresh exists to prevent.
    ///
    /// Split out of the loop above so a test can drive it without waiting out
    /// the interval; a test of the publish alone cannot see the write-back at
    /// all, which is how it shipped missing.
    async fn refresh_membership_once(
        &self,
        transport: &LiveKitTransport,
        expiry: Duration,
        created_ts: MilliSecondsSinceUnixEpoch,
        participant: &ParticipantFields,
    ) -> Result<()> {
        let membership_event_id =
            self.publish_membership(transport, expiry, Some(created_ts), participant).await?;

        let mut state = self.inner.state.lock().await;
        if let SessionState::Joined(joined) = &mut *state {
            joined.membership_created_ts = created_ts;
            joined.membership_event_id = membership_event_id;
        }
        Ok(())
    }

    fn observe_encryption_keys(&self) -> Option<EventHandlerDropGuard> {
        let client = self.room.client();
        let room_id = self.room.room_id().to_owned();
        let updates = self.inner.updates.clone();
        let own_user_id = self.inner.user_id.clone();
        let own_device_id = self.inner.device_id.clone();

        let handle = client.add_event_handler(
            async move |raw: Raw<AnyToDeviceEvent>,
                        encryption_info: Option<
                matrix_sdk_common::deserialized_responses::EncryptionInfo,
            >| {
                let Ok(Some(event_type)) = raw.get_field::<String>("type") else { return };
                if event_type != ENCRYPTION_KEYS_EVENT_TYPE {
                    return;
                }

                // Media keys are only trustworthy when they arrived through
                // Olm; a clear-text key could be injected by the homeserver.
                if encryption_info.is_none() {
                    warn!("Dropping a MatrixRTC media key that arrived unencrypted");
                    return;
                }

                let Ok(envelope) = raw.deserialize_as_unchecked::<ToDeviceEnvelope>() else {
                    return;
                };

                if envelope.sender == own_user_id {
                    // Our own other devices publish their own media; we never
                    // apply their keys to ourselves.
                    if let Ok(content) =
                        serde_json::from_str::<EncryptionKeysContent>(envelope.content.get())
                        && content.member.claimed_device_id == own_device_id
                    {
                        return;
                    }
                }

                let Ok(content) =
                    serde_json::from_str::<EncryptionKeysContent>(envelope.content.get())
                else {
                    return;
                };

                // The crypto layer tells us which device the Olm session
                // actually belongs to; the payload only CLAIMS one.
                let sending_device_id =
                    encryption_info.as_ref().and_then(|info| info.sender_device.as_deref());
                if let Some(key) =
                    parse_received_key(&envelope.sender, sending_device_id, &room_id, content)
                {
                    let _ = updates.send(MatrixRtcUpdate::EncryptionKeyReceived { key });
                }
            },
        );

        Some(client.event_handler_drop_guard(handle))
    }

    /// Re-read the memberships and reconcile our key state with them.
    async fn synchronise_memberships(&self) -> Result<()> {
        // One reconciliation at a time (see `SessionInner::reconcile`).
        let _reconcile = self.inner.reconcile.lock().await;

        let memberships = self.read_call().await?.memberships;

        let mut state = self.inner.state.lock().await;
        let SessionState::Joined(joined) = &mut *state else {
            return Ok(());
        };

        let own_identity = membership_id(&self.inner.user_id, &self.inner.device_id);

        // A delayed leave the server fired spuriously (a failed heartbeat
        // tick is enough) wipes our membership while we still consider the
        // call live: peers rotate their keys away from us and we go silent
        // for them. Re-assert the membership instead of lingering as a
        // ghost.
        let own_present =
            memberships.iter().any(|membership| membership.livekit_identity() == own_identity);
        // Re-publishing is SINGLE-FLIGHT and TRACKED. Untracked, it outlived
        // `leave()` and re-created the membership seconds after the user hung
        // up — a ghost that peers see for the whole membership expiry.
        // Unbounded, it span a fresh HTTP PUT on every RoomInfo change
        // for as long as the publish kept failing (no permission,
        // server 5xx).
        let republish_in_flight = joined.republish.as_ref().is_some_and(|task| !task.is_finished());
        if own_present {
            joined.own_membership_seen = true;
        }
        // A wipe is only a wipe once the membership has been seen — or, as
        // the fallback for an echo that never comes, once the join is old
        // enough that a sync must have carried it.
        let wiped = !own_present
            && (joined.own_membership_seen || joined.joined_at.elapsed() > SELF_HEAL_ECHO_GRACE);
        if wiped && !republish_in_flight {
            warn!("Own MatrixRTC membership disappeared while joined; re-publishing it");
            let session = self.weak_clone();
            joined.republish = Some(spawn(async move {
                let Some(session) = session.upgrade() else { return };
                session.republish_membership().await;
            }));
        }

        let present: BTreeMap<String, MilliSecondsSinceUnixEpoch> = memberships
            .iter()
            .filter(|membership| membership.livekit_identity() != own_identity)
            .map(|membership| (membership.livekit_identity(), membership.created_ts))
            .collect();

        // A leaver is a device that is GONE. A joiner is a device we have not
        // shared with under its current `created_ts`: brand new, renewed, or
        // left-and-back inside one observer tick. Renewals and rejoins get the
        // key re-sent without a rotation — the same reading the voice agent
        // runtime applies to us, so both sides agree on what a moved
        // `created_ts` means.
        let anybody_left =
            joined.known_memberships.keys().any(|identity| !present.contains_key(identity));
        let anybody_new = present.iter().any(|(identity, created_ts)| {
            joined.known_memberships.get(identity) != Some(created_ts)
        });
        // A device we have never shared with at all — as opposed to one whose
        // `created_ts` merely moved. Only THIS forces a rotation: a renewal
        // re-shares the key it was already entitled to, and rotating for it
        // would put an undecryptable window under every peer every time
        // somebody's membership refreshed (pre-merge review 2026-09-08; the
        // rule the doc and the renewal test always claimed).
        let anybody_brand_new =
            present.keys().any(|identity| !joined.known_memberships.contains_key(identity));
        // Owed from a previous round: re-sending them the key they were
        // already entitled to is what a successful first round would have
        // done. It must NOT count as a joiner for the rotation decision —
        // a permanently unreachable device (one that never uploaded keys)
        // would otherwise rotate the call every tick past the grace period,
        // an undecryptable window for every peer on every room event.
        let anybody_owed =
            present.keys().any(|identity| joined.unshared_memberships.contains(identity));
        let anybody_joined = anybody_new || anybody_owed;
        // Who an UNROTATED round sends to: the new and the owed. Everybody
        // else already holds this key, and re-sending it to the whole roster
        // on every room event — with a permanently unknown device present,
        // on every message and receipt — was one to-device send per
        // participant per event for nothing (audit 2026-09-05, SDK P3).
        let needs_current_key = recipients_of_an_unrotated_round(
            &present,
            &joined.known_memberships,
            &joined.unshared_memberships,
        );
        // Kept until the distribution below has actually happened: a round
        // that fails as a whole must leave the leaver detectable by the next
        // one, or the departed device keeps decrypting us for the rest of
        // the call — the rotation it forced would otherwise be forgotten
        // with it.
        let previous_known = std::mem::replace(&mut joined.known_memberships, present);
        joined
            .unshared_memberships
            .retain(|identity| joined.known_memberships.contains_key(identity));

        let _ = self
            .inner
            .updates
            .send(MatrixRtcUpdate::MembershipsChanged { memberships: memberships.clone() });

        if !joined.encrypt_media || (!anybody_left && !anybody_joined) {
            return Ok(());
        }

        let key_age_ms =
            MilliSecondsSinceUnixEpoch::now().get().saturating_sub(joined.own_key_created_at.get());
        let key_is_fresh = u64::from(key_age_ms) < KEY_ROTATION_GRACE_PERIOD.as_millis() as u64;

        // A participant that left must not be able to decrypt what we send
        // afterwards, so a departure always forces a new key. A joiner can
        // reuse a key that is young enough to carry no meaningful history.
        //
        // Fresh material goes to the NEXT ring index. Frames carry their
        // index, so receivers keep decrypting the previous slot until we
        // switch senders (`USE_KEY_DELAY` below) and follow us the moment we
        // do — no window in which the two sides disagree on what one slot
        // holds. Publishing every rotation at index 0 instead (the rule
        // until 2026-09-12) put exactly that window under every rotation:
        // a receiver installed the new key in slot 0 within half a second
        // while we kept sending with the old one for a full second, and
        // device day run 4 heard it as ~1 s of silence per agent leave.
        // The index wraps with the u8 the wire carries; both clients ring
        // 256 slots. A sender that cannot move off index 0 (LiveKit Swift
        // before the `spiral/2.16.0` fork) must not run this code — it
        // would tag frames 0 while peers hold only the bumped slot.
        let rotated = anybody_left || (anybody_brand_new && !key_is_fresh);
        // The new key is NOT committed to the session yet: distribution can
        // fail, and a session that already believes in a key the peers never
        // received leaves the media layer encrypting with the old one while
        // nothing announces the difference.
        let key = if rotated {
            let next_index = joined.own_key.as_ref().map_or(0, |key| key.index.wrapping_add(1));
            RtcEncryptionKey::generate(next_index)
        } else {
            let Some(existing) = joined.own_key.clone() else { return Ok(()) };
            existing
        };
        drop(state);

        let recipients: Vec<RtcMembership> = if rotated {
            memberships.clone()
        } else {
            memberships
                .iter()
                .filter(|membership| needs_current_key.contains(&membership.livekit_identity()))
                .cloned()
                .collect()
        };
        let unreached = match self.distribute_key(&recipients, &key).await {
            Ok(unreached) => unreached,
            Err(error) => {
                let mut state = self.inner.state.lock().await;
                if let SessionState::Joined(joined) = &mut *state {
                    joined.known_memberships = previous_known;
                    // Nobody this round meant to reach got the key: they are
                    // owed it, so the owed-key retry runs the round again in
                    // a quiet room too. Without this a failed FIRST round
                    // (nothing known before it) waited for a room change.
                    joined.unshared_memberships.extend(
                        recipients
                            .iter()
                            .filter(|membership| {
                                membership.user_id != self.inner.user_id
                                    || membership.device_id != self.inner.device_id
                            })
                            .map(RtcMembership::livekit_identity),
                    );
                }
                return Err(error);
            }
        };

        // Distribution succeeded: commit, then announce. Announcing is driven
        // by what actually CHANGED rather than by `rotated` — an unrotated
        // round still re-sends the current key to a joiner, and if the media
        // layer had never been told about it (a previous round failed after
        // committing) the joiner would hold a key we never encrypt with.
        let mut state = self.inner.state.lock().await;
        let SessionState::Joined(joined) = &mut *state else {
            // Left while we were distributing; nothing to commit.
            return Ok(());
        };
        joined.unshared_memberships = unreached;
        let is_new_to_us = joined.own_key.as_ref() != Some(&key);
        joined.own_key = Some(key.clone());
        if rotated {
            joined.own_key_created_at = MilliSecondsSinceUnixEpoch::now();
        }
        drop(state);

        if is_new_to_us {
            // Give receivers time to install the key before we start
            // publishing media they could not decrypt.
            matrix_sdk_common::sleep::sleep(USE_KEY_DELAY).await;
            let _ = self.inner.updates.send(MatrixRtcUpdate::OwnEncryptionKeyChanged { key });
        }

        Ok(())
    }

    /// Re-assert a membership the server wiped from under us.
    ///
    /// The delayed leave staged for the OLD membership is retired first: it
    /// is the thing that fired spuriously, and left standing it would fire
    /// again at the next missed heartbeat and wipe the re-published
    /// membership too. A fresh one is staged for the new membership so the
    /// eventual hang-up still has a server-side leave, and the heartbeat is
    /// pointed at it. The new publication stamps its own `created_ts`, and
    /// the cached anchor follows it so a later call-intent update does not
    /// republish the join-time stamp and rewind the expiry.
    async fn republish_membership(&self) {
        let _membership_update = self.inner.membership_update.lock().await;
        // Re-check under the lock: `leave()` may have run while this task was
        // waiting to be scheduled.
        let (transport, expiry, participant, stale_delay_id) = {
            let state = self.inner.state.lock().await;
            let SessionState::Joined(joined) = &*state else { return };
            (
                joined.transport.clone(),
                joined.membership_expiry,
                joined.participant.clone(),
                joined.delay_id.clone(),
            )
        };

        if let Some(stale_delay_id) = stale_delay_id.clone()
            && let Err(error) =
                self.update_delayed_event(stale_delay_id, UpdateAction::Cancel).await
        {
            // Already consumed (it fired) or otherwise gone: nothing to cancel.
            debug!("Could not cancel the stale delayed leave event: {error}");
        }

        let created_ts = MilliSecondsSinceUnixEpoch::now();
        let membership_event_id =
            match self.publish_membership(&transport, expiry, Some(created_ts), &participant).await
            {
                Ok(membership_event_id) => membership_event_id,
                Err(error) => {
                    warn!("Could not re-publish the MatrixRTC membership: {error}");
                    return;
                }
            };

        let staged_at = std::time::Instant::now();
        let new_delay_id = match self.schedule_delayed_leave().await {
            Ok(delay_id) => Some(delay_id),
            Err(error) => {
                warn!("Could not restage the delayed leave event after re-publishing: {error}");
                None
            }
        };

        let mut state = self.inner.state.lock().await;
        let SessionState::Joined(joined) = &mut *state else { return };
        joined.membership_created_ts = created_ts;
        joined.membership_event_id = membership_event_id;
        // A leave recorded while this ran (the join's staging, landing late)
        // was not the one cancelled above. It guards our state key too, so
        // it stays when this one couldn't be staged; otherwise, replaced
        // here, it would fire with nobody beating it and wipe the membership
        // just re-published.
        let recorded_meanwhile =
            joined.delay_id.clone().filter(|current| stale_delay_id.as_ref() != Some(current));
        let orphan = match new_delay_id {
            Some(delay_id) => {
                joined.delay_id = Some(delay_id.clone());
                // The old heartbeat is beating a cancelled id; replace it.
                let heartbeat = self.spawn_delayed_leave_heartbeat(delay_id, staged_at);
                joined.tasks.push(heartbeat);
                recorded_meanwhile
            }
            None => {
                joined.delay_id = recorded_meanwhile;
                None
            }
        };
        drop(state);
        if let Some(orphan) = orphan {
            debug!("Cancelling the delayed leave a late staging recorded during the re-publish");
            if let Err(error) = self.update_delayed_event(orphan, UpdateAction::Cancel).await {
                debug!("Could not cancel the replaced delayed leave event: {error}");
            }
        }
    }

    #[instrument(skip_all, fields(key_index = key.index))]
    /// Returns the LiveKit identities the key did NOT reach; the caller
    /// keeps them as joiners for the next round.
    async fn distribute_key(
        &self,
        memberships: &[RtcMembership],
        key: &RtcEncryptionKey,
    ) -> Result<BTreeSet<String>> {
        let client = self.room.client();
        let encryption = client.encryption();

        let mut devices = Vec::new();
        let mut unreached = BTreeSet::new();
        for membership in memberships {
            if membership.user_id == self.inner.user_id
                && membership.device_id == self.inner.device_id
            {
                continue;
            }

            match encryption.get_device(&membership.user_id, &membership.device_id).await {
                Ok(Some(device)) => devices.push(device),
                Ok(None) => {
                    warn!(
                        user_id = %membership.user_id,
                        "Skipping a MatrixRTC participant with an unknown device; retrying next round"
                    );
                    unreached.insert(membership.livekit_identity());
                }
                Err(error) => {
                    warn!(
                        user_id = %membership.user_id,
                        "Could not look up a MatrixRTC participant's device: {error}"
                    );
                    unreached.insert(membership.livekit_identity());
                }
            }
        }

        if devices.is_empty() {
            debug!("No other participant to share the media key with");
            return Ok(unreached);
        }

        let content = EncryptionKeysContent::new(
            &self.inner.user_id,
            &self.inner.device_id,
            self.room.room_id(),
            key,
        );
        let content = Raw::new(&content).map_err(Error::Serialization)?;

        // The call's media key is protected by nothing else, so it follows
        // the SAME recipient policy the client is configured with
        // (`ClientBuilder::with_room_key_recipient_strategy`) rather than a
        // constant. Hard-coding `AllDevices` here shipped the key to every
        // unsigned device of every participant even for a user who had asked
        // to exclude insecure devices — upstream marks that variant "not
        // recommended, per the guidance of MSC4153".
        let strategy = self.room.client().base_client().room_key_recipient_strategy.clone();
        let failures = match encryption
            .encrypt_and_send_raw_to_device(
                devices.iter().collect(),
                ENCRYPTION_KEYS_EVENT_TYPE,
                content.clone().cast_unchecked(),
                strategy.clone(),
            )
            .await
        {
            Ok(failures) => failures,
            Err(error) => {
                // A verified-user problem (an unsigned device, a changed
                // identity) fails the WHOLE round under the strict strategy,
                // which used to leave every healthy peer keyless because of
                // one device of one participant (pre-merge review 2026-09-08,
                // SDK P1). Exclude the offenders — they stay owed, so the
                // round after the user fixes the trust reaches them — and
                // send to everybody else.
                let Some(offenders) = verified_user_problem_devices(&error) else {
                    return Err(Error::from_sdk(error));
                };
                let (devices, excluded) = exclude_offenders(devices, &offenders);
                warn!(
                    excluded = excluded.len(),
                    "Excluding devices with a verified-user problem from the media key round"
                );
                unreached.extend(excluded);
                if devices.is_empty() {
                    return Ok(unreached);
                }
                encryption
                    .encrypt_and_send_raw_to_device(
                        devices.iter().collect(),
                        ENCRYPTION_KEYS_EVENT_TYPE,
                        content.cast_unchecked(),
                        strategy,
                    )
                    .await
                    .map_err(Error::from_sdk)?
            }
        };

        if !failures.is_empty() {
            // Failing to reach a device is not fatal: that participant simply
            // cannot decrypt us until the next distribution round — which is
            // why they are handed back as owed, so there IS a next round.
            warn!(count = failures.len(), "Could not deliver the media key to every device");
            unreached.extend(
                failures.iter().map(|(user_id, device_id)| membership_id(user_id, device_id)),
            );
        }

        Ok(unreached)
    }

    fn weak_clone(&self) -> WeakSession {
        WeakSession { room: self.room.clone(), inner: Arc::downgrade(&self.inner) }
    }
}

/// A handle that does not keep the session alive, used by background tasks so
/// that dropping the session stops them.
struct WeakSession {
    room: Room,
    inner: std::sync::Weak<SessionInner>,
}

impl WeakSession {
    fn upgrade(&self) -> Option<MatrixRtcSession> {
        Some(MatrixRtcSession { room: self.room.clone(), inner: self.inner.upgrade()? })
    }
}

#[derive(Deserialize)]
struct ToDeviceEnvelope {
    sender: OwnedUserId,
    content: Box<RawJsonValue>,
}

/// The part of an `m.room.member` event [`stored_membership`] reads; a
/// redacted one keeps it.
#[derive(Deserialize)]
struct MemberEventEnvelope {
    content: MemberContentEnvelope,
}

#[derive(Deserialize)]
struct MemberContentEnvelope {
    membership: MembershipState,
}

#[derive(Deserialize)]
struct StateEventEnvelope {
    state_key: String,
    sender: OwnedUserId,
    origin_server_ts: MilliSecondsSinceUnixEpoch,
    content: Box<RawJsonValue>,
}

/// The devices a strict recipient strategy refused the whole round over, or
/// `None` when the error is anything else. `VerifiedUserChangedIdentity`
/// names users, not devices: every device of such a user is an offender.
fn verified_user_problem_devices(error: &crate::Error) -> Option<VerifiedUserProblem> {
    use matrix_sdk_base::crypto::SessionRecipientCollectionError as E;
    let crate::Error::OlmError(olm) = error else { return None };
    let matrix_sdk_base::crypto::OlmError::SessionRecipientCollectionError(collection) =
        olm.as_ref()
    else {
        return None;
    };
    match collection {
        E::VerifiedUserHasUnsignedDevice(map) => Some(VerifiedUserProblem {
            devices: map
                .iter()
                .flat_map(|(user, devices)| {
                    devices.iter().map(move |device| (user.clone(), device.clone()))
                })
                .collect(),
            users: BTreeSet::new(),
        }),
        E::VerifiedUserChangedIdentity(users) => Some(VerifiedUserProblem {
            devices: BTreeSet::new(),
            users: users.iter().cloned().collect(),
        }),
        _ => None,
    }
}

/// What a strict strategy refused: specific devices, or whole users.
#[derive(Debug, Default, PartialEq, Eq)]
struct VerifiedUserProblem {
    devices: BTreeSet<(OwnedUserId, OwnedDeviceId)>,
    users: BTreeSet<OwnedUserId>,
}

impl VerifiedUserProblem {
    fn covers(&self, user_id: &UserId, device_id: &ruma::DeviceId) -> bool {
        self.users.contains(user_id)
            || self.devices.contains(&(user_id.to_owned(), device_id.to_owned()))
    }
}

/// Split a round's recipients into the ones to send to and the LiveKit
/// identities to hand back as owed.
fn exclude_offenders(
    devices: Vec<crate::encryption::identities::Device>,
    offenders: &VerifiedUserProblem,
) -> (Vec<crate::encryption::identities::Device>, BTreeSet<String>) {
    let mut kept = Vec::with_capacity(devices.len());
    let mut excluded = BTreeSet::new();
    for device in devices {
        if offenders.covers(device.user_id(), device.device_id()) {
            excluded.insert(membership_id(device.user_id(), device.device_id()));
        } else {
            kept.push(device);
        }
    }
    (kept, excluded)
}

/// Whether a heartbeat that just restaged a delayed leave may install its new
/// id: only if the session still points at the id THIS heartbeat was beating.
/// A republish that ran meanwhile staged its own leave and heartbeat; taking
/// over from it would leave that leave armed with nobody restarting it.
fn restage_still_owns_the_leave(current_delay_id: Option<&str>, beaten_delay_id: &str) -> bool {
    current_delay_id == Some(beaten_delay_id)
}

/// Whether the quiet-room retry has anything to do: a session that owes its
/// key to somebody still present. Idle sessions and full rosters skip.
fn owes_a_key(unshared: &BTreeSet<String>) -> bool {
    !unshared.is_empty()
}

/// The identities an UNROTATED distribution round sends the current key to:
/// memberships we have not shared with under their present `created_ts`
/// (new or renewed) and the ones a previous round did not reach.
fn recipients_of_an_unrotated_round(
    present: &BTreeMap<String, MilliSecondsSinceUnixEpoch>,
    known: &BTreeMap<String, MilliSecondsSinceUnixEpoch>,
    unshared: &BTreeSet<String>,
) -> BTreeSet<String> {
    present
        .iter()
        .filter(|(identity, created_ts)| {
            known.get(*identity) != Some(*created_ts) || unshared.contains(*identity)
        })
        .map(|(identity, _)| identity.clone())
        .collect()
}

/// Reloads the room's member list in the background when the store stops
/// holding all of it.
///
/// A limited sync (a gap in the timeline: the phone was offline while events
/// piled up) marks the member list missing, and with a lazy-loaded member
/// list a kick inside the gap may never reach the store: the store keeps
/// saying "joined", and that user would get every new key for the rest of
/// the call. Reloading the list heals it — a member list answered after a
/// newer sync cannot undo that sync (`Room::start_member_list_request`) —
/// and the room info it updates wakes the observer to reconcile.
///
/// Never awaited on the key path. One reload at a time, started whenever the
/// list is missing and no reload is in flight: when a gap marks it missing,
/// and when the observer starts with it missing. A reload ends only once the
/// list has loaded — a failing one retries on its own with a backoff — so a
/// finished reload and a missing list mean a new gap, never a storm: every
/// reload started is one that is needed. Dropped with the observer, which
/// aborts it.
#[derive(Debug, Default)]
struct MemberListReload {
    task: Option<JoinHandle<()>>,
}

impl MemberListReload {
    fn reload_if_missing(&mut self, room: &Room) {
        // Only a joined room has a member list to load (`sync_members` does
        // nothing otherwise, and a reload that cannot load must not restart
        // on every wake).
        if room.are_members_synced() || room.state() != RoomState::Joined {
            return;
        }
        if self.task.as_ref().is_some_and(|task| !task.is_finished()) {
            return;
        }

        let room = room.clone();
        self.task = Some(spawn(async move {
            let mut delay = MEMBER_LIST_RELOAD_RETRY_MIN;
            loop {
                match room.sync_members().await {
                    Ok(()) => break,
                    Err(error) => {
                        warn!("Could not reload the member list for the call; retrying: {error}");
                    }
                }
                matrix_sdk_common::sleep::sleep(delay).await;
                delay = (delay * 2).min(MEMBER_LIST_RELOAD_RETRY_MAX);
            }
        }));
    }
}

impl Drop for MemberListReload {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

/// The observer's look-ups of call members the store cannot place in the
/// room: who failed, and when to try them again.
#[derive(Debug)]
struct MemberLookups {
    /// Looked up and still not known.
    failing: BTreeSet<OwnedUserId>,
    /// When to look the unknown members up again, if anything is pending.
    next_retry: Option<std::time::Instant>,
    /// The wait before `next_retry`, doubled per failed round.
    delay: Duration,
}

impl MemberLookups {
    /// Armed for one round shortly after the observer starts: a look-up
    /// `join` made that failed is retried even if the room stays quiet.
    fn new() -> Self {
        Self {
            failing: BTreeSet::new(),
            next_retry: Some(std::time::Instant::now() + MEMBER_LOOKUP_RETRY_MIN),
            delay: Duration::ZERO,
        }
    }

    /// How long until the next round is due, if one is pending.
    fn retry_delay(&self) -> Option<Duration> {
        self.next_retry.map(|at| at.saturating_duration_since(std::time::Instant::now()))
    }

    /// Who to look up among the call members not known now: the ones never
    /// tried, and every one of them once a retry is due (which consumes it).
    fn due(&mut self, unknown: &BTreeSet<OwnedUserId>) -> BTreeSet<OwnedUserId> {
        // Known by now (sync, a look-up) or out of the call: no more retries.
        self.failing.retain(|user_id| unknown.contains(user_id));
        let retry_due = self.next_retry.is_some_and(|at| at <= std::time::Instant::now());
        if retry_due {
            self.next_retry = None;
        }
        unknown
            .iter()
            .filter(|user_id| retry_due || !self.failing.contains(*user_id))
            .cloned()
            .collect()
    }

    /// Record a round's outcome, and schedule the next round while anybody
    /// is still not known, backing off up to [`MEMBER_LOOKUP_RETRY_MAX`].
    fn record(&mut self, looked_up: &BTreeSet<OwnedUserId>, still_unknown: BTreeSet<OwnedUserId>) {
        self.failing.retain(|user_id| !looked_up.contains(user_id));
        self.failing.extend(still_unknown);

        if self.failing.is_empty() {
            self.next_retry = None;
            self.delay = Duration::ZERO;
        } else if self.next_retry.is_none() {
            self.delay = if self.delay.is_zero() {
                MEMBER_LOOKUP_RETRY_MIN
            } else {
                (self.delay * 2).min(MEMBER_LOOKUP_RETRY_MAX)
            };
            self.next_retry = Some(std::time::Instant::now() + self.delay);
        }
    }
}

/// A reading of the call: the memberships of joined members, and the
/// senders of memberships whose room membership is not known.
struct CallReading {
    memberships: Vec<RtcMembership>,
    unknown_senders: BTreeSet<OwnedUserId>,
}

impl MatrixRtcSession {
    /// Read the call; see [`read_call`].
    async fn read_call(&self) -> Result<CallReading> {
        let own_state_key = membership_state_key(&self.inner.user_id, &self.inner.device_id);
        read_call(&self.room, &own_state_key, &self.inner.looked_up_members).await
    }

    /// Look the room membership of `user_ids` up on the homeserver, one
    /// state request each, all at once, each bounded by
    /// [`MEMBER_LOOKUP_TIMEOUT`]. What is learnt is kept for [`read_call`];
    /// a failed look-up leaves the user unknown.
    async fn look_up_members(&self, user_ids: &BTreeSet<OwnedUserId>) {
        let results = futures_util::future::join_all(
            user_ids.iter().map(|user_id| look_up_membership(&self.room, user_id)),
        )
        .await;

        let mut looked_up = self.inner.looked_up_members.lock().unwrap();
        for (user_id, joined) in user_ids.iter().zip(results) {
            if let Some(joined) = joined {
                looked_up.insert(user_id.clone(), joined);
            }
        }
    }

    /// The observer's round of look-ups (see [`MemberLookups`]). Returns
    /// whether anybody's membership became known.
    async fn look_up_unknown_members(&self, look_ups: &mut MemberLookups) -> bool {
        let unknown = match self.read_call().await {
            Ok(reading) => reading.unknown_senders,
            Err(error) => {
                warn!("Could not read the call to look its members up: {error}");
                return false;
            }
        };

        let due = look_ups.due(&unknown);
        if due.is_empty() {
            return false;
        }

        self.look_up_members(&due).await;

        let still_unknown: BTreeSet<OwnedUserId> = {
            let looked_up = self.inner.looked_up_members.lock().unwrap();
            due.iter().filter(|user_id| !looked_up.contains_key(*user_id)).cloned().collect()
        };
        let anybody_known = still_unknown.len() < due.len();
        if !still_unknown.is_empty() {
            warn!(
                count = still_unknown.len(),
                "Could not look up the room membership of some call members; retrying"
            );
        }
        look_ups.record(&due, still_unknown);

        anybody_known
    }
}

/// The room membership of `user_id`, from the homeserver: `Some(true)` when
/// joined, `Some(false)` when not (no member event at all included), `None`
/// when the look-up failed.
async fn look_up_membership(room: &Room, user_id: &UserId) -> Option<bool> {
    let request = get_state_event_for_key::v3::Request::new(
        room.room_id().to_owned(),
        StateEventType::RoomMember,
        user_id.to_string(),
    );
    let config = RequestConfig::new().timeout(MEMBER_LOOKUP_TIMEOUT).disable_retry();

    match room.client().send(request).with_request_config(config).await {
        Ok(response) => {
            match response.into_content().deserialize_as_unchecked::<MemberContentEnvelope>() {
                Ok(content) => Some(content.membership == MembershipState::Join),
                Err(error) => {
                    warn!(%user_id, "A call member's looked-up membership is malformed: {error}");
                    None
                }
            }
        }
        Err(error) if error.client_api_error_kind() == Some(&ErrorKind::NotFound) => Some(false),
        Err(error) => {
            debug!(%user_id, "Could not look up a call member's room membership: {error}");
            None
        }
    }
}

/// Read every non-expired membership published in the room, keeping only
/// those of joined members.
///
/// This is the one reading of the call: [`MatrixRtcSession::memberships`],
/// every [`MatrixRtcUpdate::MembershipsChanged`] and the recipients of every
/// media key go through it.
///
/// Only a joined member of the room is in its call. A call membership is a
/// state event only its sender can clear, and a user who left, was kicked or
/// was banned can no longer send one: their last membership stays in the
/// room's state until it expires, hours later. Counted, it kept a removed
/// participant in the call, sent them every new media key, and — nobody
/// having left — never rotated the key away from them. Left out, a removal
/// is a departure like any other, and rotates.
///
/// A sender's membership comes from the state store; when the store has no
/// `m.room.member` event for them (a lazy-loaded member list), from what was
/// looked up on the homeserver (`looked_up`). Failing both, the sender is
/// UNKNOWN: left out — an unknown user never gets the call's key on a guess
/// — and returned in [`CallReading::unknown_senders`] to be looked up.
///
/// Our own membership is exempt: whether we are still in the room is the
/// room's own state, and leaving our membership out would read as a wiped
/// membership and re-publish it into the server's refusal.
///
/// Our own device's membership (under `own_state_key`) counts while it is in
/// the room, whatever its age by this device's clock
/// ([`parse_own_membership`]); every other one counts for its capped
/// lifetime.
async fn read_call(
    room: &Room,
    own_state_key: &str,
    looked_up: &std::sync::Mutex<BTreeMap<OwnedUserId, bool>>,
) -> Result<CallReading> {
    let events = room
        .get_state_events(StateEventType::from(CALL_MEMBER_EVENT_TYPE))
        .await
        .map_err(Error::from_sdk)?;

    let mut memberships = Vec::new();

    for event in events {
        let json = match &event {
            RawAnySyncOrStrippedState::Sync(raw) => raw.json(),
            // A stripped state event carries no timestamp, so it can never be
            // aged out; those rooms are not joined and have no live call.
            RawAnySyncOrStrippedState::Stripped(_) => continue,
        };

        let Ok(envelope) = serde_json::from_str::<StateEventEnvelope>(json.get()) else {
            continue;
        };

        let parse = if envelope.state_key == own_state_key {
            parse_own_membership
        } else {
            parse_membership
        };
        memberships.extend(parse(
            &envelope.state_key,
            &envelope.sender,
            envelope.origin_server_ts,
            &envelope.content,
        ));
    }

    let own_user_id = room.own_user_id();
    let mut joined = BTreeMap::<OwnedUserId, Option<bool>>::new();
    for membership in &memberships {
        if membership.user_id == own_user_id || joined.contains_key(&membership.user_id) {
            continue;
        }
        let stored = stored_membership(room, &membership.user_id).await?;
        let is_joined =
            stored.or_else(|| looked_up.lock().unwrap().get(&membership.user_id).copied());
        joined.insert(membership.user_id.clone(), is_joined);
    }

    let unknown_senders: BTreeSet<OwnedUserId> = joined
        .iter()
        .filter(|(_, is_joined)| is_joined.is_none())
        .map(|(user_id, _)| user_id.clone())
        .collect();
    let left_out = joined.values().filter(|is_joined| **is_joined != Some(true)).count();
    if left_out > 0 {
        debug!(
            left_out,
            unknown = unknown_senders.len(),
            "Leaving call members not known to be joined to the room out of the call"
        );
    }

    let mut memberships: Vec<RtcMembership> = memberships
        .into_iter()
        .filter(|membership| {
            membership.user_id == own_user_id
                || joined.get(&membership.user_id) == Some(&Some(true))
        })
        .collect();
    memberships.sort_by_key(|membership| membership.livekit_identity());

    Ok(CallReading { memberships, unknown_senders })
}

/// Whether the state store holds `user_id` as a joined member of the room;
/// `None` when it has no `m.room.member` event for them.
async fn stored_membership(room: &Room, user_id: &UserId) -> Result<Option<bool>> {
    let event = room
        .get_state_event_static_for_key::<RoomMemberEventContent, _>(user_id)
        .await
        .map_err(Error::from_sdk)?;

    let json = match &event {
        Some(RawSyncOrStrippedState::Sync(raw)) => raw.json(),
        Some(RawSyncOrStrippedState::Stripped(raw)) => raw.json(),
        None => return Ok(None),
    };

    Ok(Some(
        serde_json::from_str::<MemberEventEnvelope>(json.get())
            .is_ok_and(|event| event.content.membership == MembershipState::Join),
    ))
}

impl Room {
    /// Get a handle on our participation in this room's MatrixRTC session.
    pub fn matrix_rtc_session(&self) -> Result<MatrixRtcSession> {
        MatrixRtcSession::new(self.clone())
    }
}

#[cfg(all(test, not(target_family = "wasm")))]
mod tests {
    use matrix_sdk_test::{JoinedRoomBuilder, async_test, event_factory::EventFactory};
    use ruma::{event_id, room_id, user_id};
    use serde_json::json;
    use wiremock::{
        Mock, ResponseTemplate,
        matchers::{method, path_regex, query_param},
    };

    use super::*;
    use crate::test_utils::mocks::MatrixMockServer;

    const SERVICE_URL: &str = "https://rtc.example.org/livekit/jwt";

    async fn mock_transports(server: &MatrixMockServer) {
        Mock::given(method("GET"))
            .and(path_regex(r"^/_matrix/client/unstable/org.matrix.msc4143/rtc/transports"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "rtc_transports": [{ "type": "livekit", "livekit_service_url": SERVICE_URL }]
            })))
            .named("rtc transports")
            .mount(server.server())
            .await;
    }

    #[test]
    fn leave_reason_is_copyable_for_callbacks() {
        let reason = LeaveReason::UserHungUp;
        let copy = reason;
        assert_eq!(reason, copy);
    }

    #[test]
    fn default_join_configuration_matches_element_call() {
        let configuration = JoinConfiguration::default();
        assert_eq!(configuration.membership_expiry, DEFAULT_MEMBERSHIP_EXPIRY);
        assert!(configuration.encrypt_media);
        assert_eq!(configuration.notification_type, None);
        assert_eq!(configuration.call_intent, None);
    }

    /// The deployed Spiral homeserver answers the MSC4143 endpoint with a bare
    /// JSON array instead of the `{ "rtc_transports": [...] }` object the MSC
    /// specifies. That endpoint is an optimisation, so a payload we cannot
    /// parse must fall through to `.well-known` rather than fail the call.
    #[async_test]
    async fn test_discovery_falls_back_when_the_transports_endpoint_is_malformed() {
        let server = MatrixMockServer::new().await;

        Mock::given(method("GET"))
            .and(path_regex(r"^/_matrix/client/unstable/org.matrix.msc4143/rtc/transports"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([
                { "type": "livekit", "livekit_service_url": SERVICE_URL }
            ])))
            .named("malformed rtc transports")
            .mount(server.server())
            .await;

        let client = server.client_builder().build().await;

        let result = LiveKitTransport::discover(&client).await;

        // Before the endpoint became best-effort this surfaced the
        // deserialization error and the call never started. Discovery may still
        // end without a transport, but it must get as far as `.well-known`,
        // whose contents depend on the environment the test runs in.
        assert!(
            !matches!(result, Err(Error::Http(_))),
            "a malformed transports response must not abort discovery"
        );
    }

    #[async_test]
    async fn test_join_publishes_a_membership_and_stages_the_leave_event() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        mock_transports(&server).await;

        let room_id = room_id!("!room:localhost");
        let room = server.sync_joined_room(&client, room_id).await;

        // The staged leave event must be an empty membership, so that whoever
        // publishes it removes us from the call.
        let delayed = Mock::given(method("PUT"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/state/.*/.*"))
            .and(query_param("org.matrix.msc4140.delay", "10000"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({ "delay_id": "delay-1" })),
            )
            .named("delayed leave")
            .expect(1)
            .mount_as_scoped(server.server())
            .await;

        server
            .mock_room_send_state()
            .body_matches_partial_json(json!({
                "application": "m.call",
                "call_id": "",
                "scope": "m.room",
                "device_id": "MYD3V1C31D",
                "membershipID": "@example:localhost:MYD3V1C31D",
                "expires": 14_400_000,
                "m.call.intent": "audio",
                "focus_active": { "type": "livekit", "focus_selection": "oldest_membership" },
                "foci_preferred": [{
                    "type": "livekit",
                    "livekit_service_url": SERVICE_URL,
                    "livekit_alias": "!room:localhost",
                }],
            }))
            .ok(event_id!("$membership"))
            .expect(1)
            .mount()
            .await;

        let session = room.matrix_rtc_session().unwrap();
        session
            .join(JoinConfiguration {
                call_intent: Some(RtcCallIntent::Audio),
                ..Default::default()
            })
            .await
            .unwrap();

        assert!(session.is_joined().await);
        assert_eq!(session.own_identity(), "@example:localhost:MYD3V1C31D");
        // A silent join sends no notification, so there is nothing to decline.
        assert!(session.rtc_notification_event_id().await.is_none());

        drop(delayed);
    }

    #[async_test]
    async fn test_joining_twice_publishes_a_single_membership() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        mock_transports(&server).await;

        let room = server.sync_joined_room(&client, room_id!("!room:localhost")).await;

        let _delayed = Mock::given(method("PUT"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/state/.*/.*"))
            .and(query_param("org.matrix.msc4140.delay", "10000"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({ "delay_id": "delay-1" })),
            )
            .expect(1)
            .mount_as_scoped(server.server())
            .await;

        server.mock_room_send_state().ok(event_id!("$membership")).expect(1).mount().await;

        let session = room.matrix_rtc_session().unwrap();
        session.join(JoinConfiguration::default()).await.unwrap();
        // A retrying caller must not end up with two memberships or two keys.
        session.join(JoinConfiguration::default()).await.unwrap();
    }

    #[async_test]
    async fn test_call_intent_can_change_while_joined() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        mock_transports(&server).await;

        let room = server.sync_joined_room(&client, room_id!("!room:localhost")).await;

        let _delayed = Mock::given(method("PUT"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/state/.*/.*"))
            .and(query_param("org.matrix.msc4140.delay", "10000"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({ "delay_id": "delay-1" })),
            )
            .mount_as_scoped(server.server())
            .await;

        server
            .mock_room_send_state()
            .body_matches_partial_json(json!({ "m.call.intent": "audio" }))
            .ok(event_id!("$audio-membership"))
            .expect(1)
            .mount()
            .await;
        server
            .mock_room_send_state()
            .body_matches_partial_json(json!({ "m.call.intent": "video" }))
            .ok(event_id!("$video-membership"))
            .expect(1)
            .mount()
            .await;

        let session = room.matrix_rtc_session().unwrap();
        session
            .join(JoinConfiguration {
                call_intent: Some(RtcCallIntent::Audio),
                ..Default::default()
            })
            .await
            .unwrap();

        session.update_call_intent(RtcCallIntent::Video).await.unwrap();
    }

    #[async_test]
    async fn test_join_can_ring_room_members() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        mock_transports(&server).await;
        server.mock_room_state_encryption().plain().mount().await;

        let room = server.sync_joined_room(&client, room_id!("!room:localhost")).await;
        let f = EventFactory::new().room(room.room_id());
        server
            .mock_get_members()
            .ok(vec![
                f.member(client.user_id().unwrap()).into_raw(),
                f.member(user_id!("@bob:localhost")).into_raw(),
            ])
            .mount()
            .await;

        let _delayed = Mock::given(method("PUT"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/state/.*/.*"))
            .and(query_param("org.matrix.msc4140.delay", "10000"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({ "delay_id": "delay-1" })),
            )
            .mount_as_scoped(server.server())
            .await;

        server.mock_room_send_state().ok(event_id!("$membership")).expect(1).mount().await;
        server
            .mock_room_send()
            .body_matches_partial_json(json!({
                "m.mentions": { "user_ids": ["@bob:localhost"] },
                "m.relates_to": {
                    "rel_type": "m.reference",
                    "event_id": "$membership",
                },
                "notification_type": "ring",
                "m.call.intent": "audio",
                "lifetime": 30_000,
            }))
            .ok(event_id!("$notification"))
            .expect(1)
            .mount()
            .await;

        let session = room.matrix_rtc_session().unwrap();
        session
            .join(JoinConfiguration {
                notification_type: Some(RtcNotificationType::Ring),
                call_intent: Some(RtcCallIntent::Audio),
                ..Default::default()
            })
            .await
            .unwrap();

        // The caller needs the notification event id to observe declines.
        assert_eq!(
            session.rtc_notification_event_id().await.as_deref(),
            Some(event_id!("$notification"))
        );
    }

    /// SDK F1 (call audit 2026-09-05): the membership PUT succeeded and the
    /// notification then failed. `join` returns `Err` and the session is
    /// `Idle`, so a later `leave()` has nothing to do — the membership must
    /// therefore be withdrawn HERE, or the room shows a live call for the
    /// whole 4 h expiry and the agent joins a call with nobody in it.
    #[async_test]
    async fn test_a_join_that_fails_after_the_membership_put_withdraws_it() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        mock_transports(&server).await;
        server.mock_room_state_encryption().plain().mount().await;
        let room = server.sync_joined_room(&client, room_id!("!room:localhost")).await;
        let f = EventFactory::new().room(room.room_id());
        server
            .mock_get_members()
            .ok(vec![
                f.member(client.user_id().unwrap()).into_raw(),
                f.member(user_id!("@bob:localhost")).into_raw(),
            ])
            .mount()
            .await;

        server
            .mock_room_send_state()
            .body_matches_partial_json(json!({ "application": "m.call" }))
            .ok(event_id!("$membership"))
            .expect(1)
            .mount()
            .await;
        // The withdrawal: an empty membership on the same state key.
        server
            .mock_room_send_state()
            .body_matches_partial_json(json!({}))
            .ok(event_id!("$withdrawn"))
            .expect(1)
            .mount()
            .await;
        server.mock_room_send().error500().expect(1).mount().await;

        let session = room.matrix_rtc_session().unwrap();
        let result = session
            .join(JoinConfiguration {
                notification_type: Some(RtcNotificationType::Ring),
                ..Default::default()
            })
            .await;
        assert!(result.is_err(), "a failed notification fails the join");
        assert!(!session.is_joined().await);
    }

    /// Pre-merge review 2026-09-08 (SDK P2): the membership PUT failed on OUR
    /// side — a client-side timeout is the common case — but the server may
    /// have applied it, and no delayed leave exists yet. Without a withdrawal
    /// that membership stands for its full 4 h expiry as a ghost.
    #[async_test]
    async fn test_a_failed_membership_put_is_withdrawn_in_case_it_was_applied() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        mock_transports(&server).await;
        server.mock_room_state_encryption().plain().mount().await;
        let room = server.sync_joined_room(&client, room_id!("!room:localhost")).await;

        server
            .mock_room_send_state()
            .body_matches_partial_json(json!({ "application": "m.call" }))
            .error500()
            .expect(1)
            .mount()
            .await;
        // The withdrawal: an empty membership on the same state key, even
        // though we never saw the PUT succeed.
        server
            .mock_room_send_state()
            .body_matches_partial_json(json!({}))
            .ok(event_id!("$withdrawn"))
            .expect(1)
            .mount()
            .await;

        let session = room.matrix_rtc_session().unwrap();
        let result = session.join(JoinConfiguration::default()).await;
        assert!(result.is_err(), "a failed membership PUT fails the join");
        assert!(!session.is_joined().await);
    }

    /// The silent counterpart (ADR-0079 D3): a call started in a public room
    /// or a large group must reach the wire as `notification_type:
    /// "notification"` — a banner on every member's phone, never a ring. The
    /// receiving NSE keys on exactly this string to decide between CallKit
    /// and a plain notification.
    #[async_test]
    async fn test_join_can_notify_room_members_without_ringing() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        mock_transports(&server).await;
        server.mock_room_state_encryption().plain().mount().await;

        let room = server.sync_joined_room(&client, room_id!("!room:localhost")).await;

        let _delayed = Mock::given(method("PUT"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/state/.*/.*"))
            .and(query_param("org.matrix.msc4140.delay", "10000"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({ "delay_id": "delay-1" })),
            )
            .mount_as_scoped(server.server())
            .await;

        server.mock_room_send_state().ok(event_id!("$membership")).expect(1).mount().await;
        server
            .mock_room_send()
            .body_matches_partial_json(json!({
                "m.mentions": { "room": true },
                "m.relates_to": {
                    "rel_type": "m.reference",
                    "event_id": "$membership",
                },
                "notification_type": "notification",
                "m.call.intent": "video",
            }))
            .ok(event_id!("$notification"))
            .expect(1)
            .mount()
            .await;

        let session = room.matrix_rtc_session().unwrap();
        session
            .join(JoinConfiguration {
                notification_type: Some(RtcNotificationType::Notification),
                call_intent: Some(RtcCallIntent::Video),
                ..Default::default()
            })
            .await
            .unwrap();

        assert_eq!(
            session.rtc_notification_event_id().await.as_deref(),
            Some(event_id!("$notification"))
        );
    }

    /// Joins a call that sends a notification of `notification_type` in a
    /// room whose member list is us (joined) plus `others`, with
    /// `service_members` as its `io.element.functional_members` hint, and
    /// returns the `m.mentions` that notification carried.
    async fn mentions_of_the_call_notification(
        notification_type: RtcNotificationType,
        others: &[(&UserId, MembershipState)],
        service_members: &[&UserId],
    ) -> serde_json::Value {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let own_user_id = client.user_id().unwrap().to_owned();
        mock_transports(&server).await;
        server.mock_room_state_encryption().plain().mount().await;

        let room_id = room_id!("!room:localhost");
        let f = EventFactory::new().room(room_id);

        let mut room = JoinedRoomBuilder::new(room_id);
        if !service_members.is_empty() {
            room = room.add_state_event(
                f.member_hints(service_members.iter().map(|id| (*id).to_owned()).collect())
                    .sender(&own_user_id),
            );
        }
        let room = server.sync_room(&client, room).await;

        let mut members = vec![f.member(&own_user_id).into_raw()];
        members.extend(
            others
                .iter()
                .map(|(id, membership)| f.member(*id).membership(membership.clone()).into_raw()),
        );
        server.mock_get_members().ok(members).mount().await;

        server.mock_room_send_state().ok(event_id!("$membership")).mount().await;
        server.mock_room_send().ok(event_id!("$notification")).expect(1).mount().await;

        room.matrix_rtc_session()
            .unwrap()
            .join(JoinConfiguration {
                notification_type: Some(notification_type),
                ..Default::default()
            })
            .await
            .unwrap();

        let requests = server.server().received_requests().await.unwrap();
        let notification = requests
            .iter()
            .find(|request| {
                request.method == wiremock::http::Method::PUT
                    && request.url.path().contains("/send/")
                    && request.url.path().contains("rtc.notification")
            })
            .expect("the join sends a call notification");
        let body: serde_json::Value = notification.body_json().unwrap();
        body["m.mentions"].clone()
    }

    /// A ring names every other joined member instead of mentioning the room.
    /// A room mention notifies only from a sender with the room's notification
    /// power level (50 by default): a plain member calling a group never rang.
    #[async_test]
    async fn test_a_ring_names_the_other_joined_members_instead_of_the_room() {
        let bob = user_id!("@bob:localhost");
        let carol = user_id!("@carol:localhost");
        let dave = user_id!("@dave:localhost");

        let mentions = mentions_of_the_call_notification(
            RtcNotificationType::Ring,
            &[
                (bob, MembershipState::Join),
                (carol, MembershipState::Join),
                (dave, MembershipState::Join),
            ],
            &[],
        )
        .await;

        assert_eq!(mentions, json!({ "user_ids": [bob, carol, dave] }));
    }

    #[async_test]
    async fn test_a_ring_leaves_out_the_service_members() {
        let bob = user_id!("@bob:localhost");
        let assistant = user_id!("@assistant-bob:localhost");

        let mentions = mentions_of_the_call_notification(
            RtcNotificationType::Ring,
            &[(bob, MembershipState::Join), (assistant, MembershipState::Join)],
            &[assistant],
        )
        .await;

        assert_eq!(mentions, json!({ "user_ids": [bob] }));
    }

    /// Only joined members are rung: not someone invited, knocking or gone.
    #[async_test]
    async fn test_a_ring_names_only_joined_members() {
        let bob = user_id!("@bob:localhost");

        let mentions = mentions_of_the_call_notification(
            RtcNotificationType::Ring,
            &[
                (bob, MembershipState::Join),
                (user_id!("@invited:localhost"), MembershipState::Invite),
                (user_id!("@knocking:localhost"), MembershipState::Knock),
                (user_id!("@gone:localhost"), MembershipState::Leave),
                (user_id!("@banned:localhost"), MembershipState::Ban),
            ],
            &[],
        )
        .await;

        assert_eq!(mentions, json!({ "user_ids": [bob] }));
    }

    #[async_test]
    async fn test_a_ring_in_a_dm_names_the_other_person_and_not_the_caller() {
        let bob = user_id!("@bob:localhost");

        let mentions = mentions_of_the_call_notification(
            RtcNotificationType::Ring,
            &[(bob, MembershipState::Join)],
            &[],
        )
        .await;

        // The caller is joined too, and is not in the list.
        assert_eq!(mentions, json!({ "user_ids": [bob] }));
    }

    /// A ring can't be addressed without the member list. It is resolved
    /// before the membership is published, so when it can't be fetched the
    /// join fails with nothing on the wire: no membership, no notification
    /// and nothing to withdraw.
    #[async_test]
    async fn test_a_ring_without_the_member_list_fails_the_join_before_publishing() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        mock_transports(&server).await;
        server.mock_room_state_encryption().plain().mount().await;
        let room = server.sync_joined_room(&client, room_id!("!room:localhost")).await;
        server.mock_get_members().error500().expect(1..).mount().await;

        // Neither the membership nor its withdrawal is sent.
        server.mock_room_send_state().ok(event_id!("$membership")).expect(0).mount().await;
        server.mock_room_send().ok(event_id!("$notification")).expect(0).mount().await;

        let session = room.matrix_rtc_session().unwrap();
        let result = session
            .join(JoinConfiguration {
                notification_type: Some(RtcNotificationType::Ring),
                ..Default::default()
            })
            .await;
        assert_matches::assert_matches!(
            result,
            Err(Error::MembersUnavailable),
            "a ring nobody can be named in fails the join"
        );
        assert!(!session.is_joined().await);
    }

    /// A member list already synced is read from the store: the ring makes no
    /// `/members` request of its own.
    #[async_test]
    async fn test_a_ring_with_the_member_list_synced_makes_no_members_request() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        mock_transports(&server).await;
        server.mock_room_state_encryption().plain().mount().await;
        let room = server.sync_joined_room(&client, room_id!("!room:localhost")).await;

        let f = EventFactory::new().room(room.room_id());
        // The one request is the sync below, before the call.
        server
            .mock_get_members()
            .ok(vec![
                f.member(client.user_id().unwrap()).into_raw(),
                f.member(user_id!("@bob:localhost")).into_raw(),
            ])
            .expect(1)
            .mount()
            .await;
        room.sync_members().await.unwrap();
        assert!(room.are_members_synced());

        server.mock_room_send_state().ok(event_id!("$membership")).mount().await;
        server
            .mock_room_send()
            .body_matches_partial_json(json!({ "m.mentions": { "user_ids": ["@bob:localhost"] } }))
            .ok(event_id!("$notification"))
            .expect(1)
            .mount()
            .await;

        room.matrix_rtc_session()
            .unwrap()
            .join(JoinConfiguration {
                notification_type: Some(RtcNotificationType::Ring),
                ..Default::default()
            })
            .await
            .unwrap();
    }

    /// With nobody else joined there is nobody to name, and the ring rings
    /// nobody, as a room mention in such a room did.
    #[async_test]
    async fn test_a_ring_with_nobody_else_in_the_room_names_nobody() {
        let mentions = mentions_of_the_call_notification(RtcNotificationType::Ring, &[], &[]).await;

        assert_eq!(mentions, json!({}));
    }

    /// An agent the room's hint doesn't list counts as a person and is named.
    /// That is accepted: the backend doesn't wake an agent on a call
    /// notification's mention.
    #[async_test]
    async fn test_a_ring_names_an_agent_missing_from_the_service_member_hint() {
        let bob = user_id!("@bob:localhost");
        let listed = user_id!("@assistant-bob:localhost");
        let unlisted = user_id!("@assistant-carol:localhost");

        let mentions = mentions_of_the_call_notification(
            RtcNotificationType::Ring,
            &[
                (bob, MembershipState::Join),
                (listed, MembershipState::Join),
                (unlisted, MembershipState::Join),
            ],
            &[listed],
        )
        .await;

        assert_eq!(mentions, json!({ "user_ids": [unlisted, bob] }));
    }

    /// A ring names at most [`MAX_RING_MENTIONS`] people; a ring for a bigger
    /// room mentions the room, as a notification without ringing does.
    #[async_test]
    async fn test_a_ring_for_more_people_than_the_ceiling_mentions_the_room() {
        let people: Vec<OwnedUserId> = (0..=MAX_RING_MENTIONS)
            .map(|n| OwnedUserId::try_from(format!("@person{n:03}:localhost")).unwrap())
            .collect();
        let joined = |count: usize| -> Vec<(&UserId, MembershipState)> {
            people[..count].iter().map(|id| (id.as_ref(), MembershipState::Join)).collect()
        };

        let at_the_ceiling = mentions_of_the_call_notification(
            RtcNotificationType::Ring,
            &joined(MAX_RING_MENTIONS),
            &[],
        )
        .await;
        assert_eq!(at_the_ceiling["user_ids"].as_array().unwrap().len(), MAX_RING_MENTIONS);
        assert_eq!(at_the_ceiling.get("room"), None);

        let over_the_ceiling = mentions_of_the_call_notification(
            RtcNotificationType::Ring,
            &joined(MAX_RING_MENTIONS + 1),
            &[],
        )
        .await;
        assert_eq!(over_the_ceiling, json!({ "room": true }));
    }

    #[async_test]
    async fn test_a_notification_without_ringing_still_mentions_the_room() {
        let mentions = mentions_of_the_call_notification(
            RtcNotificationType::Notification,
            &[
                (user_id!("@bob:localhost"), MembershipState::Join),
                (user_id!("@carol:localhost"), MembershipState::Join),
            ],
            &[],
        )
        .await;

        assert_eq!(mentions, json!({ "room": true }));
    }

    /// The ring a plain member (power level 0) sends to a group notifies a
    /// member it names, under the push rules a client evaluates once the event
    /// is decrypted. The room mention it used to carry matched only
    /// `.m.rule.is_room_mention` there, which needs the room's notification
    /// power level, so the ring was filtered out.
    #[async_test]
    async fn test_a_ring_from_a_plain_member_notifies_a_member_it_names() {
        use ruma::{
            int,
            power_levels::NotificationPowerLevels,
            push::{PushConditionPowerLevelsCtx, PushConditionRoomCtx, Ruleset},
            room_version_rules::{AuthorizationRules, RoomPowerLevelsRules},
            uint,
        };

        use crate::room::PushContext;

        let bob = user_id!("@bob:localhost");
        let mentions = mentions_of_the_call_notification(
            RtcNotificationType::Ring,
            &[
                (bob, MembershipState::Join),
                (user_id!("@carol:localhost"), MembershipState::Join),
                (user_id!("@dave:localhost"), MembershipState::Join),
            ],
            &[],
        )
        .await;

        // The ring as Bob's client reads it after decryption, from a caller
        // at the default power level 0.
        let ring: Raw<ruma::events::AnySyncTimelineEvent> = Raw::new(&json!({
            "type": "org.matrix.msc4075.rtc.notification",
            "event_id": "$notification",
            "sender": "@example:localhost",
            "origin_server_ts": 1,
            "content": {
                "notification_type": "ring",
                "sender_ts": 1,
                "lifetime": 30_000,
                "m.mentions": mentions,
                "m.relates_to": { "rel_type": "m.reference", "event_id": "$membership" },
            },
        }))
        .unwrap()
        .cast_unchecked();

        let power_levels = PushConditionPowerLevelsCtx::new(
            Default::default(),
            int!(0),
            NotificationPowerLevels::new(),
            RoomPowerLevelsRules::new(&AuthorizationRules::V1, None),
        );
        let room_ctx = PushConditionRoomCtx::new(
            room_id!("!room:localhost").to_owned(),
            uint!(4),
            bob.to_owned(),
            "Bob".to_owned(),
        )
        .with_power_levels(power_levels);
        let actions =
            PushContext::new(room_ctx, Ruleset::server_default(bob)).for_event(&ring).await;

        assert!(actions.iter().any(|action| action.should_notify()), "{actions:?}");
    }

    #[async_test]
    async fn test_leaving_fires_the_staged_leave_event() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        mock_transports(&server).await;

        let room = server.sync_joined_room(&client, room_id!("!room:localhost")).await;

        let _delayed = Mock::given(method("PUT"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/state/.*/.*"))
            .and(query_param("org.matrix.msc4140.delay", "10000"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({ "delay_id": "delay-1" })),
            )
            .mount_as_scoped(server.server())
            .await;

        server.mock_room_send_state().ok(event_id!("$membership")).mount().await;

        let fired = Mock::given(method("POST"))
            .and(path_regex(
                r"^/_matrix/client/unstable/org.matrix.msc4140/delayed_events/delay-1$",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .named("fire staged leave")
            .expect(1)
            .mount_as_scoped(server.server())
            .await;

        let session = room.matrix_rtc_session().unwrap();
        session.join(JoinConfiguration::default()).await.unwrap();

        let mut updates = session.subscribe();
        session.leave().await.unwrap();

        assert!(!session.is_joined().await);
        assert_matches::assert_matches!(
            updates.try_recv(),
            Ok(MatrixRtcUpdate::Ended { reason: LeaveReason::UserHungUp })
        );

        drop(fired);
    }

    /// Hanging up must actually publish the leave when nothing was staged.
    ///
    /// Staging a delayed leave is best effort: a homeserver without MSC4140,
    /// a 5xx, a rate limit or an expired token all leave `delay_id` as
    /// `None`, and the join proceeds anyway. `leave()` used to treat that as
    /// nothing-to-do and return `Ok(())` having published nothing, so the
    /// membership stood for its full expiry while the caller was told the
    /// hang-up succeeded. Peers keep rendering someone who has gone.
    #[async_test]
    async fn test_leaving_publishes_directly_when_no_delayed_leave_was_staged() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        mock_transports(&server).await;

        let room = server.sync_joined_room(&client, room_id!("!room:localhost")).await;

        // Staging fails, exactly as it does against a homeserver with no
        // MSC4140 support. The join must still succeed — that is the
        // documented best-effort behaviour, and it is what makes the
        // no-delay-id state reachable at all.
        let _staging_refused = Mock::given(method("PUT"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/state/.*/.*"))
            .and(query_param("org.matrix.msc4140.delay", "10000"))
            .respond_with(ResponseTemplate::new(404).set_body_json(json!({
                "errcode": "M_UNRECOGNIZED",
                "error": "Unknown endpoint",
            })))
            .named("delayed events unsupported")
            .mount_as_scoped(server.server())
            .await;

        server.mock_room_send_state().ok(event_id!("$membership")).mount().await;

        let session = room.matrix_rtc_session().unwrap();
        session.join(JoinConfiguration::default()).await.unwrap();
        assert!(
            session.is_joined().await,
            "a homeserver without delayed events must not block joining"
        );

        // Two state sends must have happened by the end: the membership at
        // join, and the empty-content leave now. Counting from here isolates
        // the second.
        let sends_before = server
            .server()
            .received_requests()
            .await
            .map(|requests| {
                requests
                    .iter()
                    .filter(|r| {
                        r.method == wiremock::http::Method::PUT
                            && r.url.path().contains("/state/")
                            && r.url.query().is_none_or(|q| !q.contains("msc4140.delay"))
                    })
                    .count()
            })
            .expect("mock server records requests");

        session.leave().await.unwrap();

        let sends_after = server
            .server()
            .received_requests()
            .await
            .map(|requests| {
                requests
                    .iter()
                    .filter(|r| {
                        r.method == wiremock::http::Method::PUT
                            && r.url.path().contains("/state/")
                            && r.url.query().is_none_or(|q| !q.contains("msc4140.delay"))
                    })
                    .count()
            })
            .expect("mock server records requests");

        assert_eq!(
            sends_after,
            sends_before + 1,
            "leaving with no staged delay id must publish the leave itself, not silently succeed"
        );
        assert!(!session.is_joined().await);
    }

    /// A refresh has to move the deadline it exists to move.
    ///
    /// Peers resolve a membership's absolute expiry as
    /// `(content.created_ts ?? event.origin_server_ts) + content.expires`.
    /// Re-sending the ORIGINAL `created_ts` — which the refresh loop used to
    /// do — pins that sum to join time, so the membership lapses on schedule
    /// however many times we refresh, and any call outliving the expiry
    /// blinks out of the participant list.
    ///
    /// Stamping the current time also keeps the content changing, which is
    /// what gets the write past Synapse's deduplication of a state event
    /// whose content already matches the current state.
    #[async_test]
    async fn test_membership_refresh_moves_the_expiry_window() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        mock_transports(&server).await;
        let room = server.sync_joined_room(&client, room_id!("!room:localhost")).await;

        let _delayed = Mock::given(method("PUT"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/state/.*/.*"))
            .and(query_param("org.matrix.msc4140.delay", "10000"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({ "delay_id": "delay-1" })),
            )
            .mount_as_scoped(server.server())
            .await;
        server.mock_room_send_state().ok(event_id!("$membership")).mount().await;

        let before = MilliSecondsSinceUnixEpoch::now();
        let session = room.matrix_rtc_session().unwrap();
        session.join(JoinConfiguration::default()).await.unwrap();

        // Read back what a peer would see on the join publish.
        let joined_created_ts = {
            let state = session.inner.state.lock().await;
            match &*state {
                SessionState::Joined(joined) => joined.membership_created_ts,
                _ => panic!("expected to be joined"),
            }
        };
        assert!(joined_created_ts >= before, "sanity: the join stamps a creation time");

        // Drive one refresh publish the way the loop does, without waiting
        // out the real interval.
        let (transport, participant) = {
            let state = session.inner.state.lock().await;
            match &*state {
                SessionState::Joined(joined) => {
                    (joined.transport.clone(), joined.participant.clone())
                }
                _ => panic!("expected to be joined"),
            }
        };
        // A tick of real time so the two stamps cannot collide.
        tokio::time::sleep(Duration::from_millis(5)).await;
        let refresh_created_ts = MilliSecondsSinceUnixEpoch::now();
        session
            .refresh_membership_once(
                &transport,
                Duration::from_secs(4 * 60 * 60),
                refresh_created_ts,
                &participant,
            )
            .await
            .unwrap();

        assert!(
            refresh_created_ts > joined_created_ts,
            "a refresh must publish a LATER created_ts than the join, or the expiry \
             window never moves: join={joined_created_ts:?} refresh={refresh_created_ts:?}"
        );

        // And it must be REMEMBERED. This is the half the first version of
        // this test could not see: it compared two local variables, so it
        // passed with the cached anchor still on join time — and every later
        // publisher, `update_call_intent` among them, reads that field and
        // would have rewound the window this refresh just moved.
        let cached_created_ts = {
            let state = session.inner.state.lock().await;
            match &*state {
                SessionState::Joined(joined) => joined.membership_created_ts,
                _ => panic!("expected to be joined"),
            }
        };
        assert_eq!(
            cached_created_ts, refresh_created_ts,
            "the refreshed anchor must be written back, or the next publish undoes it"
        );

        session.leave().await.unwrap();
    }

    #[async_test]
    async fn test_leaving_without_joining_is_a_no_op() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let room = server.sync_joined_room(&client, room_id!("!room:localhost")).await;

        // No endpoint is mocked: a stray hang-up must not touch the network.
        room.matrix_rtc_session().unwrap().leave().await.unwrap();
    }

    /// The join handshake is four network round-trips. Holding the session
    /// lock across them made every other entry point wait it out — including
    /// `leave()`, i.e. the user hanging up during a slow connection had to
    /// wait for that connection to finish first.
    #[async_test]
    async fn test_the_session_stays_responsive_while_joining() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let room = server.sync_joined_room(&client, room_id!("!room:localhost")).await;

        // Discovery never answers: the join parks on its first round-trip.
        Mock::given(method("GET"))
            .and(path_regex(r"^/_matrix/client/unstable/org.matrix.msc4143/rtc/transports"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_delay(Duration::from_secs(30))
                    .set_body_json(json!({ "rtc_transports": [] })),
            )
            .named("slow rtc transports")
            .mount(server.server())
            .await;

        let session = Arc::new(room.matrix_rtc_session().unwrap());
        let joining = spawn({
            let session = session.clone();
            async move { session.join(JoinConfiguration::default()).await }
        });

        // Give the join time to reach its first await.
        matrix_sdk_common::sleep::sleep(Duration::from_millis(100)).await;

        // The lock is free: reads answer, and the hang-up returns without
        // waiting for the handshake. Both would have blocked for 30s before.
        assert!(session.rtc_notification_event_id().await.is_none());
        tokio::time::timeout(Duration::from_secs(2), session.leave())
            .await
            .expect("leaving must not wait for the join handshake")
            .unwrap();

        joining.abort();
    }

    /// Audit 2026-09-05 (SDK P2): session A's join is slow past its
    /// membership PUT; the user hangs up (A goes Idle) and redials through
    /// a FRESH session handle B, whose membership lands and syncs. When A's
    /// join finally returns it must NOT withdraw the membership — that is
    /// B's now, under the same state key.
    #[async_test]
    async fn test_a_cancelled_join_leaves_a_redials_membership_standing() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        mock_transports(&server).await;
        server.mock_room_state_encryption().plain().mount().await;
        let room = server.sync_joined_room(&client, room_id!("!room:localhost")).await;

        // A's membership PUT: accepted, but slow to answer.
        let slow_put = Mock::given(method("PUT"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/state/.*/.*"))
            .and(query_param("org.matrix.msc4140.delay", "10000"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({ "delay_id": "delay-a" })),
            )
            .mount_as_scoped(server.server())
            .await;
        server
            .mock_room_send_state()
            .body_matches_partial_json(json!({ "application": "m.call" }))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_delay(Duration::from_millis(600))
                    .set_body_json(json!({ "event_id": "$membership-a" })),
            )
            .mount()
            .await;
        // The withdrawal A must NOT send.
        server
            .mock_room_send_state()
            .body_matches_partial_json(json!({}))
            .ok(event_id!("$withdrawn"))
            .expect(0)
            .mount()
            .await;
        let _cancel_any = Mock::given(method("POST"))
            .and(path_regex(r"^/_matrix/client/unstable/org.matrix.msc4140/delayed_events/delay-"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .mount_as_scoped(server.server())
            .await;

        let session_a = Arc::new(room.matrix_rtc_session().unwrap());
        let joining = spawn({
            let session = session_a.clone();
            async move { session.join(JoinConfiguration::default()).await }
        });
        matrix_sdk_common::sleep::sleep(Duration::from_millis(100)).await;

        // Hang up while A's PUT is in flight, then redial: B's membership is
        // what the room holds under our state key now.
        session_a.leave().await.unwrap();
        let f = EventFactory::new();
        let ours_b = f
            .call_membership_state(
                client.user_id().unwrap().to_owned(),
                client.device_id().unwrap().to_string(),
            )
            .set_livekit_focus(
                Some(room_id!("!room:localhost").to_string()),
                None,
                None,
                Some(SERVICE_URL.to_owned()),
            )
            .state_key(membership_state_key(client.user_id().unwrap(), client.device_id().unwrap()))
            .event_id(event_id!("$membership-b"));
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room_id!("!room:localhost")).add_state_event(ours_b),
            )
            .await;

        // A's join returns into a session that was left.
        joining.await.unwrap().unwrap();
        assert!(!session_a.is_joined().await);
        drop(slow_put);
        // The `expect(0)` on the withdrawal mock verifies on drop.
    }

    #[async_test]
    async fn test_transport_credentials_require_a_joined_session() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let room = server.sync_joined_room(&client, room_id!("!room:localhost")).await;

        let session = room.matrix_rtc_session().unwrap();
        assert_matches::assert_matches!(
            session.transport_credentials().await,
            Err(Error::NotJoined)
        );
    }
}

/// The time bounds of a join and what an unfinished join leaves behind
/// (operator 2026-12-07, «Rust сам обмежує»): a ring's member read and the
/// publish are bounded here, a failed join answers with a typed error, and
/// nothing is published or rung once the join has answered or was dropped.
#[cfg(all(test, not(target_family = "wasm")))]
mod join_bound_tests {
    use matrix_sdk_test::{JoinedRoomBuilder, async_test, event_factory::EventFactory};
    use ruma::{event_id, owned_user_id, room_id, user_id};
    use serde_json::{Value as JsonValue, json};
    use wiremock::{
        Mock, ResponseTemplate,
        matchers::{method, path_regex, query_param},
    };

    use super::*;
    use crate::test_utils::mocks::MatrixMockServer;

    const SERVICE_URL: &str = "https://rtc.example.org/livekit/jwt";

    /// Bounds short enough for a test, in the production proportions.
    const TEST_BOUNDS: JoinBounds = JoinBounds {
        member_read: Duration::from_millis(300),
        join: Duration::from_millis(700),
        ring_send: Duration::from_millis(500),
        staging: Duration::from_millis(300),
        first_round: Duration::from_millis(300),
        withdraw_wait: Duration::from_secs(1),
        heartbeat: DELAYED_LEAVE_HEARTBEAT,
    };

    /// A homeserver step slower than every bound in [`TEST_BOUNDS`].
    const SLOW: Duration = Duration::from_millis(1200);

    /// Bounds a step that is slow but within them can finish under.
    const ROOMY_BOUNDS: JoinBounds = JoinBounds {
        member_read: Duration::from_secs(3),
        join: Duration::from_secs(4),
        ring_send: Duration::from_secs(3),
        staging: Duration::from_secs(2),
        first_round: Duration::from_secs(2),
        withdraw_wait: Duration::from_secs(1),
        heartbeat: DELAYED_LEAVE_HEARTBEAT,
    };

    /// A step slow enough for the test to act while it runs, well inside
    /// [`ROOMY_BOUNDS`].
    const LINGERING: Duration = Duration::from_millis(400);

    /// When the test acts on a join started at 0, inside [`LINGERING`].
    const ACT: Duration = Duration::from_millis(100);

    fn ring() -> JoinConfiguration {
        JoinConfiguration {
            notification_type: Some(RtcNotificationType::Ring),
            ..Default::default()
        }
    }

    async fn mock_transports(server: &MatrixMockServer, delay: Option<Duration>) {
        let mut response = ResponseTemplate::new(200).set_body_json(json!({
            "rtc_transports": [{ "type": "livekit", "livekit_service_url": SERVICE_URL }]
        }));
        if let Some(delay) = delay {
            response = response.set_delay(delay);
        }
        Mock::given(method("GET"))
            .and(path_regex(r"^/_matrix/client/unstable/org.matrix.msc4143/rtc/transports"))
            .respond_with(response)
            .mount(server.server())
            .await;
    }

    /// A joined, unencrypted room with us and Bob whose transport is
    /// advertised; its member list is mocked by the caller.
    async fn bare_room(server: &MatrixMockServer, transports_delay: Option<Duration>) -> Room {
        let client = server.client_builder().build().await;
        mock_transports(server, transports_delay).await;
        server.mock_room_state_encryption().plain().mount().await;
        server.sync_joined_room(&client, room_id!("!room:localhost")).await
    }

    fn members(room: &Room) -> Vec<Raw<ruma::events::room::member::RoomMemberEvent>> {
        let f = EventFactory::new().room(room.room_id());
        vec![
            f.member(room.own_user_id()).into_raw(),
            f.member(user_id!("@bob:localhost")).into_raw(),
        ]
    }

    /// [`bare_room`] whose member list comes back after `members_delay`.
    async fn room_with_bob(server: &MatrixMockServer, members_delay: Option<Duration>) -> Room {
        let room = bare_room(server, None).await;
        match members_delay {
            Some(delay) => {
                server.mock_get_members().with_delay(delay).ok(members(&room)).mount().await
            }
            None => server.mock_get_members().ok(members(&room)).mount().await,
        }
        room
    }

    /// The membership PUT, answered after `delay`; and the withdrawal (an
    /// empty membership on the same state key), answered at once.
    async fn mock_membership(server: &MatrixMockServer, delay: Option<Duration>) {
        let membership = server
            .mock_room_send_state()
            .body_matches_partial_json(json!({ "application": "m.call" }));
        match delay {
            Some(delay) => membership.with_delay(delay).ok(event_id!("$membership")).mount().await,
            None => membership.ok(event_id!("$membership")).mount().await,
        }
        server.mock_room_send_state().ok(event_id!("$withdrawn")).mount().await;
    }

    async fn mock_ring(server: &MatrixMockServer, delay: Option<Duration>) {
        match delay {
            Some(delay) => {
                server
                    .mock_room_send()
                    .with_delay(delay)
                    .ok(event_id!("$notification"))
                    .mount()
                    .await
            }
            None => server.mock_room_send().ok(event_id!("$notification")).mount().await,
        }
    }

    /// What reached the homeserver: the bodies of our membership PUTs, in
    /// order (a withdrawal is `{}`; the staged delayed leave is left out),
    /// and how many call notifications.
    async fn traffic(server: &MatrixMockServer) -> (Vec<JsonValue>, usize) {
        let requests = server.server().received_requests().await.unwrap();
        let memberships = requests
            .iter()
            .filter(|request| {
                request.method == wiremock::http::Method::PUT
                    && request.url.path().contains("/state/")
                    && request.url.path().contains(CALL_MEMBER_EVENT_TYPE)
                    && !request.url.query().is_some_and(|query| query.contains("msc4140.delay"))
            })
            .map(|request| request.body_json().unwrap())
            .collect();
        let rings = requests
            .iter()
            .filter(|request| {
                request.method == wiremock::http::Method::PUT
                    && request.url.path().contains("/send/")
                    && request.url.path().contains("rtc.notification")
            })
            .count();
        (memberships, rings)
    }

    fn is_withdrawal(body: &JsonValue) -> bool {
        body.as_object().is_some_and(|object| object.is_empty())
    }

    fn withdrawals(memberships: &[JsonValue]) -> usize {
        memberships.iter().filter(|body| is_withdrawal(body)).count()
    }

    /// Polls `condition` until it holds, for a clean-up that runs in a task
    /// of its own; gives up after two seconds.
    async fn eventually<F: Future<Output = bool>>(mut condition: impl FnMut() -> F) {
        for _ in 0..100 {
            if condition().await {
                return;
            }
            matrix_sdk_common::sleep::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn wait_for_a_withdrawal(server: &MatrixMockServer) {
        eventually(|| async { withdrawals(&traffic(server).await.0) > 0 }).await;
    }

    fn spawn_join(
        session: &Arc<MatrixRtcSession>,
        configuration: JoinConfiguration,
    ) -> JoinHandle<Result<()>> {
        let session = session.clone();
        spawn(async move { session.join(configuration).await })
    }

    /// The delayed leave's staging, answered `delay-1` after `delay`, and
    /// every update of a delayed event, answered at once. Mounted ahead of
    /// the membership mocks, which would otherwise answer the staging.
    async fn mock_delayed_leave(server: &MatrixMockServer, delay: Duration) {
        Mock::given(method("PUT"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/state/.*/.*"))
            .and(query_param("org.matrix.msc4140.delay", "10000"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_delay(delay)
                    .set_body_json(json!({ "delay_id": "delay-1" })),
            )
            .with_priority(1)
            .mount(server.server())
            .await;
        Mock::given(method("POST"))
            .and(path_regex(r"^/_matrix/client/unstable/org.matrix.msc4140/delayed_events/"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .mount(server.server())
            .await;
    }

    /// How many delayed leaves were staged.
    async fn stagings(server: &MatrixMockServer) -> usize {
        let requests = server.server().received_requests().await.unwrap();
        requests
            .iter()
            .filter(|request| {
                request.method == wiremock::http::Method::PUT
                    && request.url.query().is_some_and(|query| query.contains("msc4140.delay"))
            })
            .count()
    }

    /// How many updates of `delay-1` asked for `action`.
    async fn updates_of_delay_1(server: &MatrixMockServer, action: &str) -> usize {
        let requests = server.server().received_requests().await.unwrap();
        requests
            .iter()
            .filter(|request| {
                request.method == wiremock::http::Method::POST
                    && request.url.path().ends_with("/delayed_events/delay-1")
                    && request.body_json::<JsonValue>().unwrap()["action"] == action
            })
            .count()
    }

    async fn recorded_delay_id(session: &MatrixRtcSession) -> Option<String> {
        match &*session.inner.state.lock().await {
            SessionState::Joined(joined) => joined.delay_id.clone(),
            _ => None,
        }
    }

    /// A live membership of ours under our state key, as `event_id`.
    fn own_membership(
        room: &Room,
        event_id: &EventId,
    ) -> matrix_sdk_test::event_factory::EventBuilder<
        ruma::events::call::member::CallMemberEventContent,
    > {
        let client = room.client();
        let (user_id, device_id) = (client.user_id().unwrap(), client.device_id().unwrap());
        EventFactory::new()
            .call_membership_state(user_id.to_owned(), device_id.to_string())
            .set_livekit_focus(
                Some(room.room_id().to_string()),
                None,
                None,
                Some(SERVICE_URL.to_owned()),
            )
            .state_key(membership_state_key(user_id, device_id))
            .event_id(event_id)
    }

    /// Bob is in the call, but the store can't place him in the room, and
    /// his look-up answers after [`SLOW`]: a join's first key round waits
    /// for it, so a join with [`ROOMY_BOUNDS`] is still answering after its
    /// delayed leave has been staged and recorded.
    async fn slow_first_round(server: &MatrixMockServer, room: &Room) {
        let bob = owned_user_id!("@bob:localhost");
        let membership = EventFactory::new()
            .call_membership_state(bob.clone(), "BOB".to_owned())
            .set_livekit_focus(
                Some(room.room_id().to_string()),
                None,
                None,
                Some(SERVICE_URL.to_owned()),
            )
            .state_key(membership_state_key(&bob, ruma::device_id!("BOB")))
            .event_id(event_id!("$bob-membership"));
        server
            .sync_room(
                &room.client(),
                JoinedRoomBuilder::new(room.room_id()).add_state_event(membership),
            )
            .await;
        Mock::given(method("GET"))
            .and(path_regex(r"/rooms/.*/state/m\.room\.member/(%40|@)bob(%3A|:)localhost$"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_delay(SLOW)
                    .set_body_json(json!({ "membership": "join" })),
            )
            .mount(server.server())
            .await;
    }

    /// Polls `joining` until its call holds a recorded delayed leave; the
    /// join is still answering then.
    async fn until_the_delay_is_recorded(
        session: &MatrixRtcSession,
        joining: &mut std::pin::Pin<Box<impl Future<Output = Result<()>>>>,
    ) {
        loop {
            let polled = tokio::time::timeout(Duration::from_millis(20), &mut *joining).await;
            assert!(polled.is_err(), "the join waits for its first key round");
            if recorded_delay_id(session).await.is_some() {
                break;
            }
        }
    }

    /// The membership PUTs answer `$membership-1`, `$membership-2`, … in
    /// turn; a withdrawal answers too.
    async fn mock_numbered_memberships(server: &MatrixMockServer) {
        let published = std::sync::atomic::AtomicUsize::new(0);
        Mock::given(method("PUT"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/state/.*/.*"))
            .and(wiremock::matchers::body_partial_json(json!({ "application": "m.call" })))
            .respond_with(move |_: &wiremock::Request| {
                let n = published.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                ResponseTemplate::new(200)
                    .set_body_json(json!({ "event_id": format!("$membership-{n}") }))
            })
            .mount(server.server())
            .await;
        server.mock_room_send_state().ok(event_id!("$withdrawn")).mount().await;
    }

    /// Whether our membership was withdrawn (a leave written, or the
    /// delayed one fired) within three seconds.
    async fn withdrawn_within_time(server: &MatrixMockServer) -> bool {
        within_time(Duration::from_secs(3), || async {
            let (memberships, _) = traffic(server).await;
            withdrawals(&memberships) > 0 || updates_of_delay_1(server, "send").await > 0
        })
        .await
    }

    /// Polls `joining` until the join is installed; it is still answering.
    async fn until_joined(
        session: &MatrixRtcSession,
        joining: &mut std::pin::Pin<Box<impl Future<Output = Result<()>>>>,
    ) {
        loop {
            let polled = tokio::time::timeout(Duration::from_millis(20), &mut *joining).await;
            assert!(polled.is_err(), "the join waits for its slow staging");
            if session.is_joined().await {
                break;
            }
        }
    }

    /// The stagings of the delayed leave, answered in turn: `delay` later,
    /// with the delay id, or a 500 when it is `None`; the last answer
    /// repeats. Every update of a delayed event is answered at once.
    async fn mock_stagings(
        server: &MatrixMockServer,
        answers: Vec<(Duration, Option<&'static str>)>,
    ) {
        let asked = std::sync::atomic::AtomicUsize::new(0);
        Mock::given(method("PUT"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/state/.*/.*"))
            .and(query_param("org.matrix.msc4140.delay", "10000"))
            .respond_with(move |_: &wiremock::Request| {
                let n = asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let (delay, delay_id) = answers[n.min(answers.len() - 1)];
                match delay_id {
                    Some(delay_id) => ResponseTemplate::new(200)
                        .set_delay(delay)
                        .set_body_json(json!({ "delay_id": delay_id })),
                    None => ResponseTemplate::new(500).set_delay(delay).set_body_json(json!({
                        "errcode": "M_UNKNOWN",
                        "error": "no",
                    })),
                }
            })
            .with_priority(1)
            .mount(server.server())
            .await;
        Mock::given(method("POST"))
            .and(path_regex(r"^/_matrix/client/unstable/org.matrix.msc4140/delayed_events/"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .mount(server.server())
            .await;
    }

    /// Polls `condition` until it holds or `limit` passes; whether it held.
    async fn within_time<F: Future<Output = bool>>(
        limit: Duration,
        mut condition: impl FnMut() -> F,
    ) -> bool {
        let started = std::time::Instant::now();
        while started.elapsed() < limit {
            if condition().await {
                return true;
            }
            matrix_sdk_common::sleep::sleep(Duration::from_millis(10)).await;
        }
        condition().await
    }

    /// A member list that doesn't come in time fails the ring as «members
    /// unavailable», before anything is published.
    #[async_test]
    async fn test_a_slow_member_read_fails_the_ring_with_nothing_sent() {
        let server = MatrixMockServer::new().await;
        let room = room_with_bob(&server, Some(SLOW)).await;
        mock_membership(&server, None).await;
        mock_ring(&server, None).await;

        let session = room.matrix_rtc_session().unwrap().with_join_bounds(TEST_BOUNDS);
        let result = session.join(ring()).await;

        assert_matches::assert_matches!(result, Err(Error::MembersUnavailable));
        assert_eq!(traffic(&server).await, (vec![], 0));
        assert!(!session.is_joined().await);
    }

    /// A membership PUT that doesn't answer in time fails the join as «timed
    /// out»; the membership it may have published is withdrawn and nobody is
    /// rung.
    #[async_test]
    async fn test_a_slow_membership_put_times_the_join_out_and_withdraws_it() {
        let server = MatrixMockServer::new().await;
        let room = room_with_bob(&server, None).await;
        mock_membership(&server, Some(SLOW)).await;
        mock_ring(&server, None).await;

        let session = room.matrix_rtc_session().unwrap().with_join_bounds(TEST_BOUNDS);
        let result = session.join(ring()).await;

        assert_matches::assert_matches!(result, Err(Error::JoinTimedOut));
        let (memberships, rings) = traffic(&server).await;
        assert_eq!(memberships.len(), 2, "{memberships:?}");
        assert!(is_withdrawal(&memberships[1]), "{memberships:?}");
        assert_eq!(rings, 0);
        assert!(!session.is_joined().await);
    }

    /// The deadline bounds STARTING the ring. A ring that started in time
    /// and answers after the deadline, inside its own bound, has rung: the
    /// join holds and is installed rather than failing after the phones
    /// rang.
    #[async_test]
    async fn test_a_ring_started_in_time_finishes_and_the_join_holds() {
        let server = MatrixMockServer::new().await;
        let room = room_with_bob(&server, None).await;
        mock_membership(&server, Some(Duration::from_millis(600))).await;
        mock_ring(&server, Some(Duration::from_millis(800))).await;

        let bounds = JoinBounds {
            join: Duration::from_millis(1000),
            ring_send: Duration::from_millis(1500),
            ..TEST_BOUNDS
        };
        let session = room.matrix_rtc_session().unwrap().with_join_bounds(bounds);
        session.join(ring()).await.unwrap();

        assert!(session.is_joined().await);
        let (memberships, rings) = traffic(&server).await;
        assert_eq!(withdrawals(&memberships), 0, "{memberships:?}");
        assert_eq!(rings, 1);
    }

    /// A ring request slower than its own bound may have rung, so it is not
    /// «timed out»: the join fails as an unconfirmed ring and withdraws the
    /// membership it rang for.
    #[async_test]
    async fn test_a_ring_slower_than_its_own_bound_fails_and_withdraws() {
        let server = MatrixMockServer::new().await;
        let room = room_with_bob(&server, None).await;
        mock_membership(&server, None).await;
        mock_ring(&server, Some(SLOW)).await;

        let session = room.matrix_rtc_session().unwrap().with_join_bounds(TEST_BOUNDS);
        let result = session.join(ring()).await;

        assert_matches::assert_matches!(result, Err(Error::RingUnconfirmed));
        let (memberships, _) = traffic(&server).await;
        assert_eq!(memberships.len(), 2, "{memberships:?}");
        assert!(is_withdrawal(&memberships[1]), "{memberships:?}");
        assert!(!session.is_joined().await);
    }

    /// «Timed out» always means nobody was rung, wherever the time ran out:
    /// discovery, the membership PUT, or a ring slower than the deadline.
    #[async_test]
    async fn test_a_timed_out_join_rang_nobody() {
        for slow_step in ["discovery", "membership", "ring"] {
            let server = MatrixMockServer::new().await;
            let room = if slow_step == "discovery" {
                let room = bare_room(&server, Some(SLOW)).await;
                server.mock_get_members().ok(members(&room)).mount().await;
                room
            } else {
                room_with_bob(&server, None).await
            };
            mock_membership(&server, (slow_step == "membership").then_some(SLOW)).await;
            mock_ring(&server, (slow_step == "ring").then_some(SLOW)).await;

            let session = room.matrix_rtc_session().unwrap().with_join_bounds(TEST_BOUNDS);
            let result = session.join(ring()).await;

            let rings = traffic(&server).await.1;
            assert!(
                !(matches!(result, Err(Error::JoinTimedOut)) && rings > 0),
                "{slow_step}: timed out after ringing {rings} time(s)"
            );
            assert!(result.is_err(), "{slow_step}");
        }
    }

    /// What follows the ring — staging the delayed leave, looking up call
    /// members the store can't place, the first key round — doesn't hold the
    /// join's answer past its bounds, and the staging goes out once.
    #[async_test]
    async fn test_slow_steps_after_the_ring_do_not_hold_the_join() {
        // Far past the bounds, so the margin below survives a loaded Mac.
        const HANGING: Duration = Duration::from_secs(20);
        let server = MatrixMockServer::new().await;
        let room = room_with_bob(&server, None).await;
        mock_delayed_leave(&server, HANGING).await;
        mock_membership(&server, None).await;
        mock_ring(&server, None).await;
        // A call member the store has no `m.room.member` for: looked up.
        let carol = user_id!("@carol:localhost");
        let f = EventFactory::new().room(room.room_id());
        let carol_membership = f
            .call_membership_state(carol.to_owned(), "CAROL".to_owned())
            .set_livekit_focus(
                Some(room.room_id().to_string()),
                None,
                None,
                Some(SERVICE_URL.to_owned()),
            )
            .state_key(membership_state_key(carol, ruma::device_id!("CAROL")))
            .event_id(event_id!("$carol"));
        server
            .sync_room(
                &room.client(),
                JoinedRoomBuilder::new(room.room_id()).add_state_event(carol_membership),
            )
            .await;
        Mock::given(method("GET"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/state/m.room.member/.*carol.*"))
            .respond_with(ResponseTemplate::new(200).set_delay(HANGING).set_body_json(json!({
                "membership": "join"
            })))
            .mount(server.server())
            .await;

        let session = room.matrix_rtc_session().unwrap().with_join_bounds(TEST_BOUNDS);
        let started = std::time::Instant::now();
        session.join(ring()).await.unwrap();
        let took = started.elapsed();

        assert!(session.is_joined().await);
        // Staging (300 ms) and the first round (300 ms) against a homeserver
        // that takes 20 s to answer either.
        assert!(took < Duration::from_secs(8), "the join took {took:?}");
        assert_eq!(stagings(&server).await, 1, "the staging went out once");
    }

    /// A staging slower than the join waits for lands after the join
    /// answered: its delay id is recorded and the heartbeat keeps it from
    /// firing. Dropped, the leave the server holds would fire ~10 s into the
    /// call and every peer would see us leave and come back.
    #[async_test]
    async fn test_a_staging_that_lands_late_is_recorded_and_beats() {
        let server = MatrixMockServer::new().await;
        let room = room_with_bob(&server, None).await;
        mock_delayed_leave(&server, SLOW).await;
        mock_membership(&server, None).await;
        mock_ring(&server, None).await;

        let bounds = JoinBounds { heartbeat: Duration::from_millis(200), ..TEST_BOUNDS };
        let session = room.matrix_rtc_session().unwrap().with_join_bounds(bounds);
        session.join(ring()).await.unwrap();
        assert_eq!(recorded_delay_id(&session).await, None, "the staging is still out");

        eventually(|| async { recorded_delay_id(&session).await.is_some() }).await;
        assert_eq!(recorded_delay_id(&session).await.as_deref(), Some("delay-1"));
        eventually(|| async { updates_of_delay_1(&server, "restart").await > 0 }).await;
        assert!(updates_of_delay_1(&server, "restart").await > 0, "the heartbeat runs");
        assert_eq!(stagings(&server).await, 1, "the staging went out once");
        assert_eq!(updates_of_delay_1(&server, "cancel").await, 0);
    }

    /// The server counts a delayed leave's 10 s from when it took the
    /// staging. An answer slower than a heartbeat (here 1.5 s against 1 s)
    /// beats at once when it is recorded: a first beat a whole interval
    /// later would come after the leave fired, on a slow link.
    #[async_test]
    async fn test_a_staging_answered_after_a_beat_beats_at_once() {
        let server = MatrixMockServer::new().await;
        let room = room_with_bob(&server, None).await;
        mock_stagings(&server, vec![(Duration::from_millis(1500), Some("delay-1"))]).await;
        mock_membership(&server, None).await;
        mock_ring(&server, None).await;

        let bounds = JoinBounds { heartbeat: Duration::from_secs(1), ..TEST_BOUNDS };
        let session = room.matrix_rtc_session().unwrap().with_join_bounds(bounds);
        session.join(ring()).await.unwrap();
        let recorded = within_time(Duration::from_secs(5), || async {
            recorded_delay_id(&session).await.is_some()
        })
        .await;
        assert!(recorded, "the late staging is recorded");
        let recorded_at = std::time::Instant::now();

        let beaten = within_time(Duration::from_secs(3), || async {
            updates_of_delay_1(&server, "restart").await > 0
        })
        .await;
        let first_beat = recorded_at.elapsed();
        assert!(beaten, "the heartbeat runs");
        assert!(
            first_beat < Duration::from_millis(600),
            "the first beat came {first_beat:?} after the id was recorded"
        );
    }

    /// A restage after a failed restart, answered after a beat: the new
    /// leave's delay ran from the restage's send, so its first beat goes out
    /// at once, not a full beat after the answer.
    #[async_test]
    async fn test_a_restage_answered_after_a_beat_beats_at_once() {
        let server = MatrixMockServer::new().await;
        let room = room_with_bob(&server, None).await;
        Mock::given(method("POST"))
            .and(path_regex(r"/delayed_events/delay-1$"))
            .and(wiremock::matchers::body_partial_json(json!({ "action": "restart" })))
            .respond_with(ResponseTemplate::new(404).set_body_json(json!({
                "errcode": "M_NOT_FOUND",
                "error": "gone",
            })))
            .with_priority(1)
            .mount(server.server())
            .await;
        mock_stagings(
            &server,
            vec![(Duration::ZERO, Some("delay-1")), (Duration::from_millis(1500), Some("delay-2"))],
        )
        .await;
        mock_membership(&server, None).await;
        mock_ring(&server, None).await;

        let bounds = JoinBounds { heartbeat: Duration::from_secs(1), ..TEST_BOUNDS };
        let session = room.matrix_rtc_session().unwrap().with_join_bounds(bounds);
        session.join(ring()).await.unwrap();
        let restaged = within_time(Duration::from_secs(6), || async {
            recorded_delay_id(&session).await.as_deref() == Some("delay-2")
        })
        .await;
        assert!(restaged, "the restage is recorded");
        let recorded_at = std::time::Instant::now();

        let beaten = within_time(Duration::from_secs(3), || async {
            let requests = server.server().received_requests().await.unwrap();
            requests.iter().any(|request| {
                request.url.path().ends_with("/delayed_events/delay-2")
                    && request.body_json::<JsonValue>().unwrap()["action"] == "restart"
            })
        })
        .await;
        let first_beat = recorded_at.elapsed();
        assert!(beaten, "the restaged leave is beaten");
        assert!(
            first_beat < Duration::from_millis(600),
            "the first beat came {first_beat:?} after the restage was recorded"
        );
    }

    /// The self-heal re-publishes while the join's staging is still out:
    /// the re-publish read no delayed leave, the staging then recorded
    /// `delay-1`, and the re-publish staged `delay-2` over it. `delay-1` is
    /// cancelled, or it fires with nobody beating it and wipes the
    /// membership just re-published.
    #[async_test]
    async fn test_a_staging_racing_a_re_publish_leaves_no_leave_unbeaten() {
        let server = MatrixMockServer::new().await;
        let room = room_with_bob(&server, None).await;
        mock_stagings(
            &server,
            vec![
                (Duration::from_millis(800), Some("delay-1")),
                (Duration::from_millis(1600), Some("delay-2")),
            ],
        )
        .await;
        mock_membership(&server, None).await;
        mock_ring(&server, None).await;

        let session = room.matrix_rtc_session().unwrap().with_join_bounds(TEST_BOUNDS);
        session.join(ring()).await.unwrap();
        assert_eq!(recorded_delay_id(&session).await, None, "the staging is still out");
        session.republish_membership().await;

        assert_eq!(recorded_delay_id(&session).await.as_deref(), Some("delay-2"));
        let cancelled = within_time(Duration::from_secs(2), || async {
            updates_of_delay_1(&server, "cancel").await > 0
        })
        .await;
        assert!(cancelled, "delay-1, recorded during the re-publish, is cancelled");
    }

    /// A staging that lands after the call was left and joined again on the
    /// same session belongs to the call that ended: it is cancelled, not
    /// recorded into the new one (whose own staging failed here).
    #[async_test]
    async fn test_a_staging_that_lands_after_a_rejoin_is_cancelled() {
        let server = MatrixMockServer::new().await;
        let room = room_with_bob(&server, None).await;
        mock_stagings(
            &server,
            vec![(Duration::from_millis(1000), Some("delay-1")), (Duration::ZERO, None)],
        )
        .await;
        mock_membership(&server, None).await;
        mock_ring(&server, None).await;

        let session = room.matrix_rtc_session().unwrap().with_join_bounds(TEST_BOUNDS);
        session.join(ring()).await.unwrap();
        session.leave().await.unwrap();
        session.join(ring()).await.unwrap();
        assert!(session.is_joined().await);

        let cancelled = within_time(Duration::from_secs(3), || async {
            updates_of_delay_1(&server, "cancel").await > 0
        })
        .await;
        assert!(cancelled, "the first call's staging is cancelled");
        assert_eq!(recorded_delay_id(&session).await, None, "not recorded into the new call");
    }

    /// The app's ceiling drops a join that has just joined, and the person
    /// tries again at once: the retry joins (it isn't the duplicate of a
    /// call being left), and nothing the dropped join left behind takes the
    /// new call down.
    #[async_test]
    async fn test_a_join_retried_right_after_a_joined_join_was_dropped_joins() {
        let server = MatrixMockServer::new().await;
        let room = room_with_bob(&server, None).await;
        mock_stagings(&server, vec![(SLOW, Some("delay-1")), (Duration::ZERO, Some("delay-2"))])
            .await;
        mock_membership(&server, None).await;
        mock_ring(&server, None).await;

        let session = Arc::new(room.matrix_rtc_session().unwrap().with_join_bounds(TEST_BOUNDS));
        let mut joining = Box::pin(session.join(ring()));
        loop {
            let polled = tokio::time::timeout(Duration::from_millis(20), &mut joining).await;
            assert!(polled.is_err(), "the join waits for its slow staging");
            if session.is_joined().await {
                break;
            }
        }
        // Dropped after it joined, and retried in the same breath.
        drop(joining);
        session.join(ring()).await.unwrap();

        matrix_sdk_common::sleep::sleep(Duration::from_millis(1500)).await;
        assert!(session.is_joined().await, "the retry's call stands");
        let (memberships, rings) = traffic(&server).await;
        assert_eq!(withdrawals(&memberships), 0, "nothing took the call down: {memberships:?}");
        assert_eq!(memberships.len(), 2, "the retry published its own membership");
        assert_eq!(rings, 2, "the retry rang");
    }

    /// The guard of an older join, run after a newer join of the session
    /// joined, leaves the newer call alone.
    #[async_test]
    async fn test_an_older_joins_guard_leaves_a_newer_call_alone() {
        let server = MatrixMockServer::new().await;
        let room = room_with_bob(&server, None).await;
        mock_stagings(&server, vec![(Duration::ZERO, Some("delay-1"))]).await;
        mock_membership(&server, None).await;
        mock_ring(&server, None).await;

        let session = room.matrix_rtc_session().unwrap().with_join_bounds(TEST_BOUNDS);
        session.join(ring()).await.unwrap();
        let first = match &*session.inner.state.lock().await {
            SessionState::Joined(joined) => joined.attempt,
            _ => panic!("joined"),
        };
        session.leave().await.unwrap();
        session.join(ring()).await.unwrap();
        let withdrawn = withdrawals(&traffic(&server).await.0);

        drop(LeaveIfDropped::new(session.strong_clone(), first));
        matrix_sdk_common::sleep::sleep(Duration::from_millis(500)).await;
        assert!(session.is_joined().await, "the newer call stands");
        assert_eq!(withdrawals(&traffic(&server).await.0), withdrawn, "nothing more withdrawn");
    }

    /// The join that has just joined is dropped while something else holds
    /// the session's lock, so its drop can't take the call out at once, and
    /// the person retries before the leave it spawned runs: the retry joins,
    /// rather than answering `Ok` as the duplicate of a call being left.
    #[async_test]
    async fn test_a_join_retried_while_a_dropped_joins_leave_waits_joins() {
        let server = MatrixMockServer::new().await;
        let room = room_with_bob(&server, None).await;
        mock_stagings(&server, vec![(SLOW, Some("delay-1")), (Duration::ZERO, Some("delay-2"))])
            .await;
        mock_membership(&server, None).await;
        mock_ring(&server, None).await;

        let session = Arc::new(room.matrix_rtc_session().unwrap().with_join_bounds(TEST_BOUNDS));
        let mut joining = Box::pin(session.join(ring()));
        loop {
            let polled = tokio::time::timeout(Duration::from_millis(20), &mut joining).await;
            assert!(polled.is_err(), "the join waits for its slow staging");
            if session.is_joined().await {
                break;
            }
        }
        // The lock is busy when the join is dropped; the retry comes before
        // the leave the drop spawned has run.
        let busy = session.inner.state.lock().await;
        let mut updates = session.subscribe();
        drop(joining);
        drop(busy);
        session.join(ring()).await.unwrap();

        matrix_sdk_common::sleep::sleep(Duration::from_millis(1500)).await;
        assert!(session.is_joined().await, "the retry's call stands");
        let mut heard = Vec::new();
        while let Ok(update) = updates.try_recv() {
            heard.push(update);
        }
        let ended = heard.iter().filter(|u| matches!(u, MatrixRtcUpdate::Ended { .. })).count();
        assert_eq!(ended, 1, "the dropped call ended once: {heard:?}");
        assert!(
            matches!(heard.first(), Some(MatrixRtcUpdate::Ended { .. })),
            "before any update of the retry's call: {heard:?}"
        );
        let (memberships, rings) = traffic(&server).await;
        assert_eq!(withdrawals(&memberships), 0, "nothing took the call down: {memberships:?}");
        assert_eq!(memberships.len(), 2, "the retry published its own membership");
        assert_eq!(rings, 2, "the retry rang");
    }

    /// A dropped join's withdrawal finds the session idle, but the room
    /// already holds a newer membership under our state key (a retry's, or
    /// a redial's through another handle): it leaves that one standing, and
    /// cancels its own delayed leave rather than fire it on the newer one.
    #[async_test]
    async fn test_a_dropped_joins_withdrawal_leaves_a_newer_membership_standing() {
        let server = MatrixMockServer::new().await;
        let room = bare_room(&server, None).await;
        slow_first_round(&server, &room).await;
        mock_stagings(&server, vec![(Duration::ZERO, Some("delay-1"))]).await;
        mock_membership(&server, None).await;

        let session = Arc::new(room.matrix_rtc_session().unwrap().with_join_bounds(ROOMY_BOUNDS));
        let mut joining = Box::pin(session.join(JoinConfiguration::default()));
        until_the_delay_is_recorded(&session, &mut joining).await;
        server
            .sync_room(
                &room.client(),
                JoinedRoomBuilder::new(room.room_id())
                    .add_state_event(own_membership(&room, event_id!("$membership-newer"))),
            )
            .await;

        drop(joining);
        let cancelled = within_time(Duration::from_secs(3), || async {
            updates_of_delay_1(&server, "cancel").await > 0
        })
        .await;
        assert!(cancelled, "the dropped join's delayed leave is cancelled");
        assert!(!session.is_joined().await, "the dropped join's call ended");
        let (memberships, _) = traffic(&server).await;
        assert_eq!(withdrawals(&memberships), 0, "the newer membership stands: {memberships:?}");
        assert_eq!(updates_of_delay_1(&server, "send").await, 0, "no delayed leave fired");
    }

    /// The room still holds the membership ours replaced (an earlier call's,
    /// live), because our echo hasn't synced, when the join is dropped: that
    /// one is older, not newer, and ours is withdrawn.
    #[async_test]
    async fn test_a_dropped_join_withdraws_its_membership_over_an_older_one() {
        let server = MatrixMockServer::new().await;
        let room = room_with_bob(&server, None).await;
        server
            .sync_room(
                &room.client(),
                JoinedRoomBuilder::new(room.room_id())
                    .add_state_event(own_membership(&room, event_id!("$membership-older"))),
            )
            .await;
        mock_stagings(&server, vec![(SLOW, Some("delay-1"))]).await;
        mock_membership(&server, None).await;
        mock_ring(&server, None).await;

        let session = Arc::new(room.matrix_rtc_session().unwrap().with_join_bounds(TEST_BOUNDS));
        let mut joining = Box::pin(session.join(ring()));
        until_joined(&session, &mut joining).await;

        drop(joining);
        assert!(withdrawn_within_time(&server).await, "ours is withdrawn");
    }

    /// The same for a join that never finished: the membership ours
    /// replaced, still in the store, doesn't stop the withdrawal.
    #[async_test]
    async fn test_an_unfinished_join_withdraws_its_membership_over_an_older_one() {
        let server = MatrixMockServer::new().await;
        let room = room_with_bob(&server, None).await;
        server
            .sync_room(
                &room.client(),
                JoinedRoomBuilder::new(room.room_id())
                    .add_state_event(own_membership(&room, event_id!("$membership-older"))),
            )
            .await;
        mock_membership(&server, Some(LINGERING)).await;
        mock_ring(&server, None).await;

        let session = Arc::new(room.matrix_rtc_session().unwrap().with_join_bounds(ROOMY_BOUNDS));
        let joining = spawn_join(&session, ring());
        matrix_sdk_common::sleep::sleep(ACT).await;
        session.leave().await.unwrap();
        joining.await.unwrap().unwrap();

        let (memberships, rings) = traffic(&server).await;
        assert_eq!(rings, 0);
        assert_eq!(withdrawals(&memberships), 1, "{memberships:?}");
    }

    /// A redial on a slow link: the dropped join's membership ($membership-1)
    /// is left to the retry, the retry publishes $membership-2 and is
    /// cancelled, and by then the store shows $membership-1's echo, not
    /// $membership-2's. Both are this session's own: the retry's is
    /// withdrawn, not left standing with no delayed leave.
    #[async_test]
    async fn test_a_cancelled_retry_withdraws_its_membership_over_the_dropped_joins() {
        let server = MatrixMockServer::new().await;
        let room = room_with_bob(&server, None).await;
        mock_stagings(&server, vec![(SLOW, Some("delay-1"))]).await;
        let published = std::sync::atomic::AtomicUsize::new(0);
        Mock::given(method("PUT"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/state/.*/.*"))
            .and(wiremock::matchers::body_partial_json(json!({ "application": "m.call" })))
            .respond_with(move |_: &wiremock::Request| {
                let n = published.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                // The retry's PUT is slow.
                let delay = if n == 1 { Duration::ZERO } else { LINGERING };
                ResponseTemplate::new(200)
                    .set_delay(delay)
                    .set_body_json(json!({ "event_id": format!("$membership-{n}") }))
            })
            .mount(server.server())
            .await;
        server.mock_room_send_state().ok(event_id!("$withdrawn")).mount().await;

        let session = Arc::new(room.matrix_rtc_session().unwrap().with_join_bounds(ROOMY_BOUNDS));
        let mut joining = Box::pin(session.join(JoinConfiguration::default()));
        until_joined(&session, &mut joining).await;
        // Dropped while the lock is busy: the retry takes the call out and
        // the dropped join's withdrawal leaves the membership to it.
        let busy = session.inner.state.lock().await;
        drop(joining);
        drop(busy);
        // Polled at once, so it takes the lock before the leave the drop
        // spawned: the retry takes the call out, not that leave.
        let mut retry = Box::pin(session.join(JoinConfiguration::default()));
        assert!(tokio::time::timeout(ACT, &mut retry).await.is_err(), "the retry's PUT is out");
        server
            .sync_room(
                &room.client(),
                JoinedRoomBuilder::new(room.room_id())
                    .add_state_event(own_membership(&room, event_id!("$membership-1"))),
            )
            .await;
        session.leave().await.unwrap();
        retry.await.unwrap();

        assert!(withdrawn_within_time(&server).await, "the retry's membership is withdrawn");
        assert!(!session.is_joined().await);
    }

    /// A join dropped after it joined while the lock was busy; the retry
    /// takes its call out and then fails before it publishes. The dropped
    /// join's delayed leave (staged and recorded) is cancelled, not fired,
    /// and the membership is withdrawn: nothing is left standing.
    #[async_test]
    async fn test_a_retry_that_fails_before_publishing_withdraws_a_busy_dropped_joins_membership() {
        let server = MatrixMockServer::new().await;
        let room = bare_room(&server, None).await;
        slow_first_round(&server, &room).await;
        // The retry rings and can't read the members (the dropped join
        // didn't ring, so it never read them).
        server
            .mock_get_members()
            .with_delay(LINGERING)
            .respond_with(ResponseTemplate::new(403).set_body_json(json!({
                "errcode": "M_FORBIDDEN",
                "error": "no",
            })))
            .mount()
            .await;
        mock_stagings(&server, vec![(Duration::ZERO, Some("delay-1"))]).await;
        mock_membership(&server, None).await;
        mock_ring(&server, None).await;

        let session = Arc::new(room.matrix_rtc_session().unwrap().with_join_bounds(ROOMY_BOUNDS));
        let mut joining = Box::pin(session.join(JoinConfiguration::default()));
        until_the_delay_is_recorded(&session, &mut joining).await;
        let busy = session.inner.state.lock().await;
        drop(joining);
        drop(busy);
        assert_matches::assert_matches!(session.join(ring()).await, Err(Error::MembersUnavailable));

        wait_for_a_withdrawal(&server).await;
        let (memberships, rings) = traffic(&server).await;
        assert_eq!(rings, 0);
        assert_eq!(memberships.len(), 2, "{memberships:?}");
        assert!(is_withdrawal(&memberships[1]), "{memberships:?}");
        assert_eq!(updates_of_delay_1(&server, "cancel").await, 1, "the old leave is cancelled");
        assert_eq!(updates_of_delay_1(&server, "send").await, 0, "and not fired");
        assert!(!session.is_joined().await);
    }

    /// A participant update re-published our membership before the join was
    /// dropped: the room's membership is the updated one, still ours, and
    /// the dropped join withdraws it.
    #[async_test]
    async fn test_a_dropped_join_withdraws_its_updated_membership() {
        let server = MatrixMockServer::new().await;
        let room = room_with_bob(&server, None).await;
        mock_stagings(&server, vec![(SLOW, Some("delay-1"))]).await;
        mock_numbered_memberships(&server).await;
        mock_ring(&server, None).await;

        let session = Arc::new(room.matrix_rtc_session().unwrap().with_join_bounds(TEST_BOUNDS));
        let mut joining = Box::pin(session.join(ring()));
        until_joined(&session, &mut joining).await;
        session.update_language(Some("uk".to_owned())).await.unwrap();
        server
            .sync_room(
                &room.client(),
                JoinedRoomBuilder::new(room.room_id())
                    .add_state_event(own_membership(&room, event_id!("$membership-2"))),
            )
            .await;

        drop(joining);
        assert!(withdrawn_within_time(&server).await, "our updated membership is withdrawn");
    }

    /// The same after the membership's refresh.
    #[async_test]
    async fn test_a_dropped_join_withdraws_its_refreshed_membership() {
        let server = MatrixMockServer::new().await;
        let room = room_with_bob(&server, None).await;
        mock_stagings(&server, vec![(SLOW, Some("delay-1"))]).await;
        mock_numbered_memberships(&server).await;
        mock_ring(&server, None).await;

        let session = Arc::new(room.matrix_rtc_session().unwrap().with_join_bounds(TEST_BOUNDS));
        let mut joining = Box::pin(session.join(ring()));
        until_joined(&session, &mut joining).await;
        let (transport, expiry, participant) = match &*session.inner.state.lock().await {
            SessionState::Joined(joined) => {
                (joined.transport.clone(), joined.membership_expiry, joined.participant.clone())
            }
            _ => panic!("joined"),
        };
        session
            .refresh_membership_once(
                &transport,
                expiry,
                MilliSecondsSinceUnixEpoch::now(),
                &participant,
            )
            .await
            .unwrap();
        server
            .sync_room(
                &room.client(),
                JoinedRoomBuilder::new(room.room_id())
                    .add_state_event(own_membership(&room, event_id!("$membership-2"))),
            )
            .await;

        drop(joining);
        assert!(withdrawn_within_time(&server).await, "our refreshed membership is withdrawn");
    }

    /// The self-heal re-published our membership before the join was
    /// dropped: the room's membership is that re-published one, still ours,
    /// and the dropped join withdraws it.
    #[async_test]
    async fn test_a_dropped_join_withdraws_its_re_published_membership() {
        let server = MatrixMockServer::new().await;
        let room = room_with_bob(&server, None).await;
        mock_stagings(&server, vec![(SLOW, Some("delay-1")), (Duration::ZERO, Some("delay-2"))])
            .await;
        let published = std::sync::atomic::AtomicUsize::new(0);
        Mock::given(method("PUT"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/state/.*/.*"))
            .and(wiremock::matchers::body_partial_json(json!({ "application": "m.call" })))
            .respond_with(move |_: &wiremock::Request| {
                let n = published.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                ResponseTemplate::new(200)
                    .set_body_json(json!({ "event_id": format!("$membership-{n}") }))
            })
            .mount(server.server())
            .await;
        mock_membership(&server, None).await;
        mock_ring(&server, None).await;

        let session = Arc::new(room.matrix_rtc_session().unwrap().with_join_bounds(TEST_BOUNDS));
        let mut joining = Box::pin(session.join(ring()));
        loop {
            let polled = tokio::time::timeout(Duration::from_millis(20), &mut joining).await;
            assert!(polled.is_err(), "the join waits for its slow staging");
            if session.is_joined().await {
                break;
            }
        }
        session.republish_membership().await;
        let client = room.client();
        let republished = EventFactory::new()
            .call_membership_state(
                client.user_id().unwrap().to_owned(),
                client.device_id().unwrap().to_string(),
            )
            .set_livekit_focus(
                Some(room.room_id().to_string()),
                None,
                None,
                Some(SERVICE_URL.to_owned()),
            )
            .state_key(membership_state_key(client.user_id().unwrap(), client.device_id().unwrap()))
            .event_id(event_id!("$membership-2"));
        server
            .sync_room(&client, JoinedRoomBuilder::new(room.room_id()).add_state_event(republished))
            .await;

        drop(joining);
        let withdrawn = within_time(Duration::from_secs(3), || async {
            let (memberships, _) = traffic(&server).await;
            withdrawals(&memberships) > 0
                || server.server().received_requests().await.unwrap().iter().any(|request| {
                    request.url.path().contains("/delayed_events/")
                        && request.body_json::<JsonValue>().unwrap()["action"] == "send"
                })
        })
        .await;
        assert!(withdrawn, "our re-published membership is withdrawn");
    }

    /// A join dropped after it joined, while it waits for the staging and
    /// the first key round, leaves the call it joined: the app cancelled it
    /// and doesn't think it is in a call.
    #[async_test]
    async fn test_a_join_dropped_after_joining_leaves_the_call() {
        let server = MatrixMockServer::new().await;
        let room = room_with_bob(&server, None).await;
        mock_stagings(&server, vec![(SLOW, Some("delay-1"))]).await;
        mock_membership(&server, None).await;
        mock_ring(&server, None).await;

        let session = Arc::new(room.matrix_rtc_session().unwrap().with_join_bounds(TEST_BOUNDS));
        let join = spawn_join(&session, ring());
        let joined =
            within_time(Duration::from_secs(2), || async { session.is_joined().await }).await;
        assert!(joined, "the join installed");
        join.abort();

        let left =
            within_time(Duration::from_secs(2), || async { !session.is_joined().await }).await;
        assert!(left, "the dropped join left its call");
        wait_for_a_withdrawal(&server).await;
        assert_eq!(withdrawals(&traffic(&server).await.0), 1);
    }

    /// A staging that lands after the call was left is cancelled: it would
    /// fire 10 s later against whatever membership holds our state key.
    #[async_test]
    async fn test_a_staging_that_lands_after_a_leave_is_cancelled() {
        let server = MatrixMockServer::new().await;
        let room = room_with_bob(&server, None).await;
        mock_delayed_leave(&server, SLOW).await;
        mock_membership(&server, None).await;
        mock_ring(&server, None).await;

        let session = room.matrix_rtc_session().unwrap().with_join_bounds(TEST_BOUNDS);
        session.join(ring()).await.unwrap();
        session.leave().await.unwrap();

        eventually(|| async { updates_of_delay_1(&server, "cancel").await > 0 }).await;
        assert_eq!(updates_of_delay_1(&server, "cancel").await, 1, "the late staging is cancelled");
        assert_eq!(updates_of_delay_1(&server, "restart").await, 0, "and never beaten");
        assert!(!session.is_joined().await);
    }

    /// The background withdrawal of a failed join retries a rate limit, a
    /// bounded number of times: one 429 must not leave the membership up for
    /// its 4 h expiry, and a homeserver that keeps refusing must not keep
    /// the task alive.
    #[async_test]
    async fn test_a_rate_limited_withdrawal_is_retried_a_bounded_number_of_times() {
        let server = MatrixMockServer::new().await;
        let room = room_with_bob(&server, None).await;
        Mock::given(method("PUT"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/state/.*/.*"))
            .and(wiremock::matchers::body_json(json!({})))
            .respond_with(ResponseTemplate::new(429).set_body_json(json!({
                "errcode": "M_LIMIT_EXCEEDED",
                "error": "slow down",
                "retry_after_ms": 10,
            })))
            .with_priority(1)
            .mount(server.server())
            .await;
        mock_membership(&server, None).await;
        mock_ring(&server, Some(SLOW)).await;

        let session = room.matrix_rtc_session().unwrap().with_join_bounds(TEST_BOUNDS);
        let result = session.join(ring()).await;
        assert_matches::assert_matches!(result, Err(Error::RingUnconfirmed));

        eventually(|| async { withdrawals(&traffic(&server).await.0) >= 3 }).await;
        matrix_sdk_common::sleep::sleep(Duration::from_millis(500)).await;
        let attempts = withdrawals(&traffic(&server).await.0);
        assert_eq!(attempts, 3, "the withdrawal was tried {attempts} time(s)");
    }

    /// A hang-up while the ring's member list is read: the join stops there,
    /// before the membership PUT, and rings nobody.
    #[async_test]
    async fn test_leaving_during_the_member_read_publishes_and_rings_nothing() {
        let server = MatrixMockServer::new().await;
        let room = room_with_bob(&server, Some(LINGERING)).await;
        mock_membership(&server, None).await;
        mock_ring(&server, None).await;

        let session = Arc::new(room.matrix_rtc_session().unwrap().with_join_bounds(ROOMY_BOUNDS));
        let joining = spawn_join(&session, ring());
        matrix_sdk_common::sleep::sleep(ACT).await;
        session.leave().await.unwrap();

        joining.await.unwrap().unwrap();
        assert_eq!(traffic(&server).await, (vec![], 0));
        assert!(!session.is_joined().await);
    }

    /// A hang-up while the membership PUT is out: the join doesn't ring and
    /// takes its membership back.
    #[async_test]
    async fn test_leaving_during_the_membership_put_rings_nobody_and_withdraws_it() {
        let server = MatrixMockServer::new().await;
        let room = room_with_bob(&server, None).await;
        mock_membership(&server, Some(LINGERING)).await;
        mock_ring(&server, None).await;

        let session = Arc::new(room.matrix_rtc_session().unwrap().with_join_bounds(ROOMY_BOUNDS));
        let joining = spawn_join(&session, ring());
        matrix_sdk_common::sleep::sleep(ACT).await;
        session.leave().await.unwrap();

        joining.await.unwrap().unwrap();
        let (memberships, rings) = traffic(&server).await;
        assert_eq!(rings, 0);
        assert_eq!(memberships.len(), 2, "{memberships:?}");
        assert!(is_withdrawal(&memberships[1]), "{memberships:?}");
        assert!(!session.is_joined().await);
    }

    /// The withdrawal an earlier call in this room left in the store (an
    /// empty membership under our state key, another event id) is not a
    /// redial's membership: it must not stop an unfinished join from
    /// withdrawing its own.
    #[async_test]
    async fn test_an_earlier_calls_withdrawn_membership_does_not_block_the_withdrawal() {
        let server = MatrixMockServer::new().await;
        let room = room_with_bob(&server, None).await;
        let client = room.client();
        let own_state_key =
            membership_state_key(client.user_id().unwrap(), client.device_id().unwrap());
        let earlier_leave: Raw<ruma::events::AnySyncStateEvent> = Raw::new(&json!({
            "type": CALL_MEMBER_EVENT_TYPE,
            "state_key": own_state_key,
            "content": {},
            "event_id": "$earlier-leave",
            "sender": client.user_id().unwrap(),
            "origin_server_ts": 1,
        }))
        .unwrap()
        .cast_unchecked();
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room.room_id()).add_state_event(earlier_leave),
            )
            .await;
        mock_membership(&server, Some(LINGERING)).await;
        mock_ring(&server, None).await;

        let session = Arc::new(room.matrix_rtc_session().unwrap().with_join_bounds(ROOMY_BOUNDS));
        let joining = spawn_join(&session, ring());
        matrix_sdk_common::sleep::sleep(ACT).await;
        session.leave().await.unwrap();
        joining.await.unwrap().unwrap();

        let (memberships, rings) = traffic(&server).await;
        assert_eq!(rings, 0);
        assert_eq!(withdrawals(&memberships), 1, "{memberships:?}");
    }

    /// Hang up and dial again on the same handle while the first join's PUT
    /// is still out: the first join must recognise the second as not its
    /// own and ring nobody; the second rings once and joins.
    #[async_test]
    async fn test_a_redial_on_the_same_handle_rings_once() {
        let server = MatrixMockServer::new().await;
        let room = room_with_bob(&server, None).await;
        mock_membership(&server, Some(LINGERING)).await;
        mock_ring(&server, None).await;

        let session = Arc::new(room.matrix_rtc_session().unwrap().with_join_bounds(ROOMY_BOUNDS));
        let first = spawn_join(&session, ring());
        matrix_sdk_common::sleep::sleep(ACT).await;
        session.leave().await.unwrap();
        let second = spawn_join(&session, ring());

        first.await.unwrap().unwrap();
        second.await.unwrap().unwrap();

        assert!(session.is_joined().await);
        let (memberships, rings) = traffic(&server).await;
        assert_eq!(rings, 1, "only the redial rang");
        assert_eq!(withdrawals(&memberships), 0, "the redial's membership stands");
    }

    /// Hang up and dial again on the same handle; the redial fails before it
    /// publishes. The first join left its membership to the redial, so the
    /// redial's clean-up must take it back.
    #[async_test]
    async fn test_a_redial_that_fails_before_publishing_withdraws_the_left_joins_membership() {
        let server = MatrixMockServer::new().await;
        let room = bare_room(&server, None).await;
        // The redial's ring can't read the members (the first join doesn't
        // ring, so it never reads them).
        server
            .mock_get_members()
            .with_delay(Duration::from_millis(800))
            .respond_with(ResponseTemplate::new(403).set_body_json(json!({
                "errcode": "M_FORBIDDEN",
                "error": "no",
            })))
            .mount()
            .await;
        mock_membership(&server, Some(LINGERING)).await;
        mock_ring(&server, None).await;

        let session = Arc::new(room.matrix_rtc_session().unwrap().with_join_bounds(ROOMY_BOUNDS));
        let first = spawn_join(&session, JoinConfiguration::default());
        matrix_sdk_common::sleep::sleep(ACT).await;
        session.leave().await.unwrap();
        let second = spawn_join(&session, ring());

        first.await.unwrap().unwrap();
        assert_matches::assert_matches!(second.await.unwrap(), Err(Error::MembersUnavailable));

        wait_for_a_withdrawal(&server).await;
        let (memberships, rings) = traffic(&server).await;
        assert_eq!(rings, 0);
        assert_eq!(memberships.len(), 2, "{memberships:?}");
        assert!(is_withdrawal(&memberships[1]), "{memberships:?}");
        assert!(!session.is_joined().await);
    }

    /// The apps cancel a join by dropping its future. Dropped during the
    /// member read, it must not leave the session stuck in `Joining` (every
    /// later join a silent no-op) nor ring anyone; the next join joins.
    #[async_test]
    async fn test_a_dropped_join_rings_nobody_and_the_next_join_joins() {
        let server = MatrixMockServer::new().await;
        let room = room_with_bob(&server, Some(LINGERING)).await;
        mock_membership(&server, None).await;
        mock_ring(&server, None).await;

        let session = Arc::new(room.matrix_rtc_session().unwrap().with_join_bounds(ROOMY_BOUNDS));
        let joining = spawn_join(&session, ring());
        matrix_sdk_common::sleep::sleep(ACT).await;
        joining.abort();
        assert!(joining.await.unwrap_err().is_cancelled());
        eventually(|| async { matches!(*session.inner.state.lock().await, SessionState::Idle) })
            .await;
        assert_eq!(traffic(&server).await, (vec![], 0), "the dropped join sent nothing");

        session.join(ring()).await.unwrap();

        assert!(session.is_joined().await, "the second join really joined");
        let (memberships, rings) = traffic(&server).await;
        assert_eq!(memberships.len(), 1, "{memberships:?}");
        assert_eq!(rings, 1, "only the second join rang");
    }

    /// A join retried the moment the previous one was dropped, with nothing
    /// in between, joins: the drop puts the session back to `Idle` at once,
    /// not in a task that may not have run yet.
    #[async_test]
    async fn test_a_join_retried_right_after_a_drop_joins() {
        let server = MatrixMockServer::new().await;
        let room = room_with_bob(&server, Some(LINGERING)).await;
        mock_membership(&server, None).await;
        mock_ring(&server, None).await;

        let session = room.matrix_rtc_session().unwrap().with_join_bounds(ROOMY_BOUNDS);
        let mut joining = Box::pin(session.join(ring()));
        assert!(
            tokio::time::timeout(ACT, joining.as_mut()).await.is_err(),
            "the join is still reading the members"
        );
        // Dropped and retried with no await in between: a clean-up task that
        // hasn't run yet can't be what puts the session back to `Idle`.
        drop(joining);
        session.join(ring()).await.unwrap();

        assert!(session.is_joined().await, "the retry really joined");
    }

    /// Dropped while its membership PUT is out, a join takes the membership
    /// back (no delayed leave is staged yet, so it would otherwise stand for
    /// its whole expiry) and rings nobody.
    #[async_test]
    async fn test_a_join_dropped_during_the_membership_put_withdraws_it() {
        let server = MatrixMockServer::new().await;
        let room = room_with_bob(&server, None).await;
        mock_membership(&server, Some(LINGERING)).await;
        mock_ring(&server, None).await;

        let session = Arc::new(room.matrix_rtc_session().unwrap().with_join_bounds(ROOMY_BOUNDS));
        let joining = spawn_join(&session, ring());
        matrix_sdk_common::sleep::sleep(ACT).await;
        joining.abort();
        let _ = joining.await;

        wait_for_a_withdrawal(&server).await;
        let (memberships, _) = traffic(&server).await;
        assert_eq!(memberships.len(), 2, "{memberships:?}");
        assert!(is_withdrawal(&memberships[1]), "{memberships:?}");
        // Past the PUT's answer: a join that outlived its drop would ring now.
        matrix_sdk_common::sleep::sleep(LINGERING).await;
        assert_eq!(traffic(&server).await.1, 0);
        assert!(!session.is_joined().await);
    }
}

#[cfg(all(test, not(target_family = "wasm")))]
mod reconciliation_tests {
    //! Brief 0067 (ADR-0079 D5): the reconciliation paths the first audit
    //! found untested — who counts as a joiner, what a renewed membership
    //! triggers, and how a wiped membership is re-asserted.

    use matrix_sdk_test::{JoinedRoomBuilder, async_test, event_factory::EventFactory};
    use ruma::{event_id, owned_user_id, room_id};
    use serde_json::json;
    use wiremock::{
        Mock, ResponseTemplate,
        matchers::{method, path_regex, query_param},
    };

    use super::*;
    use crate::test_utils::mocks::MatrixMockServer;

    const SERVICE_URL: &str = "https://rtc.example.org/livekit/jwt";
    fn room() -> &'static ruma::RoomId {
        room_id!("!room:localhost")
    }

    async fn mock_transports(server: &MatrixMockServer) {
        Mock::given(method("GET"))
            .and(path_regex(r"^/_matrix/client/unstable/org.matrix.msc4143/rtc/transports"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "rtc_transports": [{ "type": "livekit", "livekit_service_url": SERVICE_URL }]
            })))
            .mount(server.server())
            .await;
    }

    /// Stage a delayed leave with a fixed id; returns the scoped mock so a
    /// test can swap it for a second id later.
    async fn mock_delayed_leave(server: &MatrixMockServer, delay_id: &str) -> wiremock::MockGuard {
        Mock::given(method("PUT"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/state/.*/.*"))
            .and(query_param("org.matrix.msc4140.delay", "10000"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "delay_id": delay_id })))
            .mount_as_scoped(server.server())
            .await
    }

    async fn joined_session(server: &MatrixMockServer) -> (crate::Client, Room, MatrixRtcSession) {
        let client = server.client_builder().build().await;
        mock_transports(server).await;
        let room = server.sync_joined_room(&client, room()).await;
        server.mock_room_send_state().ok(event_id!("$membership")).mount().await;
        let session = room.matrix_rtc_session().unwrap();
        session.join(JoinConfiguration::default()).await.unwrap();
        (client, room, session)
    }

    /// A membership as this module publishes it: the state key carries the
    /// `_m.call` application suffix that `membership_state_key` writes and
    /// `parse_membership` requires; ruma's factory default omits it.
    fn bob_membership(
        f: &EventFactory,
        event_id: &EventId,
    ) -> matrix_sdk_test::event_factory::EventBuilder<
        ruma::events::call::member::CallMemberEventContent,
    > {
        let bob = owned_user_id!("@bob:localhost");
        f.call_membership_state(bob.clone(), "BOB".to_owned())
            .set_livekit_focus(Some(room().to_string()), None, None, Some(SERVICE_URL.to_owned()))
            .state_key(membership_state_key(&bob, ruma::device_id!("BOB")))
            .event_id(event_id)
    }

    /// Bob's `m.room.member` join: only a joined member is in the call.
    fn bob_joined(
        f: &EventFactory,
    ) -> matrix_sdk_test::event_factory::EventBuilder<RoomMemberEventContent> {
        f.member(owned_user_id!("@bob:localhost"))
    }

    fn unshared(session: &MatrixRtcSession) -> BTreeSet<String> {
        let state = session.inner.state.try_lock().expect("state is not held across awaits");
        match &*state {
            SessionState::Joined(joined) => joined.unshared_memberships.clone(),
            _ => panic!("expected to be joined"),
        }
    }

    fn known(session: &MatrixRtcSession) -> BTreeMap<String, MilliSecondsSinceUnixEpoch> {
        let state = session.inner.state.try_lock().expect("state is not held across awaits");
        match &*state {
            SessionState::Joined(joined) => joined.known_memberships.clone(),
            _ => panic!("expected to be joined"),
        }
    }

    /// The first time a device shows up it is a joiner; the next observer
    /// tick with the SAME membership is not — nothing is re-sent for a
    /// RoomInfo change that did not touch the roster.
    #[async_test]
    async fn test_a_membership_is_a_joiner_once_until_its_created_ts_moves() {
        let server = MatrixMockServer::new().await;
        let _delayed = mock_delayed_leave(&server, "delay-1").await;
        let (client, _room, session) = joined_session(&server).await;

        let f = EventFactory::new();
        let bob = bob_membership(&f, event_id!("$bob-1"));
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room()).add_state_event(bob).add_state_event(bob_joined(&f)),
            )
            .await;
        session.synchronise_memberships().await.unwrap();

        let first = known(&session);
        assert_eq!(first.len(), 1, "bob is known after his first membership");
        let bob_ts = first["@bob:localhost:BOB"];

        // A second sync that changes nothing about the roster.
        server.sync_room(&client, JoinedRoomBuilder::new(room())).await;
        session.synchronise_memberships().await.unwrap();
        assert_eq!(known(&session)["@bob:localhost:BOB"], bob_ts, "the anchor is unchanged");
    }

    /// Pre-merge review 2026-09-08 (SDK P2): a heartbeat whose restart failed
    /// restages a leave, but a republish may have staged ITS OWN in between.
    /// The heartbeat may only install its id when the session still points
    /// at the one it was beating; otherwise it retires and the republish's
    /// heartbeat keeps the newer leave alive.
    #[test]
    fn a_restage_installs_its_id_only_while_it_still_owns_the_leave() {
        assert!(restage_still_owns_the_leave(Some("delay-1"), "delay-1"));
        assert!(!restage_still_owns_the_leave(Some("delay-republished"), "delay-1"));
        assert!(!restage_still_owns_the_leave(None, "delay-1"), "a leave that is gone is not ours");
    }

    /// Pre-merge review 2026-09-08 (SDK P2): the owed round used to run only
    /// on a RoomInfo change; in a quiet room a peer stayed keyless. The retry
    /// task fires whenever somebody is owed and stays idle otherwise.
    #[test]
    fn the_quiet_room_retry_runs_only_while_somebody_is_owed() {
        assert!(!owes_a_key(&BTreeSet::new()));
        assert!(owes_a_key(&BTreeSet::from(["@bob:localhost:BOB".to_owned()])));
    }

    /// The retry reuses `synchronise_memberships`, so a tick with an unchanged
    /// roster and an owed peer must re-send WITHOUT rotating — the property
    /// `test_an_unreached_joiner_is_retried_on_the_next_round` pins. This
    /// pins that the owed set survives a no-change tick (the retry's input).
    #[async_test]
    async fn test_an_owed_peer_stays_owed_across_a_quiet_tick() {
        let server = MatrixMockServer::new().await;
        let _delayed = mock_delayed_leave(&server, "delay-1").await;
        let (client, _room, session) = joined_session(&server).await;

        let f = EventFactory::new();
        let bob = bob_membership(&f, event_id!("$bob-1"));
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room()).add_state_event(bob).add_state_event(bob_joined(&f)),
            )
            .await;
        session.synchronise_memberships().await.unwrap();
        assert!(unshared(&session).contains("@bob:localhost:BOB"));

        // The retry task's tick: no sync at all, just another reconcile.
        session.synchronise_memberships().await.unwrap();
        assert!(
            unshared(&session).contains("@bob:localhost:BOB"),
            "still unreachable (no device keys on the mock server), still owed"
        );
    }

    /// Audit 2026-09-05 (SDK P3): an unrotated round addresses only who needs
    /// the key — the new, the renewed, the owed — never the whole roster.
    #[test]
    fn an_unrotated_round_sends_only_to_the_new_and_the_owed() {
        let ts = |n: u64| MilliSecondsSinceUnixEpoch(ruma::UInt::from(n as u32));
        let present = BTreeMap::from([
            ("@bob:localhost:BOB".to_owned(), ts(1)),
            ("@carol:localhost:CAROL".to_owned(), ts(5)),
            ("@dave:localhost:DAVE".to_owned(), ts(1)),
            ("@erin:localhost:ERIN".to_owned(), ts(1)),
        ]);
        // bob: shared under this created_ts — done. carol: renewed (ts
        // moved). dave: owed from a failed round. erin: brand new.
        let known = BTreeMap::from([
            ("@bob:localhost:BOB".to_owned(), ts(1)),
            ("@carol:localhost:CAROL".to_owned(), ts(1)),
            ("@dave:localhost:DAVE".to_owned(), ts(1)),
        ]);
        let unshared = BTreeSet::from(["@dave:localhost:DAVE".to_owned()]);

        let recipients = recipients_of_an_unrotated_round(&present, &known, &unshared);
        assert_eq!(
            recipients,
            BTreeSet::from([
                "@carol:localhost:CAROL".to_owned(),
                "@dave:localhost:DAVE".to_owned(),
                "@erin:localhost:ERIN".to_owned(),
            ])
        );
    }

    /// A joiner whose device the crypto store does not know yet (its
    /// `/keys/query` lands a sync after its membership) is recorded in the
    /// roster — it IS present, and its departure must still rotate — but
    /// stays OWED the key: the next reconciliation, roster change or not,
    /// treats it as a joiner and tries again. Recording it as shared-with,
    /// which is what shipped, left it decrypting silence for the whole call.
    #[async_test]
    async fn test_an_unreached_joiner_is_retried_on_the_next_round() {
        let server = MatrixMockServer::new().await;
        let _delayed = mock_delayed_leave(&server, "delay-1").await;
        let (client, _room, session) = joined_session(&server).await;

        let f = EventFactory::new();
        let bob = bob_membership(&f, event_id!("$bob-1"));
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room()).add_state_event(bob).add_state_event(bob_joined(&f)),
            )
            .await;
        session.synchronise_memberships().await.unwrap();
        assert_eq!(known(&session).len(), 1, "bob is in the roster");
        assert!(unshared(&session).contains("@bob:localhost:BOB"), "but still owed the key");

        // Age the key past the grace period: a genuinely NEW joiner would
        // now rotate; a retry to an owed one must not.
        {
            let mut state = session.inner.state.lock().await;
            let SessionState::Joined(joined) = &mut *state else { panic!("expected to be joined") };
            let aged = joined.own_key_created_at.get().saturating_sub(
                ruma::UInt::try_from(KEY_ROTATION_GRACE_PERIOD.as_millis() as u64 + 1_000).unwrap(),
            );
            joined.own_key_created_at = MilliSecondsSinceUnixEpoch(aged);
        }

        // A tick that changes nothing about the roster still tries again.
        let mut updates = session.subscribe();
        server.sync_room(&client, JoinedRoomBuilder::new(room())).await;
        session.synchronise_memberships().await.unwrap();
        assert!(unshared(&session).contains("@bob:localhost:BOB"), "still unknown, still owed");
        // No leaver, no new joiner: the retry must not rotate on every tick.
        while let Ok(update) = updates.try_recv() {
            assert!(
                !matches!(update, MatrixRtcUpdate::OwnEncryptionKeyChanged { .. }),
                "a retry to an unreached joiner must not rotate the key"
            );
        }
    }

    /// A renewal — same device, later `created_ts` — is a joiner again, so
    /// the key is re-shared with it. It is NOT a leaver: no rotation, no
    /// undecryptable window for everybody else. This is the reading the voice
    /// agent runtime applies to our own renewals (`e2ee/membership.rs`).
    #[async_test]
    async fn test_a_renewed_membership_is_re_shared_with_but_rotates_nothing() {
        let server = MatrixMockServer::new().await;
        let _delayed = mock_delayed_leave(&server, "delay-1").await;
        let (client, _room, session) = joined_session(&server).await;
        let mut updates = session.subscribe();

        let f = EventFactory::new();
        let bob = bob_membership(&f, event_id!("$bob-1"));
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room()).add_state_event(bob).add_state_event(bob_joined(&f)),
            )
            .await;
        session.synchronise_memberships().await.unwrap();
        let first_ts = known(&session)["@bob:localhost:BOB"];

        // Age the key past the grace period: a key young enough to carry no
        // history is re-used whatever happens, so a renewal test on a fresh
        // key proves nothing about renewals (pre-merge review 2026-09-08).
        {
            let mut state = session.inner.state.lock().await;
            let SessionState::Joined(joined) = &mut *state else { panic!("expected to be joined") };
            let aged = joined.own_key_created_at.get().saturating_sub(
                ruma::UInt::try_from(KEY_ROTATION_GRACE_PERIOD.as_millis() as u64 + 1_000).unwrap(),
            );
            joined.own_key_created_at = MilliSecondsSinceUnixEpoch(aged);
        }
        // Drain what the first pass announced.
        let mut announced_before = 0;
        while let Ok(update) = updates.try_recv() {
            if matches!(update, MatrixRtcUpdate::OwnEncryptionKeyChanged { .. }) {
                announced_before += 1;
            }
        }

        // The renewal carries a later timestamp.
        tokio::time::sleep(Duration::from_millis(5)).await;
        let bob_renewed = bob_membership(&f, event_id!("$bob-2"));
        server
            .sync_room(&client, JoinedRoomBuilder::new(room()).add_state_event(bob_renewed))
            .await;
        session.synchronise_memberships().await.unwrap();

        let renewed_ts = known(&session)["@bob:localhost:BOB"];
        assert!(renewed_ts > first_ts, "the renewal moved the anchor we remember for bob");

        // Re-shared, not rotated: the key the media layer holds is unchanged,
        // so nothing new is announced to it.
        let mut announced_after = 0;
        while let Ok(update) = updates.try_recv() {
            if matches!(update, MatrixRtcUpdate::OwnEncryptionKeyChanged { .. }) {
                announced_after += 1;
            }
        }
        assert_eq!(
            announced_after, 0,
            "a renewal must not rotate our key (got {announced_before} before)"
        );
    }

    /// A device that is GONE is a leaver: the key rotates and the media layer
    /// is told about the new one. Forward secrecy on a real exit is what the
    /// renewal rule above must not cost.
    #[async_test]
    async fn test_a_departed_device_rotates_the_key() {
        let server = MatrixMockServer::new().await;
        let _delayed = mock_delayed_leave(&server, "delay-1").await;
        let (client, _room, session) = joined_session(&server).await;

        let f = EventFactory::new();
        let bob = bob_membership(&f, event_id!("$bob-1"));
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room()).add_state_event(bob).add_state_event(bob_joined(&f)),
            )
            .await;
        session.synchronise_memberships().await.unwrap();
        assert_eq!(known(&session).len(), 1);

        let mut updates = session.subscribe();
        let bob_left = f
            .call_membership_left_state(owned_user_id!("@bob:localhost"), "BOB".to_owned())
            .state_key(membership_state_key(
                &owned_user_id!("@bob:localhost"),
                ruma::device_id!("BOB"),
            ))
            .event_id(event_id!("$bob-left"));
        server.sync_room(&client, JoinedRoomBuilder::new(room()).add_state_event(bob_left)).await;
        session.synchronise_memberships().await.unwrap();

        assert!(known(&session).is_empty(), "bob is forgotten once his device is gone");
        let mut rotated_to = None;
        while let Ok(update) = updates.try_recv() {
            if let MatrixRtcUpdate::OwnEncryptionKeyChanged { key } = update {
                rotated_to = Some(key.index);
            }
        }
        // The join's key sat at index 0; the rotation must announce the NEXT
        // slot, or a receiver that installs it overwrites the key our frames
        // are still tagged with for the whole `USE_KEY_DELAY` (device day
        // run 4, 2026-09-12: an audible ~1 s gap per rotation).
        assert_eq!(
            rotated_to,
            Some(1),
            "a leaver must rotate our key to the next ring index and announce it to the media layer"
        );
    }

    fn bob_id() -> OwnedUserId {
        owned_user_id!("@bob:localhost")
    }

    /// Answers the per-user look-up of Bob's room membership
    /// (`GET /rooms/{id}/state/m.room.member/@bob:localhost`).
    fn bob_lookup() -> wiremock::MockBuilder {
        Mock::given(method("GET"))
            .and(path_regex(r"/rooms/.*/state/m\.room\.member/(%40|@)bob(%3A|:)localhost$"))
    }

    /// Wait for the next participant list, and return it.
    async fn next_roster(updates: &mut broadcast::Receiver<MatrixRtcUpdate>) -> Vec<RtcMembership> {
        loop {
            if let MatrixRtcUpdate::MembershipsChanged { memberships } =
                updates.recv().await.expect("the session is alive")
            {
                return memberships;
            }
        }
    }

    /// Wait until a participant list includes `user_id`.
    async fn roster_with(updates: &mut broadcast::Receiver<MatrixRtcUpdate>, user_id: &UserId) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !next_roster(updates).await.iter().any(|m| m.user_id == user_id) {}
        })
        .await
        .expect("the participant joins the roster");
    }

    /// A participant removed from the room is out of the call. Their call
    /// membership stays in the room's state — only its sender can clear it,
    /// and the server refuses a user who is no longer in the room — so it
    /// kept them in the call for its whole expiry, sent them every new key,
    /// and, nobody having left, never rotated away from them. The removal
    /// alone, with no call-member event, takes them out and rotates.
    async fn assert_a_removal_rotates_the_key_away(
        removal: impl Into<Raw<ruma::events::AnySyncStateEvent>>,
    ) {
        let server = MatrixMockServer::new().await;
        let _delayed = mock_delayed_leave(&server, "delay-1").await;
        let (client, _room, session) = joined_session(&server).await;

        let f = EventFactory::new();
        let bob = bob_membership(&f, event_id!("$bob-1"));
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room()).add_state_event(bob).add_state_event(bob_joined(&f)),
            )
            .await;
        session.synchronise_memberships().await.unwrap();
        assert_eq!(known(&session).len(), 1, "bob is in the call");

        let mut updates = session.subscribe();
        server.sync_room(&client, JoinedRoomBuilder::new(room()).add_state_event(removal)).await;

        // No reconciliation by hand: the membership observer sees the
        // removal as a change of the room.
        let mut roster = None;
        let rotated_to = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match updates.recv().await.expect("the session is alive") {
                    MatrixRtcUpdate::MembershipsChanged { memberships } => {
                        roster = Some(memberships);
                    }
                    MatrixRtcUpdate::OwnEncryptionKeyChanged { key } => break key.index,
                    _ => {}
                }
            }
        })
        .await
        .expect("a removal rotates the key");

        let roster = roster.expect("the participant list changes before the key does");
        assert!(
            roster.iter().all(|membership| membership.user_id != bob_id()),
            "the removed user is out of the participant list"
        );
        assert_eq!(rotated_to, 1, "the removal rotates our key to the next ring index");
        assert!(known(&session).is_empty(), "bob is forgotten");
        // A recipient this mock server cannot reach (no device keys) would be
        // owed the key: bob is not, because the rotated key never went to him.
        assert!(!unshared(&session).contains("@bob:localhost:BOB"), "the new key skips bob");
        assert!(
            session.memberships().await.unwrap().iter().all(|m| m.user_id != bob_id()),
            "a read leaves him out too"
        );
    }

    #[async_test]
    async fn test_a_kicked_participant_leaves_the_call_and_the_key_rotates_away() {
        assert_a_removal_rotates_the_key_away(
            EventFactory::new()
                .sender(owned_user_id!("@moderator:localhost"))
                .member(bob_id())
                .kicked(bob_id()),
        )
        .await;
    }

    #[async_test]
    async fn test_a_banned_participant_leaves_the_call_and_the_key_rotates_away() {
        assert_a_removal_rotates_the_key_away(
            EventFactory::new()
                .sender(owned_user_id!("@moderator:localhost"))
                .member(bob_id())
                .banned(bob_id()),
        )
        .await;
    }

    /// Leaving the room without hanging up first (a crashed client, a
    /// "leave room" from another device) leaves the membership behind too.
    #[async_test]
    async fn test_a_participant_leaving_the_room_leaves_the_call_and_the_key_rotates_away() {
        assert_a_removal_rotates_the_key_away(
            EventFactory::new().member(bob_id()).membership(MembershipState::Leave),
        )
        .await;
    }

    /// A lazy-loaded member list: the store has no `m.room.member` event for
    /// a call member. They are not counted on a guess; their membership is
    /// looked up on its own, and once it says joined they are in the call and
    /// get the key — without the room changing again.
    #[async_test]
    async fn test_an_unknown_call_member_is_looked_up_and_gets_the_key() {
        let server = MatrixMockServer::new().await;
        let _delayed = mock_delayed_leave(&server, "delay-1").await;
        let (client, _room, session) = joined_session(&server).await;
        bob_lookup()
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "membership": "join" })))
            .expect(1)
            .mount(server.server())
            .await;
        let mut updates = session.subscribe();

        let f = EventFactory::new();
        let bob = bob_membership(&f, event_id!("$bob-1"));
        server.sync_room(&client, JoinedRoomBuilder::new(room()).add_state_event(bob)).await;

        let first = next_roster(&mut updates).await;
        assert!(first.iter().all(|m| m.user_id != bob_id()), "not known yet: not in the call");
        roster_with(&mut updates, &bob_id()).await;
        assert!(known(&session).contains_key("@bob:localhost:BOB"), "the key round counts him");
    }

    /// A look-up that fails is retried on a timer: in a quiet room nothing
    /// else would bring the participant the key.
    #[async_test]
    async fn test_a_failed_look_up_is_retried_in_a_quiet_room() {
        let server = MatrixMockServer::new().await;
        let _delayed = mock_delayed_leave(&server, "delay-1").await;
        let (client, _room, session) = joined_session(&server).await;
        bob_lookup()
            .respond_with(ResponseTemplate::new(500))
            .up_to_n_times(1)
            .with_priority(1)
            .expect(1)
            .mount(server.server())
            .await;
        bob_lookup()
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "membership": "join" })))
            .expect(1)
            .mount(server.server())
            .await;
        let mut updates = session.subscribe();

        let f = EventFactory::new();
        let bob = bob_membership(&f, event_id!("$bob-1"));
        server.sync_room(&client, JoinedRoomBuilder::new(room()).add_state_event(bob)).await;

        // No further sync: only the retry timer can bring bob in.
        roster_with(&mut updates, &bob_id()).await;
        assert!(known(&session).contains_key("@bob:localhost:BOB"));
    }

    /// The reported scenario: we join a live call in a lazy-loaded room, the
    /// look-up of a participant we cannot place fails, and the room stays
    /// quiet. The observer retries on its own and the participant gets the
    /// key.
    #[async_test]
    async fn test_a_look_up_that_failed_at_join_is_retried_in_a_quiet_room() {
        let server = MatrixMockServer::new().await;
        let _delayed = mock_delayed_leave(&server, "delay-1").await;
        let client = server.client_builder().build().await;
        mock_transports(&server).await;
        let f = EventFactory::new();
        let bob = bob_membership(&f, event_id!("$bob-1"));
        let sdk_room =
            server.sync_room(&client, JoinedRoomBuilder::new(room()).add_state_event(bob)).await;
        server.mock_room_send_state().ok(event_id!("$membership")).mount().await;
        bob_lookup()
            .respond_with(ResponseTemplate::new(500))
            .up_to_n_times(1)
            .with_priority(1)
            .expect(1)
            .mount(server.server())
            .await;
        bob_lookup()
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "membership": "join" })))
            .expect(1)
            .mount(server.server())
            .await;

        let session = sdk_room.matrix_rtc_session().unwrap();
        let mut updates = session.subscribe();
        session.join(JoinConfiguration::default()).await.unwrap();
        assert!(known(&session).is_empty(), "the look-up at join failed: bob is not counted yet");

        roster_with(&mut updates, &bob_id()).await;
        assert!(known(&session).contains_key("@bob:localhost:BOB"), "and he gets the key");
    }

    /// A kick lost in a timeline gap: the phone was offline, the sync came
    /// back limited, and the lazy-loaded member list never delivered the
    /// kick, so the store still says bob is joined. The gap marks the member
    /// list missing; its reload brings the kick in, and the key rotates away
    /// from him.
    #[async_test]
    async fn test_a_kick_lost_in_a_timeline_gap_is_healed_by_reloading_the_member_list() {
        let server = MatrixMockServer::new().await;
        let _delayed = mock_delayed_leave(&server, "delay-1").await;
        let f = EventFactory::new();
        // The member list as it was at join: bob is in the room.
        let before_the_gap = Mock::given(method("GET"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/members$"))
            .respond_with(ResponseTemplate::new(200).set_body_json(
                json!({ "chunk": [EventFactory::new().room(room()).member(bob_id()).into_raw::<ruma::events::room::member::RoomMemberEvent>()] }),
            ))
            .mount_as_scoped(server.server())
            .await;
        let (client, sdk_room, session) = joined_session(&server).await;

        let bob = bob_membership(&f, event_id!("$bob-1"));
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room()).add_state_event(bob).add_state_event(bob_joined(&f)),
            )
            .await;
        tokio::time::timeout(Duration::from_secs(5), async {
            while !sdk_room.are_members_synced() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the member list loads at the start of the call");
        session.synchronise_memberships().await.unwrap();
        assert_eq!(known(&session).len(), 1, "bob is in the call");
        drop(before_the_gap);

        // The member list now: bob was kicked during the gap.
        Mock::given(method("GET"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/members$"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "chunk": [EventFactory::new()
                    .room(room())
                    .sender(owned_user_id!("@moderator:localhost"))
                    .member(bob_id())
                    .kicked(bob_id())
                    .into_raw::<ruma::events::room::member::RoomMemberEvent>()]
            })))
            .expect(1)
            .mount(server.server())
            .await;

        let mut updates = session.subscribe();
        // The limited sync: no kick in it.
        server.sync_room(&client, JoinedRoomBuilder::new(room()).set_timeline_limited()).await;

        let rotated_to = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let MatrixRtcUpdate::OwnEncryptionKeyChanged { key } =
                    updates.recv().await.expect("the session is alive")
                {
                    break key.index;
                }
            }
        })
        .await
        .expect("the reloaded member list rotates the key away from bob");
        assert_eq!(rotated_to, 1);
        assert!(known(&session).is_empty(), "bob is out of the call");
        assert!(!unshared(&session).contains("@bob:localhost:BOB"), "and not owed the key");
    }

    /// Wait for a member list reload to end.
    async fn reload_finished(reload: &MemberListReload) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !reload.task.as_ref().is_some_and(|task| task.is_finished()) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the reload ends");
    }

    /// A reload finished, and before the observer looked again the list was
    /// marked missing anew (another gap, a new room subscription): that is a
    /// new gap, and it gets its own reload — the reload must not latch off
    /// for the rest of the call.
    #[async_test]
    async fn test_a_member_list_missing_again_after_a_reload_is_reloaded_again() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let sdk_room = server.sync_joined_room(&client, room()).await;
        server.mock_get_members().ok(Vec::new()).expect(2).mount().await;

        let mut reload = MemberListReload::default();
        reload.reload_if_missing(&sdk_room);
        reload_finished(&reload).await;
        assert!(sdk_room.are_members_synced());

        // Missing again before the observer saw the list loaded.
        sdk_room.mark_members_missing();
        reload.reload_if_missing(&sdk_room);
        reload_finished(&reload).await;
        assert!(sdk_room.are_members_synced(), "the second gap is healed too");
    }

    /// A reload that fails keeps trying on its own until the list loads.
    #[async_test]
    async fn test_a_failed_member_list_reload_retries_until_it_loads() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let sdk_room = server.sync_joined_room(&client, room()).await;
        Mock::given(method("GET"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/members$"))
            .respond_with(
                ResponseTemplate::new(400)
                    .set_body_json(json!({ "errcode": "M_UNKNOWN", "error": "Try later" })),
            )
            .up_to_n_times(1)
            .with_priority(1)
            .expect(1)
            .mount(server.server())
            .await;
        server.mock_get_members().ok(Vec::new()).expect(1).mount().await;

        let mut reload = MemberListReload::default();
        reload.reload_if_missing(&sdk_room);
        // While it waits to retry, the observer starts no second reload.
        reload.reload_if_missing(&sdk_room);
        reload_finished(&reload).await;
        assert!(sdk_room.are_members_synced());
    }

    /// The retry schedule: armed once at start, backing off while look-ups
    /// keep failing, and quiet once everybody is known — never due in a
    /// loop.
    #[test]
    fn member_look_ups_back_off_and_go_quiet() {
        let bob = BTreeSet::from([bob_id()]);
        let mut look_ups = MemberLookups::new();
        assert!(look_ups.retry_delay().is_some(), "armed for one round after start");

        // A newly unknown member is due at once, the armed retry is not.
        assert_eq!(look_ups.due(&bob), bob);
        look_ups.record(&bob, bob.clone());
        assert!(look_ups.due(&bob).is_empty(), "failed, and the retry is not due yet");

        // The retry comes due: consumed, failed again, rescheduled further.
        look_ups.next_retry = Some(std::time::Instant::now());
        assert_eq!(look_ups.due(&bob), bob);
        assert_eq!(look_ups.retry_delay(), None, "consumed");
        look_ups.record(&bob, bob.clone());
        assert_eq!(look_ups.delay, MEMBER_LOOKUP_RETRY_MIN);
        look_ups.next_retry = Some(std::time::Instant::now());
        look_ups.due(&bob);
        look_ups.record(&bob, bob.clone());
        assert_eq!(look_ups.delay, MEMBER_LOOKUP_RETRY_MIN * 2, "backing off");

        // Known now: nothing pending.
        look_ups.next_retry = Some(std::time::Instant::now());
        look_ups.due(&bob);
        look_ups.record(&bob, BTreeSet::new());
        assert_eq!(look_ups.retry_delay(), None);
        assert!(look_ups.due(&BTreeSet::new()).is_empty());
    }

    /// Reading the call with a member whose room membership cannot be told
    /// fails rather than answer without them: a caller deciding whether the
    /// call is empty must not read "only me" for a live call.
    #[async_test]
    async fn test_memberships_fail_while_a_call_member_cannot_be_told() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let sdk_room = server.sync_joined_room(&client, room()).await;
        let session = sdk_room.matrix_rtc_session().unwrap();

        let f = EventFactory::new();
        let bob = bob_membership(&f, event_id!("$bob-1"));
        server.sync_room(&client, JoinedRoomBuilder::new(room()).add_state_event(bob)).await;

        let failing = bob_lookup()
            .respond_with(ResponseTemplate::new(500))
            .mount_as_scoped(server.server())
            .await;
        assert!(matches!(session.memberships().await, Err(Error::UnknownCallMembers(1))));
        drop(failing);

        bob_lookup()
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "membership": "join" })))
            .mount(server.server())
            .await;
        let memberships = session.memberships().await.unwrap();
        assert!(memberships.iter().any(|m| m.user_id == bob_id()), "looked up: joined");
    }

    /// A user the room has no member event for at all was never in it: the
    /// look-up answers `M_NOT_FOUND`, and they are out of the call.
    #[async_test]
    async fn test_a_call_member_the_room_never_had_is_not_in_the_call() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let sdk_room = server.sync_joined_room(&client, room()).await;
        let session = sdk_room.matrix_rtc_session().unwrap();

        let f = EventFactory::new();
        let bob = bob_membership(&f, event_id!("$bob-1"));
        server.sync_room(&client, JoinedRoomBuilder::new(room()).add_state_event(bob)).await;
        bob_lookup()
            .respond_with(ResponseTemplate::new(404).set_body_json(json!({
                "errcode": "M_NOT_FOUND",
                "error": "Event not found."
            })))
            .mount(server.server())
            .await;

        let memberships = session.memberships().await.unwrap();
        assert!(memberships.iter().all(|m| m.user_id != bob_id()));
    }

    /// A member list requested before a kick and answered after the kick
    /// synced describes the room before the kick. It must not bring the
    /// kicked user back into the call, nor give them the key.
    #[async_test]
    async fn test_a_member_list_older_than_a_kick_does_not_bring_the_member_back() {
        let server = MatrixMockServer::new().await;
        let _delayed = mock_delayed_leave(&server, "delay-1").await;
        let (client, sdk_room, session) = joined_session(&server).await;

        let f = EventFactory::new();
        let bob = bob_membership(&f, event_id!("$bob-1"));
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room()).add_state_event(bob).add_state_event(bob_joined(&f)),
            )
            .await;
        session.synchronise_memberships().await.unwrap();
        assert_eq!(known(&session).len(), 1, "bob is in the call");

        // The member list, answered slowly, with bob still joined.
        Mock::given(method("GET"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/members$"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({ "chunk": [f.room(room()).member(bob_id()).into_raw::<ruma::events::room::member::RoomMemberEvent>()] }))
                    .set_delay(Duration::from_millis(500)),
            )
            .mount(server.server())
            .await;
        let loading = {
            let sdk_room = sdk_room.clone();
            spawn(async move { sdk_room.sync_members().await })
        };
        tokio::time::sleep(Duration::from_millis(100)).await;

        let mut updates = session.subscribe();
        let kick = EventFactory::new()
            .sender(owned_user_id!("@moderator:localhost"))
            .member(bob_id())
            .kicked(bob_id());
        server.sync_room(&client, JoinedRoomBuilder::new(room()).add_state_event(kick)).await;
        loading.await.unwrap().unwrap();

        let rotated_to = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let MatrixRtcUpdate::OwnEncryptionKeyChanged { key } =
                    updates.recv().await.expect("the session is alive")
                {
                    break key.index;
                }
            }
        })
        .await
        .expect("the kick rotates the key");
        assert_eq!(rotated_to, 1);

        let bob = sdk_room.get_member_no_sync(&bob_id()).await.unwrap().expect("bob is known");
        assert_eq!(
            *bob.membership(),
            MembershipState::Leave,
            "the stale list did not undo the kick"
        );
        session.synchronise_memberships().await.unwrap();
        assert!(known(&session).is_empty(), "bob is not back in the call");
        assert!(!unshared(&session).contains("@bob:localhost:BOB"), "nor owed the key");
    }

    /// The ring index is the u8 the wire carries: a rotation off 255 wraps
    /// to 0 rather than failing or sticking.
    #[async_test]
    async fn test_a_rotation_off_the_last_ring_index_wraps_to_zero() {
        let server = MatrixMockServer::new().await;
        let _delayed = mock_delayed_leave(&server, "delay-1").await;
        let (client, _room, session) = joined_session(&server).await;

        let f = EventFactory::new();
        let bob = bob_membership(&f, event_id!("$bob-1"));
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room()).add_state_event(bob).add_state_event(bob_joined(&f)),
            )
            .await;
        session.synchronise_memberships().await.unwrap();
        {
            let mut state = session.inner.state.lock().await;
            let SessionState::Joined(joined) = &mut *state else { panic!("expected to be joined") };
            joined.own_key = Some(RtcEncryptionKey::generate(u8::MAX));
        }

        let mut updates = session.subscribe();
        let bob_left = f
            .call_membership_left_state(owned_user_id!("@bob:localhost"), "BOB".to_owned())
            .state_key(membership_state_key(
                &owned_user_id!("@bob:localhost"),
                ruma::device_id!("BOB"),
            ))
            .event_id(event_id!("$bob-left"));
        server.sync_room(&client, JoinedRoomBuilder::new(room()).add_state_event(bob_left)).await;
        session.synchronise_memberships().await.unwrap();

        let mut rotated_to = None;
        while let Ok(update) = updates.try_recv() {
            if let MatrixRtcUpdate::OwnEncryptionKeyChanged { key } = update {
                rotated_to = Some(key.index);
            }
        }
        assert_eq!(rotated_to, Some(0), "index 255 rotates to 0, the u8 wrap the wire allows");
    }

    /// On a device whose clock runs more than four hours ahead, our own
    /// membership, which starts at the server's time, is past its lifetime
    /// by this device's clock the moment it syncs back. It is still ours and
    /// still in the room: it is seen, and nothing republishes it.
    #[async_test]
    async fn test_our_own_membership_counts_whatever_this_devices_clock_says() {
        let server = MatrixMockServer::new().await;
        // Mounted before the generic state-send mock `joined_session` mounts.
        let _delayed = Mock::given(method("PUT"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/state/.*/.*"))
            .and(query_param("org.matrix.msc4140.delay", "10000"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({ "delay_id": "delay-1" })),
            )
            .mount_as_scoped(server.server())
            .await;
        let (client, _room, session) = joined_session(&server).await;

        let five_hours_ago = MilliSecondsSinceUnixEpoch(ruma::UInt::new_saturating(
            u64::from(MilliSecondsSinceUnixEpoch::now().get()) - 5 * 3_600_000,
        ));
        let ours = EventFactory::new()
            .call_membership_state(
                client.user_id().unwrap().to_owned(),
                client.device_id().unwrap().to_string(),
            )
            .set_livekit_focus(Some(room().to_string()), None, None, Some(SERVICE_URL.to_owned()))
            .state_key(membership_state_key(client.user_id().unwrap(), client.device_id().unwrap()))
            .event_id(event_id!("$ours"))
            .server_ts(five_hours_ago);
        server.sync_room(&client, JoinedRoomBuilder::new(room()).add_state_event(ours)).await;

        // Past the echo's grace, a membership not seen is a wiped one.
        {
            let mut state = session.inner.state.lock().await;
            let SessionState::Joined(joined) = &mut *state else { panic!("expected to be joined") };
            joined.joined_at = std::time::Instant::now() - 2 * SELF_HEAL_ECHO_GRACE;
        }
        for _ in 0..3 {
            session.synchronise_memberships().await.unwrap();
        }

        let state = session.inner.state.lock().await;
        let SessionState::Joined(joined) = &*state else { panic!("expected to be joined") };
        assert!(joined.own_membership_seen, "our membership is in the room");
        assert!(joined.republish.is_none(), "nothing republishes it");
    }

    /// Our own membership vanished (a delayed leave the server fired on a
    /// missed heartbeat): it is re-published under a NEW `created_ts`, the
    /// stale delayed leave is cancelled, and a fresh one is staged — the old
    /// one would otherwise fire again and wipe the re-publish too.
    #[async_test]
    async fn test_a_wiped_membership_is_republished_with_a_fresh_delayed_leave() {
        let server = MatrixMockServer::new().await;
        // Mocks are matched in mount order, so the staging mock must be up
        // before the generic state-send mock `joined_session` mounts. One
        // mock answers both stagings: `delay-1` for the join, `delay-2` for
        // the re-publish.
        let stagings = std::sync::atomic::AtomicUsize::new(0);
        let _delayed = Mock::given(method("PUT"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/state/.*/.*"))
            .and(query_param("org.matrix.msc4140.delay", "10000"))
            .respond_with(move |_: &wiremock::Request| {
                let n = stagings.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                ResponseTemplate::new(200)
                    .set_body_json(json!({ "delay_id": format!("delay-{}", n + 1) }))
            })
            .mount_as_scoped(server.server())
            .await;
        let _cancel_any = Mock::given(method("POST"))
            .and(path_regex(r"^/_matrix/client/unstable/org.matrix.msc4140/delayed_events/delay-"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .mount_as_scoped(server.server())
            .await;
        let (client, _room, session) = joined_session(&server).await;
        // The mock server stores no state, so our own membership is absent
        // from the very first reconciliation — which no longer republishes
        // (the echo has not synced; audit 2026-09-05). Sync the echo so the
        // membership counts as seen; the scenario under test is the wipe.
        {
            let state = session.inner.state.lock().await;
            let SessionState::Joined(joined) = &*state else { panic!("expected to be joined") };
            assert!(joined.republish.is_none(), "a fresh join must not self-heal before its echo");
        }
        let f = EventFactory::new();
        let ours = f
            .call_membership_state(
                client.user_id().unwrap().to_owned(),
                client.device_id().unwrap().to_string(),
            )
            .set_livekit_focus(Some(room().to_string()), None, None, Some(SERVICE_URL.to_owned()))
            .state_key(membership_state_key(client.user_id().unwrap(), client.device_id().unwrap()))
            .event_id(event_id!("$ours"));
        server.sync_room(&client, JoinedRoomBuilder::new(room()).add_state_event(ours)).await;
        session.synchronise_memberships().await.unwrap();
        let (join_created_ts, delay_id_before) = {
            let state = session.inner.state.lock().await;
            match &*state {
                SessionState::Joined(joined) => {
                    (joined.membership_created_ts, joined.delay_id.clone())
                }
                _ => panic!("expected to be joined"),
            }
        };
        let delay_id_before = delay_id_before.expect("a delayed leave is staged after join");
        let cancels_of = |requests: &[wiremock::Request], delay_id: &str| {
            requests
                .iter()
                .filter(|r| {
                    r.method == wiremock::http::Method::POST
                        && r.url.path().ends_with(&format!("/delayed_events/{delay_id}"))
                        && String::from_utf8_lossy(&r.body).contains("cancel")
                })
                .count()
        };
        let cancels_before = cancels_of(
            &server.server().received_requests().await.unwrap_or_default(),
            &delay_id_before,
        );

        // Our own membership is absent from the roster the server now holds.
        let ours_left = f
            .call_membership_left_state(
                client.user_id().unwrap().to_owned(),
                client.device_id().unwrap().to_string(),
            )
            .state_key(membership_state_key(client.user_id().unwrap(), client.device_id().unwrap()))
            .event_id(event_id!("$ours-left"));
        server.sync_room(&client, JoinedRoomBuilder::new(room()).add_state_event(ours_left)).await;
        tokio::time::sleep(Duration::from_millis(5)).await;
        session.synchronise_memberships().await.unwrap();

        // The re-publish runs on its own task; wait for it to settle.
        let republish = {
            let mut state = session.inner.state.lock().await;
            match &mut *state {
                SessionState::Joined(joined) => joined.republish.take(),
                _ => panic!("expected to be joined"),
            }
        };
        republish.expect("a re-publish was spawned").await.unwrap();

        let state = session.inner.state.lock().await;
        let SessionState::Joined(joined) = &*state else { panic!("expected to be joined") };
        assert!(
            joined.membership_created_ts > join_created_ts,
            "the re-publish stamps a later created_ts and remembers it"
        );
        let delay_id_after = joined.delay_id.clone().expect("a fresh delayed leave is staged");
        assert_ne!(delay_id_after, delay_id_before, "the re-publish staged a NEW delayed leave");
        drop(state);
        let cancels_after = cancels_of(
            &server.server().received_requests().await.unwrap_or_default(),
            &delay_id_before,
        );
        assert_eq!(cancels_after, cancels_before + 1, "the stale delayed leave was cancelled");
    }
    /// The first key round runs after the ring: by then the others' phones
    /// rang. A round that fails as a whole (here: one-time keys can't be
    /// claimed) must not fail the join after that, and the peers it missed
    /// stay owed, so the owed-key retry tries again in a quiet room.
    #[async_test]
    async fn test_a_failed_first_key_round_keeps_the_join_and_leaves_the_peers_owed() {
        let server = MatrixMockServer::new().await;
        server.mock_crypto_endpoints_preset().await;
        let alice = server
            .client_builder_for_crypto_end_to_end(
                ruma::user_id!("@alice:localhost"),
                ruma::device_id!("ALICE"),
            )
            .build()
            .await;
        let bob = server
            .client_builder_for_crypto_end_to_end(
                ruma::user_id!("@bob:localhost"),
                ruma::device_id!("BOB"),
            )
            .build()
            .await;
        server.exchange_e2ee_identities(&alice, &bob).await;

        // These clients carry their own access tokens, which the prebuilt
        // endpoint mocks don't accept: plain matchers instead.
        mock_transports(&server).await;
        let _delayed = mock_delayed_leave(&server, "delay-1").await;
        Mock::given(method("GET"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/state/m.room.encryption/?$"))
            .respond_with(ResponseTemplate::new(404).set_body_json(json!({
                "errcode": "M_NOT_FOUND",
                "error": "no encryption",
            })))
            .mount(server.server())
            .await;
        Mock::given(method("PUT"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/state/.*/.*"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({ "event_id": "$membership" })),
            )
            .mount(server.server())
            .await;
        Mock::given(method("PUT"))
            .and(path_regex(r"^/_matrix/client/v3/sendToDevice/.*"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .mount(server.server())
            .await;
        Mock::given(method("POST"))
            .and(path_regex(r"^/_matrix/client/.*/keys/claim"))
            .respond_with(ResponseTemplate::new(400).set_body_json(json!({
                "errcode": "M_UNKNOWN",
                "error": "no",
            })))
            .with_priority(1)
            .up_to_n_times(1)
            .mount(server.server())
            .await;

        let f = EventFactory::new();
        let room = server
            .sync_room(
                &alice,
                JoinedRoomBuilder::new(room())
                    .add_state_event(bob_membership(&f, event_id!("$bob-1")))
                    .add_state_event(bob_joined(&f)),
            )
            .await;

        let session = room.matrix_rtc_session().unwrap();
        session.join(JoinConfiguration::default()).await.unwrap();

        assert!(session.is_joined().await);
        assert!(unshared(&session).contains("@bob:localhost:BOB"), "bob is owed the key");

        // The retry, with claiming working again, reaches him.
        session.synchronise_memberships().await.unwrap();
        assert!(unshared(&session).is_empty(), "the retry reached bob");
    }

    /// A hang-up while the first key round is out (here: claiming Bob's
    /// one-time key is slow) stops the round: no key goes out for a call we
    /// are no longer in.
    #[async_test]
    async fn test_a_leave_during_the_first_key_round_sends_nothing_after_it() {
        let server = MatrixMockServer::new().await;
        server.mock_crypto_endpoints_preset().await;
        let alice = server
            .client_builder_for_crypto_end_to_end(
                ruma::user_id!("@alice:localhost"),
                ruma::device_id!("ALICE"),
            )
            .build()
            .await;
        let bob = server
            .client_builder_for_crypto_end_to_end(
                ruma::user_id!("@bob:localhost"),
                ruma::device_id!("BOB"),
            )
            .build()
            .await;
        server.exchange_e2ee_identities(&alice, &bob).await;

        mock_transports(&server).await;
        let _delayed = mock_delayed_leave(&server, "delay-1").await;
        Mock::given(method("POST"))
            .and(path_regex(r"^/_matrix/client/unstable/org.matrix.msc4140/delayed_events/"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .mount(server.server())
            .await;
        Mock::given(method("GET"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/state/m.room.encryption/?$"))
            .respond_with(ResponseTemplate::new(404).set_body_json(json!({
                "errcode": "M_NOT_FOUND",
                "error": "no encryption",
            })))
            .mount(server.server())
            .await;
        Mock::given(method("PUT"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/state/.*/.*"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({ "event_id": "$membership" })),
            )
            .mount(server.server())
            .await;
        Mock::given(method("PUT"))
            .and(path_regex(r"^/_matrix/client/v3/sendToDevice/.*"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .mount(server.server())
            .await;
        // Bob's one-time key, taken from the preset now and handed out by a
        // claim that answers only after the hang-up: with it, the round
        // would go on to send him the key.
        let bob_key = {
            use ruma::api::client::keys::claim_keys;
            let request = claim_keys::v3::Request::new(BTreeMap::from([(
                ruma::user_id!("@bob:localhost").to_owned(),
                BTreeMap::from([(
                    ruma::device_id!("BOB").to_owned(),
                    ruma::OneTimeKeyAlgorithm::SignedCurve25519,
                )]),
            )]));
            alice.send(request).await.unwrap().one_time_keys
        };
        assert!(!bob_key.is_empty(), "the preset holds a one-time key for bob");
        Mock::given(method("POST"))
            .and(path_regex(r"^/_matrix/client/.*/keys/claim"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_delay(Duration::from_millis(800))
                    .set_body_json(json!({ "one_time_keys": bob_key, "failures": {} })),
            )
            .with_priority(1)
            .mount(server.server())
            .await;

        let f = EventFactory::new();
        let room = server
            .sync_room(
                &alice,
                JoinedRoomBuilder::new(room())
                    .add_state_event(bob_membership(&f, event_id!("$bob-1")))
                    .add_state_event(bob_joined(&f)),
            )
            .await;

        let bounds = JoinBounds { first_round: Duration::from_millis(200), ..Default::default() };
        let session = room.matrix_rtc_session().unwrap().with_join_bounds(bounds);
        session.join(JoinConfiguration::default()).await.unwrap();
        session.leave().await.unwrap();
        let requests_at_leave = server.server().received_requests().await.unwrap().len();

        // Past the claim's answer and whatever the round would send next.
        matrix_sdk_common::sleep::sleep(Duration::from_millis(1500)).await;
        let requests = server.server().received_requests().await.unwrap();
        let claims = requests[..requests_at_leave]
            .iter()
            .filter(|request| request.url.path().ends_with("/keys/claim"))
            .count();
        assert_eq!(claims, 2, "ours above, and the round's: out when the call was left");
        let after: Vec<String> = requests[requests_at_leave..]
            .iter()
            .map(|request| format!("{} {}", request.method, request.url.path()))
            .collect();
        assert!(after.is_empty(), "sent after the leave: {after:?}");
    }
}

#[cfg(all(test, not(target_family = "wasm")))]
mod language_tests {
    //! Brief 0085 (ADR-0094 A.1): the participant's language in the
    //! membership — published at join, changed mid-call without disturbing
    //! anything else the membership carries, and read for every member.

    use matrix_sdk_test::{JoinedRoomBuilder, async_test, event_factory::EventFactory};
    use ruma::{event_id, events::AnySyncStateEvent, owned_user_id, room_id};
    use serde_json::{Value as JsonValue, json};
    use wiremock::{
        Mock, ResponseTemplate,
        matchers::{method, path_regex, query_param},
    };

    use super::*;
    use crate::{
        matrixrtc::membership::MEMBERSHIP_LANGUAGE_FIELD, test_utils::mocks::MatrixMockServer,
    };

    const SERVICE_URL: &str = "https://rtc.example.org/livekit/jwt";

    fn room() -> &'static ruma::RoomId {
        room_id!("!room:localhost")
    }

    async fn mock_transports(server: &MatrixMockServer) {
        Mock::given(method("GET"))
            .and(path_regex(r"^/_matrix/client/unstable/org.matrix.msc4143/rtc/transports"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "rtc_transports": [{ "type": "livekit", "livekit_service_url": SERVICE_URL }]
            })))
            .mount(server.server())
            .await;
    }

    /// Every delayed leave staged during the test, counted. Mounted before
    /// the generic state mock, which would otherwise answer the staging too.
    async fn mock_delayed_leaves(server: &MatrixMockServer) -> wiremock::MockGuard {
        let stagings = std::sync::atomic::AtomicUsize::new(0);
        Mock::given(method("PUT"))
            .and(path_regex(r"^/_matrix/client/v3/rooms/.*/state/.*/.*"))
            .and(query_param("org.matrix.msc4140.delay", "10000"))
            .respond_with(move |_: &wiremock::Request| {
                let n = stagings.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                ResponseTemplate::new(200)
                    .set_body_json(json!({ "delay_id": format!("delay-{}", n + 1) }))
            })
            .mount_as_scoped(server.server())
            .await
    }

    async fn joined_with(
        server: &MatrixMockServer,
        configuration: JoinConfiguration,
    ) -> (crate::Client, MatrixRtcSession) {
        let client = server.client_builder().build().await;
        mock_transports(server).await;
        let room = server.sync_joined_room(&client, room()).await;
        server.mock_room_send_state().ok(event_id!("$membership")).mount().await;
        let session = room.matrix_rtc_session().unwrap();
        session.join(configuration).await.unwrap();
        (client, session)
    }

    /// The bodies of every membership PUT (not a delayed-leave staging), in
    /// the order the server received them.
    async fn published_memberships(server: &MatrixMockServer) -> Vec<JsonValue> {
        server
            .server()
            .received_requests()
            .await
            .unwrap_or_default()
            .into_iter()
            .filter(|request| {
                request.method == wiremock::http::Method::PUT
                    && request.url.path().contains("/state/org.matrix.msc3401.call.member/")
                    && !request.url.query().unwrap_or_default().contains("msc4140.delay")
            })
            .map(|request| serde_json::from_slice(&request.body).unwrap())
            .collect()
    }

    fn delay_id(session: &MatrixRtcSession) -> Option<String> {
        let state = session.inner.state.try_lock().expect("state is not held across awaits");
        match &*state {
            SessionState::Joined(joined) => joined.delay_id.clone(),
            _ => panic!("expected to be joined"),
        }
    }

    fn created_ts(session: &MatrixRtcSession) -> MilliSecondsSinceUnixEpoch {
        let state = session.inner.state.try_lock().expect("state is not held across awaits");
        match &*state {
            SessionState::Joined(joined) => joined.membership_created_ts,
            _ => panic!("expected to be joined"),
        }
    }

    /// A membership event exactly as a client would put it on the wire, so
    /// the extension key survives (the event factory builds ruma's typed
    /// content, which has no place for it).
    fn raw_membership(
        sender: &str,
        state_key: &str,
        device_id: &str,
        event_id: &str,
        language: Option<&str>,
    ) -> Raw<AnySyncStateEvent> {
        let mut content = json!({
            "application": "m.call",
            "call_id": "",
            "scope": "m.room",
            "device_id": device_id,
            "membershipID": format!("{sender}:{device_id}"),
            "expires": 14_400_000,
            "created_ts": MilliSecondsSinceUnixEpoch::now(),
            "focus_active": { "type": "livekit", "focus_selection": "oldest_membership" },
            "foci_preferred": [{
                "type": "livekit",
                "livekit_service_url": SERVICE_URL,
                "livekit_alias": room().as_str(),
            }],
        });
        if let Some(language) = language {
            content[MEMBERSHIP_LANGUAGE_FIELD] = json!(language);
        }
        Raw::new(&json!({
            "type": CALL_MEMBER_EVENT_TYPE,
            "state_key": state_key,
            "sender": sender,
            "event_id": event_id,
            "origin_server_ts": MilliSecondsSinceUnixEpoch::now(),
            "content": content,
        }))
        .unwrap()
        .cast_unchecked()
    }

    /// A membership of `sender`'s whose `created_ts`, `origin_server_ts` and
    /// `expires` are as given, in milliseconds.
    fn timed_membership(
        sender: &str,
        device_id: &str,
        event_id: &str,
        created_ts: u64,
        origin_server_ts: u64,
        expires: u64,
    ) -> Raw<AnySyncStateEvent> {
        Raw::new(&json!({
            "type": CALL_MEMBER_EVENT_TYPE,
            "state_key": format!("_{sender}_{device_id}_m.call"),
            "sender": sender,
            "event_id": event_id,
            "origin_server_ts": origin_server_ts,
            "content": {
                "application": "m.call",
                "call_id": "",
                "scope": "m.room",
                "device_id": device_id,
                "membershipID": format!("{sender}:{device_id}"),
                "expires": expires,
                "created_ts": created_ts,
                "focus_active": { "type": "livekit", "focus_selection": "oldest_membership" },
                "foci_preferred": [],
            },
        }))
        .unwrap()
        .cast_unchecked()
    }

    /// A peer's membership starts no later than the server took it and
    /// counts for four hours at most: Bob's phone runs seven minutes fast
    /// and he is in the call; Carol's membership claims ten years and was
    /// taken five hours ago, and she is not.
    #[async_test]
    async fn test_memberships_start_on_the_server_and_end_after_four_hours() {
        const MINUTE: u64 = 60_000;
        const HOUR: u64 = 60 * MINUTE;
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let sdk_room = server.sync_joined_room(&client, room()).await;
        let session = sdk_room.matrix_rtc_session().unwrap();

        let now: u64 = MilliSecondsSinceUnixEpoch::now().get().into();
        let f = EventFactory::new();
        let bob =
            timed_membership("@bob:localhost", "BOB", "$bob-1", now + 7 * MINUTE, now, 4 * HOUR);
        let carol = timed_membership(
            "@carol:localhost",
            "CAROL",
            "$carol-1",
            now - 5 * HOUR,
            now - 5 * HOUR,
            10 * 365 * 24 * HOUR,
        );
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room())
                    .add_state_event(bob)
                    .add_state_event(carol)
                    .add_state_event(f.member(owned_user_id!("@bob:localhost")))
                    .add_state_event(f.member(owned_user_id!("@carol:localhost"))),
            )
            .await;

        let memberships = session.memberships().await.unwrap();
        let users: Vec<_> = memberships.iter().map(|m| m.user_id.as_str()).collect();
        assert_eq!(users, ["@bob:localhost"]);
        assert_eq!(u64::from(memberships[0].created_ts.get()), now, "Bob starts on the server");
    }

    #[async_test]
    async fn test_join_publishes_the_configured_language() {
        let server = MatrixMockServer::new().await;
        let _delayed = mock_delayed_leaves(&server).await;

        let (_client, _session) = joined_with(
            &server,
            JoinConfiguration { language: Some("pt-BR".to_owned()), ..Default::default() },
        )
        .await;

        let published = published_memberships(&server).await;
        assert_eq!(published.len(), 1);
        assert_eq!(published[0][MEMBERSHIP_LANGUAGE_FIELD], json!("pt-BR"));
    }

    #[async_test]
    async fn test_join_without_a_language_publishes_no_key() {
        let server = MatrixMockServer::new().await;
        let _delayed = mock_delayed_leaves(&server).await;

        // An empty language is no language, not `""` on the wire, and so is
        // a string no reader takes as one.
        assert_eq!(normalise_language(Some("uk UA".to_owned())), None);
        let (_client, _session) = joined_with(
            &server,
            JoinConfiguration { language: Some(String::new()), ..Default::default() },
        )
        .await;

        let published = published_memberships(&server).await;
        assert!(published[0].get(MEMBERSHIP_LANGUAGE_FIELD).is_none());
    }

    /// The change re-publishes the SAME membership with only the language
    /// moved: expiry, focus, device, intent and the cached `created_ts`
    /// anchor are untouched (a fresh anchor would move the expiry window),
    /// and the staged delayed leave is neither replaced nor restaged.
    #[async_test]
    async fn test_a_language_change_republishes_everything_else_unchanged() {
        let server = MatrixMockServer::new().await;
        let _delayed = mock_delayed_leaves(&server).await;
        let (_client, session) = joined_with(
            &server,
            JoinConfiguration {
                call_intent: Some(RtcCallIntent::Video),
                language: Some("uk".to_owned()),
                ..Default::default()
            },
        )
        .await;
        let delay_id_before = delay_id(&session).expect("a delayed leave is staged after join");
        let anchor = created_ts(&session);

        session.update_language(Some("zh-Hans".to_owned())).await.unwrap();

        let published = published_memberships(&server).await;
        assert_eq!(published.len(), 2, "one join, one language change");
        let (joined, changed) = (&published[0], &published[1]);
        assert_eq!(changed[MEMBERSHIP_LANGUAGE_FIELD], json!("zh-Hans"));
        assert_eq!(changed["created_ts"], json!(anchor), "the anchor is the cached one");
        let without = |content: &JsonValue| {
            let mut content = content.clone();
            let object = content.as_object_mut().unwrap();
            object.remove(MEMBERSHIP_LANGUAGE_FIELD);
            // The join publishes no `created_ts` (peers fall back to the
            // event's timestamp); every re-publish names the cached anchor,
            // exactly as an intent change always has.
            object.remove("created_ts");
            content
        };
        assert_eq!(without(changed), without(joined), "nothing else moved");
        assert_eq!(changed["m.call.intent"], json!("video"));

        assert_eq!(created_ts(&session), anchor, "the cached anchor is unchanged");
        assert_eq!(delay_id(&session), Some(delay_id_before), "the delayed leave is kept");
        let stagings = server
            .server()
            .received_requests()
            .await
            .unwrap_or_default()
            .iter()
            .filter(|request| request.url.query().unwrap_or_default().contains("msc4140.delay"))
            .count();
        assert_eq!(stagings, 1, "no second delayed leave was staged");
    }

    #[async_test]
    async fn test_the_same_language_again_sends_nothing() {
        let server = MatrixMockServer::new().await;
        let _delayed = mock_delayed_leaves(&server).await;
        let (_client, session) = joined_with(
            &server,
            JoinConfiguration { language: Some("uk".to_owned()), ..Default::default() },
        )
        .await;

        session.update_language(Some("uk".to_owned())).await.unwrap();

        assert_eq!(published_memberships(&server).await.len(), 1, "only the join");
    }

    #[async_test]
    async fn test_clearing_the_language_removes_the_key() {
        let server = MatrixMockServer::new().await;
        let _delayed = mock_delayed_leaves(&server).await;
        let (_client, session) = joined_with(
            &server,
            JoinConfiguration { language: Some("uk".to_owned()), ..Default::default() },
        )
        .await;

        session.update_language(None).await.unwrap();

        let published = published_memberships(&server).await;
        assert_eq!(published.len(), 2);
        assert!(published[1].get(MEMBERSHIP_LANGUAGE_FIELD).is_none());
    }

    #[async_test]
    async fn test_a_language_change_needs_a_joined_session() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let room = server.sync_joined_room(&client, room()).await;
        let session = room.matrix_rtc_session().unwrap();

        let result = session.update_language(Some("uk".to_owned())).await;

        assert!(matches!(result, Err(Error::NotJoined)));
    }

    /// The other publishers keep the language: an intent change after a
    /// language change, and the self-heal that re-asserts a wiped
    /// membership. A publisher that rebuilt the content from its own copy
    /// would silently drop the person's language mid-call.
    #[async_test]
    async fn test_other_republishes_keep_the_language() {
        let server = MatrixMockServer::new().await;
        let _delayed = mock_delayed_leaves(&server).await;
        let _cancel_any = Mock::given(method("POST"))
            .and(path_regex(r"^/_matrix/client/unstable/org.matrix.msc4140/delayed_events/delay-"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .mount_as_scoped(server.server())
            .await;
        let (_client, session) = joined_with(
            &server,
            JoinConfiguration {
                call_intent: Some(RtcCallIntent::Audio),
                language: Some("uk".to_owned()),
                ..Default::default()
            },
        )
        .await;

        session.update_language(Some("en".to_owned())).await.unwrap();
        session.update_call_intent(RtcCallIntent::Video).await.unwrap();
        session.republish_membership().await;
        let (transport, participant) = {
            let state = session.inner.state.lock().await;
            let SessionState::Joined(joined) = &*state else { panic!("expected to be joined") };
            (joined.transport.clone(), joined.participant.clone())
        };
        session
            .refresh_membership_once(
                &transport,
                DEFAULT_MEMBERSHIP_EXPIRY,
                MilliSecondsSinceUnixEpoch::now(),
                &participant,
            )
            .await
            .unwrap();

        let published = published_memberships(&server).await;
        assert_eq!(published.len(), 5, "join, language, intent, self-heal, refresh");
        for (n, content) in published.iter().enumerate().skip(1) {
            assert_eq!(content[MEMBERSHIP_LANGUAGE_FIELD], json!("en"), "publish #{n}");
        }
        for (n, content) in published.iter().enumerate().skip(2) {
            assert_eq!(content["m.call.intent"], json!("video"), "publish #{n}");
        }
    }

    /// Reading: each member's own language reaches the caller, a membership
    /// forged under somebody else's state key reaches nobody, and a change
    /// of language alone is a `MembershipsChanged` the caller sees live.
    #[async_test]
    async fn test_memberships_carry_each_participants_language() {
        let server = MatrixMockServer::new().await;
        let _delayed = mock_delayed_leaves(&server).await;
        let (client, session) = joined_with(&server, JoinConfiguration::default()).await;
        let mut updates = session.subscribe();

        let bob = raw_membership(
            "@bob:localhost",
            "_@bob:localhost_BOB_m.call",
            "BOB",
            "$bob-1",
            Some("uk"),
        );
        let carol = raw_membership(
            "@carol:localhost",
            "_@carol:localhost_CAROL_m.call",
            "CAROL",
            "$carol-1",
            None,
        );
        let f = EventFactory::new();
        // Mallory writes a membership — and a language — under Dave's key.
        let forged = raw_membership(
            "@mallory:localhost",
            "_@dave:localhost_DAVE_m.call",
            "DAVE",
            "$forged-1",
            Some("en"),
        );
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room())
                    .add_state_event(bob)
                    .add_state_event(carol)
                    .add_state_event(forged)
                    // All three are joined: the forgery alone is what leaves
                    // Mallory's membership out.
                    .add_state_event(f.member(owned_user_id!("@bob:localhost")))
                    .add_state_event(f.member(owned_user_id!("@carol:localhost")))
                    .add_state_event(f.member(owned_user_id!("@mallory:localhost"))),
            )
            .await;

        let languages: Vec<(String, Option<String>)> = session
            .memberships()
            .await
            .unwrap()
            .into_iter()
            .map(|membership| (membership.user_id.to_string(), membership.language))
            .collect();
        assert_eq!(
            languages,
            vec![
                ("@bob:localhost".to_owned(), Some("uk".to_owned())),
                ("@carol:localhost".to_owned(), None),
            ],
            "the forged membership is not a participant, so it has no language either"
        );

        // Bob changes language: a new event, same device, nothing else.
        let bob_changed = raw_membership(
            "@bob:localhost",
            "_@bob:localhost_BOB_m.call",
            "BOB",
            "$bob-2",
            Some("pt-BR"),
        );
        server
            .sync_room(&client, JoinedRoomBuilder::new(room()).add_state_event(bob_changed))
            .await;
        session.synchronise_memberships().await.unwrap();

        let mut latest = None;
        while let Ok(update) = updates.try_recv() {
            if let MatrixRtcUpdate::MembershipsChanged { memberships } = update {
                latest = Some(memberships);
            }
        }
        let latest = latest.expect("the change was announced");
        let bob = latest
            .iter()
            .find(|membership| membership.user_id == "@bob:localhost")
            .expect("bob is still in the call");
        assert_eq!(bob.language.as_deref(), Some("pt-BR"));
    }
}

#[cfg(test)]
mod key_round_offender_tests {
    use std::collections::BTreeMap;

    use matrix_sdk_base::crypto::{OlmError, SessionRecipientCollectionError};
    use ruma::{device_id, owned_device_id, owned_user_id, user_id};

    use super::*;

    fn collection_error(inner: SessionRecipientCollectionError) -> crate::Error {
        OlmError::SessionRecipientCollectionError(inner).into()
    }

    /// Pre-merge review 2026-09-08, SDK P1: under `ErrorOnVerifiedUserProblem`
    /// one unsigned device of one verified peer failed the whole key round,
    /// so every healthy peer stayed keyless. The offenders are now named…
    #[test]
    fn an_unsigned_device_of_a_verified_user_names_that_device() {
        let error =
            collection_error(SessionRecipientCollectionError::VerifiedUserHasUnsignedDevice(
                BTreeMap::from([(owned_user_id!("@bob:hs"), vec![owned_device_id!("BAD")])]),
            ));
        let problem = verified_user_problem_devices(&error).expect("a verified-user problem");
        assert!(problem.covers(user_id!("@bob:hs"), device_id!("BAD")));
        assert!(
            !problem.covers(user_id!("@bob:hs"), device_id!("GOOD")),
            "bob's signed device stays"
        );
        assert!(
            !problem.covers(user_id!("@carol:hs"), device_id!("BAD")),
            "another user is untouched"
        );
    }

    /// …and a changed identity covers every device of that user.
    #[test]
    fn a_changed_identity_names_every_device_of_that_user() {
        let error =
            collection_error(SessionRecipientCollectionError::VerifiedUserChangedIdentity(vec![
                owned_user_id!("@bob:hs"),
            ]));
        let problem = verified_user_problem_devices(&error).expect("a verified-user problem");
        assert!(problem.covers(user_id!("@bob:hs"), device_id!("ANY")));
        assert!(!problem.covers(user_id!("@carol:hs"), device_id!("ANY")));
    }

    /// Anything else still fails the round as before — the retry is only for
    /// the strict strategy's refusals, never for transport or store errors.
    #[test]
    fn other_errors_are_not_a_verified_user_problem() {
        let error = collection_error(SessionRecipientCollectionError::CrossSigningNotSetup);
        assert!(verified_user_problem_devices(&error).is_none());
        let error: crate::Error =
            crate::Error::UnknownError(Box::new(std::io::Error::other("net")));
        assert!(verified_user_problem_devices(&error).is_none());
    }
}
