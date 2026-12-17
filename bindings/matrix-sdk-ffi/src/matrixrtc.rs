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

//! Bindings for native MatrixRTC sessions.
//!
//! The bindings expose typed snapshots only: no Matrix event, Olm payload or
//! access token crosses this boundary. Media keys do cross it, because the
//! media stack on the other side is the component that has to apply them.

use std::{sync::Arc, time::Duration};

use matrix_sdk::matrixrtc::{
    self, JoinConfiguration as SdkJoinConfiguration, LeaveReason as SdkLeaveReason,
    MatrixRtcUpdate as SdkMatrixRtcUpdate, ReceivedRtcEncryptionKey,
    RtcCallIntent as SdkRtcCallIntent, RtcEncryptionKey, RtcMembership as SdkRtcMembership,
    RtcNotificationType as SdkRtcNotificationType, TransportCredentials as SdkTransportCredentials,
};
use matrix_sdk_base::call_membership_lifetime::MAX_CALL_MEMBERSHIP_LIFETIME;
use matrix_sdk_common::{SendOutsideWasm, SyncOutsideWasm};
use tokio::sync::broadcast::error::RecvError;
use tracing::warn;

use crate::{error::ClientError, room::Room, runtime::get_runtime_handle, task_handle::TaskHandle};

#[matrix_sdk_ffi_macros::export]
impl Room {
    /// Get a handle on our participation in this room's MatrixRTC session.
    ///
    /// The returned session is inert until it is joined, and each call returns
    /// an independent handle, so a caller that keeps one alive per call screen
    /// cannot accidentally share membership state between two calls.
    pub fn matrix_rtc_session(&self) -> Result<Arc<MatrixRtcSession>, ClientError> {
        let inner = self.inner.matrix_rtc_session()?;
        Ok(Arc::new(MatrixRtcSession { inner: Arc::new(inner) }))
    }
}

/// Our participation in the MatrixRTC session of a room.
#[derive(uniffi::Object)]
pub struct MatrixRtcSession {
    pub(crate) inner: Arc<matrixrtc::MatrixRtcSession>,
}

/// How a session should be joined.
#[derive(Clone, Debug, uniffi::Record)]
pub struct MatrixRtcJoinConfiguration {
    /// Lifetime of the published membership, in milliseconds; at most four
    /// hours, as long as any reader counts a membership.
    pub membership_expiry_ms: u64,

    /// Whether media must be end-to-end encrypted.
    pub encrypt_media: bool,

    /// Optional notification sent after publishing the initial membership.
    pub notification_type: Option<MatrixRtcNotificationType>,

    /// Soft indication of whether the call starts as audio or video.
    pub call_intent: Option<MatrixRtcCallIntent>,

    /// The language this participant speaks and wants to hear, published in
    /// the membership verbatim (e.g. `"uk"`, `"zh-Hans"`, `"pt-BR"`; never
    /// case-folded). `None`, or a string that isn't 1 to 35 ASCII letters,
    /// digits and `-`, publishes no language, and a member's reads so too.
    ///
    /// Membership state is not end-to-end encrypted: the homeserver and every
    /// room member can read it.
    #[uniffi(default = None)]
    pub language: Option<String>,
}

impl From<MatrixRtcJoinConfiguration> for SdkJoinConfiguration {
    fn from(value: MatrixRtcJoinConfiguration) -> Self {
        Self {
            membership_expiry: Duration::from_millis(value.membership_expiry_ms)
                .min(MAX_CALL_MEMBERSHIP_LIFETIME),
            encrypt_media: value.encrypt_media,
            notification_type: value.notification_type.map(Into::into),
            call_intent: value.call_intent.map(Into::into),
            language: value.language,
        }
    }
}

/// How an outgoing call should notify room members.
#[derive(Clone, Copy, Debug, uniffi::Enum)]
pub enum MatrixRtcNotificationType {
    /// Ring with an audible sound.
    Ring,
    /// Display a visual notification without ringing.
    Notification,
}

impl From<MatrixRtcNotificationType> for SdkRtcNotificationType {
    fn from(value: MatrixRtcNotificationType) -> Self {
        match value {
            MatrixRtcNotificationType::Ring => Self::Ring,
            MatrixRtcNotificationType::Notification => Self::Notification,
        }
    }
}

/// The media intent advertised by an outgoing call notification.
#[derive(Clone, Copy, Debug, uniffi::Enum)]
pub enum MatrixRtcCallIntent {
    /// Start as an audio call.
    Audio,
    /// Start as a video call.
    Video,
}

impl From<MatrixRtcCallIntent> for SdkRtcCallIntent {
    fn from(value: MatrixRtcCallIntent) -> Self {
        match value {
            MatrixRtcCallIntent::Audio => Self::Audio,
            MatrixRtcCallIntent::Video => Self::Video,
        }
    }
}

/// A participant of the session.
#[derive(Clone, Debug, uniffi::Record)]
pub struct MatrixRtcMembership {
    /// The Matrix user the participant belongs to.
    pub user_id: String,

    /// The device the participant publishes from.
    pub device_id: String,

    /// The identity this participant uses on the SFU.
    pub identity: String,

    /// The language this participant published, exactly as published.
    ///
    /// `None` when they published none, or a value that is not a non-empty
    /// string. Any string is passed through unvalidated: the caller decides
    /// whether it names a language it knows. Only ever the participant's own
    /// claim — a membership published under somebody else's state key is not
    /// a participant at all.
    #[uniffi(default = None)]
    pub language: Option<String>,
}

impl From<&SdkRtcMembership> for MatrixRtcMembership {
    fn from(value: &SdkRtcMembership) -> Self {
        Self {
            user_id: value.user_id.to_string(),
            device_id: value.device_id.to_string(),
            identity: value.livekit_identity(),
            language: value.language.clone(),
        }
    }
}

/// Credentials for the SFU carrying the session's media.
#[derive(Clone, Debug, uniffi::Record)]
pub struct MatrixRtcTransportCredentials {
    /// The SFU websocket URL.
    pub url: String,

    /// The SFU access token. Treat as a secret: never log or persist it.
    pub token: String,

    /// The identity the SFU assigns to this connection.
    pub identity: String,
}

impl From<SdkTransportCredentials> for MatrixRtcTransportCredentials {
    fn from(value: SdkTransportCredentials) -> Self {
        Self { url: value.url, token: value.token, identity: value.identity }
    }
}

/// A media key belonging to a participant.
#[derive(Clone, uniffi::Record)]
pub struct MatrixRtcEncryptionKey {
    /// The participant the key applies to.
    pub participant_identity: String,

    /// Position of the key in the participant's key ring.
    pub index: u8,

    /// The raw key material.
    pub key: Vec<u8>,
}

/// Hand-written so the key material cannot reach a log. The SDK-side
/// `RtcEncryptionKey` redacts itself the same way; deriving `Debug` here put
/// the raw AES key back into every `MatrixRtcSessionUpdate` dump.
impl std::fmt::Debug for MatrixRtcEncryptionKey {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MatrixRtcEncryptionKey")
            .field("participant_identity", &self.participant_identity)
            .field("index", &self.index)
            .finish_non_exhaustive()
    }
}

impl MatrixRtcEncryptionKey {
    fn own(identity: String, key: &RtcEncryptionKey) -> Self {
        Self { participant_identity: identity, index: key.index, key: key.key.clone() }
    }
}

impl From<&ReceivedRtcEncryptionKey> for MatrixRtcEncryptionKey {
    fn from(value: &ReceivedRtcEncryptionKey) -> Self {
        Self {
            participant_identity: value.participant_identity.clone(),
            index: value.key.index,
            key: value.key.key.clone(),
        }
    }
}

/// Why a session ended.
#[derive(Clone, Copy, Debug, uniffi::Enum)]
pub enum MatrixRtcLeaveReason {
    /// The local user hung up.
    UserHungUp,
    /// The session could not be kept alive.
    Error,
}

impl From<SdkLeaveReason> for MatrixRtcLeaveReason {
    fn from(value: SdkLeaveReason) -> Self {
        match value {
            SdkLeaveReason::UserHungUp => Self::UserHungUp,
            SdkLeaveReason::Error => Self::Error,
        }
    }
}

/// An update emitted by a joined session.
#[derive(Clone, Debug, uniffi::Enum)]
pub enum MatrixRtcSessionUpdate {
    /// The participants of the session changed.
    MembershipsChanged {
        /// Every current participant, including ourselves.
        memberships: Vec<MatrixRtcMembership>,
    },

    /// Outgoing media must be encrypted with this key from now on.
    OwnEncryptionKeyChanged {
        /// The key to publish with.
        key: MatrixRtcEncryptionKey,
    },

    /// A participant shared the key their media is encrypted with.
    EncryptionKeyReceived {
        /// The key and the participant it belongs to.
        key: MatrixRtcEncryptionKey,
    },

    /// The session ended.
    Ended {
        /// Why the session ended.
        reason: MatrixRtcLeaveReason,
    },
}

/// Receives session updates.
#[matrix_sdk_ffi_macros::export(callback_interface)]
pub trait MatrixRtcSessionListener: SyncOutsideWasm + SendOutsideWasm {
    /// Called for every update, in order.
    fn on_update(&self, update: MatrixRtcSessionUpdate);
}

#[matrix_sdk_ffi_macros::export]
impl MatrixRtcSession {
    /// The identity this client uses on the SFU.
    pub fn own_identity(&self) -> String {
        self.inner.own_identity()
    }

    /// Whether we are currently joined.
    pub async fn is_joined(&self) -> bool {
        self.inner.is_joined().await
    }

    /// The `m.rtc.notification` event this join sent, if it rang the room.
    ///
    /// Callers subscribe to MSC4310 decline events for this notification to
    /// learn that the callee refused the call.
    pub async fn rtc_notification_event_id(&self) -> Option<String> {
        self.inner.rtc_notification_event_id().await.map(|event_id| event_id.to_string())
    }

    /// Publish our membership and start driving the session.
    ///
    /// Calling this twice is a no-op, so a retry cannot produce a duplicate
    /// membership.
    ///
    /// The SDK bounds the join itself: a ring's member read at 10 s, the
    /// start of the ring at 20 s from the join's start, the ring request at
    /// 8 s, and the waits for the delayed leave's staging (4 s) and the
    /// first key round (3 s), which carry on in the background. A failed join
    /// answers within 33 s (25 s when it failed before ringing), a
    /// successful one within 35 s. Nothing is published or rung after it
    /// has answered, after a [`Self::leave`] while it joined, or after this
    /// future was cancelled; what it may have published is withdrawn. A
    /// caller that keeps its own bound around this call should only use one
    /// longer than these (40 s), as an outer ceiling.
    ///
    /// When a join cancelled after it joined left its call for this one to
    /// take out, that call's `Ended` arrives while this call runs, before
    /// any update of the new call: don't end the new call on an `Ended`
    /// that arrives during or right after `join()`.
    pub async fn join(
        &self,
        configuration: MatrixRtcJoinConfiguration,
    ) -> Result<(), MatrixRtcJoinError> {
        Ok(self.inner.join(configuration.into()).await?)
    }

    /// Update the media intent advertised by our live membership.
    pub async fn update_call_intent(
        &self,
        call_intent: MatrixRtcCallIntent,
    ) -> Result<(), ClientError> {
        Ok(self.inner.update_call_intent(call_intent.into()).await?)
    }

    /// Update the language advertised by our live membership; `None` (or an
    /// empty string) removes it.
    ///
    /// Re-publishes the membership with everything else unchanged — expiry,
    /// transport, intent, the staged delayed leave — and sends nothing when
    /// the language is already the one published. Fails when not joined;
    /// the initial language goes in [`MatrixRtcJoinConfiguration::language`].
    pub async fn update_language(&self, language: Option<String>) -> Result<(), ClientError> {
        Ok(self.inner.update_language(language).await?)
    }

    /// Withdraw our membership and stop driving the session.
    pub async fn leave(&self) -> Result<(), ClientError> {
        Ok(self.inner.leave().await?)
    }

    /// Get credentials for the SFU carrying this session.
    pub async fn transport_credentials(
        &self,
    ) -> Result<MatrixRtcTransportCredentials, ClientError> {
        Ok(self.inner.transport_credentials().await?.into())
    }

    /// The participants currently published in the room.
    pub async fn memberships(&self) -> Result<Vec<MatrixRtcMembership>, ClientError> {
        Ok(self.inner.memberships().await?.iter().map(Into::into).collect())
    }

    /// Subscribe to session updates.
    ///
    /// The returned handle must be kept alive for as long as updates are
    /// wanted; dropping or cancelling it stops the subscription.
    pub fn subscribe(
        self: Arc<Self>,
        listener: Box<dyn MatrixRtcSessionListener>,
    ) -> Arc<TaskHandle> {
        let mut updates = self.inner.subscribe();
        let own_identity = self.inner.own_identity();
        let session = self.inner.clone();

        Arc::new(TaskHandle::new(get_runtime_handle().spawn(async move {
            loop {
                match updates.recv().await {
                    Ok(update) => {
                        if let Some(update) = convert_update(&own_identity, update) {
                            listener.on_update(update);
                        }
                    }
                    Err(RecvError::Lagged(count)) => {
                        // Dropping updates would desynchronise the media layer
                        // from the protocol state, so make it loud — and put
                        // back the one loss that is silent for the rest of
                        // the call: an `OwnEncryptionKeyChanged` the media
                        // layer never saw leaves us encrypting with a key the
                        // peers no longer hold. Memberships re-emit on their
                        // own with the next room change; the own key does
                        // not (audit 2026-09-05, SDK P3).
                        warn!(count, "The MatrixRTC update listener fell behind");
                        if let Some(key) = session.own_encryption_key().await {
                            listener.on_update(MatrixRtcSessionUpdate::OwnEncryptionKeyChanged {
                                key: MatrixRtcEncryptionKey::own(own_identity.clone(), &key),
                            });
                        }
                    }
                    Err(RecvError::Closed) => break,
                }
            }
        })))
    }
}

fn convert_update(
    own_identity: &str,
    update: SdkMatrixRtcUpdate,
) -> Option<MatrixRtcSessionUpdate> {
    Some(match update {
        SdkMatrixRtcUpdate::MembershipsChanged { memberships } => {
            MatrixRtcSessionUpdate::MembershipsChanged {
                memberships: memberships.iter().map(Into::into).collect(),
            }
        }
        SdkMatrixRtcUpdate::OwnEncryptionKeyChanged { key } => {
            MatrixRtcSessionUpdate::OwnEncryptionKeyChanged {
                key: MatrixRtcEncryptionKey::own(own_identity.to_owned(), &key),
            }
        }
        SdkMatrixRtcUpdate::EncryptionKeyReceived { key } => {
            MatrixRtcSessionUpdate::EncryptionKeyReceived {
                key: MatrixRtcEncryptionKey::from(&key),
            }
        }
        SdkMatrixRtcUpdate::Ended { reason } => {
            MatrixRtcSessionUpdate::Ended { reason: reason.into() }
        }
    })
}

/// Why [`MatrixRtcSession::join`] failed.
#[derive(Debug, thiserror::Error, uniffi::Error)]
pub enum MatrixRtcJoinError {
    /// A ring could not read the room's members to name whom it is for (the
    /// list failed or didn't come within 10 s). Nothing was sent.
    #[error("the room's members could not be read to ring them")]
    MembersUnavailable,

    /// The join didn't start its ring (or, without one, publish its
    /// membership) within 20 s. It rang nobody, and a membership it may
    /// have published is withdrawn.
    #[error("joining the call timed out")]
    TimedOut,

    /// Any other failure, with the same withdrawal. A ring request that
    /// failed or didn't answer within its 8 s is one of these: it may have
    /// rung.
    #[error(transparent)]
    Client { source: ClientError },
}

impl From<matrixrtc::Error> for MatrixRtcJoinError {
    fn from(error: matrixrtc::Error) -> Self {
        match error {
            matrixrtc::Error::MembersUnavailable => Self::MembersUnavailable,
            matrixrtc::Error::JoinTimedOut => Self::TimedOut,
            error => Self::Client { source: error.into() },
        }
    }
}

impl From<matrixrtc::Error> for ClientError {
    fn from(error: matrixrtc::Error) -> Self {
        // The MatrixRTC errors are already redacted: the transport variant
        // carries a status, never request material.
        ClientError::from_err(error)
    }
}

#[cfg(test)]
mod tests {
    use matrix_sdk::matrixrtc;

    use super::MatrixRtcJoinError;

    #[test]
    fn test_join_errors_keep_the_two_bounds_apart() {
        assert!(matches!(
            MatrixRtcJoinError::from(matrixrtc::Error::MembersUnavailable),
            MatrixRtcJoinError::MembersUnavailable
        ));
        assert!(matches!(
            MatrixRtcJoinError::from(matrixrtc::Error::JoinTimedOut),
            MatrixRtcJoinError::TimedOut
        ));
        assert!(matches!(
            MatrixRtcJoinError::from(matrixrtc::Error::RingUnconfirmed),
            MatrixRtcJoinError::Client { .. }
        ));
        assert!(matches!(
            MatrixRtcJoinError::from(matrixrtc::Error::NotJoined),
            MatrixRtcJoinError::Client { .. }
        ));
    }
}
