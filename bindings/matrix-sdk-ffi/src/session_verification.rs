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
// See the License for that specific language governing permissions and
// limitations under the License.

// Modified by the Spiral authors, 2026: starting SAS leaves the flow to the
// request listener, so a glare keeps the other side's flow, a SAS cancelled on
// transition is reported as cancelled, and a late failed send of our losing
// start no longer fails the verification.

use std::{
    pin::pin,
    sync::{Arc, RwLock},
};

use futures_util::{Stream, StreamExt};
use matrix_sdk::{
    Account,
    encryption::{
        Encryption,
        identities::UserIdentity,
        verification::{
            CancelInfo as SdkCancelInfo, SasState, SasVerification, VerificationRequest,
            VerificationRequestState,
        },
    },
    ruma::events::key::verification::VerificationMethod,
};
use matrix_sdk_common::{SendOutsideWasm, SyncOutsideWasm, executor::AbortOnDrop};
use ruma::UserId;
use tracing::{error, warn};

use crate::{
    client::UserProfile, error::ClientError, runtime::get_runtime_handle, utils::Timestamp,
};

#[derive(uniffi::Object)]
pub struct SessionVerificationEmoji {
    symbol: String,
    description: String,
}

#[matrix_sdk_ffi_macros::export]
impl SessionVerificationEmoji {
    pub fn symbol(&self) -> String {
        self.symbol.clone()
    }

    pub fn description(&self) -> String {
        self.description.clone()
    }
}

#[derive(uniffi::Enum)]
pub enum SessionVerificationData {
    Emojis { emojis: Vec<Arc<SessionVerificationEmoji>>, indices: Vec<u8> },
    Decimals { values: Vec<u16> },
}

/// Details about the incoming verification request
#[derive(uniffi::Record)]
pub struct SessionVerificationRequestDetails {
    sender_profile: UserProfile,
    flow_id: String,
    device_id: String,
    device_display_name: Option<String>,
    /// First time this device was seen in milliseconds since epoch.
    first_seen_timestamp: Timestamp,
}

/// Information about why a verification was cancelled
#[derive(uniffi::Record, Clone)]
pub struct SessionVerificationCancelInfo {
    reason: String,
    cancel_code: String,
    cancelled_by_us: bool,
}

impl From<SdkCancelInfo> for SessionVerificationCancelInfo {
    fn from(info: SdkCancelInfo) -> Self {
        Self {
            reason: info.reason().to_owned(),
            cancel_code: info.cancel_code().as_str().to_owned(),
            cancelled_by_us: info.cancelled_by_us(),
        }
    }
}

#[matrix_sdk_ffi_macros::export(callback_interface)]
pub trait SessionVerificationControllerDelegate: SyncOutsideWasm + SendOutsideWasm {
    fn did_receive_verification_request(&self, details: SessionVerificationRequestDetails);
    /// The other side accepted a verification request we sent.
    fn did_accept_verification_request(&self);
    fn did_start_sas_verification(&self);
    fn did_receive_verification_data(&self, data: SessionVerificationData);
    fn did_fail(&self);
    fn did_cancel(&self);
    fn did_finish(&self);
}

pub type Delegate = Arc<RwLock<Option<Arc<dyn SessionVerificationControllerDelegate>>>>;

#[derive(Clone, uniffi::Object)]
pub struct SessionVerificationController {
    encryption: Encryption,
    user_identity: UserIdentity,
    account: Account,
    delegate: Delegate,
    verification_request: Arc<RwLock<Option<VerificationRequest>>>,
    sas_verification: Arc<RwLock<Option<SasVerification>>>,
    request_cancel_info: Arc<RwLock<Option<SessionVerificationCancelInfo>>>,
    sas_cancel_info: Arc<RwLock<Option<SessionVerificationCancelInfo>>>,
}

#[matrix_sdk_ffi_macros::export]
impl SessionVerificationController {
    pub fn set_delegate(&self, delegate: Option<Box<dyn SessionVerificationControllerDelegate>>) {
        *self.delegate.write().unwrap() = delegate.map(Arc::from);
    }

    /// Set this particular request as the currently active one and register for
    /// events pertaining it.
    ///
    /// - `sender_id` - The user requesting verification.
    /// - `flow_id` - - The ID that uniquely identifies the verification flow.
    pub async fn acknowledge_verification_request(
        &self,
        sender_id: String,
        flow_id: String,
    ) -> Result<(), ClientError> {
        let sender_id = UserId::parse(sender_id.clone())?;

        let verification_request = self
            .encryption
            .get_verification_request(&sender_id, flow_id)
            .await
            .ok_or(ClientError::from_str("Unknown session verification request", None))?;

        self.set_ongoing_verification_request(verification_request)
    }

    /// Accept the previously acknowledged verification request
    pub async fn accept_verification_request(&self) -> Result<(), ClientError> {
        let verification_request = self.verification_request.read().unwrap().clone();

        if let Some(verification_request) = verification_request {
            let methods = vec![VerificationMethod::SasV1];
            verification_request.accept_with_methods(methods).await?;
        }

        Ok(())
    }

    /// Request verification for the current device
    pub async fn request_device_verification(&self) -> Result<(), ClientError> {
        let methods = vec![VerificationMethod::SasV1];
        let verification_request =
            self.user_identity.request_verification_with_methods(methods).await?;

        self.set_ongoing_verification_request(verification_request)
    }

    /// Request verification for the given user
    pub async fn request_user_verification(&self, user_id: String) -> Result<(), ClientError> {
        let user_id = UserId::parse(user_id)?;

        let user_identity = self
            .encryption
            .get_user_identity(&user_id)
            .await?
            .ok_or(ClientError::from_str("Unknown user identity", None))?;

        if user_identity.is_verified() {
            return Err(ClientError::from_str("User is already verified", None));
        }

        let methods = vec![VerificationMethod::SasV1];

        let verification_request = user_identity.request_verification_with_methods(methods).await?;

        self.set_ongoing_verification_request(verification_request)
    }

    /// Transition the current verification request into a SAS verification
    /// flow.
    pub async fn start_sas_verification(&self) -> Result<(), ClientError> {
        let verification_request = self.verification_request.read().unwrap().clone();

        let Some(verification_request) = verification_request else {
            return Err(ClientError::from_str("Verification request missing.", None));
        };

        // Either side may send the `m.key.verification.start`. If the other
        // side already did, the flow is handled by
        // `listen_to_verification_request_changes` and starting our own
        // would replace the SAS we already accepted.
        if matches!(verification_request.state(), VerificationRequestState::Transitioned { .. }) {
            return Ok(());
        }

        // Starting moves the request to `Transitioned`, and
        // `listen_to_verification_request_changes` stores, accepts and
        // announces the SAS from there, our own included. It must stay the
        // only writer: when both sides start at once, the crypto crate keeps
        // one of the two flows and moves the request to it, and the SAS
        // returned here may be the one it dropped. Storing it would make
        // `approve_verification` confirm a flow the other side no longer
        // follows, and both sides would wait until the timeout.
        match verification_request.start_sas().await {
            Ok(Some(_)) => {}
            // Sending our start can fail after the other side's start won the
            // glare; the request then follows their flow, which is healthy.
            Err(error) if follows_their_live_sas(&verification_request) => {
                warn!(
                    "Sending our SAS start failed, but the request follows the other side's: {error:?}"
                );
            }
            _ => {
                if let Some(delegate) = Self::current_delegate(&self.delegate) {
                    delegate.did_fail()
                }
            }
        }

        Ok(())
    }

    /// Confirm that the short auth strings match on both sides.
    pub async fn approve_verification(&self) -> Result<(), ClientError> {
        let sas_verification = self.sas_verification.read().unwrap().clone();

        let Some(sas_verification) = sas_verification else {
            return Err(ClientError::from_str("SAS verification missing", None));
        };

        Ok(sas_verification.confirm().await?)
    }

    /// Reject the short auth string
    pub async fn decline_verification(&self) -> Result<(), ClientError> {
        let sas_verification = self.sas_verification.read().unwrap().clone();

        let Some(sas_verification) = sas_verification else {
            return Err(ClientError::from_str("SAS verification missing", None));
        };

        Ok(sas_verification.mismatch().await?)
    }

    /// Cancel the current verification request
    pub async fn cancel_verification(&self) -> Result<(), ClientError> {
        let verification_request = self.verification_request.read().unwrap().clone();

        let Some(verification_request) = verification_request else {
            return Err(ClientError::from_str("Verification request missing.", None));
        };

        Ok(verification_request.cancel().await?)
    }

    /// Get the cancel info for the verification request, if it was cancelled
    pub fn request_cancel_info(&self) -> Option<SessionVerificationCancelInfo> {
        self.request_cancel_info.read().unwrap().clone()
    }

    /// Get the cancel info for the SAS verification, if it was cancelled
    pub fn sas_cancel_info(&self) -> Option<SessionVerificationCancelInfo> {
        self.sas_cancel_info.read().unwrap().clone()
    }
}

impl SessionVerificationController {
    pub(crate) fn new(
        encryption: Encryption,
        user_identity: UserIdentity,
        account: Account,
    ) -> Self {
        SessionVerificationController {
            encryption,
            user_identity,
            account,
            delegate: Arc::new(RwLock::new(None)),
            verification_request: Arc::new(RwLock::new(None)),
            sas_verification: Arc::new(RwLock::new(None)),
            request_cancel_info: Arc::new(RwLock::new(None)),
            sas_cancel_info: Arc::new(RwLock::new(None)),
        }
    }

    /// Ask the controller to process an incoming request based on the sender
    /// and flow identifier. It will fetch the request, verify that it's in the
    /// correct state and then and notify the delegate.
    pub(crate) async fn process_incoming_verification_request(
        &self,
        sender: &UserId,
        flow_id: impl AsRef<str>,
    ) {
        let cross_signing_status = self.encryption.cross_signing_status().await;

        if sender != self.user_identity.user_id() {
            if !cross_signing_status.as_ref().is_some_and(|status| status.is_complete()) {
                error!(
                    "Cannot verify other users until our own device's cross-signing status \
                     is complete: {cross_signing_status:?}"
                );
                return;
            }
        } else if !cross_signing_status.as_ref().is_some_and(|status| status.has_self_signing) {
            // Signing one of our own devices needs the private self-signing
            // key. Not having it is only fine while we are the session that is
            // about to be verified. If we are already verified the flow could
            // only fail, so don't surface the request at all.
            let we_are_verified = self
                .encryption
                .get_own_device()
                .await
                .ok()
                .flatten()
                .is_some_and(|device| device.is_cross_signed_by_owner());

            if we_are_verified {
                error!(
                    "Cannot verify another one of our devices, this session is missing \
                     the private self-signing key: {cross_signing_status:?}"
                );
                return;
            }
        }

        let Some(request) = self.encryption.get_verification_request(sender, flow_id).await else {
            error!("Failed retrieving verification request");
            return;
        };

        let VerificationRequestState::Requested { other_device_data, .. } = request.state() else {
            error!("Received verification request event but the request is in the wrong state.");
            return;
        };

        let Ok(sender_profile) = UserProfile::fetch(&self.account, sender).await else {
            error!("Failed fetching user profile for verification request");
            return;
        };

        if let Some(delegate) = Self::current_delegate(&self.delegate) {
            delegate.did_receive_verification_request(SessionVerificationRequestDetails {
                sender_profile,
                flow_id: request.flow_id().into(),
                device_id: other_device_data.device_id().into(),
                device_display_name: other_device_data.display_name().map(str::to_owned),
                first_seen_timestamp: other_device_data.first_time_seen_ts().into(),
            });
        }
    }

    fn set_ongoing_verification_request(
        &self,
        verification_request: VerificationRequest,
    ) -> Result<(), ClientError> {
        if let Some(ongoing_verification_request) =
            self.verification_request.read().unwrap().clone()
            && !ongoing_verification_request.is_done()
            && !ongoing_verification_request.is_cancelled()
        {
            return Err(ClientError::from_str("There is another verification flow ongoing.", None));
        }

        *self.verification_request.write().unwrap() = Some(verification_request.clone());

        // Subscribe here rather than in the spawned task: the stream only
        // yields changes made after it was taken, and a change made before the
        // task's first poll, such as our own `start_sas_verification`, would
        // otherwise be lost.
        let changes = verification_request.changes();

        get_runtime_handle().spawn(Self::listen_to_verification_request_changes(
            verification_request,
            changes,
            self.sas_verification.clone(),
            self.delegate.clone(),
            self.request_cancel_info.clone(),
            self.sas_cancel_info.clone(),
        ));

        Ok(())
    }

    /// Clone the current delegate out of the lock, releasing the read guard
    /// before it is returned. Callbacks must never be invoked while the guard
    /// is held: a delegate that detaches itself via `set_delegate` (which takes
    /// the write guard) would otherwise deadlock. See issue #6669.
    fn current_delegate(
        delegate: &Delegate,
    ) -> Option<Arc<dyn SessionVerificationControllerDelegate>> {
        delegate.read().unwrap().clone()
    }

    async fn listen_to_verification_request_changes(
        verification_request: VerificationRequest,
        changes: impl Stream<Item = VerificationRequestState>,
        sas_verification: Arc<RwLock<Option<SasVerification>>>,
        delegate: Delegate,
        request_cancel_info: Arc<RwLock<Option<SessionVerificationCancelInfo>>>,
        sas_cancel_info: Arc<RwLock<Option<SessionVerificationCancelInfo>>>,
    ) {
        let mut stream = pin!(changes);

        // The listener of the current SAS. When both sides start at once the
        // request moves on to the flow the crypto crate keeps, and the SAS we
        // started gets no more events, so its listener would wait forever.
        // The next `Transitioned` replaces and aborts it.
        let mut sas_listener: Option<AbortOnDrop<()>> = None;

        while let Some(state) = stream.next().await {
            match state {
                VerificationRequestState::Transitioned { verification } => {
                    let Some(verification) = verification.sas() else {
                        error!("Invalid, non-sas verification flow. Returning.");
                        return;
                    };

                    // The flow we followed so far, if any, was dropped.
                    drop(sas_listener.take());
                    *sas_verification.write().unwrap() = Some(verification.clone());

                    // When both starts race, the crypto crate may cancel both
                    // flows and still move the request to the new one. Its
                    // `Cancelled` can be coalesced away and the listener of
                    // the flow that saw the cancel was just aborted, so report
                    // the cancel here instead of starting a dead flow.
                    if verification.is_cancelled() {
                        if let Some(cancel_info) = verification.cancel_info() {
                            let info = SessionVerificationCancelInfo::from(cancel_info);
                            warn!(
                                "SAS verification cancelled on transition: code={}, reason={}, by_us={}",
                                info.cancel_code, info.reason, info.cancelled_by_us
                            );
                            *sas_cancel_info.write().unwrap() = Some(info);
                        }
                        if let Some(current_delegate) = Self::current_delegate(&delegate) {
                            current_delegate.did_cancel()
                        }
                        continue;
                    }

                    // Subscribe before accepting, so no change after the
                    // accept is missed by the SAS listener.
                    let sas_changes = verification.changes();

                    if verification.accept().await.is_ok() {
                        if let Some(current_delegate) = Self::current_delegate(&delegate) {
                            current_delegate.did_start_sas_verification()
                        }

                        sas_listener = Some(AbortOnDrop::new(get_runtime_handle().spawn(
                            Self::listen_to_sas_verification_changes(
                                sas_changes,
                                delegate.clone(),
                                sas_cancel_info.clone(),
                            ),
                        )));
                    } else if let Some(current_delegate) = Self::current_delegate(&delegate) {
                        current_delegate.did_fail()
                    }
                }
                // Only notify when the other side accepted our request. When we are the
                // ones accepting, the state changes before our `m.key.verification.ready`
                // is sent, so callers must rely on `accept_verification_request` returning.
                VerificationRequestState::Ready { .. } if verification_request.we_started() => {
                    if let Some(current_delegate) = Self::current_delegate(&delegate) {
                        current_delegate.did_accept_verification_request()
                    }
                }
                VerificationRequestState::Cancelled(cancel_info) => {
                    let info = SessionVerificationCancelInfo::from(cancel_info);
                    warn!(
                        "Verification request cancelled: code={}, reason={}, by_us={}",
                        info.cancel_code, info.reason, info.cancelled_by_us
                    );
                    *request_cancel_info.write().unwrap() = Some(info);
                    if let Some(current_delegate) = Self::current_delegate(&delegate) {
                        current_delegate.did_cancel();
                    }
                }
                _ => {}
            }
        }
    }

    async fn listen_to_sas_verification_changes(
        changes: impl Stream<Item = SasState>,
        delegate: Delegate,
        sas_cancel_info: Arc<RwLock<Option<SessionVerificationCancelInfo>>>,
    ) {
        let mut stream = pin!(changes);

        while let Some(state) = stream.next().await {
            match state {
                SasState::KeysExchanged { emojis, decimals } => {
                    if let Some(current_delegate) = Self::current_delegate(&delegate) {
                        if let Some(emojis) = emojis {
                            current_delegate.did_receive_verification_data(
                                SessionVerificationData::Emojis {
                                    emojis: emojis
                                        .emojis
                                        .into_iter()
                                        .map(|emoji| {
                                            Arc::new(SessionVerificationEmoji {
                                                symbol: emoji.symbol.to_owned(),
                                                description: emoji.description.to_owned(),
                                            })
                                        })
                                        .collect(),
                                    indices: emojis.indices.to_vec(),
                                },
                            );
                        } else {
                            current_delegate.did_receive_verification_data(
                                SessionVerificationData::Decimals {
                                    values: vec![decimals.0, decimals.1, decimals.2],
                                },
                            )
                        }
                    }
                }
                SasState::Done { .. } => {
                    if let Some(current_delegate) = Self::current_delegate(&delegate) {
                        current_delegate.did_finish()
                    }
                    break;
                }
                SasState::Cancelled(cancel_info) => {
                    let info = SessionVerificationCancelInfo::from(cancel_info);
                    warn!(
                        "SAS verification cancelled: code={}, reason={}, by_us={}",
                        info.cancel_code, info.reason, info.cancelled_by_us
                    );
                    *sas_cancel_info.write().unwrap() = Some(info);
                    if let Some(current_delegate) = Self::current_delegate(&delegate) {
                        current_delegate.did_cancel()
                    }
                    break;
                }
                SasState::Created { .. }
                | SasState::Started { .. }
                | SasState::Accepted { .. }
                | SasState::Confirmed => (),
            }
        }
    }
}

/// Whether the request has moved to a SAS the other side started and that is
/// still going. Our own start stays `Created` until they accept it.
fn follows_their_live_sas(verification_request: &VerificationRequest) -> bool {
    match verification_request.state() {
        VerificationRequestState::Transitioned { verification } => {
            verification.sas().is_some_and(|sas| {
                !sas.is_cancelled() && !matches!(sas.state(), SasState::Created { .. })
            })
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc, Mutex, RwLock,
            atomic::{AtomicBool, Ordering},
        },
        time::{Duration, Instant},
    };

    use futures_util::stream;
    use matrix_sdk::{
        Client,
        encryption::verification::{SasState, Verification, VerificationRequestState},
        ruma::events::key::verification::VerificationMethod,
        test_utils::mocks::MatrixMockServer,
    };
    use ruma::{OwnedUserId, UserId, device_id, user_id};
    use serde_json::{Value, json};
    use wiremock::{
        Mock, Request, ResponseTemplate,
        matchers::{header, method, path_regex},
    };

    use super::{
        Delegate, SessionVerificationController, SessionVerificationControllerDelegate,
        SessionVerificationData, SessionVerificationRequestDetails,
    };

    /// A delegate that detaches itself from within a callback. The only
    /// documented way to detach is `set_delegate(None)`, which takes the
    /// delegate write guard. Mirrors the deadlock repro from issue #6669.
    struct ReentrantDelegate {
        slot: Delegate,
    }

    impl SessionVerificationControllerDelegate for ReentrantDelegate {
        fn did_cancel(&self) {
            *self.slot.write().unwrap() = None;
        }
        fn did_receive_verification_request(&self, _: SessionVerificationRequestDetails) {}
        fn did_accept_verification_request(&self) {}
        fn did_start_sas_verification(&self) {}
        fn did_receive_verification_data(&self, _: SessionVerificationData) {}
        fn did_fail(&self) {}
        fn did_finish(&self) {}
    }

    #[test]
    fn invoking_a_callback_does_not_hold_the_delegate_read_guard() {
        let slot: Delegate = Arc::new(RwLock::new(None));
        *slot.write().unwrap() = Some(Arc::new(ReentrantDelegate { slot: slot.clone() }));

        // `current_delegate` must release the read guard before the callback
        // runs. If it held the guard, the re-entrant `set_delegate` (write
        // guard) inside `did_cancel` would deadlock here.
        if let Some(delegate) = SessionVerificationController::current_delegate(&slot) {
            delegate.did_cancel();
        }

        assert!(slot.read().unwrap().is_none(), "delegate should have detached itself");
    }

    /// A delegate callback, as recorded by [`Recorder`].
    #[derive(Clone, Debug, PartialEq)]
    enum Callback {
        ReceivedRequest,
        AcceptedRequest,
        StartedSas,
        /// The emoji symbols shown to the user.
        Data(Vec<String>),
        Failed,
        Cancelled,
        Finished,
    }

    /// A delegate that records every callback, in order.
    #[derive(Clone, Default)]
    struct Recorder(Arc<Mutex<Vec<Callback>>>);

    impl Recorder {
        fn callbacks(&self) -> Vec<Callback> {
            self.0.lock().unwrap().clone()
        }

        fn count(&self, matches: impl Fn(&Callback) -> bool) -> usize {
            self.0.lock().unwrap().iter().filter(|callback| matches(callback)).count()
        }

        fn emojis(&self) -> Option<Vec<String>> {
            self.0.lock().unwrap().iter().find_map(|callback| match callback {
                Callback::Data(emojis) => Some(emojis.clone()),
                _ => None,
            })
        }

        fn push(&self, callback: Callback) {
            self.0.lock().unwrap().push(callback);
        }
    }

    impl SessionVerificationControllerDelegate for Recorder {
        fn did_receive_verification_request(&self, _: SessionVerificationRequestDetails) {
            self.push(Callback::ReceivedRequest);
        }
        fn did_accept_verification_request(&self) {
            self.push(Callback::AcceptedRequest);
        }
        fn did_start_sas_verification(&self) {
            self.push(Callback::StartedSas);
        }
        fn did_receive_verification_data(&self, data: SessionVerificationData) {
            let emojis = match data {
                SessionVerificationData::Emojis { emojis, .. } => {
                    emojis.iter().map(|emoji| emoji.symbol()).collect()
                }
                SessionVerificationData::Decimals { values } => {
                    values.iter().map(u16::to_string).collect()
                }
            };
            self.push(Callback::Data(emojis));
        }
        fn did_fail(&self) {
            self.push(Callback::Failed);
        }
        fn did_cancel(&self) {
            self.push(Callback::Cancelled);
        }
        fn did_finish(&self) {
            self.push(Callback::Finished);
        }
    }

    /// The to-device messages both clients sent, each waiting for its
    /// recipient's next sync. The sender is told apart by the access token,
    /// since both clients talk to the same mock server.
    #[derive(Clone, Default)]
    struct ToDeviceQueue(Arc<Mutex<Vec<(OwnedUserId, String, Value)>>>);

    impl ToDeviceQueue {
        fn capture(&self, senders: &[(String, OwnedUserId)], request: &Request) {
            let authorization = request.headers.get("authorization").unwrap().to_str().unwrap();
            let sender = senders
                .iter()
                .find_map(|(token, user_id)| (*token == authorization).then_some(user_id))
                .expect("a to-device message from an unknown client");
            let event_type =
                request.url.path_segments().and_then(|mut segments| segments.nth_back(1)).unwrap();
            let body: Value = request.body_json().unwrap();

            let mut queue = self.0.lock().unwrap();
            for (user_id, devices) in body["messages"].as_object().unwrap() {
                for (device_id, content) in devices.as_object().unwrap() {
                    queue.push((
                        UserId::parse(user_id.as_str()).unwrap(),
                        device_id.clone(),
                        json!({ "sender": sender, "type": event_type, "content": content }),
                    ));
                }
            }
        }

        fn holds(&self, event_type: &str, recipient: &Client) -> bool {
            let user_id = recipient.user_id().unwrap();
            self.0
                .lock()
                .unwrap()
                .iter()
                .any(|(to, _, event)| to == user_id && event["type"] == event_type)
        }

        /// Hand the client, in one sync, every message waiting for it.
        async fn deliver(&self, server: &MatrixMockServer, recipient: &Client) {
            let user_id = recipient.user_id().unwrap();
            let device_id = recipient.device_id().unwrap().as_str();
            let events: Vec<Value> = {
                let mut queue = self.0.lock().unwrap();
                let (mine, rest) = queue.drain(..).partition::<Vec<_>, _>(|(to, device, _)| {
                    to == user_id && (device == device_id || device == "*")
                });
                *queue = rest;
                mine.into_iter().map(|(_, _, event)| event).collect()
            };

            if events.is_empty() {
                return;
            }

            server
                .mock_sync()
                .ok_and_run(recipient, |builder| {
                    for event in events {
                        builder.add_to_device_event(event);
                    }
                })
                .await;
        }
    }

    /// How long the server holds a side's `m.key.verification.start` in the
    /// glare tests. Far longer than the steps that run meanwhile; the tests
    /// check that the send is still in flight rather than trusting it.
    const HELD_START: Duration = Duration::from_secs(3);

    #[derive(Clone, Copy)]
    enum Side {
        Alice,
        Bob,
    }

    /// The server holds the first `m.key.verification.start` of `by` for
    /// [`HELD_START`]. With `fails`, it then answers 403 `M_FORBIDDEN`, an
    /// error the SDK doesn't retry, and the start reaches nobody.
    #[derive(Clone, Copy)]
    struct HeldStart {
        by: Side,
        fails: bool,
    }

    struct Pair {
        server: MatrixMockServer,
        queue: ToDeviceQueue,
        /// Set once the held start reached the server.
        held_start_arrived: Arc<AtomicBool>,
        alice: Client,
        bob: Client,
        alice_controller: SessionVerificationController,
        bob_controller: SessionVerificationController,
        alice_delegate: Recorder,
        bob_delegate: Recorder,
    }

    impl Pair {
        /// Alice and Bob with cross-signing, each aware of the other, each
        /// with a controller and a recording delegate, and optionally one
        /// start held by the server.
        async fn new(held_start: Option<HeldStart>) -> Self {
            let server = MatrixMockServer::new().await;
            server.mock_crypto_endpoints_preset().await;

            let alice = server
                .client_builder_for_crypto_end_to_end(
                    user_id!("@alice:example.org"),
                    device_id!("ALICEDEVICE"),
                )
                .build()
                .await;
            let bob = server
                .client_builder_for_crypto_end_to_end(
                    user_id!("@bob:example.org"),
                    device_id!("BOBDEVICE"),
                )
                .build()
                .await;

            let bearer = |client: &Client| format!("Bearer {}", client.access_token().unwrap());
            let senders = vec![
                (bearer(&alice), alice.user_id().unwrap().to_owned()),
                (bearer(&bob), bob.user_id().unwrap().to_owned()),
            ];
            let queue = ToDeviceQueue::default();
            let held_start_arrived = Arc::new(AtomicBool::new(false));

            if let Some(HeldStart { by, fails }) = held_start {
                let sender = match by {
                    Side::Alice => &alice,
                    Side::Bob => &bob,
                };
                let (queue, senders, arrived) =
                    (queue.clone(), senders.clone(), held_start_arrived.clone());
                Mock::given(method("PUT"))
                    .and(path_regex(
                        r"^/_matrix/client/.*/sendToDevice/m\.key\.verification\.start/",
                    ))
                    .and(header("authorization", bearer(sender).as_str()))
                    .respond_with(move |request: &Request| {
                        arrived.store(true, Ordering::SeqCst);
                        let response = if fails {
                            ResponseTemplate::new(403).set_body_json(json!({
                                "errcode": "M_FORBIDDEN",
                                "error": "Refused by the test",
                            }))
                        } else {
                            queue.capture(&senders, request);
                            ResponseTemplate::new(200).set_body_json(json!({}))
                        };
                        response.set_delay(HELD_START)
                    })
                    .with_priority(1)
                    .up_to_n_times(1)
                    .mount(server.server())
                    .await;
            }

            {
                let queue = queue.clone();
                Mock::given(method("PUT"))
                    .and(path_regex(r"^/_matrix/client/.*/sendToDevice/"))
                    .respond_with(move |request: &Request| {
                        queue.capture(&senders, request);
                        ResponseTemplate::new(200).set_body_json(json!({}))
                    })
                    .mount(server.server())
                    .await;
            }

            for client in [&alice, &bob] {
                client.encryption().bootstrap_cross_signing(None).await.unwrap();
            }
            server.exchange_e2ee_identities(&alice, &bob).await;

            let controller = |client: Client| async move {
                let own_identity = client
                    .encryption()
                    .get_user_identity(client.user_id().unwrap())
                    .await
                    .unwrap()
                    .unwrap();
                SessionVerificationController::new(
                    client.encryption(),
                    own_identity,
                    client.account(),
                )
            };
            let alice_controller = controller(alice.clone()).await;
            let bob_controller = controller(bob.clone()).await;

            let alice_delegate = Recorder::default();
            let bob_delegate = Recorder::default();
            alice_controller.set_delegate(Some(Box::new(alice_delegate.clone())));
            bob_controller.set_delegate(Some(Box::new(bob_delegate.clone())));

            Self {
                server,
                queue,
                held_start_arrived,
                alice,
                bob,
                alice_controller,
                bob_controller,
                alice_delegate,
                bob_delegate,
            }
        }

        /// Alice asks to verify Bob, and Bob accepts.
        ///
        /// The request goes to Bob's device. `request_user_verification`
        /// would send it in a DM room, which this mock server can't carry;
        /// everything after the request is the same either way.
        async fn request_and_accept(&self) {
            let bob_device = self
                .alice
                .encryption()
                .get_device(self.bob.user_id().unwrap(), self.bob.device_id().unwrap())
                .await
                .unwrap()
                .expect("Alice knows Bob's device");
            let request = bob_device
                .request_verification_with_methods(vec![VerificationMethod::SasV1])
                .await
                .unwrap();
            let flow_id = request.flow_id().to_owned();
            self.alice_controller.set_ongoing_verification_request(request).unwrap();

            self.queue.deliver(&self.server, &self.bob).await;
            self.bob_controller
                .acknowledge_verification_request(
                    self.alice.user_id().unwrap().to_string(),
                    flow_id,
                )
                .await
                .unwrap();
            self.bob_controller.accept_verification_request().await.unwrap();

            self.pump_until("Alice to see Bob accept", || {
                self.alice_delegate.count(|c| *c == Callback::AcceptedRequest) == 1
            })
            .await;
        }

        /// Deliver to-device messages both ways until `done` holds.
        async fn pump_until(&self, what: &str, done: impl Fn() -> bool) {
            self.wait(what, true, done).await
        }

        /// Wait, delivering nothing, until `done` holds.
        async fn wait_until(&self, what: &str, done: impl Fn() -> bool) {
            self.wait(what, false, done).await
        }

        async fn wait(&self, what: &str, deliver: bool, done: impl Fn() -> bool) {
            let deadline = Instant::now() + Duration::from_secs(10);
            while !done() {
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for {what}; Alice saw {:?}, Bob saw {:?}",
                    self.alice_delegate.callbacks(),
                    self.bob_delegate.callbacks(),
                );
                if deliver {
                    self.queue.deliver(&self.server, &self.alice).await;
                    self.queue.deliver(&self.server, &self.bob).await;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }

        /// Both compare the emojis, approve, and the flow finishes.
        async fn approve_on_both_sides(&self) {
            self.pump_until("both sides to show the emojis", || {
                self.alice_delegate.emojis().is_some() && self.bob_delegate.emojis().is_some()
            })
            .await;
            assert_eq!(
                self.alice_delegate.emojis(),
                self.bob_delegate.emojis(),
                "both sides must show the emojis of the same flow"
            );

            self.alice_controller.approve_verification().await.unwrap();
            self.bob_controller.approve_verification().await.unwrap();

            self.pump_until("both sides to finish", || {
                self.alice_delegate.count(|c| *c == Callback::Finished) == 1
                    && self.bob_delegate.count(|c| *c == Callback::Finished) == 1
            })
            .await;
        }

        /// Each side uploads its signature of the other's identity and reads
        /// the other's keys again.
        async fn assert_identities_verified(&self) {
            for client in [&self.alice, &self.bob] {
                self.server.mock_sync().ok_and_run(client, |_| {}).await;
            }
            for (client, other) in [(&self.alice, &self.bob), (&self.bob, &self.alice)] {
                let other_id = other.user_id().unwrap();
                self.server
                    .mock_sync()
                    .ok_and_run(client, |builder| {
                        builder.add_change_device(other_id);
                    })
                    .await;
                let identity =
                    client.encryption().get_user_identity(other_id).await.unwrap().unwrap();
                assert!(
                    identity.is_verified(),
                    "{} should have verified {other_id}",
                    client.user_id().unwrap()
                );
            }
        }
    }

    /// Both sides start SAS before either sees the other's start. The crypto
    /// crate keeps the flow of the smaller user ID, Alice's, and moves Bob's
    /// request to it while Bob's own start is still being sent. Bob must
    /// follow Alice's flow, so approving on both sides finishes it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn when_both_sides_start_sas_at_once_both_follow_the_kept_flow() {
        let pair = Pair::new(Some(HeldStart { by: Side::Bob, fails: false })).await;
        pair.request_and_accept().await;

        pair.alice_controller.start_sas_verification().await.unwrap();

        let bob_start = tokio::spawn({
            let bob_controller = pair.bob_controller.clone();
            async move { bob_controller.start_sas_verification().await }
        });
        // Bob's request has moved to his own SAS and its listener has taken
        // it, and the server is holding his start.
        pair.wait_until("Bob's own start", || {
            pair.bob_delegate.count(|c| *c == Callback::StartedSas) == 1
                && pair.queue.holds("m.key.verification.start", &pair.alice)
        })
        .await;
        let bob_request = pair.bob_controller.verification_request.read().unwrap().clone().unwrap();
        assert!(matches!(bob_request.state(), VerificationRequestState::Transitioned { .. }));

        // Only now Bob sees Alice's start, and accepts her flow.
        pair.queue.deliver(&pair.server, &pair.bob).await;
        pair.wait_until("Bob to accept Alice's flow", || {
            pair.queue.holds("m.key.verification.accept", &pair.alice)
        })
        .await;
        assert!(
            !bob_start.is_finished(),
            "Bob's start must still be in flight here, or this test doesn't cover the race"
        );
        bob_start.await.unwrap().unwrap();

        pair.approve_on_both_sides().await;
        pair.assert_identities_verified().await;

        for delegate in [&pair.alice_delegate, &pair.bob_delegate] {
            assert_eq!(delegate.count(|c| *c == Callback::Failed), 0);
            assert_eq!(delegate.count(|c| *c == Callback::Cancelled), 0);
        }

        // The listener of Bob's dropped SAS is gone: what still holds the
        // delegate is the controller and, at most, its request listener.
        let deadline = Instant::now() + Duration::from_secs(5);
        while Arc::strong_count(&pair.bob_controller.delegate) > 2 {
            assert!(
                Instant::now() < deadline,
                "a SAS listener outlived its flow: {} holders of Bob's delegate",
                Arc::strong_count(&pair.bob_controller.delegate)
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Our own start, with no glare, announces the SAS once and then shows
    /// its data once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn our_own_start_is_announced_once_before_its_data() {
        let pair = Pair::new(None).await;
        pair.request_and_accept().await;

        pair.alice_controller.start_sas_verification().await.unwrap();
        pair.approve_on_both_sides().await;

        let callbacks = pair.alice_delegate.callbacks();
        assert_eq!(pair.alice_delegate.count(|c| *c == Callback::StartedSas), 1, "{callbacks:?}");
        assert_eq!(
            pair.alice_delegate.count(|c| matches!(c, Callback::Data(_))),
            1,
            "{callbacks:?}"
        );
        assert_eq!(pair.alice_delegate.count(|c| *c == Callback::Finished), 1, "{callbacks:?}");
        let started = callbacks.iter().position(|c| *c == Callback::StartedSas).unwrap();
        let data = callbacks.iter().position(|c| matches!(c, Callback::Data(_))).unwrap();
        assert!(started < data, "the SAS must be announced before its data: {callbacks:?}");

        assert_eq!(pair.bob_delegate.count(|c| *c == Callback::StartedSas), 1);
        assert_eq!(pair.bob_delegate.count(|c| matches!(c, Callback::Data(_))), 1);
    }

    /// When both starts race, the crypto crate can cancel both flows and
    /// still move the request to the new one. A SAS that is already cancelled
    /// when the request transitions is reported as cancelled, not started.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_sas_cancelled_on_transition_is_reported_as_cancelled() {
        let pair = Pair::new(None).await;
        pair.request_and_accept().await;

        // A real SAS: Alice's own start.
        pair.alice_controller.start_sas_verification().await.unwrap();
        pair.wait_until("Alice's own start", || {
            pair.alice_delegate.count(|c| *c == Callback::StartedSas) == 1
        })
        .await;
        let request = pair.alice_controller.verification_request.read().unwrap().clone().unwrap();
        let sas = pair.alice_controller.sas_verification.read().unwrap().clone().unwrap();
        sas.cancel().await.unwrap();
        assert!(sas.is_cancelled());
        let cancel_code = sas.cancel_info().unwrap().cancel_code().as_str().to_owned();

        // A fresh listener sees the request move to that cancelled SAS.
        let recorder = Recorder::default();
        let delegate: Delegate = Arc::new(RwLock::new(Some(Arc::new(recorder.clone()))));
        let sas_cancel_info = Arc::new(RwLock::new(None));
        let request_cancel_info = Arc::new(RwLock::new(None));
        let changes = stream::iter([VerificationRequestState::Transitioned {
            verification: Verification::SasV1(sas),
        }]);
        tokio::time::timeout(
            Duration::from_secs(5),
            SessionVerificationController::listen_to_verification_request_changes(
                request,
                changes,
                Arc::new(RwLock::new(None)),
                delegate,
                request_cancel_info.clone(),
                sas_cancel_info.clone(),
            ),
        )
        .await
        .expect("the listener returns when its stream ends");

        assert_eq!(recorder.callbacks(), vec![Callback::Cancelled]);
        let info = sas_cancel_info.read().unwrap().clone().expect("the SAS cancel is stored");
        assert_eq!(info.cancel_code, cancel_code);
        assert!(info.cancelled_by_us);
        assert!(request_cancel_info.read().unwrap().is_none());
    }

    /// Bob's start loses the glare, and its send fails only after Alice's
    /// start has moved his request to her flow. That flow is healthy, so Bob
    /// isn't told the verification failed, and approving finishes it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failed_send_of_our_losing_start_does_not_fail_the_verification() {
        let pair = Pair::new(Some(HeldStart { by: Side::Bob, fails: true })).await;
        pair.request_and_accept().await;

        pair.alice_controller.start_sas_verification().await.unwrap();

        let bob_start = tokio::spawn({
            let bob_controller = pair.bob_controller.clone();
            async move { bob_controller.start_sas_verification().await }
        });
        pair.wait_until("Bob's own start", || {
            pair.bob_delegate.count(|c| *c == Callback::StartedSas) == 1
                && pair.held_start_arrived.load(Ordering::SeqCst)
        })
        .await;

        // Bob sees Alice's start, which wins, and accepts her flow.
        pair.queue.deliver(&pair.server, &pair.bob).await;
        pair.wait_until("Bob to accept Alice's flow", || {
            pair.queue.holds("m.key.verification.accept", &pair.alice)
        })
        .await;
        assert!(
            !bob_start.is_finished(),
            "Bob's start must still be in flight here, or this test doesn't cover the race"
        );
        // Now the server refuses Bob's start.
        bob_start.await.unwrap().unwrap();

        pair.approve_on_both_sides().await;
        pair.assert_identities_verified().await;

        for delegate in [&pair.alice_delegate, &pair.bob_delegate] {
            let callbacks = delegate.callbacks();
            assert_eq!(delegate.count(|c| *c == Callback::Failed), 0, "{callbacks:?}");
            assert_eq!(delegate.count(|c| *c == Callback::Cancelled), 0, "{callbacks:?}");
        }
    }

    /// Alice's start wins the glare, so her request keeps her own SAS, which
    /// stays `Created` until Bob accepts it. When its send fails, that is the
    /// flow that failed, and Alice is told so.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failed_send_of_our_winning_start_fails_the_verification() {
        let pair = Pair::new(Some(HeldStart { by: Side::Alice, fails: true })).await;
        pair.request_and_accept().await;

        let alice_start = tokio::spawn({
            let alice_controller = pair.alice_controller.clone();
            async move { alice_controller.start_sas_verification().await }
        });
        pair.wait_until("Alice's own start", || {
            pair.alice_delegate.count(|c| *c == Callback::StartedSas) == 1
                && pair.held_start_arrived.load(Ordering::SeqCst)
        })
        .await;

        // Bob starts too, and his start reaches Alice while hers is held.
        pair.bob_controller.start_sas_verification().await.unwrap();
        pair.queue.deliver(&pair.server, &pair.alice).await;
        assert!(
            !alice_start.is_finished(),
            "Alice's start must still be in flight here, or this test doesn't cover the race"
        );

        // Alice's request still follows her own SAS, not yet accepted.
        let request = pair.alice_controller.verification_request.read().unwrap().clone().unwrap();
        let VerificationRequestState::Transitioned { verification } = request.state() else {
            panic!("Alice's request should have moved to her SAS");
        };
        let sas = verification.sas().unwrap();
        assert!(sas.we_started());
        assert!(matches!(sas.state(), SasState::Created { .. }));

        // Now the server refuses Alice's start.
        alice_start.await.unwrap().unwrap();

        let callbacks = pair.alice_delegate.callbacks();
        assert_eq!(pair.alice_delegate.count(|c| *c == Callback::Failed), 1, "{callbacks:?}");
    }
}
