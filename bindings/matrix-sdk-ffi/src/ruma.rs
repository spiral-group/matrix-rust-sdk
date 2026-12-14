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
//
// Modified by the Spiral authors, 2026: the interactive post message type
// (com.spiral.app) and its FFI.

use std::{
    collections::{BTreeSet, HashMap},
    sync::Arc,
    time::Duration,
};

use extension_trait::extension_trait;
use matrix_sdk::attachment::{BaseAudioInfo, BaseFileInfo, BaseImageInfo, BaseVideoInfo};
use ruma::{
    KeyDerivationAlgorithm as RumaKeyDerivationAlgorithm, MatrixToUri, MatrixUri as RumaMatrixUri,
    OwnedRoomId, OwnedUserId, SecondsSinceUnixEpoch, UInt, UserId, assign,
    events::{
        GlobalAccountDataEvent as RumaGlobalAccountDataEvent,
        GlobalAccountDataEventType as RumaGlobalAccountDataEventType,
        RoomAccountDataEvent as RumaRoomAccountDataEvent,
        direct::DirectEventContent,
        fully_read::FullyReadEventContent,
        identity_server::IdentityServerEventContent,
        ignored_user_list::{IgnoredUser as RumaIgnoredUser, IgnoredUserListEventContent},
        invite_permission_config::InvitePermissionAction as RumaInvitePermissionAction,
        location::AssetType as RumaAssetType,
        marked_unread::{MarkedUnreadEventContent, UnstableMarkedUnreadEventContent},
        media_preview_config::{
            InviteAvatars as RumaInviteAvatars, MediaPreviewConfigEventContent,
            MediaPreviews as RumaMediaPreviews,
        },
        poll::start::PollKind as RumaPollKind,
        push_rules::PushRulesEventContent,
        room::{
            ImageInfo as RumaImageInfo, MediaSource as RumaMediaSource,
            ThumbnailInfo as RumaThumbnailInfo,
            message::{
                AudioInfo as RumaAudioInfo,
                AudioMessageEventContent as RumaAudioMessageEventContent,
                EmoteMessageEventContent as RumaEmoteMessageEventContent, FileInfo as RumaFileInfo,
                FileMessageEventContent as RumaFileMessageEventContent,
                FormattedBody as RumaFormattedBody,
                ImageMessageEventContent as RumaImageMessageEventContent,
                LocationMessageEventContent as RumaLocationMessageEventContent,
                MessageType as RumaMessageType,
                NoticeMessageEventContent as RumaNoticeMessageEventContent,
                RoomMessageEventContentWithoutRelation,
                TextMessageEventContent as RumaTextMessageEventContent, UnstableAmplitude,
                UnstableAudioDetailsContentBlock as RumaUnstableAudioDetailsContentBlock,
                UnstableVoiceContentBlock as RumaUnstableVoiceContentBlock,
                VideoInfo as RumaVideoInfo,
                VideoMessageEventContent as RumaVideoMessageEventContent,
            },
        },
        rtc::notification::{
            CallIntent as RumaCallIntent, NotificationType as RumaNotificationType,
        },
        secret_storage::{
            default_key::SecretStorageDefaultKeyEventContent,
            key::{
                PassPhrase as RumaPassPhrase,
                SecretStorageEncryptionAlgorithm as RumaSecretStorageEncryptionAlgorithm,
                SecretStorageKeyEventContent,
                SecretStorageV1AesHmacSha2Properties as RumaSecretStorageV1AesHmacSha2Properties,
            },
        },
        tag::{
            TagEventContent, TagInfo as RumaTagInfo, TagName as RumaTagName,
            UserTagName as RumaUserTagName,
        },
    },
    matrix_uri::MatrixId as RumaMatrixId,
    presence::PresenceState as RumaPresenceState,
    profile::{CallProfileField, StatusProfileField},
    push::{
        ConditionalPushRule as RumaConditionalPushRule, PatternedPushRule as RumaPatternedPushRule,
        Ruleset as RumaRuleset, SimplePushRule as RumaSimplePushRule,
    },
    serde::JsonObject,
};
use tracing::info;

use crate::{
    error::{ClientError, MediaInfoError},
    helpers::unwrap_or_clone_arc,
    notification_settings::{Action, PushCondition},
    timeline::MessageContent,
    utils::u64_to_uint,
};

#[derive(uniffi::Enum)]
pub enum AuthData {
    /// Password-based authentication (`m.login.password`).
    Password { password_details: AuthDataPasswordDetails },
    /// OAuth authentication (`m.oauth`).
    OAuth { session: String },
}

#[derive(uniffi::Record)]
pub struct AuthDataPasswordDetails {
    /// One of the user's identifiers.
    identifier: String,

    /// The plaintext password.
    password: String,

    /// The UIAA session token.
    session: String,
}

impl From<AuthData> for ruma::api::client::uiaa::AuthData {
    fn from(value: AuthData) -> ruma::api::client::uiaa::AuthData {
        match value {
            AuthData::Password { password_details } => {
                let user_id = ruma::UserId::parse(password_details.identifier).unwrap();

                ruma::api::client::uiaa::AuthData::Password(
                    assign!(ruma::api::client::uiaa::Password::new(
                    user_id.into(),
                    password_details.password,
                ), { session: Some(password_details.session) }),
                )
            }
            AuthData::OAuth { session } => ruma::api::client::uiaa::AuthData::OAuth(
                assign!(ruma::api::client::uiaa::OAuth::new(), { session: Some(session) }),
            ),
        }
    }
}

/// Parse a matrix entity from a given URI, be it either a `matrix.to` link or a
/// `matrix:` URI
#[matrix_sdk_ffi_macros::export]
pub fn parse_matrix_entity_from(uri: String) -> Option<MatrixEntity> {
    if let Ok(matrix_uri) = RumaMatrixUri::parse(&uri) {
        return Some(MatrixEntity {
            id: matrix_uri.id().into(),
            via: matrix_uri.via().iter().map(|via| via.to_string()).collect(),
        });
    }

    if let Ok(matrix_to_uri) = MatrixToUri::parse(&uri) {
        return Some(MatrixEntity {
            id: matrix_to_uri.id().into(),
            via: matrix_to_uri.via().iter().map(|via| via.to_string()).collect(),
        });
    }

    None
}

/// A Matrix entity that can be a room, room alias, user, or event, and a list
/// of via servers.
#[derive(uniffi::Record)]
pub struct MatrixEntity {
    id: MatrixId,
    via: Vec<String>,
}

/// A Matrix ID that can be a room, room alias, user, or event.
#[derive(Clone, uniffi::Enum)]
pub enum MatrixId {
    Room { id: String },
    RoomAlias { alias: String },
    User { id: String },
    EventOnRoomId { room_id: String, event_id: String },
    EventOnRoomAlias { alias: String, event_id: String },
}

impl From<&RumaMatrixId> for MatrixId {
    fn from(value: &RumaMatrixId) -> Self {
        match value {
            RumaMatrixId::User(id) => MatrixId::User { id: id.to_string() },
            RumaMatrixId::Room(id) => MatrixId::Room { id: id.to_string() },
            RumaMatrixId::RoomAlias(id) => MatrixId::RoomAlias { alias: id.to_string() },

            RumaMatrixId::Event(room_id_or_alias, event_id) => {
                if room_id_or_alias.is_room_id() {
                    MatrixId::EventOnRoomId {
                        room_id: room_id_or_alias.to_string(),
                        event_id: event_id.to_string(),
                    }
                } else if room_id_or_alias.is_room_alias_id() {
                    MatrixId::EventOnRoomAlias {
                        alias: room_id_or_alias.to_string(),
                        event_id: event_id.to_string(),
                    }
                } else {
                    panic!("Unexpected MatrixId type: {room_id_or_alias:?}")
                }
            }
            _ => panic!("Unexpected MatrixId type: {value:?}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, uniffi::Enum, Default)]
pub enum PresenceState {
    Online,
    Offline,
    #[default]
    Unavailable,
}

impl From<PresenceState> for RumaPresenceState {
    fn from(value: PresenceState) -> Self {
        match value {
            PresenceState::Online => Self::Online,
            PresenceState::Offline => Self::Offline,
            PresenceState::Unavailable => Self::Unavailable,
        }
    }
}

impl From<RumaPresenceState> for PresenceState {
    fn from(value: RumaPresenceState) -> Self {
        match value {
            RumaPresenceState::Online => Self::Online,
            RumaPresenceState::Offline => Self::Offline,
            RumaPresenceState::Unavailable => Self::Unavailable,
            _ => Self::default(),
        }
    }
}

/// A user-set status (MSC4426 `m.status` profile field value).
#[derive(Debug, Clone, uniffi::Record)]
pub struct UserStatus {
    pub emoji: String,
    pub text: String,
}

impl From<UserStatus> for StatusProfileField {
    fn from(value: UserStatus) -> Self {
        Self::new(value.text, value.emoji)
    }
}

impl From<StatusProfileField> for UserStatus {
    fn from(value: StatusProfileField) -> Self {
        Self { emoji: value.emoji, text: value.text }
    }
}

/// The user's call indicator (MSC4426 `m.call` profile field value).
///
/// Presence of a `UserCall` value means the user is in a call. The optional
/// `call_joined_ts` is the Unix-epoch seconds when they joined, if known.
#[derive(Debug, Clone, uniffi::Record)]
pub struct UserCall {
    pub call_joined_ts: Option<u64>,
}

impl From<CallProfileField> for UserCall {
    fn from(value: CallProfileField) -> Self {
        Self { call_joined_ts: value.call_joined_ts.map(|ts| u64::from(ts.get())) }
    }
}

impl From<UserCall> for CallProfileField {
    fn from(value: UserCall) -> Self {
        let mut field = CallProfileField::new();
        field.call_joined_ts = value
            .call_joined_ts
            .map(|secs| SecondsSinceUnixEpoch(UInt::try_from(secs).unwrap_or_default()));
        field
    }
}

#[matrix_sdk_ffi_macros::export]
pub fn message_event_content_new(
    msgtype: MessageType,
) -> Result<Arc<RoomMessageEventContentWithoutRelation>, ClientError> {
    Ok(Arc::new(RoomMessageEventContentWithoutRelation::new(msgtype.try_into()?)))
}

#[matrix_sdk_ffi_macros::export]
pub fn message_event_content_from_markdown(
    md: String,
) -> Arc<RoomMessageEventContentWithoutRelation> {
    Arc::new(RoomMessageEventContentWithoutRelation::new(RumaMessageType::text_markdown(md)))
}

#[matrix_sdk_ffi_macros::export]
pub fn message_event_content_from_markdown_as_emote(
    md: String,
) -> Arc<RoomMessageEventContentWithoutRelation> {
    Arc::new(RoomMessageEventContentWithoutRelation::new(RumaMessageType::emote_markdown(md)))
}

#[matrix_sdk_ffi_macros::export]
pub fn message_event_content_from_html(
    body: String,
    html_body: String,
) -> Arc<RoomMessageEventContentWithoutRelation> {
    Arc::new(RoomMessageEventContentWithoutRelation::new(RumaMessageType::text_html(
        body, html_body,
    )))
}

#[matrix_sdk_ffi_macros::export]
pub fn message_event_content_from_html_as_emote(
    body: String,
    html_body: String,
) -> Arc<RoomMessageEventContentWithoutRelation> {
    Arc::new(RoomMessageEventContentWithoutRelation::new(RumaMessageType::emote_html(
        body, html_body,
    )))
}

#[derive(Clone, uniffi::Object)]
pub struct MediaSource {
    pub(crate) media_source: RumaMediaSource,
}

#[matrix_sdk_ffi_macros::export]
impl MediaSource {
    #[uniffi::constructor]
    pub fn from_url(url: String) -> Result<Arc<MediaSource>, ClientError> {
        let media_source = RumaMediaSource::Plain(url.into());
        media_source.verify()?;

        Ok(Arc::new(MediaSource { media_source }))
    }

    pub fn url(&self) -> String {
        self.media_source.url()
    }

    // Used on Element X Android
    #[uniffi::constructor]
    pub fn from_json(json: String) -> Result<Arc<Self>, ClientError> {
        let media_source: RumaMediaSource = serde_json::from_str(&json)?;
        media_source.verify()?;

        Ok(Arc::new(MediaSource { media_source }))
    }

    // Used on Element X Android
    pub fn to_json(&self) -> String {
        serde_json::to_string(&self.media_source)
            .expect("Media source should always be serializable ")
    }
}

impl TryFrom<RumaMediaSource> for MediaSource {
    type Error = ClientError;

    fn try_from(value: RumaMediaSource) -> Result<Self, Self::Error> {
        value.verify()?;
        Ok(Self { media_source: value })
    }
}

impl TryFrom<&RumaMediaSource> for MediaSource {
    type Error = ClientError;

    fn try_from(value: &RumaMediaSource) -> Result<Self, Self::Error> {
        value.verify()?;
        Ok(Self { media_source: value.clone() })
    }
}

impl From<MediaSource> for RumaMediaSource {
    fn from(value: MediaSource) -> Self {
        value.media_source
    }
}

#[extension_trait]
pub(crate) impl MediaSourceExt for RumaMediaSource {
    fn verify(&self) -> Result<(), ClientError> {
        match self {
            RumaMediaSource::Plain(url) => {
                url.validate().map_err(ClientError::from_err)?;
            }
            RumaMediaSource::Encrypted(file) => {
                file.url.validate().map_err(ClientError::from_err)?;
            }
        }

        Ok(())
    }

    fn url(&self) -> String {
        match self {
            RumaMediaSource::Plain(url) => url.to_string(),
            RumaMediaSource::Encrypted(file) => file.url.to_string(),
        }
    }
}

#[extension_trait]
pub impl RoomMessageEventContentWithoutRelationExt for RoomMessageEventContentWithoutRelation {
    fn with_mentions(self: Arc<Self>, mentions: Mentions) -> Arc<Self> {
        let mut content = unwrap_or_clone_arc(self);
        content.mentions = Some(mentions.into());
        Arc::new(content)
    }
}

#[derive(Clone)]
pub struct Mentions {
    pub user_ids: Vec<String>,
    pub room: bool,
}

impl From<Mentions> for ruma::events::Mentions {
    fn from(value: Mentions) -> Self {
        let mut user_ids = BTreeSet::<OwnedUserId>::new();
        for user_id in value.user_ids {
            if let Ok(user_id) = UserId::parse(user_id) {
                user_ids.insert(user_id);
            }
        }
        let mut result = Self::default();
        result.user_ids = user_ids;
        result.room = value.room;
        result
    }
}

#[derive(Clone, uniffi::Enum)]
pub enum MessageType {
    Emote {
        content: EmoteMessageContent,
    },
    Image {
        content: ImageMessageContent,
    },
    Audio {
        content: AudioMessageContent,
    },
    Video {
        content: VideoMessageContent,
    },
    File {
        content: FileMessageContent,
    },
    #[cfg(feature = "unstable-msc4274")]
    Gallery {
        content: GalleryMessageContent,
    },
    Notice {
        content: NoticeMessageContent,
    },
    Text {
        content: TextMessageContent,
    },
    Location {
        content: LocationContent,
    },
    /// SPIRAL (Brief 0066, ADR-0007): an Interactive Post.
    ///
    /// A first-class message type, beside `Image` and `Location`, because that
    /// is what it is: content a person published. Modelling it as `Other` and
    /// re-parsing the raw event in each client would leave every reader to
    /// rediscover the same shape — and to get it subtly differently.
    InteractivePost {
        content: InteractivePostContent,
    },
    /// Brief 0066 step 6 — a generated post the owner previews and
    /// publishes; the agent wrote it into the owner's DM thread.
    InteractiveDraft {
        content: InteractiveDraftContent,
    },
    /// Any msgtype the SDK has no type for. `data` is the rest of the
    /// content as a JSON object string (`body` and `msgtype` removed), so a
    /// client can render its own custom messages from their variables —
    /// Spiral's `com.spiral.notice` (Brief 0073): the server sends the
    /// facts, the client the words, in the reader's language. `"{}"` when
    /// there is nothing beyond the body.
    Other {
        msgtype: String,
        body: String,
        data: String,
    },
}

/// The extra keys of a custom message as a JSON string for
/// `MessageType::Other`.
fn custom_data_json(value: &RumaMessageType) -> String {
    serde_json::to_string(&*value.data()).unwrap_or_else(|_| "{}".to_owned())
}

/// From MSC2530:
/// https://github.com/matrix-org/matrix-spec-proposals/blob/main/proposals/2530-body-as-caption.md
/// If the filename field is present in a media message, clients should treat
/// body as a caption instead of a file name. Otherwise, the body is the file
/// name.
///
/// So:
///
/// - if a media has a filename and a caption, the body is the caption, filename
///   is its own field.
/// - if a media only has a filename, then body is the filename.
fn get_body_and_filename(filename: String, caption: Option<String>) -> (String, Option<String>) {
    if let Some(caption) = caption { (caption, Some(filename)) } else { (filename, None) }
}

impl TryFrom<MessageType> for RumaMessageType {
    type Error = ClientError;

    fn try_from(value: MessageType) -> Result<Self, Self::Error> {
        Ok(match value {
            MessageType::Emote { content } => {
                Self::Emote(assign!(RumaEmoteMessageEventContent::plain(content.body), {
                    formatted: content.formatted.map(Into::into),
                }))
            }
            MessageType::Image { content } => Self::Image(content.into()),
            MessageType::Audio { content } => Self::Audio(content.into()),
            MessageType::Video { content } => Self::Video(content.into()),
            MessageType::File { content } => Self::File(content.into()),
            #[cfg(feature = "unstable-msc4274")]
            MessageType::Gallery { content } => Self::Gallery(content.try_into()?),
            MessageType::Notice { content } => {
                Self::Notice(assign!(RumaNoticeMessageEventContent::plain(content.body), {
                    formatted: content.formatted.map(Into::into),
                }))
            }
            MessageType::Text { content } => {
                Self::Text(assign!(RumaTextMessageEventContent::plain(content.body), {
                    formatted: content.formatted.map(Into::into),
                }))
            }
            MessageType::Location { content } => {
                Self::Location(RumaLocationMessageEventContent::new(content.body, content.geo_uri))
            }
            MessageType::InteractivePost { content } => {
                let body = content.body.clone();
                Self::new(crate::spiral_apps::APP_MSGTYPE, body, content.into())?
            }
            MessageType::InteractiveDraft { content } => {
                let body = content.body.clone();
                Self::new(crate::spiral_apps::DRAFT_MSGTYPE, body, content.into())?
            }
            MessageType::Other { msgtype, body, data } => {
                let data: JsonObject = serde_json::from_str(&data).unwrap_or_default();
                Self::new(&msgtype, body, data)?
            }
        })
    }
}

impl TryFrom<RumaMessageType> for MessageType {
    type Error = ClientError;

    fn try_from(value: RumaMessageType) -> Result<Self, Self::Error> {
        Ok(match value {
            RumaMessageType::Emote(c) => MessageType::Emote {
                content: EmoteMessageContent {
                    body: c.body.clone(),
                    formatted: c.formatted.as_ref().map(Into::into),
                },
            },
            RumaMessageType::Image(c) => MessageType::Image { content: c.try_into()? },
            RumaMessageType::Audio(c) => MessageType::Audio { content: c.try_into()? },
            RumaMessageType::Video(c) => MessageType::Video { content: c.try_into()? },
            RumaMessageType::File(c) => MessageType::File { content: c.try_into()? },
            #[cfg(feature = "unstable-msc4274")]
            RumaMessageType::Gallery(c) => MessageType::Gallery { content: c.try_into()? },
            RumaMessageType::Notice(c) => MessageType::Notice {
                content: NoticeMessageContent {
                    body: c.body.clone(),
                    formatted: c.formatted.as_ref().map(Into::into),
                },
            },
            RumaMessageType::Text(c) => MessageType::Text {
                content: TextMessageContent {
                    body: c.body.clone(),
                    formatted: c.formatted.as_ref().map(Into::into),
                },
            },
            RumaMessageType::Location(c) => {
                let (description, zoom_level) =
                    c.location.map(|loc| (loc.description, loc.zoom_level)).unwrap_or((None, None));
                MessageType::Location {
                    content: LocationContent {
                        body: c.body,
                        geo_uri: c.geo_uri,
                        description,
                        zoom_level: zoom_level.and_then(|z| z.get().try_into().ok()),
                        asset: c.asset.map(|a| a.type_).into(),
                    },
                }
            }
            RumaMessageType::_Custom(_) if value.msgtype() == crate::spiral_apps::DRAFT_MSGTYPE => {
                match InteractiveDraftContent::from_message(value.body(), &value.data()) {
                    Some(content) => MessageType::InteractiveDraft { content },
                    None => MessageType::Other {
                        msgtype: value.msgtype().to_owned(),
                        body: value.body().to_owned(),
                        data: custom_data_json(&value),
                    },
                }
            }
            RumaMessageType::_Custom(_) if value.msgtype() == crate::spiral_apps::APP_MSGTYPE => {
                match InteractivePostContent::from_message(value.body(), &value.data()) {
                    Some(content) => MessageType::InteractivePost { content },
                    // A post missing what it needs to run is not a degraded
                    // post; it is one no client could start. It travels on as
                    // an ordinary unknown message, which still shows its body.
                    None => MessageType::Other {
                        msgtype: value.msgtype().to_owned(),
                        body: value.body().to_owned(),
                        data: custom_data_json(&value),
                    },
                }
            }
            _ => MessageType::Other {
                msgtype: value.msgtype().to_owned(),
                body: value.body().to_owned(),
                data: custom_data_json(&value),
            },
        })
    }
}

#[derive(Clone, uniffi::Enum)]
pub enum RtcNotificationType {
    Ring,
    Notification,
}

impl From<RumaNotificationType> for RtcNotificationType {
    fn from(val: RumaNotificationType) -> Self {
        match val {
            RumaNotificationType::Ring => Self::Ring,
            _ => Self::Notification,
        }
    }
}

impl From<RtcNotificationType> for RumaNotificationType {
    fn from(value: RtcNotificationType) -> Self {
        match value {
            RtcNotificationType::Ring => RumaNotificationType::Ring,
            RtcNotificationType::Notification => RumaNotificationType::Notification,
        }
    }
}

#[derive(Clone, uniffi::Enum)]
pub enum RtcCallIntent {
    Video,
    Audio,
}

impl From<RumaCallIntent> for RtcCallIntent {
    fn from(val: RumaCallIntent) -> Self {
        match val {
            RumaCallIntent::Audio => Self::Audio,
            // No support for custom intents, so we can just use video as default
            _ => Self::Video,
        }
    }
}

impl From<RtcCallIntent> for RumaCallIntent {
    fn from(value: RtcCallIntent) -> Self {
        match value {
            RtcCallIntent::Video => RumaCallIntent::Video,
            RtcCallIntent::Audio => RumaCallIntent::Audio,
        }
    }
}

#[derive(Clone, uniffi::Record)]
pub struct EmoteMessageContent {
    pub body: String,
    pub formatted: Option<FormattedBody>,
}

#[derive(Clone, uniffi::Record)]
pub struct ImageMessageContent {
    /// The computed filename, for use in a client.
    pub filename: String,
    pub caption: Option<String>,
    pub formatted_caption: Option<FormattedBody>,
    pub source: Arc<MediaSource>,
    pub info: Option<ImageInfo>,
}

impl From<ImageMessageContent> for RumaImageMessageEventContent {
    fn from(value: ImageMessageContent) -> Self {
        let (body, filename) = get_body_and_filename(value.filename, value.caption);
        let mut event_content = Self::new(body, (*value.source).clone().into())
            .info(value.info.map(Into::into).map(Box::new));
        event_content.formatted = value.formatted_caption.map(Into::into);
        event_content.filename = filename;
        event_content
    }
}

impl TryFrom<RumaImageMessageEventContent> for ImageMessageContent {
    type Error = ClientError;

    fn try_from(value: RumaImageMessageEventContent) -> Result<Self, Self::Error> {
        Ok(Self {
            filename: value.filename().to_owned(),
            caption: value.caption().map(str::to_owned),
            formatted_caption: value.formatted_caption().map(Into::into),
            source: Arc::new(value.source.try_into()?),
            info: value.info.as_deref().map(TryInto::try_into).transpose()?,
        })
    }
}

#[derive(Clone, uniffi::Record)]
pub struct AudioMessageContent {
    /// The computed filename, for use in a client.
    pub filename: String,
    pub caption: Option<String>,
    pub formatted_caption: Option<FormattedBody>,
    pub source: Arc<MediaSource>,
    pub info: Option<AudioInfo>,
    pub audio: Option<UnstableAudioDetailsContent>,
    pub voice: Option<UnstableVoiceContent>,
}

impl From<AudioMessageContent> for RumaAudioMessageEventContent {
    fn from(value: AudioMessageContent) -> Self {
        let (body, filename) = get_body_and_filename(value.filename, value.caption);
        let mut event_content = Self::new(body, (*value.source).clone().into())
            .info(value.info.map(Into::into).map(Box::new));
        event_content.formatted = value.formatted_caption.map(Into::into);
        event_content.filename = filename;
        event_content.audio = value.audio.map(Into::into);
        event_content.voice = value.voice.map(Into::into);
        event_content
    }
}

impl TryFrom<RumaAudioMessageEventContent> for AudioMessageContent {
    type Error = ClientError;

    fn try_from(value: RumaAudioMessageEventContent) -> Result<Self, Self::Error> {
        Ok(Self {
            filename: value.filename().to_owned(),
            caption: value.caption().map(str::to_owned),
            formatted_caption: value.formatted_caption().map(Into::into),
            source: Arc::new(value.source.try_into()?),
            info: value.info.as_deref().map(Into::into),
            audio: value.audio.map(Into::into),
            voice: value.voice.map(Into::into),
        })
    }
}

#[derive(Clone, uniffi::Record)]
pub struct VideoMessageContent {
    /// The computed filename, for use in a client.
    pub filename: String,
    pub caption: Option<String>,
    pub formatted_caption: Option<FormattedBody>,
    pub source: Arc<MediaSource>,
    pub info: Option<VideoInfo>,
    /// Whether this video should be displayed as a circle video
    /// ([MSC4546](https://github.com/matrix-org/matrix-spec-proposals/pull/4546)).
    ///
    /// Defaults to `false`.
    #[cfg(feature = "unstable-msc4546")]
    #[uniffi(default = false)]
    pub circle: bool,
}

impl From<VideoMessageContent> for RumaVideoMessageEventContent {
    fn from(value: VideoMessageContent) -> Self {
        let (body, filename) = get_body_and_filename(value.filename, value.caption);
        let mut event_content = Self::new(body, (*value.source).clone().into())
            .info(value.info.map(Into::into).map(Box::new));
        event_content.formatted = value.formatted_caption.map(Into::into);
        event_content.filename = filename;
        #[cfg(feature = "unstable-msc4546")]
        {
            event_content.circle = value.circle;
        }
        event_content
    }
}

impl TryFrom<RumaVideoMessageEventContent> for VideoMessageContent {
    type Error = ClientError;

    fn try_from(value: RumaVideoMessageEventContent) -> Result<Self, Self::Error> {
        Ok(Self {
            filename: value.filename().to_owned(),
            caption: value.caption().map(str::to_owned),
            formatted_caption: value.formatted_caption().map(Into::into),
            source: Arc::new(value.source.try_into()?),
            info: value.info.as_deref().map(TryInto::try_into).transpose()?,
            #[cfg(feature = "unstable-msc4546")]
            circle: value.circle,
        })
    }
}

#[derive(Clone, uniffi::Record)]
pub struct FileMessageContent {
    /// The computed filename, for use in a client.
    pub filename: String,
    pub caption: Option<String>,
    pub formatted_caption: Option<FormattedBody>,
    pub source: Arc<MediaSource>,
    pub info: Option<FileInfo>,
}

impl From<FileMessageContent> for RumaFileMessageEventContent {
    fn from(value: FileMessageContent) -> Self {
        let (body, filename) = get_body_and_filename(value.filename, value.caption);
        let mut event_content = Self::new(body, (*value.source).clone().into())
            .info(value.info.map(Into::into).map(Box::new));
        event_content.formatted = value.formatted_caption.map(Into::into);
        event_content.filename = filename;
        event_content
    }
}

impl TryFrom<RumaFileMessageEventContent> for FileMessageContent {
    type Error = ClientError;

    fn try_from(value: RumaFileMessageEventContent) -> Result<Self, Self::Error> {
        Ok(Self {
            filename: value.filename().to_owned(),
            caption: value.caption().map(str::to_owned),
            formatted_caption: value.formatted_caption().map(Into::into),
            source: Arc::new(value.source.try_into()?),
            info: value.info.as_deref().map(TryInto::try_into).transpose()?,
        })
    }
}

#[derive(Clone, uniffi::Record)]
pub struct ImageInfo {
    pub height: Option<u64>,
    pub width: Option<u64>,
    pub mimetype: Option<String>,
    pub size: Option<u64>,
    pub thumbnail_info: Option<ThumbnailInfo>,
    pub thumbnail_source: Option<Arc<MediaSource>>,
    pub blurhash: Option<String>,
    pub is_animated: Option<bool>,
}

impl From<ImageInfo> for RumaImageInfo {
    fn from(value: ImageInfo) -> Self {
        assign!(RumaImageInfo::new(), {
            height: value.height.map(u64_to_uint),
            width: value.width.map(u64_to_uint),
            mimetype: value.mimetype,
            size: value.size.map(u64_to_uint),
            thumbnail_info: value.thumbnail_info.map(Into::into).map(Box::new),
            thumbnail_source: value.thumbnail_source.map(|source| (*source).clone().into()),
            blurhash: value.blurhash,
            is_animated: value.is_animated,
        })
    }
}

impl TryFrom<&ImageInfo> for BaseImageInfo {
    type Error = MediaInfoError;

    fn try_from(value: &ImageInfo) -> Result<Self, MediaInfoError> {
        Ok(BaseImageInfo {
            height: value
                .height
                .map(UInt::try_from)
                .transpose()
                .map_err(|_| MediaInfoError::InvalidField)?,
            width: value
                .width
                .map(UInt::try_from)
                .transpose()
                .map_err(|_| MediaInfoError::InvalidField)?,
            size: value
                .size
                .map(UInt::try_from)
                .transpose()
                .map_err(|_| MediaInfoError::InvalidField)?,
            blurhash: value.blurhash.clone(),
            is_animated: value.is_animated,
        })
    }
}

#[derive(Clone, uniffi::Record)]
pub struct AudioInfo {
    pub duration: Option<Duration>,
    pub size: Option<u64>,
    pub mimetype: Option<String>,
}

impl From<AudioInfo> for RumaAudioInfo {
    fn from(value: AudioInfo) -> Self {
        assign!(RumaAudioInfo::new(), {
            duration: value.duration,
            size: value.size.map(u64_to_uint),
            mimetype: value.mimetype,
        })
    }
}

impl TryFrom<&AudioInfo> for BaseAudioInfo {
    type Error = MediaInfoError;

    fn try_from(value: &AudioInfo) -> Result<Self, MediaInfoError> {
        Ok(BaseAudioInfo {
            duration: value.duration,
            size: value
                .size
                .map(UInt::try_from)
                .transpose()
                .map_err(|_| MediaInfoError::InvalidField)?,
            waveform: None,
        })
    }
}

#[derive(Clone, uniffi::Record)]
pub struct UnstableAudioDetailsContent {
    pub duration: Duration,
    pub waveform: Vec<u16>,
}

impl From<RumaUnstableAudioDetailsContentBlock> for UnstableAudioDetailsContent {
    fn from(details: RumaUnstableAudioDetailsContentBlock) -> Self {
        Self {
            duration: details.duration,
            waveform: details
                .waveform
                .iter()
                .map(|x| u16::try_from(x.get()).unwrap_or(0))
                .collect(),
        }
    }
}

impl From<UnstableAudioDetailsContent> for RumaUnstableAudioDetailsContentBlock {
    fn from(details: UnstableAudioDetailsContent) -> Self {
        Self::new(
            details.duration,
            details.waveform.iter().map(|x| UnstableAmplitude::new(x.to_owned())).collect(),
        )
    }
}

#[derive(Clone, uniffi::Record)]
pub struct UnstableVoiceContent {}

impl From<RumaUnstableVoiceContentBlock> for UnstableVoiceContent {
    fn from(_details: RumaUnstableVoiceContentBlock) -> Self {
        Self {}
    }
}

impl From<UnstableVoiceContent> for RumaUnstableVoiceContentBlock {
    fn from(_details: UnstableVoiceContent) -> Self {
        Self::new()
    }
}

#[derive(Clone, uniffi::Record)]
pub struct VideoInfo {
    pub duration: Option<Duration>,
    pub height: Option<u64>,
    pub width: Option<u64>,
    pub mimetype: Option<String>,
    pub size: Option<u64>,
    pub thumbnail_info: Option<ThumbnailInfo>,
    pub thumbnail_source: Option<Arc<MediaSource>>,
    pub blurhash: Option<String>,
    /// Whether this video should be displayed as a circle video
    /// ([MSC4546](https://github.com/matrix-org/matrix-spec-proposals/pull/4546)).
    ///
    /// Defaults to `false`.
    #[cfg(feature = "unstable-msc4546")]
    #[uniffi(default = false)]
    pub circle: bool,
}

impl From<VideoInfo> for RumaVideoInfo {
    fn from(value: VideoInfo) -> Self {
        assign!(RumaVideoInfo::new(), {
            duration: value.duration,
            height: value.height.map(u64_to_uint),
            width: value.width.map(u64_to_uint),
            mimetype: value.mimetype,
            size: value.size.map(u64_to_uint),
            thumbnail_info: value.thumbnail_info.map(Into::into).map(Box::new),
            thumbnail_source: value.thumbnail_source.map(|source| (*source).clone().into()),
            blurhash: value.blurhash,
        })
    }
}

impl TryFrom<&VideoInfo> for BaseVideoInfo {
    type Error = MediaInfoError;

    fn try_from(value: &VideoInfo) -> Result<Self, MediaInfoError> {
        Ok(BaseVideoInfo {
            duration: value.duration,
            height: value
                .height
                .map(UInt::try_from)
                .transpose()
                .map_err(|_| MediaInfoError::InvalidField)?,
            width: value
                .width
                .map(UInt::try_from)
                .transpose()
                .map_err(|_| MediaInfoError::InvalidField)?,
            size: value
                .size
                .map(UInt::try_from)
                .transpose()
                .map_err(|_| MediaInfoError::InvalidField)?,
            blurhash: value.blurhash.clone(),
            #[cfg(feature = "unstable-msc4546")]
            circle: value.circle,
        })
    }
}

#[derive(Clone, uniffi::Record)]
pub struct FileInfo {
    pub mimetype: Option<String>,
    pub size: Option<u64>,
    pub thumbnail_info: Option<ThumbnailInfo>,
    pub thumbnail_source: Option<Arc<MediaSource>>,
}

impl From<FileInfo> for RumaFileInfo {
    fn from(value: FileInfo) -> Self {
        assign!(RumaFileInfo::new(), {
            mimetype: value.mimetype,
            size: value.size.map(u64_to_uint),
            thumbnail_info: value.thumbnail_info.map(Into::into).map(Box::new),
            thumbnail_source: value.thumbnail_source.map(|source| (*source).clone().into()),
        })
    }
}

impl TryFrom<&FileInfo> for BaseFileInfo {
    type Error = MediaInfoError;

    fn try_from(value: &FileInfo) -> Result<Self, MediaInfoError> {
        Ok(BaseFileInfo {
            size: value
                .size
                .map(UInt::try_from)
                .transpose()
                .map_err(|_| MediaInfoError::InvalidField)?,
        })
    }
}

#[derive(Clone, uniffi::Record)]
pub struct ThumbnailInfo {
    pub height: Option<u64>,
    pub width: Option<u64>,
    pub mimetype: Option<String>,
    pub size: Option<u64>,
}

impl From<ThumbnailInfo> for RumaThumbnailInfo {
    fn from(value: ThumbnailInfo) -> Self {
        assign!(RumaThumbnailInfo::new(), {
            height: value.height.map(u64_to_uint),
            width: value.width.map(u64_to_uint),
            mimetype: value.mimetype,
            size: value.size.map(u64_to_uint),
        })
    }
}

#[derive(Clone, uniffi::Record)]
pub struct NoticeMessageContent {
    pub body: String,
    pub formatted: Option<FormattedBody>,
}

#[derive(Clone, uniffi::Record)]
pub struct TextMessageContent {
    pub body: String,
    pub formatted: Option<FormattedBody>,
}

#[derive(Clone, uniffi::Record)]
pub struct LocationContent {
    pub body: String,
    pub geo_uri: String,
    pub description: Option<String>,
    pub zoom_level: Option<u8>,
    pub asset: AssetType,
}

/// SPIRAL (Brief 0066, ADR-0007 § 5.1): what a post says about its artifact,
/// before any of it is fetched.
///
/// Everything here is read from the event, so a row can be sized and named
/// without a network round trip. What the bytes turn out to be is the client's
/// business; this only carries what the sender claimed.
#[derive(Clone, uniffi::Record)]
pub struct InteractivePostContent {
    /// The `body` every message carries. What clients that do not know this
    /// msgtype will show, and the fallback name for those that do.
    pub body: String,
    pub app_id: String,
    /// Runtime major version the artifact was written against.
    pub runtime: String,
    /// Shown on the card and in a room list while nothing is running.
    pub title: String,
    /// `w:h`. Lets a row take its final size before the artifact loads.
    pub aspect: String,
    pub state_channel: String,
    /// Lowercase hex SHA-256 of the packed artifact.
    pub sha256: String,
    /// `mxc://` when the room is not encrypted.
    pub url: Option<String>,
    /// An `EncryptedFile`, as JSON, when it is.
    pub file_json: Option<String>,
}

impl From<InteractivePostContent> for JsonObject {
    /// The fields that travel BESIDE `msgtype` and `body`.
    ///
    /// `body` is not repeated here: `RumaMessageType::new` writes it, and a
    /// second copy in the data would be a second source of truth for the one
    /// string every other client renders.
    fn from(content: InteractivePostContent) -> Self {
        let mut data = JsonObject::new();
        data.insert("app_id".to_owned(), content.app_id.into());
        data.insert("runtime".to_owned(), content.runtime.into());
        data.insert("title".to_owned(), content.title.into());
        data.insert("aspect".to_owned(), content.aspect.into());
        data.insert("state_channel".to_owned(), content.state_channel.into());
        data.insert("sha256".to_owned(), content.sha256.into());

        if let Some(url) = content.url {
            data.insert("url".to_owned(), url.into());
        }

        // Parsed back, not stored as a string: `file` is an object in the
        // event, and shipping it as text would make every reader unwrap it.
        if let Some(file_json) = content.file_json
            && let Ok(file) = serde_json::from_str::<serde_json::Value>(&file_json)
        {
            data.insert("file".to_owned(), file);
        }

        data
    }
}

impl InteractivePostContent {
    /// Read a post out of a custom message's data.
    ///
    /// `None` when the claim is incomplete — no app, no digest, or nowhere to
    /// fetch from, each blank counting as missing. Refusing here keeps every
    /// client from having to decide separately what half a post means; the
    /// rule is `spiral_app_artifact::claims_a_post`, the one the crate's raw
    /// `is_post` keeps too.
    pub(crate) fn from_message(
        body: &str,
        data: &serde_json::Map<String, serde_json::Value>,
    ) -> Option<Self> {
        fn filled(text: Option<&str>) -> Option<&str> {
            text.filter(|value| !spiral_app_artifact::is_blank(value))
        }
        let text = |key: &str| data.get(key).and_then(|value| value.as_str());
        let non_empty = |key: &str| text(key).filter(|value| !value.is_empty());
        let file_url =
            data.get("file").and_then(|file| file.get("url")).and_then(|url| url.as_str());

        if !spiral_app_artifact::claims_a_post(
            text("app_id"),
            text("sha256"),
            text("url"),
            file_url,
        ) {
            return None;
        }
        let app_id = text("app_id")?.to_owned();
        let sha256 = text("sha256")?.to_owned();
        let url = filled(text("url")).map(ToOwned::to_owned);
        let file_json = data
            .get("file")
            .filter(|_| filled(file_url).is_some())
            .and_then(|file| serde_json::to_string(file).ok());

        Some(Self {
            body: body.to_owned(),
            title: filled(text("title")).unwrap_or(body).to_owned(),
            app_id,
            runtime: non_empty("runtime").unwrap_or("1").to_owned(),
            aspect: non_empty("aspect").unwrap_or("1:1").to_owned(),
            state_channel: non_empty("state_channel").unwrap_or("matrix").to_owned(),
            sha256,
            url,
            file_json,
        })
    }
}

/// Brief 0066 step 6 — what a draft carries: everything the client needs
/// to preview it (source + manifest) and to publish it (the manifest TEXT
/// to pack as is, and the digest the agent computed from that packing).
#[derive(Clone, uniffi::Record)]
pub struct InteractiveDraftContent {
    pub body: String,
    pub title: String,
    pub aspect: String,
    /// The manifest exactly as the agent serialised it — carried in the
    /// event as a STRING, not an object, because `serde_json` here does
    /// not preserve key order and a re-serialised manifest would pack to
    /// a different digest than the agent's.
    pub manifest_json: String,
    pub source: String,
    /// Lowercase hex SHA-256 of `pack(manifest_json, source)`.
    pub sha256: String,
    /// 1 for the first draft in a thread, 2 for the next change, …
    pub version: u32,
    /// The agent that generated it, when it says.
    pub generated_by_agent_id: Option<String>,
    /// The room the post is FOR — copied by the agent from the request at
    /// the root of the thread, so the client can publish there from the
    /// draft's row without asking again.
    pub target_room_id: Option<String>,
}

impl From<InteractiveDraftContent> for JsonObject {
    fn from(content: InteractiveDraftContent) -> Self {
        let mut data = JsonObject::new();
        data.insert("title".to_owned(), content.title.into());
        data.insert("aspect".to_owned(), content.aspect.into());
        data.insert("manifest_json".to_owned(), content.manifest_json.into());
        data.insert("source".to_owned(), content.source.into());
        data.insert("sha256".to_owned(), content.sha256.into());
        data.insert("v".to_owned(), content.version.into());
        if let Some(agent_id) = content.generated_by_agent_id {
            data.insert("generated_by".to_owned(), serde_json::json!({ "agent_id": agent_id }));
        }
        if let Some(room_id) = content.target_room_id {
            data.insert("target_room_id".to_owned(), room_id.into());
        }
        data
    }
}

impl InteractiveDraftContent {
    fn from_message(body: &str, data: &serde_json::Map<String, serde_json::Value>) -> Option<Self> {
        let text = |key: &str| data.get(key).and_then(|value| value.as_str());
        let non_empty = |key: &str| text(key).filter(|value| !value.is_empty());

        let source = non_empty("source")?.to_owned();
        let sha256 = non_empty("sha256")?.to_owned();
        let manifest_json = non_empty("manifest_json")?.to_owned();

        Some(Self {
            body: body.to_owned(),
            title: non_empty("title").unwrap_or(body).to_owned(),
            aspect: non_empty("aspect").unwrap_or("4:3").to_owned(),
            manifest_json,
            source,
            sha256,
            version: data.get("v").and_then(|v| v.as_u64()).unwrap_or(1) as u32,
            generated_by_agent_id: data
                .get("generated_by")
                .and_then(|g| g.get("agent_id"))
                .and_then(|a| a.as_str())
                .map(ToOwned::to_owned),
            target_room_id: non_empty("target_room_id").map(ToOwned::to_owned),
        })
    }
}

#[derive(Clone, uniffi::Enum)]
pub enum AssetType {
    Sender,
    Pin,
    Unknown,
}

impl From<AssetType> for RumaAssetType {
    fn from(value: AssetType) -> Self {
        match value {
            AssetType::Sender => Self::Self_,
            AssetType::Pin => Self::Pin,
            _ => panic!("Invalid asset type"),
        }
    }
}

impl From<RumaAssetType> for AssetType {
    fn from(value: RumaAssetType) -> Self {
        match value {
            RumaAssetType::Self_ => Self::Sender,
            RumaAssetType::Pin => Self::Pin,
            _ => Self::Unknown,
        }
    }
}

impl From<Option<RumaAssetType>> for AssetType {
    fn from(value: Option<RumaAssetType>) -> Self {
        match value {
            None => Self::Sender,
            Some(asset_type) => asset_type.into(),
        }
    }
}

#[derive(Clone, uniffi::Record)]
pub struct FormattedBody {
    pub format: MessageFormat,
    pub body: String,
}

impl From<FormattedBody> for RumaFormattedBody {
    fn from(f: FormattedBody) -> Self {
        Self {
            format: match f.format {
                MessageFormat::Html => matrix_sdk::ruma::events::room::message::MessageFormat::Html,
                MessageFormat::Unknown { format } => format.into(),
            },
            body: f.body,
        }
    }
}

impl From<&RumaFormattedBody> for FormattedBody {
    fn from(f: &RumaFormattedBody) -> Self {
        Self {
            format: match &f.format {
                matrix_sdk::ruma::events::room::message::MessageFormat::Html => MessageFormat::Html,
                _ => MessageFormat::Unknown { format: f.format.to_string() },
            },
            body: f.body.clone(),
        }
    }
}

#[derive(Clone, uniffi::Enum)]
pub enum MessageFormat {
    Html,
    Unknown { format: String },
}

impl TryFrom<&matrix_sdk::ruma::events::room::ImageInfo> for ImageInfo {
    type Error = ClientError;

    fn try_from(info: &matrix_sdk::ruma::events::room::ImageInfo) -> Result<Self, Self::Error> {
        let thumbnail_info = info.thumbnail_info.as_ref().map(|info| ThumbnailInfo {
            height: info.height.map(Into::into),
            width: info.width.map(Into::into),
            mimetype: info.mimetype.clone(),
            size: info.size.map(Into::into),
        });

        Ok(Self {
            height: info.height.map(Into::into),
            width: info.width.map(Into::into),
            mimetype: info.mimetype.clone(),
            size: info.size.map(Into::into),
            thumbnail_info,
            thumbnail_source: info
                .thumbnail_source
                .as_ref()
                .map(TryInto::try_into)
                .transpose()?
                .map(Arc::new),
            blurhash: info.blurhash.clone(),
            is_animated: info.is_animated,
        })
    }
}

impl From<&RumaAudioInfo> for AudioInfo {
    fn from(info: &RumaAudioInfo) -> Self {
        Self {
            duration: info.duration,
            size: info.size.map(Into::into),
            mimetype: info.mimetype.clone(),
        }
    }
}

impl TryFrom<&RumaVideoInfo> for VideoInfo {
    type Error = ClientError;

    fn try_from(info: &RumaVideoInfo) -> Result<Self, Self::Error> {
        let thumbnail_info = info.thumbnail_info.as_ref().map(|info| ThumbnailInfo {
            height: info.height.map(Into::into),
            width: info.width.map(Into::into),
            mimetype: info.mimetype.clone(),
            size: info.size.map(Into::into),
        });

        Ok(Self {
            duration: info.duration,
            height: info.height.map(Into::into),
            width: info.width.map(Into::into),
            mimetype: info.mimetype.clone(),
            size: info.size.map(Into::into),
            thumbnail_info,
            thumbnail_source: info
                .thumbnail_source
                .as_ref()
                .map(TryInto::try_into)
                .transpose()?
                .map(Arc::new),
            blurhash: info.blurhash.clone(),
            #[cfg(feature = "unstable-msc4546")]
            circle: false,
        })
    }
}

impl TryFrom<&RumaFileInfo> for FileInfo {
    type Error = ClientError;

    fn try_from(info: &RumaFileInfo) -> Result<Self, Self::Error> {
        let thumbnail_info = info.thumbnail_info.as_ref().map(|info| ThumbnailInfo {
            height: info.height.map(Into::into),
            width: info.width.map(Into::into),
            mimetype: info.mimetype.clone(),
            size: info.size.map(Into::into),
        });

        Ok(Self {
            mimetype: info.mimetype.clone(),
            size: info.size.map(Into::into),
            thumbnail_info,
            thumbnail_source: info
                .thumbnail_source
                .as_ref()
                .map(TryInto::try_into)
                .transpose()?
                .map(Arc::new),
        })
    }
}

#[derive(Clone, uniffi::Enum)]
pub enum PollKind {
    Disclosed,
    Undisclosed,
}

impl From<PollKind> for RumaPollKind {
    fn from(value: PollKind) -> Self {
        match value {
            PollKind::Disclosed => Self::Disclosed,
            PollKind::Undisclosed => Self::Undisclosed,
        }
    }
}

impl From<RumaPollKind> for PollKind {
    fn from(value: RumaPollKind) -> Self {
        match value {
            RumaPollKind::Disclosed => Self::Disclosed,
            RumaPollKind::Undisclosed => Self::Undisclosed,
            _ => {
                info!("Unknown poll kind, defaulting to undisclosed");
                Self::Undisclosed
            }
        }
    }
}

/// Creates a [`RoomMessageEventContentWithoutRelation`] given a
/// [`MessageContent`] value.
#[matrix_sdk_ffi_macros::export]
pub fn content_without_relation_from_message(
    message: MessageContent,
) -> Result<Arc<RoomMessageEventContentWithoutRelation>, ClientError> {
    let msg_type = message.msg_type.try_into()?;
    Ok(Arc::new(RoomMessageEventContentWithoutRelation::new(msg_type)))
}

/// Types of global account data events.
#[derive(Clone, uniffi::Enum)]
pub enum AccountDataEventType {
    /// m.direct
    Direct,
    /// m.identity_server
    IdentityServer,
    /// m.ignored_user_list
    IgnoredUserList,
    /// m.push_rules
    PushRules,
    /// m.secret_storage.default_key
    SecretStorageDefaultKey,
    /// m.secret_storage.key.*
    SecretStorageKey { key_id: String },
}

impl TryFrom<RumaGlobalAccountDataEventType> for AccountDataEventType {
    type Error = String;

    fn try_from(value: RumaGlobalAccountDataEventType) -> Result<Self, Self::Error> {
        match value {
            RumaGlobalAccountDataEventType::Direct => Ok(Self::Direct),
            RumaGlobalAccountDataEventType::IdentityServer => Ok(Self::IdentityServer),
            RumaGlobalAccountDataEventType::IgnoredUserList => Ok(Self::IgnoredUserList),
            RumaGlobalAccountDataEventType::PushRules => Ok(Self::PushRules),
            RumaGlobalAccountDataEventType::SecretStorageDefaultKey => {
                Ok(Self::SecretStorageDefaultKey)
            }
            RumaGlobalAccountDataEventType::SecretStorageKey(key_id) => {
                Ok(Self::SecretStorageKey { key_id })
            }
            _ => Err("Unsupported account data event type".to_owned()),
        }
    }
}

/// Global account data events.
#[derive(Clone, uniffi::Enum)]
pub enum AccountDataEvent {
    /// m.direct
    Direct {
        /// The mapping of user ID to a list of room IDs of the ‘direct’ rooms
        /// for that user ID.
        map: HashMap<String, Vec<String>>,
    },
    /// m.identity_server
    IdentityServer {
        /// The base URL for the identity server for client-server connections.
        base_url: Option<String>,
    },
    /// m.ignored_user_list
    IgnoredUserList {
        /// The map of users to ignore. This is a mapping of user ID to empty
        /// object.
        ignored_users: HashMap<String, IgnoredUser>,
    },
    /// m.push_rules
    PushRules {
        /// The global ruleset.
        global: Ruleset,
    },
    /// m.secret_storage.default_key
    SecretStorageDefaultKey {
        /// The ID of the default key.
        key_id: String,
    },
    /// m.secret_storage.key.*
    SecretStorageKey {
        /// The ID of the key.
        key_id: String,

        /// The name of the key.
        name: Option<String>,

        /// The encryption algorithm used for this key.
        ///
        /// Currently, only `m.secret_storage.v1.aes-hmac-sha2` is supported.
        algorithm: SecretStorageEncryptionAlgorithm,

        /// The passphrase from which to generate the key.
        passphrase: Option<PassPhrase>,
    },
}

/// The current room invite permission state.
#[derive(Clone, Copy, Debug, uniffi::Enum)]
pub enum InvitePermissionState {
    /// No default restriction on room invitations.
    Unrestricted,

    /// All room invitations are blocked.
    Block,

    /// An invite permission not supported by the SDK.
    Unsupported,
}

/// The room invite permissions that can be set.
#[derive(Clone, Copy, Debug, uniffi::Enum)]
pub enum InvitePermissionAction {
    /// Allow room invitations.
    Allow,

    /// Block all room invitations.
    Block,
}

impl From<Option<RumaInvitePermissionAction>> for InvitePermissionState {
    fn from(action: Option<RumaInvitePermissionAction>) -> Self {
        match action {
            None => Self::Unrestricted,
            Some(RumaInvitePermissionAction::Block) => Self::Block,
            Some(_) => Self::Unsupported,
        }
    }
}

impl From<InvitePermissionAction> for Option<RumaInvitePermissionAction> {
    fn from(action: InvitePermissionAction) -> Self {
        match action {
            InvitePermissionAction::Allow => None,
            InvitePermissionAction::Block => Some(RumaInvitePermissionAction::Block),
        }
    }
}

/// The policy that decides if media previews should be shown in the timeline.
#[derive(Clone, uniffi::Enum, Default)]
pub enum MediaPreviews {
    /// Always show media previews in the timeline.
    #[default]
    On,
    /// Show media previews in the timeline only if the room is private.
    Private,
    /// Never show media previews in the timeline.
    Off,
}

impl From<RumaMediaPreviews> for MediaPreviews {
    fn from(value: RumaMediaPreviews) -> Self {
        match value {
            RumaMediaPreviews::On => Self::On,
            RumaMediaPreviews::Private => Self::Private,
            RumaMediaPreviews::Off => Self::Off,
            _ => Default::default(),
        }
    }
}

impl From<MediaPreviews> for RumaMediaPreviews {
    fn from(value: MediaPreviews) -> Self {
        match value {
            MediaPreviews::On => Self::On,
            MediaPreviews::Private => Self::Private,
            MediaPreviews::Off => Self::Off,
        }
    }
}

/// The policy that decides if avatars should be shown in invite requests.
#[derive(Clone, uniffi::Enum, Default)]
pub enum InviteAvatars {
    /// Always show avatars in invite requests.
    #[default]
    On,
    /// Never show avatars in invite requests.
    Off,
}

impl From<RumaInviteAvatars> for InviteAvatars {
    fn from(value: RumaInviteAvatars) -> Self {
        match value {
            RumaInviteAvatars::On => Self::On,
            RumaInviteAvatars::Off => Self::Off,
            _ => Default::default(),
        }
    }
}

impl From<InviteAvatars> for RumaInviteAvatars {
    fn from(value: InviteAvatars) -> Self {
        match value {
            InviteAvatars::On => Self::On,
            InviteAvatars::Off => Self::Off,
        }
    }
}

/// Details about an ignored user.
///
/// This is currently empty.
#[derive(Clone, uniffi::Record)]
pub struct IgnoredUser {}

impl From<RumaIgnoredUser> for IgnoredUser {
    fn from(_value: RumaIgnoredUser) -> Self {
        IgnoredUser {}
    }
}

/// A push ruleset scopes a set of rules according to some criteria.
#[derive(Clone, uniffi::Record)]
pub struct Ruleset {
    /// These rules configure behavior for (unencrypted) messages that match
    /// certain patterns.
    pub content: Vec<PatternedPushRule>,

    /// These user-configured rules are given the highest priority.
    ///
    /// This field is named `override_` instead of `override` because the latter
    /// is a reserved keyword in Rust.
    pub override_: Vec<ConditionalPushRule>,

    /// These rules change the behavior of all messages for a given room.
    pub room: Vec<SimplePushRule>,

    /// These rules configure notification behavior for messages from a specific
    /// Matrix user ID.
    pub sender: Vec<SimplePushRule>,

    /// These rules are identical to override rules, but have a lower priority
    /// than `content`, `room` and `sender` rules.
    pub underride: Vec<ConditionalPushRule>,
}

impl TryFrom<RumaRuleset> for Ruleset {
    type Error = String;

    fn try_from(value: RumaRuleset) -> Result<Self, Self::Error> {
        Ok(Self {
            content: value
                .content
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<_>, _>>()?,
            override_: value
                .override_
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<_>, _>>()?,
            room: value.room.into_iter().map(TryInto::try_into).collect::<Result<Vec<_>, _>>()?,
            sender: value
                .sender
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<_>, _>>()?,
            underride: value
                .underride
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<_>, _>>()?,
        })
    }
}

/// Like [`SimplePushRule`], but with an additional `pattern`` field.
#[derive(Clone, uniffi::Record)]
pub struct PatternedPushRule {
    /// Actions to determine if and how a notification is delivered for events
    /// matching this rule.
    pub actions: Vec<Action>,

    /// Whether this is a default rule, or has been set explicitly.
    pub default: bool,

    /// Whether the push rule is enabled or not.
    pub enabled: bool,

    /// The ID of this rule.
    pub rule_id: String,

    /// The glob-style pattern to match against.
    pub pattern: String,
}

impl TryFrom<RumaPatternedPushRule> for PatternedPushRule {
    type Error = String;

    fn try_from(value: RumaPatternedPushRule) -> Result<Self, Self::Error> {
        Ok(Self {
            actions: value
                .actions
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<_>, _>>()?,
            default: value.default,
            enabled: value.enabled,
            rule_id: value.rule_id,
            pattern: value.pattern,
        })
    }
}

/// Like [`SimplePushRule`], but with an additional `conditions` field.
#[derive(Clone, uniffi::Record)]
pub struct ConditionalPushRule {
    /// Actions to determine if and how a notification is delivered for events
    /// matching this rule.
    pub actions: Vec<Action>,

    /// Whether this is a default rule, or has been set explicitly.
    pub default: bool,

    /// Whether the push rule is enabled or not.
    pub enabled: bool,

    /// The ID of this rule.
    pub rule_id: String,

    /// The conditions that must hold true for an event in order for a rule to
    /// be applied to an event.
    ///
    /// A rule with no conditions always matches.
    pub conditions: Vec<PushCondition>,
}

impl TryFrom<RumaConditionalPushRule> for ConditionalPushRule {
    type Error = String;

    fn try_from(value: RumaConditionalPushRule) -> Result<Self, Self::Error> {
        Ok(Self {
            actions: value
                .actions
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<_>, _>>()?,
            default: value.default,
            enabled: value.enabled,
            rule_id: value.rule_id,
            conditions: value
                .conditions
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<_>, _>>()?,
        })
    }
}

/// A push rule is a single rule that states under what conditions an event
/// should be passed onto a push gateway and how the notification should be
/// presented.
#[derive(Clone, uniffi::Record)]
pub struct SimplePushRule {
    /// Actions to determine if and how a notification is delivered for events
    /// matching this rule.
    pub actions: Vec<Action>,

    /// Whether this is a default rule, or has been set explicitly.
    pub default: bool,

    /// Whether the push rule is enabled or not.
    pub enabled: bool,

    /// The ID of this rule.
    ///
    /// This is generally the Matrix ID of the entity that it applies to.
    pub rule_id: String,
}

impl TryFrom<RumaSimplePushRule<OwnedRoomId>> for SimplePushRule {
    type Error = String;

    fn try_from(value: RumaSimplePushRule<OwnedRoomId>) -> Result<Self, Self::Error> {
        Ok(Self {
            actions: value
                .actions
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<_>, _>>()?,
            default: value.default,
            enabled: value.enabled,
            rule_id: value.rule_id.into(),
        })
    }
}

impl TryFrom<RumaSimplePushRule<OwnedUserId>> for SimplePushRule {
    type Error = String;

    fn try_from(value: RumaSimplePushRule<OwnedUserId>) -> Result<Self, Self::Error> {
        Ok(Self {
            actions: value
                .actions
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<_>, _>>()?,
            default: value.default,
            enabled: value.enabled,
            rule_id: value.rule_id.into(),
        })
    }
}

/// An algorithm and its properties, used to encrypt a secret.
#[derive(Clone, uniffi::Enum)]
pub enum SecretStorageEncryptionAlgorithm {
    /// Encrypted using the `m.secret_storage.v1.aes-hmac-sha2` algorithm.
    ///
    /// Secrets using this method are encrypted using AES-CTR-256 and
    /// authenticated using HMAC-SHA-256.
    V1AesHmacSha2 { properties: SecretStorageV1AesHmacSha2Properties },
}

impl TryFrom<RumaSecretStorageEncryptionAlgorithm> for SecretStorageEncryptionAlgorithm {
    type Error = String;

    fn try_from(value: RumaSecretStorageEncryptionAlgorithm) -> Result<Self, Self::Error> {
        match value {
            RumaSecretStorageEncryptionAlgorithm::V1AesHmacSha2(properties) => {
                Ok(Self::V1AesHmacSha2 { properties: properties.into() })
            }
            _ => Err("Unsupported encryption algorithm".to_owned()),
        }
    }
}

/// The key properties for the `m.secret_storage.v1.aes-hmac-sha2`` algorithm.
#[derive(Clone, uniffi::Record)]
pub struct SecretStorageV1AesHmacSha2Properties {
    /// The 16-byte initialization vector, encoded as base64.
    pub iv: Option<String>,

    /// The MAC, encoded as base64.
    pub mac: Option<String>,
}

impl From<RumaSecretStorageV1AesHmacSha2Properties> for SecretStorageV1AesHmacSha2Properties {
    fn from(value: RumaSecretStorageV1AesHmacSha2Properties) -> Self {
        Self {
            iv: value.iv.map(|base64| base64.encode()),
            mac: value.mac.map(|base64| base64.encode()),
        }
    }
}

/// The content of an `m.media_preview_config` event.
///
/// Is also the content of the unstable
/// `io.element.msc4278.media_preview_config`.
#[derive(Clone, uniffi::Record, Default)]
pub struct MediaPreviewConfig {
    /// The media previews setting for the user.
    pub media_previews: Option<MediaPreviews>,

    /// The invite avatars setting for the user.
    pub invite_avatars: Option<InviteAvatars>,
}

impl From<MediaPreviewConfigEventContent> for MediaPreviewConfig {
    fn from(value: MediaPreviewConfigEventContent) -> Self {
        Self {
            media_previews: value.media_previews.map(Into::into),
            invite_avatars: value.invite_avatars.map(Into::into),
        }
    }
}

/// A passphrase from which a key is to be derived.
#[derive(Clone, uniffi::Record)]
pub struct PassPhrase {
    /// The algorithm to use to generate the key from the passphrase.
    ///
    /// Must be `m.pbkdf2`.
    pub algorithm: KeyDerivationAlgorithm,

    /// The salt used in PBKDF2.
    pub salt: String,

    /// The number of iterations to use in PBKDF2.
    pub iterations: u64,

    /// The number of bits to generate for the key.
    ///
    /// Defaults to 256
    pub bits: u64,
}

impl TryFrom<RumaPassPhrase> for PassPhrase {
    type Error = String;

    fn try_from(value: RumaPassPhrase) -> Result<Self, Self::Error> {
        Ok(PassPhrase {
            algorithm: value.algorithm.try_into()?,
            salt: value.salt,
            iterations: value.iterations.into(),
            bits: value.bits.into(),
        })
    }
}

/// A key algorithm to be used to generate a key from a passphrase.
#[derive(Clone, uniffi::Enum)]
pub enum KeyDerivationAlgorithm {
    /// PBKDF2
    Pbkfd2,
}

impl TryFrom<RumaKeyDerivationAlgorithm> for KeyDerivationAlgorithm {
    type Error = String;

    fn try_from(value: RumaKeyDerivationAlgorithm) -> Result<Self, Self::Error> {
        match value {
            RumaKeyDerivationAlgorithm::Pbkfd2 => Ok(Self::Pbkfd2),
            _ => Err("Unsupported key derivation algorithm".to_owned()),
        }
    }
}

impl From<RumaGlobalAccountDataEvent<DirectEventContent>> for AccountDataEvent {
    fn from(value: RumaGlobalAccountDataEvent<DirectEventContent>) -> Self {
        Self::Direct {
            map: value
                .content
                .0
                .into_iter()
                .map(|(user_id, room_ids)| {
                    (user_id.to_string(), room_ids.iter().map(ToString::to_string).collect())
                })
                .collect(),
        }
    }
}

impl From<RumaGlobalAccountDataEvent<IdentityServerEventContent>> for AccountDataEvent {
    fn from(value: RumaGlobalAccountDataEvent<IdentityServerEventContent>) -> Self {
        Self::IdentityServer { base_url: value.content.base_url.into_option() }
    }
}

impl From<RumaGlobalAccountDataEvent<IgnoredUserListEventContent>> for AccountDataEvent {
    fn from(value: RumaGlobalAccountDataEvent<IgnoredUserListEventContent>) -> Self {
        Self::IgnoredUserList {
            ignored_users: value
                .content
                .ignored_users
                .into_iter()
                .map(|(user_id, ignored_user)| {
                    (user_id.to_string(), IgnoredUser::from(ignored_user))
                })
                .collect(),
        }
    }
}

impl TryFrom<RumaGlobalAccountDataEvent<PushRulesEventContent>> for AccountDataEvent {
    type Error = String;

    fn try_from(
        value: RumaGlobalAccountDataEvent<PushRulesEventContent>,
    ) -> Result<Self, Self::Error> {
        Ok(Self::PushRules { global: value.content.global.try_into()? })
    }
}

impl From<RumaGlobalAccountDataEvent<SecretStorageDefaultKeyEventContent>> for AccountDataEvent {
    fn from(value: RumaGlobalAccountDataEvent<SecretStorageDefaultKeyEventContent>) -> Self {
        Self::SecretStorageDefaultKey { key_id: value.content.key_id }
    }
}

impl TryFrom<RumaGlobalAccountDataEvent<SecretStorageKeyEventContent>> for AccountDataEvent {
    type Error = String;

    fn try_from(
        value: RumaGlobalAccountDataEvent<SecretStorageKeyEventContent>,
    ) -> Result<Self, Self::Error> {
        Ok(Self::SecretStorageKey {
            key_id: value.content.key_id,
            name: value.content.name,
            algorithm: value.content.algorithm.try_into()?,
            passphrase: value.content.passphrase.map(TryInto::try_into).transpose()?,
        })
    }
}

/// Room account data events.
#[derive(Clone, uniffi::Enum)]
pub enum RoomAccountDataEvent {
    /// m.fully_read
    FullyReadEvent {
        /// The event the user's read marker is located at in the room.
        event_id: String,
    },
    /// m.marked_unread
    MarkedUnread {
        /// The current unread state.
        unread: bool,
    },
    /// m.tag
    Tag { tags: HashMap<TagName, TagInfo> },
    /// com.famedly.marked_unread
    UnstableMarkedUnread {
        /// The current unread state.
        unread: bool,
    },
}

/// The name of a tag.
#[derive(Clone, PartialEq, Eq, Hash, uniffi::Enum)]
#[uniffi::export(Eq, Hash)]
pub enum TagName {
    /// `m.favourite`: The user's favorite rooms.
    Favorite,

    /// `m.lowpriority`: These should be shown with lower precedence than
    /// others.
    LowPriority,

    /// `m.server_notice`: Used to identify
    ServerNotice,

    /// `u.*`: User-defined tag
    User { name: UserTagName },
}

impl TryFrom<RumaTagName> for TagName {
    type Error = String;

    fn try_from(value: RumaTagName) -> Result<Self, Self::Error> {
        match value {
            RumaTagName::Favorite => Ok(Self::Favorite),
            RumaTagName::LowPriority => Ok(Self::LowPriority),
            RumaTagName::ServerNotice => Ok(Self::ServerNotice),
            RumaTagName::User(name) => Ok(Self::User { name: name.into() }),
            _ => Err("Unsupported tag name".to_owned()),
        }
    }
}

/// A user-defined tag name.
#[derive(Clone, PartialEq, Eq, Hash, uniffi::Record)]
pub struct UserTagName {
    name: String,
}

impl From<RumaUserTagName> for UserTagName {
    fn from(value: RumaUserTagName) -> Self {
        Self { name: value.as_ref().to_owned() }
    }
}

/// Information about a tag.
#[derive(Clone, uniffi::Record)]
pub struct TagInfo {
    /// Value to use for lexicographically ordering rooms with this tag.
    pub order: Option<f64>,
}

impl From<RumaTagInfo> for TagInfo {
    fn from(value: RumaTagInfo) -> Self {
        Self { order: value.order }
    }
}

impl From<RumaRoomAccountDataEvent<FullyReadEventContent>> for RoomAccountDataEvent {
    fn from(value: RumaRoomAccountDataEvent<FullyReadEventContent>) -> Self {
        Self::FullyReadEvent { event_id: value.content.event_id.into() }
    }
}

impl From<RumaRoomAccountDataEvent<MarkedUnreadEventContent>> for RoomAccountDataEvent {
    fn from(value: RumaRoomAccountDataEvent<MarkedUnreadEventContent>) -> Self {
        Self::MarkedUnread { unread: value.content.unread }
    }
}

impl TryFrom<RumaRoomAccountDataEvent<TagEventContent>> for RoomAccountDataEvent {
    type Error = String;

    fn try_from(value: RumaRoomAccountDataEvent<TagEventContent>) -> Result<Self, Self::Error> {
        Ok(Self::Tag {
            tags: value
                .content
                .tags
                .into_iter()
                .map(|(name, info)| name.try_into().map(|name| (name, info.into())))
                .collect::<Result<HashMap<TagName, _>, _>>()?,
        })
    }
}

impl From<RumaRoomAccountDataEvent<UnstableMarkedUnreadEventContent>> for RoomAccountDataEvent {
    fn from(value: RumaRoomAccountDataEvent<UnstableMarkedUnreadEventContent>) -> Self {
        Self::UnstableMarkedUnread { unread: value.content.unread }
    }
}

#[cfg(feature = "unstable-msc4274")]
pub use galleries::*;

#[cfg(feature = "unstable-msc4274")]
mod galleries {
    use ruma::{
        events::room::message::{
            GalleryItemType as RumaGalleryItemType,
            GalleryMessageEventContent as RumaGalleryMessageEventContent,
        },
        serde::JsonObject,
    };

    use crate::{
        error::ClientError,
        ruma::{
            AudioMessageContent, FileMessageContent, FormattedBody, ImageMessageContent,
            VideoMessageContent,
        },
    };

    #[derive(Clone, uniffi::Record)]
    pub struct GalleryMessageContent {
        pub body: String,
        pub formatted: Option<FormattedBody>,
        pub itemtypes: Vec<GalleryItemType>,
    }

    impl TryFrom<GalleryMessageContent> for RumaGalleryMessageEventContent {
        type Error = ClientError;

        fn try_from(value: GalleryMessageContent) -> Result<Self, Self::Error> {
            Ok(Self::new(
                value.body,
                value.formatted.map(Into::into),
                value.itemtypes.into_iter().map(TryInto::try_into).collect::<Result<_, _>>()?,
            ))
        }
    }

    impl TryFrom<RumaGalleryMessageEventContent> for GalleryMessageContent {
        type Error = ClientError;

        fn try_from(value: RumaGalleryMessageEventContent) -> Result<Self, Self::Error> {
            Ok(Self {
                body: value.body,
                formatted: value.formatted.as_ref().map(Into::into),
                itemtypes: value
                    .itemtypes
                    .into_iter()
                    .map(TryInto::try_into)
                    .collect::<Result<_, _>>()?,
            })
        }
    }

    #[derive(Clone, uniffi::Enum)]
    pub enum GalleryItemType {
        Image { content: ImageMessageContent },
        Audio { content: AudioMessageContent },
        Video { content: VideoMessageContent },
        File { content: FileMessageContent },
        Other { itemtype: String, body: String },
    }

    impl TryFrom<GalleryItemType> for RumaGalleryItemType {
        type Error = ClientError;

        fn try_from(value: GalleryItemType) -> Result<Self, Self::Error> {
            Ok(match value {
                GalleryItemType::Image { content } => Self::Image(content.into()),
                GalleryItemType::Audio { content } => Self::Audio(content.into()),
                GalleryItemType::Video { content } => Self::Video(content.into()),
                GalleryItemType::File { content } => Self::File(content.into()),
                GalleryItemType::Other { itemtype, body } => {
                    Self::new(&itemtype, body, JsonObject::default())?
                }
            })
        }
    }

    impl TryFrom<RumaGalleryItemType> for GalleryItemType {
        type Error = ClientError;

        fn try_from(value: RumaGalleryItemType) -> Result<Self, Self::Error> {
            Ok(match value {
                RumaGalleryItemType::Image(c) => GalleryItemType::Image { content: c.try_into()? },
                RumaGalleryItemType::Audio(c) => GalleryItemType::Audio { content: c.try_into()? },
                RumaGalleryItemType::Video(c) => GalleryItemType::Video { content: c.try_into()? },
                RumaGalleryItemType::File(c) => GalleryItemType::File { content: c.try_into()? },
                _ => GalleryItemType::Other {
                    itemtype: value.itemtype().to_owned(),
                    body: value.body().to_owned(),
                },
            })
        }
    }
}

#[cfg(test)]
mod interactive_post_tests {
    use matrix_sdk::ruma::events::room::message::MessageType as RumaMessageType;
    use serde_json::json;

    use super::{InteractivePostContent, MessageType};
    use crate::spiral_apps::APP_MSGTYPE;

    fn custom(data: serde_json::Value) -> RumaMessageType {
        let object = data.as_object().expect("an object").clone();
        RumaMessageType::new(APP_MSGTYPE, "Where to?".to_owned(), object).expect("valid msgtype")
    }

    /// Brief 0073 — a client renders its own notices from their variables.
    #[test]
    fn an_unknown_msgtype_carries_its_extra_keys_as_json() {
        let ruma = RumaMessageType::new(
            "com.spiral.notice",
            "@alice:spiral.md joined Spiral through your invitation.".to_owned(),
            json!({ "com.spiral.notice": { "kind": "referral_joined", "joined_user_id": "@alice:spiral.md" } })
                .as_object()
                .expect("an object")
                .clone(),
        )
        .expect("valid msgtype");

        let message: MessageType = ruma.try_into().expect("converts");
        let MessageType::Other { msgtype, body, data } = message else {
            panic!("a notice arrived as something else");
        };
        assert_eq!(msgtype, "com.spiral.notice");
        assert!(body.starts_with("@alice:spiral.md"));
        let parsed: serde_json::Value = serde_json::from_str(&data).expect("json");
        assert_eq!(parsed["com.spiral.notice"]["kind"], "referral_joined");
        assert_eq!(parsed["com.spiral.notice"]["joined_user_id"], "@alice:spiral.md");
        assert!(parsed.get("body").is_none(), "body is not repeated in data");

        // And back: the data travels into the content unchanged.
        let round: RumaMessageType =
            MessageType::Other { msgtype, body, data }.try_into().expect("back");
        assert_eq!(round.data()["com.spiral.notice"]["kind"], "referral_joined");
    }

    #[test]
    fn a_plain_unknown_msgtype_has_empty_data() {
        let ruma = RumaMessageType::new("com.example.thing", "hi".to_owned(), Default::default())
            .expect("valid");
        let MessageType::Other { data, .. } = ruma.try_into().expect("converts") else { panic!() };
        assert_eq!(data, "{}");
    }

    #[test]
    fn a_complete_post_becomes_its_own_message_type() {
        let message: MessageType = custom(json!({
            "app_id": "poll",
            "sha256": "abc",
            "url": "mxc://spiral.md/xyz",
            "title": "Where to?",
            "aspect": "4:3"
        }))
        .try_into()
        .expect("converts");

        let MessageType::InteractivePost { content } = message else {
            panic!("a post arrived as something else");
        };
        assert_eq!(content.app_id, "poll");
        assert_eq!(content.sha256, "abc");
        assert_eq!(content.url.as_deref(), Some("mxc://spiral.md/xyz"));
        assert_eq!(content.aspect, "4:3");
        assert_eq!(content.body, "Where to?");
    }

    #[test]
    fn a_post_naming_no_artifact_stays_an_ordinary_message() {
        // Neither `url` nor `file`: nothing to fetch, so nothing to run. It
        // keeps its body and shows like any unknown message rather than
        // pretending to be startable.
        let message: MessageType =
            custom(json!({ "app_id": "poll", "sha256": "abc" })).try_into().expect("converts");

        assert!(matches!(message, MessageType::Other { .. }));
    }

    #[test]
    fn an_encrypted_post_carries_its_file() {
        let message: MessageType = custom(json!({
            "app_id": "poll",
            "sha256": "abc",
            "file": { "url": "mxc://spiral.md/enc", "key": { "k": "…" } }
        }))
        .try_into()
        .expect("converts");

        let MessageType::InteractivePost { content } = message else {
            panic!("a post arrived as something else");
        };
        assert!(content.url.is_none());
        assert!(content.file_json.expect("file").contains("mxc://spiral.md/enc"));
    }

    /// A claim the raw reader refuses is refused here too: each field
    /// blank (`spiral_app_artifact::is_blank`) counts as missing.
    #[test]
    fn a_blank_claim_stays_an_ordinary_message() {
        for data in [
            json!({ "app_id": " ", "sha256": "abc", "url": "mxc://spiral.md/xyz" }),
            json!({ "app_id": "\u{3000}", "sha256": "abc", "url": "mxc://spiral.md/xyz" }),
            json!({ "app_id": "poll", "sha256": "\u{a0}", "url": "mxc://spiral.md/xyz" }),
            json!({ "app_id": "poll", "sha256": "abc", "url": "\u{85}" }),
            json!({ "app_id": "poll", "sha256": "abc", "file": { "url": " " } }),
            json!({ "app_id": "poll", "sha256": "abc", "file": { "url": "" } }),
        ] {
            let message: MessageType = custom(data.clone()).try_into().expect("converts");
            assert!(matches!(message, MessageType::Other { .. }), "{data}");
        }
    }

    #[test]
    fn a_blank_url_beside_a_file_is_a_post_fetched_from_the_file() {
        let message: MessageType = custom(json!({
            "app_id": "poll",
            "sha256": "abc",
            "url": " ",
            "file": { "url": "mxc://spiral.md/enc" }
        }))
        .try_into()
        .expect("converts");

        let MessageType::InteractivePost { content } = message else {
            panic!("a post arrived as something else");
        };
        assert_eq!(content.url, None);
        assert!(content.file_json.expect("file").contains("mxc://spiral.md/enc"));
    }

    #[test]
    fn a_blank_title_falls_back_to_the_body() {
        let message: MessageType = custom(json!({
            "app_id": "poll",
            "sha256": "abc",
            "url": "mxc://spiral.md/xyz",
            "title": " \u{3000}"
        }))
        .try_into()
        .expect("converts");

        let MessageType::InteractivePost { content } = message else {
            panic!("a post arrived as something else");
        };
        assert_eq!(content.title, "Where to?");
    }

    #[test]
    fn the_title_falls_back_to_the_body_every_client_shows() {
        let message: MessageType = custom(json!({
            "app_id": "poll",
            "sha256": "abc",
            "url": "mxc://spiral.md/xyz"
        }))
        .try_into()
        .expect("converts");

        let MessageType::InteractivePost { content } = message else {
            panic!("a post arrived as something else");
        };
        assert_eq!(content.title, "Where to?");
    }

    #[test]
    fn sending_a_post_puts_its_fields_beside_the_body() {
        // The round trip matters: a post this SDK sends must be one it reads
        // back, or two clients of the same build would disagree.
        let original = InteractivePostContent {
            body: "Where to?".to_owned(),
            app_id: "poll".to_owned(),
            runtime: "1".to_owned(),
            title: "Where to?".to_owned(),
            aspect: "4:3".to_owned(),
            state_channel: "matrix".to_owned(),
            sha256: "abc".to_owned(),
            url: Some("mxc://spiral.md/xyz".to_owned()),
            file_json: None,
        };

        let sent: RumaMessageType =
            MessageType::InteractivePost { content: original }.try_into().expect("converts");
        assert_eq!(sent.msgtype(), APP_MSGTYPE);

        let read_back: MessageType = sent.try_into().expect("converts");
        let MessageType::InteractivePost { content } = read_back else {
            panic!("what we sent did not come back as a post");
        };
        assert_eq!(content.app_id, "poll");
        assert_eq!(content.url.as_deref(), Some("mxc://spiral.md/xyz"));
    }
}

#[cfg(test)]
mod interactive_draft_tests {
    use matrix_sdk::ruma::events::room::message::MessageType as RumaMessageType;
    use serde_json::json;

    use super::{InteractiveDraftContent, MessageType};
    use crate::spiral_apps::DRAFT_MSGTYPE;

    // Key order that `serde_json` here would NOT preserve if it re-serialised.
    const MANIFEST: &str = r#"{"app_id":"gen-1","runtime":"1","entry":"app.jsx","aspect":"4:3"}"#;

    fn custom(data: serde_json::Value) -> RumaMessageType {
        let object = data.as_object().expect("an object").clone();
        RumaMessageType::new(DRAFT_MSGTYPE, "<source>…</source>".to_owned(), object).expect("valid")
    }

    #[test]
    fn a_draft_becomes_its_own_message_type_and_keeps_the_manifest_text_verbatim() {
        let message: MessageType = custom(json!({
            "title": "Lunch poll",
            "aspect": "3:4",
            "manifest_json": MANIFEST,
            "source": "export default () => null;",
            "sha256": "abc",
            "v": 2,
            "generated_by": { "agent_id": "a-1" }
        }))
        .try_into()
        .expect("converts");

        let MessageType::InteractiveDraft { content } = message else {
            panic!("a draft arrived as something else");
        };
        assert_eq!(content.manifest_json, MANIFEST, "the manifest text was re-serialised");
        assert_eq!(content.version, 2);
        assert_eq!(content.generated_by_agent_id.as_deref(), Some("a-1"));
        assert_eq!(content.aspect, "3:4");
    }

    #[test]
    fn a_draft_without_source_or_digest_stays_an_ordinary_message() {
        let message: MessageType = custom(json!({ "title": "x" })).try_into().expect("converts");
        assert!(matches!(message, MessageType::Other { .. }));
    }

    #[test]
    fn sending_a_draft_round_trips() {
        let content = InteractiveDraftContent {
            body: "b".into(),
            title: "t".into(),
            aspect: "1:1".into(),
            manifest_json: MANIFEST.into(),
            source: "export default () => null;".into(),
            sha256: "abc".into(),
            version: 1,
            generated_by_agent_id: None,
            target_room_id: Some("!target:spiral.md".into()),
        };
        let sent: RumaMessageType =
            MessageType::InteractiveDraft { content }.try_into().expect("sends");
        assert_eq!(sent.msgtype(), DRAFT_MSGTYPE);
        let back: MessageType = sent.try_into().expect("reads");
        let MessageType::InteractiveDraft { content } = back else { panic!() };
        assert_eq!(content.manifest_json, MANIFEST);
        assert_eq!(content.generated_by_agent_id, None);
        assert_eq!(content.target_room_id.as_deref(), Some("!target:spiral.md"));
    }
}
