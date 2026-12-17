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

// Spiral (posts crate P1, P2, P3, P3b, P5): an Interactive Post's artifact,
// for the apps.
//
// The container and the digest-first open (P1), the manifest, the nine
// capabilities, the runtimes, the row's aspect and the mount verdict (P2),
// a template's packing, the post's content and the live-post marker (P3),
// a generation thread's messages and where its draft goes (P3b), a mounted
// post's bridge requests, their replies and the artifact's document (P5)
// are `spiral-app-artifact`'s, pure and synchronous; its golden vectors
// (`W9-post-artifact-vectors.json`) run in `cargo test` and in each app
// through these functions. Fetching, decrypting and caching the bytes are
// `Client::spiral_post_artifact_fetch`'s (`spiral_post_fetch`), which stops
// past the bound: "unavailable, try again" is the fetcher's word, and every
// refusal here is final.

use matrix_sdk::{
    room::edit::{EditError, EditedContent},
    ruma::{
        EventId, api::error::ErrorKind,
        events::room::message::RoomMessageEventContentWithoutRelation, serde::JsonObject,
    },
};
use spiral_app_artifact::{
    AgentDm, Artifact, BridgeCode, BridgeRequest, Capability, DEFAULT_STATE_CHANNEL, Fault,
    HapticStrength, LIVE_POST_BODY_PREFIX, LivePost, LivePostAction, MAX_CHANGE_WORDING_BYTES,
    MAX_POST_CONTENT_BYTES, Manifest, MountRefusal, MountVerdict, Origin, OriginCheck, PackRefusal,
    PublishDestination, Refusal, RequestMember, SEED_BODY_PREFIX, SeedRefusal, artifact_document,
    bridge_request, digest, display_aspect, failure_reply, grant, mount_verdict, ok_reply, open,
    origin_check, pack, pack_template, publish_destination, request_content, request_room_name,
    runtime_supported, seed_check, seed_content, shell_csp, thread_text, time_reply,
};
use spiral_app_state::PostOpening;
use spiral_json::{Json, Numbers, Style};

use crate::{
    room::Room,
    ruma::InteractivePostContent,
    spiral_apps::{APP_MSGTYPE, opening_as_it_came, room_encryption},
};

/// Pack a manifest and a module into the container a post's digest is of.
/// The manifest is written as the text given, never re-serialised. The
/// container returned always opens (`spiral_post_open`): what a reader would
/// refuse is refused here, before anything is uploaded.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_pack(
    manifest_json: String,
    entry: String,
    source: Vec<u8>,
) -> Result<Vec<u8>, SpiralPackRefusal> {
    Ok(pack(&manifest_json, &entry, &source)?)
}

/// Why no container was packed: every reader would refuse it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error, uniffi::Error)]
pub enum SpiralPackRefusal {
    /// The manifest is past 16 KiB.
    #[error("the manifest is too large")]
    ManifestTooLarge,
    /// The manifest is not UTF-8 JSON naming an entry that is one plain
    /// file name, as a reader reads it.
    #[error("the manifest can't be read")]
    ManifestUnreadable,
    /// The entry is not the one the manifest names.
    #[error("the entry is not the one the manifest names")]
    EntryNotNamed,
    /// The module is not UTF-8.
    #[error("the module is not UTF-8")]
    SourceNotUtf8,
    /// The container would be past 2 MiB (`spiral_post_artifact_max_bytes`).
    #[error("the artifact would have {byte_count} bytes")]
    TooLarge { byte_count: u64 },
}

impl From<PackRefusal> for SpiralPackRefusal {
    fn from(refusal: PackRefusal) -> Self {
        match refusal {
            PackRefusal::ManifestTooLarge => Self::ManifestTooLarge,
            PackRefusal::ManifestUnreadable => Self::ManifestUnreadable,
            PackRefusal::EntryNotNamed => Self::EntryNotNamed,
            PackRefusal::SourceNotUtf8 => Self::SourceNotUtf8,
            PackRefusal::TooLarge { byte_count } => Self::TooLarge { byte_count },
        }
    }
}

/// The lowercase hex SHA-256 of packed bytes: what a post names in its
/// `sha256`.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_digest(packed: Vec<u8>) -> String {
    digest(&packed)
}

/// Open the packed bytes of a post whose `sha256` is `claimed_sha256`: their
/// size first (`spiral_post_artifact_opens`), then their digest (the claim's
/// case aside), and only then their contents.
///
/// The bytes cross the FFI before their size is checked here: read them with
/// `Client::spiral_post_artifact_fetch`, which stops a download past
/// `spiral_post_artifact_max_bytes()` and never hands over more.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_open(
    packed: Vec<u8>,
    claimed_sha256: String,
) -> Result<SpiralPostArtifact, SpiralArtifactRefusal> {
    Ok(open(&packed, &claimed_sha256)?.into())
}

/// An artifact a reader may mount: its digest was the one the post claims,
/// and its bytes are a container.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralPostArtifact {
    /// The lowercase hex SHA-256 of the packed bytes.
    pub digest: String,
    pub manifest: SpiralPostManifest,
    /// The entry module's bytes, as packed: UTF-8.
    pub source: Vec<u8>,
    pub packed_byte_count: u64,
    /// The module is compiled already (its entry is `app.js`): the frame
    /// need not load the compiler. A claim, not trust.
    pub is_compiled: bool,
}

impl From<Artifact> for SpiralPostArtifact {
    fn from(artifact: Artifact) -> Self {
        let is_compiled = artifact.is_compiled();
        Self {
            digest: artifact.digest,
            manifest: artifact.manifest.into(),
            source: artifact.source,
            packed_byte_count: artifact.packed_byte_count,
            is_compiled,
        }
    }
}

/// An artifact's manifest: its text as packed, and what it says. Which
/// fields a post must have is the mount's to decide
/// (`spiral_post_mount_verdict`), so `app_id`, `runtime` and `capabilities`
/// are absent when they are missing or not what they must be; the optional
/// fields take their defaults then.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralPostManifest {
    /// The manifest's text, exactly as packed: what a publisher packs again
    /// to reproduce the same digest.
    pub json: String,
    /// The name the module is packed under: `app.jsx` or `app.js` from every
    /// packer; one plain file name, never a path.
    pub entry: String,
    /// `app_id`, a string that is not empty.
    pub app_id: Option<String>,
    /// `runtime` as written, blank included.
    pub runtime: Option<String>,
    /// `capabilities` as asked for: a list of strings.
    pub capabilities: Option<Vec<String>>,
    /// `aspect` as written, `w:h`; `1:1` when it is not a string. The row's
    /// shape is `spiral_post_display_aspect`'s.
    pub aspect: String,
    /// `state_channel`; `matrix` when it is not a string.
    pub state_channel: String,
    /// `limits.max_state_bytes`, an integer from 0 to 2^53 - 1; 16,384
    /// otherwise.
    pub max_state_bytes: u64,
    /// The generation thread the post came from, when the manifest names
    /// both its room and its root.
    pub origin: Option<SpiralPostOrigin>,
}

impl From<Manifest> for SpiralPostManifest {
    fn from(manifest: Manifest) -> Self {
        Self {
            json: manifest.json,
            entry: manifest.entry,
            app_id: manifest.app_id,
            runtime: manifest.runtime,
            capabilities: manifest.capabilities,
            aspect: manifest.aspect,
            state_channel: manifest.state_channel,
            max_state_bytes: manifest.max_state_bytes,
            origin: manifest.origin.map(Into::into),
        }
    }
}

impl From<SpiralPostManifest> for Manifest {
    fn from(manifest: SpiralPostManifest) -> Self {
        Self {
            json: manifest.json,
            entry: manifest.entry,
            app_id: manifest.app_id,
            runtime: manifest.runtime,
            capabilities: manifest.capabilities,
            aspect: manifest.aspect,
            state_channel: manifest.state_channel,
            max_state_bytes: manifest.max_state_bytes,
            origin: manifest
                .origin
                .map(|origin| Origin { room_id: origin.room_id, thread_root: origin.thread_root }),
        }
    }
}

/// The generation thread a post came from: the DM with its agent and the
/// thread's root, for «Change» on a published post.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralPostOrigin {
    pub room_id: String,
    pub thread_root: String,
}

impl From<Origin> for SpiralPostOrigin {
    fn from(origin: Origin) -> Self {
        Self { room_id: origin.room_id, thread_root: origin.thread_root }
    }
}

/// Why packed bytes are not an artifact to mount. Every refusal is final:
/// the same bytes are refused the same way on every phone, every time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error, uniffi::Error)]
pub enum SpiralArtifactRefusal {
    /// Past 2 MiB (`spiral_post_artifact_max_bytes`); nothing else was
    /// looked at.
    #[error("the artifact has {byte_count} bytes")]
    TooLarge { byte_count: u64 },
    /// Not the bytes the post names; nothing was read.
    #[error("the artifact is not the one the post names")]
    DigestMismatch,
    /// The digest matched, and the bytes are not a container.
    #[error("not a container: {reason:?}")]
    NotAContainer { reason: SpiralContainerFault },
    /// The digest matched, and the manifest is not UTF-8, not JSON as the
    /// posts read it, not an object, or names no entry that is one plain
    /// file name.
    #[error("the manifest can't be read")]
    ManifestUnreadable,
}

impl From<Refusal> for SpiralArtifactRefusal {
    fn from(refusal: Refusal) -> Self {
        match refusal {
            Refusal::TooLarge { byte_count } => Self::TooLarge { byte_count },
            Refusal::DigestMismatch => Self::DigestMismatch,
            Refusal::NotAContainer(fault) => Self::NotAContainer { reason: fault.into() },
            Refusal::ManifestUnreadable => Self::ManifestUnreadable,
        }
    }
}

/// What makes packed bytes not a container.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralContainerFault {
    /// They don't start with `SPIRALv1\n`.
    WrongMagic,
    /// A name or a byte count has no newline after it, or a body runs past
    /// the end.
    Truncated,
    /// A byte count is not `0` or a digit 1 to 9 followed by digits, or has
    /// more than seven digits.
    ByteCount,
    /// The first entry is not `manifest.json`.
    ManifestNotFirst,
    /// The manifest's byte count is past 16 KiB; it was not read.
    ManifestTooLarge,
    /// The second entry is not the one the manifest names.
    EntryNotNamed,
    /// Bytes follow the second entry.
    TrailingBytes,
    /// The entry's bytes are not UTF-8.
    SourceNotUtf8,
}

impl From<Fault> for SpiralContainerFault {
    fn from(fault: Fault) -> Self {
        match fault {
            Fault::WrongMagic => Self::WrongMagic,
            Fault::Truncated => Self::Truncated,
            Fault::ByteCount => Self::ByteCount,
            Fault::ManifestNotFirst => Self::ManifestNotFirst,
            Fault::ManifestTooLarge => Self::ManifestTooLarge,
            Fault::EntryNotNamed => Self::EntryNotNamed,
            Fault::TrailingBytes => Self::TrailingBytes,
            Fault::SourceNotUtf8 => Self::SourceNotUtf8,
        }
    }
}

/// One of the nine things a post may be granted. Its wire name, what a
/// manifest asks for and a bridge request's method, is
/// `spiral_post_capability_name`'s.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, uniffi::Enum)]
pub enum SpiralPostCapability {
    AppContextRead,
    MembersBasicRead,
    StateSharedRead,
    StateSharedWrite,
    StatePrivateRead,
    StatePrivateWrite,
    TimeRead,
    UiHaptic,
    UiExpand,
}

impl From<Capability> for SpiralPostCapability {
    fn from(capability: Capability) -> Self {
        match capability {
            Capability::AppContextRead => Self::AppContextRead,
            Capability::MembersBasicRead => Self::MembersBasicRead,
            Capability::StateSharedRead => Self::StateSharedRead,
            Capability::StateSharedWrite => Self::StateSharedWrite,
            Capability::StatePrivateRead => Self::StatePrivateRead,
            Capability::StatePrivateWrite => Self::StatePrivateWrite,
            Capability::TimeRead => Self::TimeRead,
            Capability::UiHaptic => Self::UiHaptic,
            Capability::UiExpand => Self::UiExpand,
        }
    }
}

impl From<SpiralPostCapability> for Capability {
    fn from(capability: SpiralPostCapability) -> Self {
        match capability {
            SpiralPostCapability::AppContextRead => Self::AppContextRead,
            SpiralPostCapability::MembersBasicRead => Self::MembersBasicRead,
            SpiralPostCapability::StateSharedRead => Self::StateSharedRead,
            SpiralPostCapability::StateSharedWrite => Self::StateSharedWrite,
            SpiralPostCapability::StatePrivateRead => Self::StatePrivateRead,
            SpiralPostCapability::StatePrivateWrite => Self::StatePrivateWrite,
            SpiralPostCapability::TimeRead => Self::TimeRead,
            SpiralPostCapability::UiHaptic => Self::UiHaptic,
            SpiralPostCapability::UiExpand => Self::UiExpand,
        }
    }
}

/// The nine a post may be granted, in their wire order.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_capabilities() -> Vec<SpiralPostCapability> {
    Capability::ALL.into_iter().map(Into::into).collect()
}

/// A capability's wire name: `app.context.read`, …, `ui.expand`.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_capability_name(capability: SpiralPostCapability) -> String {
    Capability::from(capability).name().to_owned()
}

/// What a manifest asking for `requested` is granted: all of it, or nothing
/// (`None`) when it asks for any name outside the nine, compared byte for
/// byte. A name asked for twice is granted once.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_grant(requested: Vec<String>) -> Option<Vec<SpiralPostCapability>> {
    grant(&requested).map(|granted| granted.into_iter().map(Into::into).collect())
}

/// Whether this build plays a post written for `runtime`: `1`, `1.1`, `1.2`
/// or `1.3`, a blank one read as `1`.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_runtime_supported(runtime: String) -> bool {
    runtime_supported(&runtime)
}

/// The shape of a post's row, width over height: its `aspect` (`w:h`)
/// clamped to 0.5…4, and 1 when it says nothing usable.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_display_aspect(aspect: String) -> f64 {
    display_aspect(&aspect)
}

/// Read a manifest's text (a draft's, a template's) as a container's
/// manifest is read: no more than 16 KiB, UTF-8 JSON naming an entry the
/// entry rule allows. `None` for a manifest no container could carry. What a
/// draft preview and a publisher read with, so no record is built by hand.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_manifest(json: String) -> Option<SpiralPostManifest> {
    Manifest::from_json(&json).map(Into::into)
}

/// Whether to run a post whose event names `event_runtime` and whose
/// artifact opened with `manifest`: the one rule for both runtimes, the
/// manifest's required fields and the grant.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_mount_verdict(
    event_runtime: String,
    manifest: SpiralPostManifest,
) -> SpiralPostMountVerdict {
    mount_verdict(&event_runtime, &manifest.into()).into()
}

/// Whether this build runs a post.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralPostMountVerdict {
    /// Run it, granted all it asked for, on `runtime`: the manifest's, a
    /// blank one already `1`, what the frame is told it runs on.
    Mount { granted: Vec<SpiralPostCapability>, runtime: String },
    /// Its event or its manifest names a runtime this build doesn't play:
    /// the card asks for an update, and nothing tries it again here.
    NeedsNewerApp,
    /// Not a post this build runs, and no update is known to change that:
    /// the card stays, and nothing tries it again here.
    Refused { reason: SpiralPostMountRefusal },
}

impl From<MountVerdict> for SpiralPostMountVerdict {
    fn from(verdict: MountVerdict) -> Self {
        match verdict {
            MountVerdict::Mount { granted, runtime } => {
                Self::Mount { granted: granted.into_iter().map(Into::into).collect(), runtime }
            }
            MountVerdict::NeedsNewerApp => Self::NeedsNewerApp,
            MountVerdict::Refused { reason } => Self::Refused { reason: reason.into() },
        }
    }
}

/// Why a post this build could play is not run.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralPostMountRefusal {
    /// The manifest has no `runtime` string.
    NoRuntime,
    /// The manifest has no `app_id` string that is not empty.
    NoAppId,
    /// The manifest's `capabilities` is missing, not a list, or holds
    /// something other than a string.
    NoCapabilities,
    /// It asks for a capability outside the nine.
    NotGranted,
}

impl From<MountRefusal> for SpiralPostMountRefusal {
    fn from(refusal: MountRefusal) -> Self {
        match refusal {
            MountRefusal::NoRuntime => Self::NoRuntime,
            MountRefusal::NoAppId => Self::NoAppId,
            MountRefusal::NoCapabilities => Self::NoCapabilities,
            MountRefusal::NotGranted => Self::NotGranted,
        }
    }
}

/// Pack a catalogue template's manifest text and module, and the post that
/// publishes them as `title`: `body` and `title` both `title` (the
/// manifest's `app_id` when `title` is blank: empty or whitespace), `app_id`,
/// `runtime` (as written) and `aspect` the manifest's, `state_channel`
/// `matrix`, `sha256` the packed bytes' own, and neither `url` nor
/// `file_json`: those are the upload's (`spiral_post_content_json`).
///
/// Refused before anything is uploaded: a manifest past 16 KiB
/// (`ManifestTooLarge`); one a reader can't read, or naming no `app_id`
/// (blank counts as none), no `runtime` string or no list of
/// `capabilities` strings (`ManifestUnreadable`); a container past 2 MiB,
/// which no reader would open (`TooLarge`).
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_pack_template(
    manifest_json: String,
    module: String,
    title: String,
) -> Result<SpiralPackedPost, SpiralPackRefusal> {
    let template = pack_template(&manifest_json, &module, &title)?;
    let post = InteractivePostContent {
        body: template.title.clone(),
        app_id: template.app_id,
        runtime: template.runtime,
        title: template.title,
        aspect: template.aspect,
        state_channel: DEFAULT_STATE_CHANNEL.to_owned(),
        sha256: template.sha256,
        url: None,
        file_json: None,
    };
    Ok(SpiralPackedPost { packed: template.packed, post })
}

/// A template packed (`spiral_post_pack_template`): the bytes to upload, and
/// the post that will name them once the upload says where they are.
#[derive(Clone, uniffi::Record)]
pub struct SpiralPackedPost {
    /// The container, whose digest is `post.sha256`.
    pub packed: Vec<u8>,
    /// What publishes it, without `url` or `file_json`.
    pub post: InteractivePostContent,
}

/// A post's `m.room.message` content as JSON text, carrying `file_json`, the
/// upload's `EncryptedFile`, as its `file` object: the fields the SDK writes
/// for an `InteractivePost`, plus `msgtype` `com.spiral.app` and the post's
/// `body`. The post's `url` is left out: the file is where its bytes are.
/// Compact, keys sorted, `/` written `\/`: the same JSON as the iOS
/// client's, whose keys come in no fixed order.
///
/// Refused as `NotAPost` when `file_json` is not one JSON object, and when the
/// content is not one the SDK reads back as a post (a blank `app_id` or
/// `sha256`, or a `file` without a `url` that is not blank, whatever the
/// post's `url`): what a phone sends is what every reader's SDK reads.
/// Refused as `TooLarge` when the text is past
/// `spiral_post_content_max_bytes()` (46,031 bytes), the most content
/// that still fits a homeserver's 65,536-byte event once Megolm-encrypted,
/// its envelope and signatures included, in a room with or without
/// encryption alike.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_content_json(
    post: InteractivePostContent,
    file_json: String,
) -> Result<String, SpiralPostContentRefusal> {
    post_content_text(post, file_json)
}

/// Whether `spiral_post_content_json` would refuse `post`, before its
/// artifact is uploaded: with the same refusal, or none.
///
/// The upload's `file` isn't known yet, so the shortest one a reader fetches
/// from stands in for it. It therefore never refuses a post that would fit;
/// one within the last few hundred bytes of the bound passes here and is
/// refused after the upload.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_content_check(
    post: InteractivePostContent,
) -> Result<(), SpiralPostContentRefusal> {
    post_content_text(post, SHORTEST_FILE.to_owned()).map(drop)
}

/// The shortest `file` a reader fetches from.
const SHORTEST_FILE: &str = r#"{"url":"mxc://a/b"}"#;

/// Why no content of a post was built.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error, uniffi::Error)]
pub enum SpiralPostContentRefusal {
    /// The post's content is past `spiral_post_content_max_bytes()`: it would
    /// not fit a homeserver's event once encrypted.
    #[error("the content is too large")]
    TooLarge,
    /// The post and its file are not content every reader reads as a post.
    #[error("the content is not a post")]
    NotAPost,
}

impl From<SpiralPostContentRefusal> for SpiralPostEditRefusal {
    fn from(refusal: SpiralPostContentRefusal) -> Self {
        match refusal {
            SpiralPostContentRefusal::TooLarge => Self::TooLarge,
            SpiralPostContentRefusal::NotAPost => Self::NotAPost,
        }
    }
}

/// `spiral_post_content_json`'s content, or why there is none.
fn post_content_text(
    post: InteractivePostContent,
    file_json: String,
) -> Result<String, SpiralPostContentRefusal> {
    let body = post.body.clone();
    let mut content =
        JsonObject::from(InteractivePostContent { file_json: Some(file_json), url: None, ..post });
    // The conversion leaves out a `file` it can't read; a `file` that is no
    // object would be one no reader fetches from.
    if !content.get("file").is_some_and(serde_json::Value::is_object) {
        return Err(SpiralPostContentRefusal::NotAPost);
    }
    InteractivePostContent::from_message(&body, &content)
        .ok_or(SpiralPostContentRefusal::NotAPost)?;
    content.insert("msgtype".to_owned(), APP_MSGTYPE.into());
    content.insert("body".to_owned(), body.into());
    content_text(&content)
}

/// Content written by the posts' own writer, so the text is the same
/// whichever order the map keeps its keys in; refused past
/// [`MAX_POST_CONTENT_BYTES`].
fn content_text(content: &impl serde::Serialize) -> Result<String, SpiralPostContentRefusal> {
    let text = serde_json::to_string(content).map_err(|_| SpiralPostContentRefusal::NotAPost)?;
    let text = Json::parse(&text, Numbers::AsWritten)
        .ok_or(SpiralPostContentRefusal::NotAPost)?
        .encode(Style::Content);
    if text.len() > MAX_POST_CONTENT_BYTES {
        return Err(SpiralPostContentRefusal::TooLarge);
    }
    Ok(text)
}

#[matrix_sdk_ffi_macros::export]
impl Room {
    /// The `m.room.message` content, as JSON text, of an edit replacing the
    /// post `event_id` in this room with `post` and its upload `file_json`:
    /// what Element's `timeline.edit` builds and checks (the SDK's
    /// `make_edit_event`), for the app to send through
    /// `Room::send_raw_returning_event_id`, whose refusals (an identity
    /// change, unverified devices) reach the person, instead of an edit
    /// queued and left wedged. The app says «Updated» only after that send.
    ///
    /// `m.new_content` is the post's content exactly as
    /// `spiral_post_content_json` builds a new post; `m.relates_to` is
    /// `rel_type` `m.replace` of `event_id`; the fallback beside them is that
    /// content with `body` `* ` then the body. No `m.mentions`: a post carries
    /// none, so neither the new content nor the edit names anyone. Written as
    /// `spiral_post_content_json` writes: compact, keys sorted, `/` written
    /// `\/`.
    ///
    /// Refused before anything is read: an `event_id` that is not a Matrix
    /// event ID (`InvalidEventId`); a post and file `spiral_post_content_json`
    /// would refuse other than for its size (`NotAPost`); the post's content
    /// past `spiral_post_content_max_bytes()` (`TooLarge`). Then the event is
    /// read (the event cache, else the server): the server has no such
    /// event (`NotFound`); it could not be read or decrypted now
    /// (`ReadFailed`: try again, never an answer about the post); it was
    /// deleted (`Redacted`, whatever its type); it is a message but no post
    /// (`NotAPost`); someone else sent it (`NotAuthor`); it is no message
    /// (`NotEditable`), or a post sent in the clear in a room that is encrypted
    /// now, in whose place a new one is sent (`NotEditable` too). Last, the
    /// edit past `spiral_post_content_max_bytes()` (`TooLarge`): an edit
    /// carries the post's content twice, so it reaches the bound first.
    pub async fn spiral_post_edit_content(
        &self,
        post: InteractivePostContent,
        file_json: String,
        event_id: String,
    ) -> Result<String, SpiralPostEditRefusal> {
        let event_id =
            EventId::parse(&event_id).map_err(|_| SpiralPostEditRefusal::InvalidEventId)?;
        let text = post_content_text(post, file_json)?;
        let new_content: RoomMessageEventContentWithoutRelation =
            serde_json::from_str(&text).map_err(|_| SpiralPostEditRefusal::NotAPost)?;
        // `make_edit_event` checks the sender and that the target is an
        // original message, not that it is a post: the event ID comes from
        // a marker the agent writes, and one naming the person's text must
        // not turn that text into a post.
        let target = self
            .inner
            .load_or_fetch_event(&event_id, None)
            .await
            .map_err(|error| SpiralPostEditRefusal::of_failed_read(&error))?;
        SpiralPostEditRefusal::of_target(target.raw().json().get())?;
        let edit = self
            .inner
            .make_edit_event(&event_id, EditedContent::RoomMessage(new_content))
            .await
            .map_err(SpiralPostEditRefusal::from)?;
        if opening_as_it_came(&target, room_encryption(&self.inner)) == PostOpening::SentInClear {
            return Err(SpiralPostEditRefusal::NotEditable);
        }
        Ok(content_text(&edit)?)
    }

    /// Whether `spiral_post_edit_content` would refuse to replace the post
    /// `event_id` with `post`, before the new artifact is uploaded: a post
    /// deleted or too large is told at once, with the same refusal. It reads
    /// the event the same way, and knows as little of the upload as
    /// `spiral_post_content_check`.
    pub async fn spiral_post_edit_check(
        &self,
        post: InteractivePostContent,
        event_id: String,
    ) -> Result<(), SpiralPostEditRefusal> {
        self.spiral_post_edit_content(post, SHORTEST_FILE.to_owned(), event_id).await.map(drop)
    }
}

/// Why no edit of a post was built.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error, uniffi::Error)]
pub enum SpiralPostEditRefusal {
    /// The event to replace is not named by a Matrix event ID.
    #[error("the event ID can't be read")]
    InvalidEventId,
    /// The post and its file are not content every reader reads as a post.
    #[error("the content is not a post")]
    NotAPost,
    /// The post's content or the edit is past
    /// `spiral_post_content_max_bytes()`: it would not fit a homeserver's
    /// event once encrypted.
    #[error("the content is too large")]
    TooLarge,
    /// The server has no such event in the room.
    #[error("the event is not there")]
    NotFound,
    /// The event could not be read or decrypted now: try again.
    #[error("the event could not be read")]
    ReadFailed,
    /// The event was sent by someone else.
    #[error("the event is someone else's")]
    NotAuthor,
    /// The event was deleted.
    #[error("the event was deleted")]
    Redacted,
    /// The event is no message (a state event, or another type), or a post
    /// sent in the clear in a room that is encrypted now.
    #[error("the event can't be edited")]
    NotEditable,
}

impl SpiralPostEditRefusal {
    /// A read of the target that failed: `NotFound` only when the server
    /// says it has no such event, else no answer about the post.
    fn of_failed_read(error: &matrix_sdk::Error) -> Self {
        if matches!(error.client_api_error_kind(), Some(ErrorKind::NotFound)) {
            Self::NotFound
        } else {
            Self::ReadFailed
        }
    }

    /// What the target read (its raw JSON, decrypted when this device could)
    /// says before `make_edit_event` checks it: a deletion first, whatever
    /// the type the server kept (a redacted encrypted post stays
    /// `m.room.encrypted`); a post this device can't decrypt yet; a message
    /// that is no post. Anything else is `make_edit_event`'s to judge.
    fn of_target(json: &str) -> Result<(), Self> {
        #[derive(serde::Deserialize)]
        struct Target {
            #[serde(rename = "type")]
            kind: String,
            #[serde(default)]
            content: serde_json::Map<String, serde_json::Value>,
            #[serde(default)]
            unsigned: serde_json::Map<String, serde_json::Value>,
        }
        let target: Target = serde_json::from_str(json).map_err(|_| Self::NotEditable)?;
        if target.unsigned.get("redacted_because").is_some_and(|because| !because.is_null()) {
            return Err(Self::Redacted);
        }
        match target.kind.as_str() {
            "m.room.encrypted" => Err(Self::ReadFailed),
            "m.room.message"
                if target.content.get("msgtype").and_then(serde_json::Value::as_str)
                    != Some(APP_MSGTYPE) =>
            {
                Err(Self::NotAPost)
            }
            _ => Ok(()),
        }
    }
}

impl From<EditError> for SpiralPostEditRefusal {
    fn from(error: EditError) -> Self {
        match error {
            EditError::Fetch(error) => Self::of_failed_read(&error),
            EditError::NotAuthor => Self::NotAuthor,
            // The new content is a message, so the target is one that is no
            // original message: deleted, still encrypted, or of another type.
            EditError::IncompatibleEditType { target, .. } => match target.as_str() {
                "m.room.message" => Self::Redacted,
                "m.room.encrypted" => Self::ReadFailed,
                _ => Self::NotEditable,
            },
            EditError::StateEvent | EditError::Deserialize(_) => Self::NotEditable,
        }
    }
}

/// The post a generation thread now edits: its room and event, and the
/// room's name when the marker was written (empty when it names none).
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralLivePostMarker {
    pub room_id: String,
    pub event_id: String,
    pub room_name: String,
}

impl From<LivePost> for SpiralLivePostMarker {
    fn from(live: LivePost) -> Self {
        Self { room_id: live.room_id, event_id: live.event_id, room_name: live.room_name }
    }
}

impl From<SpiralLivePostMarker> for LivePost {
    fn from(marker: SpiralLivePostMarker) -> Self {
        Self { room_id: marker.room_id, event_id: marker.event_id, room_name: marker.room_name }
    }
}

/// The live-post marker in a raw event, as JSON text, when the event's
/// `sender` is `own_user_id`, byte for byte: a marker anyone else sent, the
/// thread's agent included, is none, or it could aim the user's next update
/// at another of their posts. Then its content's `com.spiral.live_post`
/// object, whose `room_id` and `event_id` are strings that are not empty
/// (`room_name` empty when it is not a string). The rest of the event is not
/// looked at; text past 1 MiB, or not JSON as the posts read it, is no
/// marker.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_live_post_marker(
    raw_event: String,
    own_user_id: String,
) -> Option<SpiralLivePostMarker> {
    LivePost::from_event(&raw_event, &own_user_id).map(Into::into)
}

/// What a client did to the post a marker names: the word the marker
/// carries is `published`, `updated` or `editing`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralLivePostAction {
    /// The thread's draft went out as a new post.
    Published,
    /// The post was replaced in place by a newer draft.
    Updated,
    /// The post was reopened for changes.
    Editing,
}

impl From<SpiralLivePostAction> for LivePostAction {
    fn from(action: SpiralLivePostAction) -> Self {
        match action {
            SpiralLivePostAction::Published => Self::Published,
            SpiralLivePostAction::Updated => Self::Updated,
            SpiralLivePostAction::Editing => Self::Editing,
        }
    }
}

/// The `m.text` content, as JSON text, that writes `marker` into the thread
/// whose root is `thread_root`: its body
/// `spiral_live_post_marker_body_prefix()` then `body`, carrying `action`'s
/// word.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_live_post_marker_content(
    marker: SpiralLivePostMarker,
    action: SpiralLivePostAction,
    body: String,
    thread_root: String,
) -> String {
    LivePost::from(marker).marker_content(action.into(), &body, &thread_root)
}

/// What a marker's body starts with (`📌 `), so a timeline asks only for
/// the raw JSON of texts that can be one.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_live_post_marker_body_prefix() -> String {
    LIVE_POST_BODY_PREFIX.to_owned()
}

/// Where a generation thread's draft goes.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralPublishDestination {
    /// The published post «Update the post» replaces in place (an
    /// `m.replace` of `update.event_id` in `update.room_id`); `None` when
    /// there is none to update.
    pub update: Option<SpiralLivePostMarker>,
    /// The room a new post goes into: «Send», or «Publish as new».
    pub publish_room_id: String,
}

impl From<PublishDestination> for SpiralPublishDestination {
    fn from(destination: PublishDestination) -> Self {
        Self {
            update: destination.update.map(Into::into),
            publish_room_id: destination.publish_room_id,
        }
    }
}

/// Where a draft in a generation thread is published.
///
/// `update` is `live_post`, the thread's newest marker as
/// `Room::spiral_post_live_post` read it (`None` when there is none, or when
/// that read failed and the person publishes as new), unless
/// `publish_room_id` names a room other than that post's, byte for byte: a
/// thread the catalogue opened to publish elsewhere makes a new post there.
///
/// `publish_room_id` is the first of: `publish_room_id` (the catalogue's);
/// `draft_target_room_id` (the draft's), only when `draft_sender` is this
/// server's agent (its localpart starts `assistant-` or `agent-` and its
/// server is `own_user_id`'s), so nobody else can aim the person's one tap
/// at a room; `here_room_id`. A blank room id counts as none: empty, or
/// only the white space iOS trims (`CharacterSet.whitespacesAndNewlines`:
/// Unicode `White_Space` and U+200B), the blank of every thread writer here.
/// Whether the person is in that room is the app's to check: one they are
/// not in is a failure, never here.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_publish_destination(
    here_room_id: String,
    live_post: Option<SpiralLivePostMarker>,
    publish_room_id: Option<String>,
    draft_target_room_id: Option<String>,
    draft_sender: String,
    own_user_id: String,
) -> SpiralPublishDestination {
    let live_post = live_post.map(LivePost::from);
    publish_destination(
        &here_room_id,
        live_post.as_ref(),
        publish_room_id.as_deref(),
        draft_target_room_id.as_deref(),
        &draft_sender,
        &own_user_id,
    )
    .into()
}

/// Whether a published post's manifest `origin` is that post's generation
/// thread, and what «Change» does with it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralPostOriginCheck {
    /// The person's own generation thread with their agent: open the origin
    /// thread with the Editing marker.
    Thread,
    /// Not one: take the path of a post without an origin (a new thread
    /// with the person's one agent, seeded from the post's code). Neither
    /// the origin room nor a marker.
    NotThread,
    /// The origin's room is a DM with one of the person's agents, but the
    /// root wasn't at hand (on iOS: its read from the origin room failed,
    /// e.g. offline): open the origin thread when that room is joined, with
    /// no marker, so the person keeps their conversation.
    RootNotAtHand,
}

impl From<OriginCheck> for SpiralPostOriginCheck {
    fn from(check: OriginCheck) -> Self {
        match check {
            OriginCheck::Thread => Self::Thread,
            OriginCheck::NotThread => Self::NotThread,
            OriginCheck::RootNotAtHand => Self::RootNotAtHand,
        }
    }
}

/// One of the person's agents and the DM the backend made with them for the
/// person: an entry of the backend's agent list (`agent_user_id`,
/// `owner_dm_room_id`).
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralPostAgentDm {
    /// The agent.
    pub agent_user_id: String,
    /// The room of the agent's DM with the person.
    pub owner_dm_room_id: String,
}

/// Whether a published post's manifest `origin` is that post's generation
/// thread: ask it on «Change», before anything is sent into the origin's
/// room, and act on its answer as `SpiralPostOriginCheck` says. A manifest
/// is written by whoever made the post, so its origin alone could aim the
/// Editing marker, a message in the person's name, at any room they are in.
///
/// From facts the app already holds, with no read of its own: `agent_dms`
/// the person's agent DMs as the backend's agent list gives them, every
/// pair of it (no roster read, no direct-room flag); `root_event` the SDK's
/// raw event read from the origin's room by `origin.thread_root`, decrypted
/// when this device could, or `None` when that read gave nothing. Never pass
/// an event assembled from a timeline item and the manifest's fields: the
/// answer is only as true as the event is the server's.
///
/// First the DM: unless `origin.room_id` is, byte for byte, the
/// `owner_dm_room_id` of a pair whose agent is this server's agent (its
/// localpart starts `assistant-` or `agent-` and its server is
/// `own_user_id`'s), and not blank, `NotThread`, whatever the root. That
/// pair's agent is the one the request was made to; a room merely direct
/// with an agent is not its DM, so a crafted origin never opens another room
/// as the person's thread with their agent. Then the root: `None` is
/// `RootNotAtHand`. `Thread` only when the root is at most 1 MiB, one JSON
/// object (no member named twice), an `m.room.message` not redacted, its
/// `event_id` the origin's `thread_root`, its `sender` `own_user_id`, its
/// `room_id` (when present) the origin's `room_id`, and its content's
/// `com.spiral.interactive` an object whose `v` is absent or the integer 1;
/// else `NotThread`. The request's `target_room_id` is not read, by design:
/// «Yours» publishes a thread's draft into the room the person is in, so an
/// own request root for another room is a `Thread`.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_origin_check(
    origin: SpiralPostOrigin,
    agent_dms: Vec<SpiralPostAgentDm>,
    root_event: Option<String>,
    own_user_id: String,
) -> SpiralPostOriginCheck {
    let origin = Origin { room_id: origin.room_id, thread_root: origin.thread_root };
    let agent_dms: Vec<AgentDm> = agent_dms
        .into_iter()
        .map(|dm| AgentDm {
            agent_user_id: dm.agent_user_id,
            owner_dm_room_id: dm.owner_dm_room_id,
        })
        .collect();
    origin_check(&origin, &agent_dms, root_event.as_deref(), &own_user_id).into()
}

/// A person of the room a post is for, as a thread's root names them.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralRequestMember {
    pub user_id: String,
    pub name: String,
}

/// The root of a generation thread, as `m.room.message` content in JSON
/// text, sent raw into the DM with the agent: an `m.text` whose `body` is
/// `body` (the app's `screen_room_interactive_post_request_body`), carrying
/// `com.spiral.interactive` `{v: 1, target_room_id, target_room_name,
/// members: [{user_id, name}], language}`.
///
/// `members` go each as given, less this server's agents (the rule
/// `spiral_post_publish_destination` keeps, against `own_user_id`), in
/// Rust's order whatever order the app passes: the requester
/// (`own_user_id`) first, then the rest by MXID in byte order; at most
/// `MAX_REQUEST_MEMBERS` (100), and fewer where the next member would take
/// the content past `spiral_post_content_max_bytes()`. Pass the room's
/// people in any order. `None` when `target_room_id` is blank: the backend
/// reads that as no request, and the person's words would go to the
/// assistant instead of the generator.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_request_content(
    body: String,
    target_room_id: String,
    target_room_name: String,
    members: Vec<SpiralRequestMember>,
    language: String,
    own_user_id: String,
) -> Option<String> {
    let members: Vec<RequestMember> = members
        .into_iter()
        .map(|member| RequestMember { user_id: member.user_id, name: member.name })
        .collect();
    request_content(&body, &target_room_id, &target_room_name, &members, &language, &own_user_id)
}

/// A seed in the thread whose root is `thread_root`, as `m.room.message`
/// content in JSON text: an `m.text` whose `body` is
/// `spiral_post_seed_body_prefix()` then `body`, in the thread and, for
/// clients without threads, a reply to `in_reply_to` (both apps pass the
/// thread root, as iOS does today), carrying `com.spiral.seed` `{title,
/// aspect, source}` and `asks` when given.
///
/// `None` when `source`, `thread_root` or `in_reply_to` is blank, and when
/// the text is past `spiral_post_content_max_bytes()`, the most that fits a
/// homeserver's event once encrypted. `spiral_post_seed_check` says both
/// before the thread's root is sent; a seed it passed is not refused here.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_seed_content(
    thread_root: String,
    in_reply_to: String,
    body: String,
    title: String,
    aspect: String,
    source: String,
    asks: Option<String>,
) -> Option<String> {
    seed_content(&thread_root, &in_reply_to, &body, &title, &aspect, &source, asks.as_deref())
}

/// Whether `spiral_post_seed_content` will write this seed, asked before
/// the generation thread's root is sent, so that a seed that can't go
/// leaves no root behind in the DM: `Ok` means it writes it on any root a
/// room can have. Refused when `source` is blank (`NoCode`, checked first)
/// or the seed would be past `spiral_post_content_max_bytes()` (`TooLarge`:
/// it would not fit a homeserver's event once encrypted). The seed is
/// measured on the longest event ID there is, 255 bytes, so a seed close to
/// the bound can be refused here though `spiral_post_seed_content` would
/// write it on a short root.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_seed_check(
    body: String,
    title: String,
    aspect: String,
    source: String,
    asks: Option<String>,
) -> Result<(), SpiralSeedRefusal> {
    seed_check(&body, &title, &aspect, &source, asks.as_deref()).map_err(SpiralSeedRefusal::from)
}

/// Why `spiral_post_seed_check` refused a seed before the thread's root.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error, uniffi::Error)]
pub enum SpiralSeedRefusal {
    /// The source is blank: the backend reads no seed without code.
    #[error("the seed has no code")]
    NoCode,
    /// The seed would not fit a homeserver's event once encrypted.
    #[error("the seed is too large")]
    TooLarge,
}

impl From<SeedRefusal> for SpiralSeedRefusal {
    fn from(refusal: SeedRefusal) -> Self {
        match refusal {
            SeedRefusal::NoCode => Self::NoCode,
            SeedRefusal::TooLarge => Self::TooLarge,
        }
    }
}

/// The most a post's content, its edit or a seed may weigh, in bytes of
/// JSON text: 46,031, the most that still fits a homeserver's 65,536-byte
/// event once Megolm-encrypted, in the worst case, with a margin.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_content_max_bytes() -> u64 {
    MAX_POST_CONTENT_BYTES as u64
}

/// The most the apps' «Change» seed wording may take, in bytes: 64. The
/// wording («Starting from «%1$s»» on Android, `%@` on iOS) with its
/// placeholder removed, measured in the bytes a JSON string encoding writes:
/// its UTF-8 bytes unless it holds `"`, `\`, `/` or a control character. The
/// template's title counts separately, as its own escaped bytes. The W9
/// vectors' `limits.max_change_wording_bytes`.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_change_wording_max_bytes() -> u64 {
    MAX_CHANGE_WORDING_BYTES as u64
}

/// What a seed's body starts with (`📦 `).
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_seed_body_prefix() -> String {
    SEED_BODY_PREFIX.to_owned()
}

/// The person's own words in the thread whose root is `thread_root`, as
/// `m.room.message` content in JSON text: an `m.text` whose `body` is `text`
/// trimmed at both ends of the white space iOS trims (Unicode `White_Space`
/// and U+200B ZERO WIDTH SPACE; U+FEFF is kept), in the thread and a reply
/// to `in_reply_to` (both apps pass the thread root, as iOS does today).
/// `None` when nothing is left of the text, so words of only a zero-width
/// space send nothing, as on iOS; `None` too when `thread_root` or
/// `in_reply_to` is blank.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_thread_text(
    thread_root: String,
    in_reply_to: String,
    text: String,
) -> Option<String> {
    thread_text(&thread_root, &in_reply_to, &text)
}

/// The room's name in a generation thread root's text, by `formats`: each
/// shipped language's resolved `screen_room_interactive_post_request_body`,
/// its hole `%1$s` or `%1$@`. Formats without a hole or with nothing before
/// it are skipped, the rest tried longest prefix first (in characters); the
/// first whose prefix (and suffix after it) the text holds decides, `None`
/// when the name between them is empty or nothing matches.
///
/// An exact round trip: a root written by putting a name into a shipped
/// format reads back as that name, matched as exact text with no grapheme
/// rule, except a name that holds another format's prefix and then its
/// suffix, where that format's prefix is longer, or the same length and
/// earlier in the list: that format is tried first. iOS's old Swift read a
/// name starting with a combining mark as nothing (its `range(of:)` matched
/// only between grapheme clusters), and the thread left «Yours»; this reads
/// it back.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_request_room_name(root_text: String, formats: Vec<String>) -> Option<String> {
    request_room_name(&root_text, &formats)
}

/// Read a mounted post's request for `method` with `args_json` (the JSON
/// text its frame wrote), from a post granted `granted`: what the host is to
/// do, or the reply that refuses it (`Refused`), the same words on every
/// phone. In this order, each refused `rejected`: `args_json` past 64 KiB of
/// UTF-8 («request too large»); `method` not one of `granted` («not granted:
/// …», an unknown method too: the grant is checked on every call); a shared
/// write without an `op` object («not an operation this runtime knows»; a
/// `summary` that is not an object is left out); a private state that is
/// not an object of at most 8 KiB as a state is measured. A haptic's
/// unknown strength is light. The other methods don't read their arguments.
///
/// The 64 KiB cap is checked here, after the arguments crossed the FFI and
/// were copied: a transport that receives them caps them first, so a frame
/// can't make the host copy more (Android's relay drops a request past it).
///
/// Both strings are text from a post. It reaches Rust with every lone surrogate
/// replaced by U+FFFD, as Swift's string marshalling does; a Kotlin caller does
/// this before the call, since UniFFI's converter would throw. Both apps hand
/// Rust the same text, so both read the request alike.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_bridge_request(
    method: String,
    args_json: String,
    granted: Vec<SpiralPostCapability>,
) -> SpiralBridgeRequest {
    let granted: Vec<Capability> = granted.into_iter().map(Into::into).collect();
    bridge_request(&method, &args_json, &granted).into()
}

/// What a post's request asks the host to do.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralBridgeRequest {
    /// `app.context.read`.
    AppContext,
    /// `members.basic.read`.
    Members,
    /// `state.shared.read`.
    SharedRead,
    /// `state.shared.write`: `op_json` for `prepare_write`, written compact
    /// with sorted keys, and the `summary` object written the same way, if
    /// there is one.
    SharedWrite { op_json: String, summary_json: Option<String> },
    /// `state.private.read`.
    PrivateRead,
    /// `state.private.write`: the state to keep, as measured; what is read
    /// back.
    PrivateWrite { state_json: String },
    /// `time.read`: answer with `spiral_post_time`.
    Time,
    /// `ui.haptic`, within the host's own bucket.
    Haptic { strength: SpiralBridgeHapticStrength },
    /// `ui.expand`, if a touch backs it.
    Expand,
    /// Refused: send `reply_json` back as it is.
    Refused { reply_json: String },
}

impl From<BridgeRequest> for SpiralBridgeRequest {
    fn from(request: BridgeRequest) -> Self {
        match request {
            BridgeRequest::AppContext => Self::AppContext,
            BridgeRequest::Members => Self::Members,
            BridgeRequest::SharedRead => Self::SharedRead,
            BridgeRequest::SharedWrite { op_json, summary_json } => {
                Self::SharedWrite { op_json, summary_json }
            }
            BridgeRequest::PrivateRead => Self::PrivateRead,
            BridgeRequest::PrivateWrite { state_json } => Self::PrivateWrite { state_json },
            BridgeRequest::Time => Self::Time,
            BridgeRequest::Haptic { strength } => Self::Haptic { strength: strength.into() },
            BridgeRequest::Expand => Self::Expand,
            BridgeRequest::Refused { reply_json } => Self::Refused { reply_json },
        }
    }
}

/// How a haptic feels; an unknown name was read as `Light`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralBridgeHapticStrength {
    Light,
    Medium,
    Heavy,
    Success,
    Warning,
}

impl From<HapticStrength> for SpiralBridgeHapticStrength {
    fn from(strength: HapticStrength) -> Self {
        match strength {
            HapticStrength::Light => Self::Light,
            HapticStrength::Medium => Self::Medium,
            HapticStrength::Heavy => Self::Heavy,
            HapticStrength::Success => Self::Success,
            HapticStrength::Warning => Self::Warning,
        }
    }
}

/// Why a request failed, as the shell reads it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralBridgeCode {
    /// A write lost a race: read again and retry.
    Conflict,
    /// The post or its mount is gone.
    Gone,
    /// Well formed and refused.
    Rejected,
    /// Not now: offline, torn down, not read yet.
    Unavailable,
    /// The post holds as many actions as a reader keeps.
    Full,
}

impl From<SpiralBridgeCode> for BridgeCode {
    fn from(code: SpiralBridgeCode) -> Self {
        match code {
            SpiralBridgeCode::Conflict => Self::Conflict,
            SpiralBridgeCode::Gone => Self::Gone,
            SpiralBridgeCode::Rejected => Self::Rejected,
            SpiralBridgeCode::Unavailable => Self::Unavailable,
            SpiralBridgeCode::Full => Self::Full,
        }
    }
}

/// The reply to a request that succeeded: `{"ok":true,"data":…}`, `data`
/// the JSON text given exactly, or `null`. Data that is not JSON is never
/// sent: the reply is `unavailable`, «could not encode the reply». No
/// request id: the app's relay pairs the reply with its request.
///
/// JSON text for the shell to parse, never script: U+2028, `<` and
/// `</script>` in the data pass through as given. Send it as a string (a
/// message, a reply handler's value); never put it into
/// `evaluateJavascript`, a script element or any HTML. In `data_json`,
/// text from a post reaches Rust with every lone surrogate replaced by U+FFFD,
/// as Swift's string marshalling does; a Kotlin caller does this before the
/// call, since UniFFI's converter would throw.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_bridge_ok(data_json: Option<String>) -> String {
    ok_reply(data_json.as_deref())
}

/// The reply to a request that failed:
/// `{"ok":false,"code":…,"message":…}`, the message a JSON string. JSON
/// text, never script, as `spiral_post_bridge_ok`'s. In `message`,
/// text from a post reaches Rust with every lone surrogate replaced by U+FFFD,
/// as Swift's string marshalling does; a Kotlin caller does this before the
/// call, since UniFFI's converter would throw.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_bridge_failure(code: SpiralBridgeCode, message: String) -> String {
    failure_reply(code.into(), &message)
}

/// The whole reply to `time.read`: `{"ok":true,"data":{"now":…,"floor":…}}`,
/// `now` the wall clock `wall_ms` never earlier than `floor_ms`, the newest
/// `origin_server_ts` the post has seen. A clock before the epoch is read as
/// 0, and both are held to 2^53 − 1, so the page reads each exactly.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_time(wall_ms: i64, floor_ms: i64) -> String {
    time_reply(wall_ms, floor_ms)
}

/// The document an artifact runs in and its `Content-Security-Policy`.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralPostDocument {
    /// The HTML, served as `text/html` on the artifact's origin.
    pub html: String,
    /// The policy for the document and every runtime file served on the
    /// artifact's origin.
    pub csp: String,
}

/// The document of an artifact whose module is `source` (an opened
/// artifact's `source`), served from `origin` inside the shell served from
/// `shell_origin`, and its policy: written here, never read from the
/// artifact. The host's guard scripts are not in it: add them on top, as
/// scripts run at the document's start. Origins are `<scheme>://<host>`
/// (`spiral-app://a-<digest>`, `https://a….b….spiral-post.invalid`); one
/// outside that grammar gives a policy that loads nothing.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_artifact_document(
    source: Vec<u8>,
    is_compiled: bool,
    origin: String,
    shell_origin: String,
) -> SpiralPostDocument {
    let document = artifact_document(&source, is_compiled, &origin, &shell_origin);
    SpiralPostDocument { html: document.html, csp: document.csp }
}

/// The shell's `Content-Security-Policy`, served from `shell_origin`: its
/// own scripts, no network, and frames from its platform's artifact origins
/// only. Two shapes are known: `spiral-app://<one label>` (iOS's
/// `spiral-app://shell`, framing `spiral-app:`) and `https://<label>.<domain>`
/// under the reserved `.invalid` (Android's `https://shell.spiral-post.invalid`,
/// framing `https://<label>.spiral-post.invalid`). Any other origin fails closed:
/// every source is `'none'`, and the shell neither runs nor frames anything.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_post_shell_csp(shell_origin: String) -> String {
    shell_csp(&shell_origin)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spiral_app_state::{spiral_post_artifact_max_bytes, spiral_post_artifact_opens};

    const MANIFEST: &str = r#"{"entry":"app.jsx"}"#;

    fn opened(packed: &[u8]) -> Result<SpiralPostArtifact, SpiralArtifactRefusal> {
        spiral_post_open(packed.to_vec(), spiral_post_digest(packed.to_vec()))
    }

    #[test]
    fn a_packed_post_opens_with_what_went_in() {
        let packed =
            spiral_post_pack(MANIFEST.to_owned(), "app.jsx".to_owned(), "Привіт".into()).unwrap();
        assert_eq!(
            &packed[..],
            "SPIRALv1\nmanifest.json\n19\n{\"entry\":\"app.jsx\"}app.jsx\n12\nПривіт".as_bytes()
        );
        let digest = spiral_post_digest(packed.clone());
        let artifact = spiral_post_open(packed.clone(), digest.to_uppercase()).unwrap();
        assert_eq!(
            artifact,
            SpiralPostArtifact {
                digest,
                manifest: SpiralPostManifest {
                    json: MANIFEST.to_owned(),
                    entry: "app.jsx".to_owned(),
                    app_id: None,
                    runtime: None,
                    capabilities: None,
                    aspect: "1:1".to_owned(),
                    state_channel: "matrix".to_owned(),
                    max_state_bytes: 16 * 1024,
                    origin: None,
                },
                source: "Привіт".into(),
                packed_byte_count: packed.len() as u64,
                is_compiled: false,
            }
        );

        let compiled =
            spiral_post_pack(r#"{"entry":"app.js"}"#.to_owned(), "app.js".to_owned(), vec![])
                .unwrap();
        assert!(opened(&compiled).unwrap().is_compiled);
    }

    #[test]
    fn every_refusal_reaches_the_app() {
        let good =
            spiral_post_pack(MANIFEST.to_owned(), "app.jsx".to_owned(), b"x".to_vec()).unwrap();
        let too_large = vec![b'x'; usize::try_from(spiral_post_artifact_max_bytes()).unwrap() + 1];
        assert!(!spiral_post_artifact_opens(too_large.len() as u64));
        assert_eq!(
            spiral_post_open(too_large, String::new()),
            Err(SpiralArtifactRefusal::TooLarge {
                byte_count: spiral_post_artifact_max_bytes() + 1
            })
        );
        assert_eq!(
            spiral_post_open(b"SPIRALv1\n".to_vec(), spiral_post_digest(good.clone())),
            Err(SpiralArtifactRefusal::DigestMismatch)
        );

        let mut trailing = good;
        trailing.push(b'\n');
        let faults: [(&[u8], SpiralContainerFault); 8] = [
            (b"SPIRALv1\nmanifest.json\n16385\n{}", SpiralContainerFault::ManifestTooLarge),
            (b"SPIRALv2\n", SpiralContainerFault::WrongMagic),
            (b"SPIRALv1\nmanifest.json", SpiralContainerFault::Truncated),
            (b"SPIRALv1\nmanifest.json\n+19\n", SpiralContainerFault::ByteCount),
            (b"SPIRALv1\napp.jsx\n1\nx", SpiralContainerFault::ManifestNotFirst),
            (
                b"SPIRALv1\nmanifest.json\n19\n{\"entry\":\"app.jsx\"}app.js\n1\nx",
                SpiralContainerFault::EntryNotNamed,
            ),
            (&trailing, SpiralContainerFault::TrailingBytes),
            (
                b"SPIRALv1\nmanifest.json\n19\n{\"entry\":\"app.jsx\"}app.jsx\n1\n\xff",
                SpiralContainerFault::SourceNotUtf8,
            ),
        ];
        for (packed, reason) in faults {
            assert_eq!(opened(packed), Err(SpiralArtifactRefusal::NotAContainer { reason }));
        }

        let unreadable = b"SPIRALv1\nmanifest.json\n2\n{}app.jsx\n1\nx";
        assert_eq!(opened(unreadable), Err(SpiralArtifactRefusal::ManifestUnreadable));
    }

    #[test]
    fn what_no_reader_opens_is_not_packed() {
        let pack = |manifest: &str, entry: &str, source: &[u8]| {
            spiral_post_pack(manifest.to_owned(), entry.to_owned(), source.to_vec())
        };
        let max = usize::try_from(spiral_post_artifact_max_bytes()).unwrap();
        assert_eq!(
            pack(&"x".repeat(16 * 1024 + 1), "app.jsx", b""),
            Err(SpiralPackRefusal::ManifestTooLarge)
        );
        assert_eq!(pack("{}", "app.jsx", b""), Err(SpiralPackRefusal::ManifestUnreadable));
        assert_eq!(pack(MANIFEST, "app.js", b""), Err(SpiralPackRefusal::EntryNotNamed));
        assert_eq!(pack(MANIFEST, "app.jsx", b"\xff"), Err(SpiralPackRefusal::SourceNotUtf8));
        assert_eq!(
            pack(MANIFEST, "app.jsx", &vec![b'a'; max]),
            Err(SpiralPackRefusal::TooLarge { byte_count: spiral_post_artifact_max_bytes() + 61 })
        );
    }

    fn manifest(json: &str) -> SpiralPostManifest {
        let packed = spiral_post_pack(json.to_owned(), "app.jsx".to_owned(), vec![]).unwrap();
        opened(&packed).unwrap().manifest
    }

    #[test]
    fn the_nine_cross_with_their_wire_names() {
        let names: Vec<String> =
            spiral_post_capabilities().into_iter().map(spiral_post_capability_name).collect();
        assert_eq!(names, spiral_app_artifact::CAPABILITY_NAMES);
        assert_eq!(spiral_post_grant(names), Some(spiral_post_capabilities()));
        assert_eq!(spiral_post_grant(vec!["spike.report".to_owned()]), None);
        assert_eq!(
            spiral_post_grant(vec!["ui.expand".to_owned(), "ui.expand".to_owned()]),
            Some(vec![SpiralPostCapability::UiExpand])
        );
    }

    #[test]
    fn the_runtime_and_the_shape_reach_the_app() {
        assert!(spiral_post_runtime_supported("1.3".to_owned()));
        assert!(spiral_post_runtime_supported(String::new()));
        assert!(!spiral_post_runtime_supported("1.4".to_owned()));
        assert_eq!(spiral_post_display_aspect("16:9".to_owned()), 16.0 / 9.0);
        assert_eq!(spiral_post_display_aspect("a:b".to_owned()), 1.0);
    }

    #[test]
    fn the_manifest_crosses_whole() {
        let read = manifest(
            r#"{"app_id":"poll","runtime":"1","entry":"app.jsx","aspect":"4:3","capabilities":["time.read"],"origin":{"room_id":"!r:x","thread_root":"$t"}}"#,
        );
        assert_eq!(read.app_id.as_deref(), Some("poll"));
        assert_eq!(read.aspect, "4:3");
        assert_eq!(
            read.origin,
            Some(SpiralPostOrigin { room_id: "!r:x".to_owned(), thread_root: "$t".to_owned() })
        );
        assert_eq!(SpiralPostManifest::from(Manifest::from(read.clone())), read);
    }

    #[test]
    fn every_verdict_reaches_the_app() {
        let good =
            r#"{"app_id":"x","runtime":"1.3","entry":"app.jsx","capabilities":["time.read"]}"#;
        assert_eq!(
            spiral_post_mount_verdict("1".to_owned(), manifest(good)),
            SpiralPostMountVerdict::Mount {
                granted: vec![SpiralPostCapability::TimeRead],
                runtime: "1.3".to_owned(),
            }
        );
        assert_eq!(
            spiral_post_mount_verdict("2".to_owned(), manifest(good)),
            SpiralPostMountVerdict::NeedsNewerApp
        );
        for (json, reason) in [
            (
                r#"{"app_id":"x","entry":"app.jsx","capabilities":[]}"#,
                SpiralPostMountRefusal::NoRuntime,
            ),
            (
                r#"{"runtime":"1","entry":"app.jsx","capabilities":[]}"#,
                SpiralPostMountRefusal::NoAppId,
            ),
            (
                r#"{"app_id":"x","runtime":"1","entry":"app.jsx"}"#,
                SpiralPostMountRefusal::NoCapabilities,
            ),
            (
                r#"{"app_id":"x","runtime":"1","entry":"app.jsx","capabilities":["spike.report"]}"#,
                SpiralPostMountRefusal::NotGranted,
            ),
        ] {
            assert_eq!(
                spiral_post_mount_verdict("1".to_owned(), manifest(json)),
                SpiralPostMountVerdict::Refused { reason },
                "{json}"
            );
        }
    }

    #[test]
    fn a_path_is_no_entry() {
        assert_eq!(
            spiral_post_pack(
                r#"{"entry":"../app.jsx"}"#.to_owned(),
                "../app.jsx".to_owned(),
                vec![]
            ),
            Err(SpiralPackRefusal::ManifestUnreadable)
        );
        let path = b"SPIRALv1\nmanifest.json\n22\n{\"entry\":\"../app.jsx\"}../app.jsx\n0\n";
        assert_eq!(opened(path), Err(SpiralArtifactRefusal::ManifestUnreadable));
    }

    #[test]
    fn a_manifest_reads_from_text_as_from_a_container() {
        let text = r#"{"app_id":"x","runtime":" ","entry":"app.jsx","capabilities":[]}"#;
        assert_eq!(spiral_post_manifest(text.to_owned()), Some(manifest(text)));
        assert_eq!(spiral_post_manifest(r#"{"entry":"APP.JS"}"#.to_owned()), None);
        assert_eq!(
            spiral_post_mount_verdict("1".to_owned(), manifest(text)),
            SpiralPostMountVerdict::Mount { granted: vec![], runtime: "1".to_owned() }
        );
    }

    /// The raw reader and the SDK's typed reader say the same of every
    /// `is_post` vector both can read: an event `serde_json` reads, not
    /// marked `json_refused` (what `spiral-json` alone refuses). The typed
    /// side is ruma's own: the content deserialised as
    /// `RoomMessageEventContent` and converted as a timeline converts it.
    #[test]
    fn the_raw_and_the_typed_reader_agree_on_every_vector() {
        use matrix_sdk::ruma::events::room::message::RoomMessageEventContent;

        use crate::ruma::MessageType;

        let vectors: serde_json::Value = serde_json::from_str(include_str!(
            "../../../crates/spiral-app-artifact/tests/data/W9-post-artifact-vectors.json"
        ))
        .unwrap();
        let mut compared = 0;
        for case in vectors["is_post"].as_array().unwrap() {
            let Some(event) = case["event"].as_str() else { continue };
            if case["json_refused"].as_bool() == Some(true) {
                continue;
            }
            let Ok(serde_json::Value::Object(event_json)) = serde_json::from_str(event) else {
                continue;
            };
            let is_message =
                event_json.get("type").and_then(|kind| kind.as_str()) == Some("m.room.message");
            let typed = is_message
                && event_json
                    .get("content")
                    .cloned()
                    .and_then(|content| {
                        serde_json::from_value::<RoomMessageEventContent>(content).ok()
                    })
                    .and_then(|content| MessageType::try_from(content.msgtype).ok())
                    .is_some_and(|message| matches!(message, MessageType::InteractivePost { .. }));
            assert_eq!(spiral_app_artifact::is_post(event), typed, "{}", case["name"]);
            compared += 1;
        }
        assert!(compared > 40, "only {compared} vectors compared");
    }

    /// Every case of the posts crate's `post-draft-origin-vectors.json`,
    /// through the FFI.
    #[test]
    fn every_draft_origin_vector_crosses_the_ffi() {
        let vectors: serde_json::Value = serde_json::from_str(include_str!(
            "../../../crates/spiral-app-artifact/tests/data/post-draft-origin-vectors.json"
        ))
        .unwrap();
        let cases = vectors["origin_check"].as_array().unwrap();
        assert!(!cases.is_empty());
        for case in cases {
            let origin = SpiralPostOrigin {
                room_id: case["origin"]["room_id"].as_str().unwrap().to_owned(),
                thread_root: case["origin"]["thread_root"].as_str().unwrap().to_owned(),
            };
            let agent_dms = case["agent_dms"]
                .as_array()
                .unwrap()
                .iter()
                .map(|dm| SpiralPostAgentDm {
                    agent_user_id: dm["agent_user_id"].as_str().unwrap().to_owned(),
                    owner_dm_room_id: dm["owner_dm_room_id"].as_str().unwrap().to_owned(),
                })
                .collect();
            let root = (!case["root_event"].is_null()).then(|| text_of(&case["root_event"]));
            let answer = spiral_post_origin_check(
                origin,
                agent_dms,
                root,
                case["own_user_id"].as_str().unwrap().to_owned(),
            );
            let wanted = match case["expect"].as_str().unwrap() {
                "thread" => SpiralPostOriginCheck::Thread,
                "not_thread" => SpiralPostOriginCheck::NotThread,
                "root_not_at_hand" => SpiralPostOriginCheck::RootNotAtHand,
                other => panic!("not an answer: {other}"),
            };
            assert_eq!(answer, wanted, "{}", case["name"]);
        }
    }

    fn vectors() -> serde_json::Value {
        serde_json::from_str(include_str!(
            "../../../crates/spiral-app-artifact/tests/data/W9-post-artifact-vectors.json"
        ))
        .unwrap()
    }

    /// A vector's text: a string, or a list of text and repeat parts.
    fn text_of(value: &serde_json::Value) -> String {
        if let Some(text) = value.as_str() {
            return text.to_owned();
        }
        let mut out = String::new();
        for part in value.as_array().unwrap() {
            match part["text"].as_str() {
                Some(text) => out.push_str(text),
                None => out.push_str(
                    &part["repeat"]
                        .as_str()
                        .unwrap()
                        .repeat(usize::try_from(part["count"].as_u64().unwrap()).unwrap()),
                ),
            }
        }
        out
    }

    fn optional(value: &serde_json::Value) -> Option<String> {
        value.as_str().map(ToOwned::to_owned)
    }

    fn post_of(value: &serde_json::Value) -> InteractivePostContent {
        let text = |key: &str| value[key].as_str().unwrap().to_owned();
        InteractivePostContent {
            body: text("body"),
            app_id: text("app_id"),
            runtime: text("runtime"),
            title: text("title"),
            aspect: text("aspect"),
            state_channel: text("state_channel"),
            sha256: text("sha256"),
            url: optional(&value["url"]),
            file_json: optional(&value["file_json"]),
        }
    }

    /// Every field of a post, to compare: the record is not `PartialEq`.
    fn fields(post: &InteractivePostContent) -> [Option<String>; 9] {
        [
            Some(post.body.clone()),
            Some(post.app_id.clone()),
            Some(post.runtime.clone()),
            Some(post.title.clone()),
            Some(post.aspect.clone()),
            Some(post.state_channel.clone()),
            Some(post.sha256.clone()),
            post.url.clone(),
            post.file_json.clone(),
        ]
    }

    #[test]
    fn every_template_vector_packs_through_the_ffi() {
        let vectors = vectors();
        let cases = vectors["template"].as_array().unwrap();
        assert_eq!(cases.len(), 35);
        for case in cases {
            let name = &case["name"];
            let packed = spiral_post_pack_template(
                case["manifest"].as_str().unwrap().to_owned(),
                text_of(&case["module"]),
                case["title"].as_str().unwrap().to_owned(),
            );
            let wanted = &case["expect"];
            if !wanted["packs"].as_bool().unwrap() {
                let refusal = match wanted["refused"].as_str().unwrap() {
                    "manifest_too_large" => SpiralPackRefusal::ManifestTooLarge,
                    "manifest_unreadable" => SpiralPackRefusal::ManifestUnreadable,
                    "too_large" => SpiralPackRefusal::TooLarge {
                        byte_count: wanted["byte_count"].as_u64().unwrap(),
                    },
                    other => panic!("{name}: not a template refusal: {other}"),
                };
                assert_eq!(packed.err(), Some(refusal), "{name}");
                continue;
            }
            let packed = packed.unwrap_or_else(|refusal| panic!("{name}: {refusal:?}"));
            assert_eq!(packed.packed.len() as u64, wanted["bytes"].as_u64().unwrap(), "{name}");
            assert_eq!(fields(&packed.post), fields(&post_of(&wanted["post"])), "{name}");
            assert_eq!(spiral_post_digest(packed.packed.clone()), packed.post.sha256, "{name}");
            let opened = spiral_post_open(packed.packed, packed.post.sha256);
            assert!(opened.is_ok(), "{name}: {opened:?}");
        }
    }

    /// Every `content` vector, and what the SDK reads back from each content
    /// built: ruma's own `RoomMessageEventContent`, converted as a timeline
    /// converts it, is the post given, with the file it was given.
    #[test]
    fn every_content_vector_is_what_the_sdk_reads_back() {
        use matrix_sdk::ruma::events::room::message::RoomMessageEventContent;

        use crate::ruma::MessageType;

        let vectors = vectors();
        let cases = vectors["content"].as_array().unwrap();
        assert_eq!(cases.len(), 25);
        let templates = vectors["template"].as_array().unwrap();
        for case in cases {
            let name = &case["name"];
            if let Some(from) = case["from_template"].as_str() {
                let template = templates.iter().find(|template| template["name"] == from).unwrap();
                assert_eq!(case["post"], template["expect"]["post"], "{name}");
            }
            let post = post_of(&case["post"]);
            let file_json = case["file_json"].as_str().unwrap().to_owned();
            let text = spiral_post_content_json(post.clone(), file_json.clone());
            let wanted = &case["expect"];
            if wanted["content"].is_null() {
                let refusal = text.unwrap_err();
                // Only the size and the post itself are known before the
                // upload; the check never says what the content doesn't.
                let checked = spiral_post_content_check(post);
                assert!(checked.is_ok() || checked == Err(refusal), "{name}: {checked:?}");
                continue;
            }
            assert_eq!(spiral_post_content_check(post.clone()), Ok(()), "{name}: it fits");
            let text = text.unwrap_or_else(|refusal| panic!("{name}: {refusal}"));
            assert_eq!(text, wanted["text"].as_str().unwrap(), "{name}");
            let content: serde_json::Value = serde_json::from_str(&text).unwrap();
            assert_eq!(content, wanted["content"], "{name}");
            assert!(content["file"].is_object(), "{name}: the file is an object");

            let message: RoomMessageEventContent = serde_json::from_str(&text).unwrap();
            let MessageType::InteractivePost { content: read } =
                MessageType::try_from(message.msgtype).unwrap()
            else {
                panic!("{name}: not read back as a post");
            };
            let file: serde_json::Value = serde_json::from_str(&file_json).unwrap();
            let read_file: serde_json::Value =
                serde_json::from_str(read.file_json.as_deref().unwrap()).unwrap();
            assert_eq!(read_file, file, "{name}: the file read back");
            // The post's url is left out beside its file.
            let sent = InteractivePostContent { file_json: None, url: None, ..post };
            let read = InteractivePostContent { file_json: None, ..read };
            // The reader takes a blank title as the body: the one field it
            // reads otherwise than it was written.
            let sent_title = if spiral_app_artifact::is_blank(&sent.title) {
                sent.body.clone()
            } else {
                sent.title.clone()
            };
            let sent = InteractivePostContent { title: sent_title, ..sent };
            let defaulted = |value: &str, default: &str| {
                if value.is_empty() { default.to_owned() } else { value.to_owned() }
            };
            let sent = InteractivePostContent {
                runtime: defaulted(&sent.runtime, "1"),
                aspect: defaulted(&sent.aspect, "1:1"),
                state_channel: defaulted(&sent.state_channel, "matrix"),
                ..sent
            };
            assert_eq!(fields(&read), fields(&sent), "{name}");
        }
    }

    const EDITED: &str = "$post:spiral.md";

    /// A joined room whose server answers every `/event/` read with
    /// `answer`, and the client's own user ID.
    async fn edit_room(
        answer: Option<wiremock::ResponseTemplate>,
    ) -> (matrix_sdk::test_utils::mocks::MatrixMockServer, Room, String) {
        use std::time::Duration;

        use matrix_sdk::{
            config::RequestConfig, ruma::room_id, test_utils::mocks::MatrixMockServer,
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
        if let Some(answer) = answer {
            server.mock_room_event().respond_with(answer).mount().await;
        }
        let me = client.user_id().expect("logged in").to_string();
        let room = Room::new(client.get_room(room_id).expect("joined"), None);
        (server, room, me)
    }

    /// An event of `kind` with `content` from `sender`, as the server
    /// answers `/event/`.
    fn event_answer(
        kind: &str,
        sender: &str,
        content: serde_json::Value,
        extra: serde_json::Value,
    ) -> wiremock::ResponseTemplate {
        let mut event = serde_json::json!({
            "type": kind,
            "event_id": EDITED,
            "room_id": "!game:spiral.md",
            "sender": sender,
            "origin_server_ts": 1,
            "content": content,
        });
        if let (Some(event), Some(extra)) = (event.as_object_mut(), extra.as_object()) {
            event.extend(extra.clone());
        }
        wiremock::ResponseTemplate::new(200).set_body_json(event)
    }

    /// The person's own post, as the server answers `/event/`.
    fn own_post(me: &str) -> wiremock::ResponseTemplate {
        event_answer(
            "m.room.message",
            me,
            serde_json::json!({
                "msgtype": "com.spiral.app", "body": "Old", "app_id": "gen-abc",
                "sha256": "ab00", "file": {"url": "mxc://spiral.md/old"},
            }),
            serde_json::json!({}),
        )
    }

    fn edit_post() -> InteractivePostContent {
        post_of(&serde_json::json!({
            "body": "Scoreboard", "title": "Scoreboard", "app_id": "gen-abc", "runtime": "1",
            "aspect": "1:1", "state_channel": "matrix", "sha256": "ab12",
        }))
    }

    const EDIT_FILE: &str = r#"{"url":"mxc://spiral.md/x"}"#;

    /// Every case of the posts crate's `post-edit-content-vectors.json`
    /// through `Room::spiral_post_edit_content`, editing the person's own
    /// post, and what the SDK reads back from each edit built: ruma's
    /// `m.replace` of the event, whose new content is the post's content
    /// exactly as a new post carries it, and reads back as that post. A
    /// refusal of the input is the same where the event can't be read: it
    /// comes before the read.
    #[tokio::test]
    async fn every_edit_vector_is_what_the_sdk_reads_back() {
        use matrix_sdk::ruma::events::room::message::{Relation, RoomMessageEventContent};

        use crate::ruma::MessageType;

        let (server, room, me) = edit_room(None).await;
        server.mock_room_event().respond_with(own_post(&me)).mount().await;
        let (_unread_server, room_without_event, _) =
            edit_room(Some(wiremock::ResponseTemplate::new(500))).await;

        let vectors: serde_json::Value = serde_json::from_str(include_str!(
            "../../../crates/spiral-app-artifact/tests/data/post-edit-content-vectors.json"
        ))
        .unwrap();
        let cases = vectors["edit"].as_array().unwrap();
        assert_eq!(cases.len(), 19);
        for case in cases {
            let name = &case["name"];
            let post = post_of(&case["post"]);
            let file_json = text_of(&case["file_json"]);
            let event_id = case["event_id"].as_str().unwrap().to_owned();
            let built = room
                .spiral_post_edit_content(post.clone(), file_json.clone(), event_id.clone())
                .await;
            let wanted = &case["expect"];
            if let Some(refusal) = wanted["refusal"].as_str() {
                let refusal = match refusal {
                    "invalid_event_id" => SpiralPostEditRefusal::InvalidEventId,
                    "not_a_post" => SpiralPostEditRefusal::NotAPost,
                    "too_large" => SpiralPostEditRefusal::TooLarge,
                    other => panic!("not a refusal: {other}"),
                };
                assert_eq!(built, Err(refusal), "{name}");
                let unread =
                    room_without_event.spiral_post_edit_content(post, file_json, event_id).await;
                let read_first = refusal == SpiralPostEditRefusal::TooLarge
                    && unread == Err(SpiralPostEditRefusal::ReadFailed);
                assert!(
                    read_first || unread == Err(refusal),
                    "{name}: before the read: {unread:?}"
                );
                continue;
            }
            let text = built.unwrap_or_else(|refusal| panic!("{name}: {refusal:?}"));
            if let Some(bytes) = wanted["bytes"].as_u64() {
                assert_eq!(text.len() as u64, bytes, "{name}");
            } else {
                assert_eq!(text, wanted["text"].as_str().unwrap(), "{name}");
                let content: serde_json::Value = serde_json::from_str(&text).unwrap();
                assert_eq!(content, wanted["content"], "{name}");
            }

            // The new content is the new post's, as `spiral_post_content_json`
            // writes it.
            let content: serde_json::Value = serde_json::from_str(&text).unwrap();
            let posted: serde_json::Value =
                serde_json::from_str(&spiral_post_content_json(post, file_json).unwrap()).unwrap();
            assert_eq!(content["m.new_content"], posted, "{name}: the new content");

            let message: RoomMessageEventContent = serde_json::from_str(&text).unwrap();
            let Some(Relation::Replacement(replacement)) = message.relates_to else {
                panic!("{name}: not a replacement");
            };
            assert_eq!(replacement.event_id.as_str(), event_id, "{name}: the event replaced");
            let MessageType::InteractivePost { content: read } =
                MessageType::try_from(replacement.new_content.msgtype).unwrap()
            else {
                panic!("{name}: the new content is not read back as a post");
            };
            let MessageType::InteractivePost { content: posted } = MessageType::try_from(
                serde_json::from_value::<RoomMessageEventContent>(posted).unwrap().msgtype,
            )
            .unwrap() else {
                panic!("{name}: the new post is not read back as a post");
            };
            assert_eq!(fields(&read), fields(&posted), "{name}: the post read back");
        }
    }

    /// What the read of the edited event refuses, as `timeline.edit` would.
    async fn edit_of(
        answer: impl FnOnce(&str) -> wiremock::ResponseTemplate,
    ) -> Result<String, SpiralPostEditRefusal> {
        let (server, room, me) = edit_room(None).await;
        server.mock_room_event().respond_with(answer(&me)).mount().await;
        // The check before the upload says the same of every one.
        let checked = room.spiral_post_edit_check(edit_post(), EDITED.to_owned()).await;
        let built = room
            .spiral_post_edit_content(edit_post(), EDIT_FILE.to_owned(), EDITED.to_owned())
            .await;
        assert_eq!(checked.err(), built.as_ref().err().copied());
        built
    }

    #[tokio::test]
    async fn the_persons_own_post_is_edited() {
        assert!(edit_of(own_post).await.is_ok());
    }

    /// Encryption was turned on while the thread was open, which still offers
    /// the update.
    #[tokio::test]
    async fn a_clear_post_is_not_edited_once_its_room_is_encrypted() {
        use matrix_sdk_test::{JoinedRoomBuilder, event_factory::EventFactory};

        let (server, room, me) = edit_room(None).await;
        // `mock_room_event` would answer the sync below too.
        wiremock::Mock::given(wiremock::matchers::path_regex("/event/"))
            .respond_with(own_post(&me))
            .mount(server.server())
            .await;
        let check = || room.spiral_post_edit_check(edit_post(), EDITED.to_owned());
        assert_eq!(check().await, Ok(()));

        let encryption = EventFactory::new().sender(room.inner.own_user_id()).room_encryption();
        let turned_on = JoinedRoomBuilder::new(room.inner.room_id()).add_state_event(encryption);
        server.sync_room(&room.inner.client(), turned_on).await;

        assert_eq!(check().await, Err(SpiralPostEditRefusal::NotEditable));
        let built =
            room.spiral_post_edit_content(edit_post(), EDIT_FILE.to_owned(), EDITED.to_owned());
        assert_eq!(built.await, Err(SpiralPostEditRefusal::NotEditable));
    }

    #[tokio::test]
    async fn someone_elses_post_is_not_edited() {
        let theirs = |_: &str| own_post("@other:spiral.md");
        assert_eq!(edit_of(theirs).await, Err(SpiralPostEditRefusal::NotAuthor));
    }

    #[tokio::test]
    async fn a_deleted_post_is_not_edited() {
        let deleted = |me: &str| {
            event_answer(
                "m.room.message",
                me,
                serde_json::json!({}),
                serde_json::json!({"unsigned": {"redacted_because": {
                    "type": "m.room.redaction", "event_id": "$gone:spiral.md", "sender": me,
                    "origin_server_ts": 2, "redacts": EDITED, "content": {"redacts": EDITED},
                }}}),
            )
        };
        assert_eq!(edit_of(deleted).await, Err(SpiralPostEditRefusal::Redacted));
    }

    #[tokio::test]
    async fn an_event_the_server_does_not_have_is_not_found() {
        let missing = |_: &str| {
            wiremock::ResponseTemplate::new(404).set_body_json(
                serde_json::json!({"errcode": "M_NOT_FOUND", "error": "Event not found."}),
            )
        };
        assert_eq!(edit_of(missing).await, Err(SpiralPostEditRefusal::NotFound));
    }

    #[tokio::test]
    async fn a_failed_read_is_no_answer_about_the_post() {
        let failed = |_: &str| wiremock::ResponseTemplate::new(500);
        assert_eq!(edit_of(failed).await, Err(SpiralPostEditRefusal::ReadFailed));
    }

    #[tokio::test]
    async fn a_post_not_decrypted_is_a_failed_read() {
        let encrypted = |me: &str| {
            event_answer(
                "m.room.encrypted",
                me,
                serde_json::json!({
                    "algorithm": "m.megolm.v1.aes-sha2", "ciphertext": "AwgAEnAC",
                    "sender_key": "SENDERKEY", "device_id": "DEVICE", "session_id": "SESSION",
                }),
                serde_json::json!({}),
            )
        };
        assert_eq!(edit_of(encrypted).await, Err(SpiralPostEditRefusal::ReadFailed));
    }

    #[tokio::test]
    async fn an_event_that_is_no_message_is_not_edited() {
        let reaction = |me: &str| {
            event_answer(
                "m.reaction",
                me,
                serde_json::json!({"m.relates_to": {
                    "rel_type": "m.annotation", "event_id": "$x:spiral.md", "key": "👍",
                }}),
                serde_json::json!({}),
            )
        };
        assert_eq!(edit_of(reaction).await, Err(SpiralPostEditRefusal::NotEditable));
    }

    #[tokio::test]
    async fn the_persons_text_is_not_turned_into_a_post() {
        let text = |me: &str| {
            event_answer(
                "m.room.message",
                me,
                serde_json::json!({"msgtype": "m.text", "body": "See you at eight"}),
                serde_json::json!({}),
            )
        };
        assert_eq!(edit_of(text).await, Err(SpiralPostEditRefusal::NotAPost));
    }

    #[tokio::test]
    async fn a_deleted_post_in_an_encrypted_room_is_deleted() {
        let deleted = |me: &str| {
            event_answer(
                "m.room.encrypted",
                me,
                serde_json::json!({}),
                serde_json::json!({"unsigned": {"redacted_because": {
                    "type": "m.room.redaction", "event_id": "$gone:spiral.md", "sender": me,
                    "origin_server_ts": 2, "redacts": EDITED, "content": {"redacts": EDITED},
                }}}),
            )
        };
        assert_eq!(edit_of(deleted).await, Err(SpiralPostEditRefusal::Redacted));
    }

    #[tokio::test]
    async fn a_state_event_is_not_edited() {
        let topic = |me: &str| {
            event_answer(
                "m.room.topic",
                me,
                serde_json::json!({"topic": "Games"}),
                serde_json::json!({"state_key": ""}),
            )
        };
        assert_eq!(edit_of(topic).await, Err(SpiralPostEditRefusal::NotEditable));
    }

    #[test]
    fn every_marker_vector_reads_through_the_ffi() {
        let vectors = vectors();
        let cases = vectors["marker"].as_array().unwrap();
        assert_eq!(cases.len(), 28);
        let marker_of = |value: &serde_json::Value| {
            (!value.is_null()).then(|| SpiralLivePostMarker {
                room_id: value["room_id"].as_str().unwrap().to_owned(),
                event_id: value["event_id"].as_str().unwrap().to_owned(),
                room_name: value["room_name"].as_str().unwrap().to_owned(),
            })
        };
        for case in cases {
            let marker = spiral_live_post_marker(
                text_of(&case["event"]),
                case["own_user_id"].as_str().unwrap().to_owned(),
            );
            assert_eq!(marker, marker_of(&case["expect"]["marker"]), "{}", case["name"]);
        }
        for case in vectors["marker_content"].as_array().unwrap() {
            let marker = marker_of(&case["marker"]).unwrap();
            let action = match case["action"].as_str().unwrap() {
                "published" => SpiralLivePostAction::Published,
                "updated" => SpiralLivePostAction::Updated,
                "editing" => SpiralLivePostAction::Editing,
                other => panic!("not an action: {other}"),
            };
            let text = spiral_live_post_marker_content(
                marker.clone(),
                action,
                case["body"].as_str().unwrap().to_owned(),
                case["thread_root"].as_str().unwrap().to_owned(),
            );
            assert_eq!(text, case["expect"]["text"].as_str().unwrap(), "{}", case["name"]);
            let event = format!(r#"{{"type":"m.room.message","sender":"@w:x","content":{text}}}"#);
            assert_eq!(
                spiral_live_post_marker(event, "@w:x".to_owned()),
                Some(marker),
                "{}",
                case["name"]
            );
        }
        assert!(
            spiral_live_post_marker_content(
                SpiralLivePostMarker {
                    room_id: "!r:x".to_owned(),
                    event_id: "$p".to_owned(),
                    room_name: String::new(),
                },
                SpiralLivePostAction::Published,
                "x".to_owned(),
                "$t".to_owned(),
            )
            .contains(&format!(r#""body":"{}x""#, spiral_live_post_marker_body_prefix()))
        );
    }

    fn marker_from(value: &serde_json::Value) -> Option<SpiralLivePostMarker> {
        (!value.is_null()).then(|| SpiralLivePostMarker {
            room_id: value["room_id"].as_str().unwrap().to_owned(),
            event_id: value["event_id"].as_str().unwrap().to_owned(),
            room_name: value["room_name"].as_str().unwrap().to_owned(),
        })
    }

    /// A content case's answer: none, the exact text, or a large text's
    /// byte count and digest.
    fn assert_content(text: Option<String>, wanted: &serde_json::Value, name: &serde_json::Value) {
        if wanted.get("content").is_some_and(serde_json::Value::is_null) {
            assert_eq!(text, None, "{name}");
            return;
        }
        let text = text.unwrap_or_else(|| panic!("{name}: refused"));
        if let Some(byte_count) = wanted.get("bytes") {
            assert_eq!(text.len() as u64, byte_count.as_u64().unwrap(), "{name}");
            assert_eq!(spiral_post_digest(text.into_bytes()), wanted["sha256"], "{name}");
            return;
        }
        assert_eq!(text, wanted["text"].as_str().unwrap(), "{name}");
    }

    #[test]
    fn every_thread_vector_crosses_the_ffi() {
        let vectors = vectors();
        let destinations = vectors["publish_destination"].as_array().unwrap();
        assert_eq!(destinations.len(), 23);
        for case in destinations {
            let destination = spiral_post_publish_destination(
                case["here_room_id"].as_str().unwrap().to_owned(),
                marker_from(&case["live_post"]),
                optional(&case["publish_room_id"]),
                optional(&case["draft_target_room_id"]),
                case["draft_sender"].as_str().unwrap().to_owned(),
                case["own_user_id"].as_str().unwrap().to_owned(),
            );
            let wanted = &case["expect"];
            assert_eq!(
                destination,
                SpiralPublishDestination {
                    update: marker_from(&wanted["update"]),
                    publish_room_id: wanted["publish_room_id"].as_str().unwrap().to_owned(),
                },
                "{}",
                case["name"]
            );
        }

        let requests = vectors["request_content"].as_array().unwrap();
        assert_eq!(requests.len(), 25);
        for case in requests {
            let members = case["members"]
                .as_array()
                .unwrap()
                .iter()
                .map(|member| SpiralRequestMember {
                    user_id: member["user_id"].as_str().unwrap().to_owned(),
                    name: member["name"].as_str().unwrap().to_owned(),
                })
                .collect();
            let text = spiral_post_request_content(
                case["body"].as_str().unwrap().to_owned(),
                case["target_room_id"].as_str().unwrap().to_owned(),
                case["target_room_name"].as_str().unwrap().to_owned(),
                members,
                case["language"].as_str().unwrap().to_owned(),
                case["own_user_id"].as_str().unwrap().to_owned(),
            );
            assert_content(text, &case["expect"], &case["name"]);
        }

        let seeds = vectors["seed_content"].as_array().unwrap();
        assert_eq!(seeds.len(), 23);
        for case in seeds {
            let text = spiral_post_seed_content(
                case["thread_root"].as_str().unwrap().to_owned(),
                case["in_reply_to"].as_str().unwrap().to_owned(),
                case["body"].as_str().unwrap().to_owned(),
                case["title"].as_str().unwrap().to_owned(),
                case["aspect"].as_str().unwrap().to_owned(),
                text_of(&case["source"]),
                optional(&case["asks"]),
            );
            assert_content(text, &case["expect"], &case["name"]);
        }
        let seed = spiral_post_seed_content(
            "$r".to_owned(),
            "$r".to_owned(),
            "x".to_owned(),
            String::new(),
            String::new(),
            "y".to_owned(),
            None,
        )
        .unwrap();
        assert!(seed.contains(&format!(r#""body":"{}x""#, spiral_post_seed_body_prefix())));

        let checks = vectors["seed_check"].as_array().unwrap();
        assert_eq!(checks.len(), 12);
        for case in checks {
            let checked = spiral_post_seed_check(
                case["body"].as_str().unwrap().to_owned(),
                case["title"].as_str().unwrap().to_owned(),
                case["aspect"].as_str().unwrap().to_owned(),
                text_of(&case["source"]),
                optional(&case["asks"]),
            );
            let wanted = match case["expect"]["refusal"].as_str() {
                None => Ok(()),
                Some("no_code") => Err(SpiralSeedRefusal::NoCode),
                Some("too_large") => Err(SpiralSeedRefusal::TooLarge),
                Some(other) => panic!("not a refusal: {other}"),
            };
            assert_eq!(checked, wanted, "{}", case["name"]);
        }
        assert_eq!(
            spiral_post_content_max_bytes(),
            vectors["limits"]["max_post_content_bytes"].as_u64().unwrap()
        );
        assert_eq!(
            spiral_post_change_wording_max_bytes(),
            vectors["limits"]["max_change_wording_bytes"].as_u64().unwrap()
        );

        let texts = vectors["thread_text"].as_array().unwrap();
        assert_eq!(texts.len(), 18);
        for case in texts {
            let text = spiral_post_thread_text(
                case["thread_root"].as_str().unwrap().to_owned(),
                case["in_reply_to"].as_str().unwrap().to_owned(),
                case["text"].as_str().unwrap().to_owned(),
            );
            assert_content(text, &case["expect"], &case["name"]);
        }

        let names = vectors["request_room_name"].as_array().unwrap();
        assert_eq!(names.len(), 41);
        for case in names {
            let formats = case["formats"]
                .as_array()
                .unwrap()
                .iter()
                .map(|format| format.as_str().unwrap().to_owned())
                .collect();
            let name = spiral_post_request_room_name(
                case["root_text"].as_str().unwrap().to_owned(),
                formats,
            );
            assert_eq!(name, optional(&case["expect"]["name"]), "{}", case["name"]);
        }
    }

    #[test]
    fn a_packed_template_publishes_with_its_upload() {
        let packed = spiral_post_pack_template(
            r#"{"app_id":"tpl-dice","runtime":"1","entry":"app.js","capabilities":[]}"#.to_owned(),
            "export{}".to_owned(),
            "Кубик".to_owned(),
        )
        .unwrap();
        let content = spiral_post_content_json(
            packed.post.clone(),
            r#"{"url":"mxc://spiral.md/x","v":"v2"}"#.to_owned(),
        )
        .unwrap();
        assert!(spiral_app_artifact::is_post(&format!(
            r#"{{"type":"m.room.message","content":{content}}}"#
        )));
        let content: serde_json::Value = serde_json::from_str(&content).unwrap();
        assert_eq!(content["body"], content["title"]);
        assert_eq!(content["sha256"], packed.post.sha256.as_str());
        assert_eq!(content["file"]["url"], "mxc://spiral.md/x");
        assert!(content.get("url").is_none());
    }

    /// Why a post can't be published is told, and told before its upload: at
    /// the bound with the shortest file it passes, one byte past it is
    /// `TooLarge` whatever the file.
    #[test]
    fn a_refused_post_says_why_before_its_upload() {
        let post = edit_post();
        let no_app = InteractivePostContent { app_id: " ".to_owned(), ..post.clone() };
        assert_eq!(
            spiral_post_content_check(no_app.clone()),
            Err(SpiralPostContentRefusal::NotAPost)
        );
        assert_eq!(
            spiral_post_content_json(no_app, EDIT_FILE.to_owned()),
            Err(SpiralPostContentRefusal::NotAPost)
        );
        assert_eq!(
            spiral_post_content_json(post.clone(), "not a file".to_owned()),
            Err(SpiralPostContentRefusal::NotAPost)
        );

        let of_body =
            |bytes: usize| InteractivePostContent { body: "x".repeat(bytes), ..post.clone() };
        let empty = spiral_post_content_json(of_body(1), SHORTEST_FILE.to_owned()).unwrap();
        let fits = MAX_POST_CONTENT_BYTES - empty.len() + 1;
        assert_eq!(spiral_post_content_check(of_body(fits)), Ok(()));
        for file in [SHORTEST_FILE, EDIT_FILE] {
            assert_eq!(
                spiral_post_content_json(of_body(fits + 1), file.to_owned()),
                Err(SpiralPostContentRefusal::TooLarge)
            );
        }
        assert_eq!(
            spiral_post_content_check(of_body(fits + 1)),
            Err(SpiralPostContentRefusal::TooLarge)
        );
    }

    fn capability_of(name: &str) -> SpiralPostCapability {
        spiral_post_capabilities()
            .into_iter()
            .find(|capability| spiral_post_capability_name(*capability) == name)
            .unwrap()
    }

    fn code_of(name: &str) -> SpiralBridgeCode {
        match name {
            "conflict" => SpiralBridgeCode::Conflict,
            "gone" => SpiralBridgeCode::Gone,
            "rejected" => SpiralBridgeCode::Rejected,
            "unavailable" => SpiralBridgeCode::Unavailable,
            "full" => SpiralBridgeCode::Full,
            other => panic!("not a code: {other}"),
        }
    }

    /// A written op or state: its text, or for a large one its UTF-8 length
    /// and SHA-256.
    fn written(key: &str, wanted: &serde_json::Value, got: &str, name: &serde_json::Value) {
        match wanted[key].as_str() {
            Some(text) => assert_eq!(got, text, "{name}"),
            None => {
                assert_eq!(
                    Some(got.len() as u64),
                    wanted[format!("{key}_bytes")].as_u64(),
                    "{name}"
                );
                assert_eq!(
                    spiral_post_digest(got.as_bytes().to_vec()),
                    wanted[format!("{key}_sha256")].as_str().unwrap(),
                    "{name}"
                );
            }
        }
    }

    #[test]
    fn every_bridge_vector_crosses_the_ffi() {
        let vectors = vectors();
        let mut checked = 0;
        for case in vectors["bridge_request"].as_array().unwrap() {
            let granted = case["granted"]
                .as_array()
                .unwrap()
                .iter()
                .map(|name| capability_of(name.as_str().unwrap()))
                .collect();
            let got = spiral_post_bridge_request(
                case["method"].as_str().unwrap().to_owned(),
                text_of(&case["args"]),
                granted,
            );
            let wanted = &case["expect"];
            let request = match wanted["request"].as_str() {
                None => SpiralBridgeRequest::Refused {
                    reply_json: wanted["reply"].as_str().unwrap().to_owned(),
                },
                Some("app_context") => SpiralBridgeRequest::AppContext,
                Some("members") => SpiralBridgeRequest::Members,
                Some("shared_read") => SpiralBridgeRequest::SharedRead,
                Some("private_read") => SpiralBridgeRequest::PrivateRead,
                Some("time") => SpiralBridgeRequest::Time,
                Some("expand") => SpiralBridgeRequest::Expand,
                Some("haptic") => SpiralBridgeRequest::Haptic {
                    strength: match wanted["strength"].as_str().unwrap() {
                        "light" => SpiralBridgeHapticStrength::Light,
                        "medium" => SpiralBridgeHapticStrength::Medium,
                        "heavy" => SpiralBridgeHapticStrength::Heavy,
                        "success" => SpiralBridgeHapticStrength::Success,
                        "warning" => SpiralBridgeHapticStrength::Warning,
                        other => panic!("not a strength: {other}"),
                    },
                },
                Some("shared_write") => {
                    let SpiralBridgeRequest::SharedWrite { op_json, summary_json } = &got else {
                        panic!("{}: {got:?}", case["name"]);
                    };
                    written("op_json", wanted, op_json, &case["name"]);
                    assert_eq!(
                        summary_json,
                        &optional(&wanted["summary_json"]),
                        "{}",
                        case["name"]
                    );
                    checked += 1;
                    continue;
                }
                Some("private_write") => {
                    let SpiralBridgeRequest::PrivateWrite { state_json } = &got else {
                        panic!("{}: {got:?}", case["name"]);
                    };
                    written("state_json", wanted, state_json, &case["name"]);
                    checked += 1;
                    continue;
                }
                Some(other) => panic!("not a request: {other}"),
            };
            assert_eq!(got, request, "{}", case["name"]);
            checked += 1;
        }
        for case in vectors["bridge_reply"].as_array().unwrap() {
            let text = match case["code"].as_str() {
                Some(code) => spiral_post_bridge_failure(
                    code_of(code),
                    case["message"].as_str().unwrap().to_owned(),
                ),
                None => spiral_post_bridge_ok(optional(&case["data"])),
            };
            assert_eq!(text, case["expect"]["text"].as_str().unwrap(), "{}", case["name"]);
            checked += 1;
        }
        for case in vectors["bridge_time"].as_array().unwrap() {
            let text = spiral_post_time(
                case["wall_ms"].as_i64().unwrap(),
                case["floor_ms"].as_i64().unwrap(),
            );
            assert_eq!(text, case["expect"]["text"].as_str().unwrap(), "{}", case["name"]);
            checked += 1;
        }
        assert_eq!(checked, 108 + 22 + 12);
    }

    #[test]
    fn every_document_vector_crosses_the_ffi() {
        let vectors = vectors();
        for case in vectors["artifact_document"].as_array().unwrap() {
            let source = match case["source"].as_str() {
                Some(text) => text.as_bytes().to_vec(),
                None => {
                    let mut bytes = Vec::new();
                    for part in case["source"].as_array().unwrap() {
                        if let Some(hex) = part["hex"].as_str() {
                            let digits = hex.as_bytes();
                            bytes.extend(digits.chunks(2).map(|pair| {
                                u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap()
                            }));
                        } else {
                            bytes.extend(text_of(&serde_json::json!([part])).into_bytes());
                        }
                    }
                    bytes
                }
            };
            let document = spiral_post_artifact_document(
                source,
                case["is_compiled"].as_bool().unwrap(),
                case["origin"].as_str().unwrap().to_owned(),
                case["shell_origin"].as_str().unwrap().to_owned(),
            );
            let wanted = &case["expect"];
            assert_eq!(document.csp, wanted["csp"].as_str().unwrap(), "{}", case["name"]);
            match wanted["html"].as_str() {
                Some(html) => assert_eq!(document.html, html, "{}", case["name"]),
                None => assert_eq!(
                    Some(document.html.len() as u64),
                    wanted["html_bytes"].as_u64(),
                    "{}",
                    case["name"]
                ),
            }
        }
        for case in vectors["shell_csp"].as_array().unwrap() {
            assert_eq!(
                spiral_post_shell_csp(case["shell_origin"].as_str().unwrap().to_owned()),
                case["expect"]["csp"].as_str().unwrap(),
                "{}",
                case["name"]
            );
        }
    }

    #[test]
    fn a_granted_list_from_a_mount_decides_the_request() {
        let MountVerdict::Mount { granted, .. } = mount_verdict(
            "1",
            &Manifest::from_json(
                r#"{"app_id":"a","runtime":"1","entry":"app.jsx","capabilities":["time.read"]}"#,
            )
            .unwrap(),
        ) else {
            panic!("not mounted");
        };
        let granted: Vec<SpiralPostCapability> = granted.into_iter().map(Into::into).collect();
        assert_eq!(
            spiral_post_bridge_request("time.read".to_owned(), "null".to_owned(), granted.clone()),
            SpiralBridgeRequest::Time
        );
        assert!(matches!(
            spiral_post_bridge_request("ui.expand".to_owned(), "null".to_owned(), granted),
            SpiralBridgeRequest::Refused { .. }
        ));
    }
}
