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

// Spiral (1.0.4, DECISIONS 2026-12-06): the rules of room tools for the apps.
//
// `spiral-platform::tools` holds them, pure and synchronous, with golden
// vectors (`tests/vectors/room-tools.json`); the words, the screens, the HTTP
// and its retries, the language names and the AI consent sheet stay in the
// apps. JSON travels as strings, as in the other Spiral FFI.
//
// The enums keep the case names iOS's screens switch on today
// (`RoomToolsModels.swift`, `AgentToolKind.swift`, `ArmToolScreenModels.swift`)
// so the swap is a rename of the types, not of every `case`.

use std::sync::{Arc, Mutex, PoisonError};

use matrix_sdk_base::latest_event::LatestEventValue;
use spiral_platform::tools::{
    AppliesToViewer, AudienceScope, ToolKind, ToolMoment, ToolParams, TriggerKind,
    banner::{self, BannerItem, SeedAgent},
    call_translation::{
        CallTranslationArm, CallTranslationDisable, CallTranslationStep, CallTranslationTool,
        CallTranslationWrite,
    },
    catalog::{CatalogLanguage, ToolOffer, ToolsCatalog},
    event::{PublicTool, TimelineEntry, ToolLabel},
    form::{self, FormScope, ToolForm},
    list::{self, ToolRow, ToolRowSubtitle, ToolTap},
    model::{RoomTool, RoomTools, RoomToolsAgent},
    row::{ToolsRow, ToolsRowLine},
    write::{self, ToolWriteError, ToolWriteStatus},
};

use crate::room::Room;

// MARK: - The model

/// A tool kind this build knows, in the catalogue's order (`AgentToolKind`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralToolKind {
    Translate,
    Simplify,
    Correct,
    Rephrase,
    Summarize,
    Custom,
    LiveTranslate,
    CallSummary,
    CallRecording,
}

/// When a tool runs: `on_message` or `on_voice_call`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralToolMoment {
    Messages,
    Calls,
}

/// What a tool does (`ToolParams`). `Unknown` is a kind newer than this
/// build: it can only be turned off.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralToolParams {
    Translate { target_language: String },
    Simplify,
    Correct,
    Rephrase { instruction: String },
    Summarize,
    Custom { instruction: String },
    LiveTranslate { language: String },
    CallSummary,
    CallRecording,
    Unknown { kind: String },
}

/// Whom a tool applies to. `Unknown` is a scope this build can't read in
/// full: never anyone, and its tool isn't edited (A1).
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralAudienceScope {
    Anyone,
    OwnerOnly,
    NonSelfNonOwner,
    SpecificSenders { members: Vec<String> },
    EveryoneExcept { members: Vec<String> },
    Unknown { tag: String, members: Vec<String> },
}

/// When a tool runs (`TriggerKind`).
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralTriggerKind {
    OnMessage { sender_scope: SpiralAudienceScope },
    OnVoiceCall { speaker_scope: SpiralAudienceScope },
    Unknown { kind: String },
}

/// `applies_to_viewer`; a word newer than this build is `Unknown`, never `No`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralToolAppliesToViewer {
    Yes,
    No,
    NotApplicable,
    Unknown,
}

/// One tool of the room's read (`RoomToolView`). `tool_id`, `params` and
/// `trigger` come only for the reader's own agents.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralRoomTool {
    /// What a list keys the row by: the tool's id, else its place in the read.
    pub id: String,
    pub tool_id: Option<String>,
    pub tool_kind: String,
    pub trigger_kind: String,
    pub target_language: Option<String>,
    pub params: Option<SpiralToolParams>,
    pub trigger: Option<SpiralTriggerKind>,
    pub applies_to_viewer: SpiralToolAppliesToViewer,
}

/// One agent joined to the room. `is_mine` alone says who may change its
/// tools.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralRoomToolsAgent {
    pub agent_id: String,
    pub matrix_user_id: String,
    pub display_name: String,
    pub owner_user_id: Option<String>,
    pub is_mine: bool,
    pub tools: Vec<SpiralRoomTool>,
}

/// The room's read, `GET /rooms/{room}/tools`.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralRoomTools {
    pub room_id: String,
    pub agents: Vec<SpiralRoomToolsAgent>,
}

/// Read the body of `GET /rooms/{room}/tools`; `None` if it isn't the read.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_room_tools_parse(body: String) -> Option<SpiralRoomTools> {
    RoomTools::parse(&body).map(Into::into)
}

/// A tool's params as the wire's object, compact JSON.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tool_params_json(params: SpiralToolParams) -> String {
    ToolParams::from(params).to_json().to_string()
}

/// Params from the wire's object; `None` for `null`, `{}` or what isn't an
/// object.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tool_params_from_json(json: String) -> Option<SpiralToolParams> {
    let value = serde_json::from_str(&json).ok()?;
    ToolParams::from_json(Some(&value)).map(Into::into)
}

/// A trigger as the wire's object, compact JSON.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tool_trigger_json(trigger: SpiralTriggerKind) -> String {
    TriggerKind::from(trigger).to_json().to_string()
}

/// A trigger from the wire's object; `None` for `null`, `{}` or what isn't
/// an object.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tool_trigger_from_json(json: String) -> Option<SpiralTriggerKind> {
    let value = serde_json::from_str(&json).ok()?;
    TriggerKind::from_json(Some(&value)).map(Into::into)
}

/// A tool's audience from a flat tag and its members, as
/// `/agents/{id}/rooms` gives them, with the module's rule
/// (`AudienceScope::of`): a member-less tag drops the members (`anyone` with
/// members is anyone, never unknown); a member tag keeps them in order; a tag
/// this build doesn't know is `Unknown` with its members.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tool_scope(tag: String, members: Vec<String>) -> SpiralAudienceScope {
    AudienceScope::of(&tag, members).into()
}

// MARK: - The kinds

/// Every kind this build knows, in the catalogue's order.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tool_kinds() -> Vec<SpiralToolKind> {
    ToolKind::ALL.into_iter().map(Into::into).collect()
}

/// The kind's wire tag (`live_translate`).
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tool_kind_wire(kind: SpiralToolKind) -> String {
    ToolKind::from(kind).wire().to_owned()
}

/// The kind of a wire tag; `None` for one newer than this build.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tool_kind_from_wire(wire: String) -> Option<SpiralToolKind> {
    ToolKind::from_wire(&wire).map(Into::into)
}

/// When a tool of the kind runs.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tool_kind_moment(kind: SpiralToolKind) -> SpiralToolMoment {
    ToolKind::from(kind).moment().into()
}

/// Whether the kind's form asks for a language.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tool_kind_needs_language(kind: SpiralToolKind) -> bool {
    ToolKind::from(kind).needs_language()
}

/// Whether the kind's form asks for an instruction.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tool_kind_needs_instruction(kind: SpiralToolKind) -> bool {
    ToolKind::from(kind).needs_instruction()
}

/// A moment's wire tag (`on_message`, `on_voice_call`).
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tool_moment_wire(moment: SpiralToolMoment) -> String {
    match moment {
        SpiralToolMoment::Messages => ToolMoment::Messages,
        SpiralToolMoment::Calls => ToolMoment::Calls,
    }
    .wire()
    .to_owned()
}

/// The label of a tool everyone sees (the banner, the gray rows, another's
/// row): its kind tag, and the language only for a kind that takes one.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tool_public_label(kind: String, target_language: Option<String>) -> SpiralToolLabel {
    ToolLabel::public(&kind, target_language.as_deref()).into()
}

/// The label in the owner's list: with `translate`'s and `live_translate`'s
/// language and `rephrase`'s instruction.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tool_own_label(params: SpiralToolParams) -> SpiralToolLabel {
    list::own_label(&params.into()).into()
}

// MARK: - The catalogue

/// A language a translation may take; `code` is sent back byte for byte.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralCatalogLanguage {
    pub code: String,
    pub display_name: String,
}

/// An agent's catalogue in a room.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralToolsCatalog {
    /// As the wire has them; [`spiral_tool_offer`] makes the screen's list.
    pub available_tool_kinds: Vec<String>,
    pub text_languages: Vec<SpiralCatalogLanguage>,
    pub voice_languages: Vec<SpiralCatalogLanguage>,
    /// The kinds whose arm asks for the person's AI consent first, while it
    /// is off. A kind not here is decided by the arm's own refusal.
    pub ai_consent_kinds: Vec<String>,
}

/// Read the catalogue's body; `None` if it isn't one.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tools_catalog_parse(body: String) -> Option<SpiralToolsCatalog> {
    ToolsCatalog::parse(&body).map(|catalog| SpiralToolsCatalog {
        available_tool_kinds: catalog.available_tool_kinds,
        text_languages: catalog.text_languages.into_iter().map(Into::into).collect(),
        voice_languages: catalog.voice_languages.into_iter().map(Into::into).collect(),
        ai_consent_kinds: catalog.ai_consent_kinds,
    })
}

/// The kinds a screen offers, in this build's order; newer kinds are left out.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralToolOffer {
    pub kinds: Vec<SpiralToolKind>,
    /// The section of the kinds that act on messages.
    pub text: Vec<SpiralToolKind>,
    /// The section of the call kinds.
    pub calls: Vec<SpiralToolKind>,
    /// The two quick rows under an own agent without tools.
    pub quick: Vec<SpiralToolKind>,
    /// Whether «All tools» follows the quick rows.
    pub has_more_than_quick: bool,
}

/// What the catalogue's `available_tool_kinds` offers.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tool_offer(available_tool_kinds: Vec<String>) -> SpiralToolOffer {
    let offer = ToolOffer::of(&available_tool_kinds);
    let kinds = |kinds: Vec<ToolKind>| kinds.into_iter().map(Into::into).collect();
    SpiralToolOffer {
        text: kinds(offer.text()),
        calls: kinds(offer.calls()),
        quick: kinds(offer.quick()),
        has_more_than_quick: offer.has_more_than_quick(),
        kinds: kinds(offer.kinds),
    }
}

// MARK: - Writes

/// The body of `POST /agents/{id}/rooms/{room}/tools`; `replaces_tool_id`
/// makes it an edit.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tool_arm_body(
    params: SpiralToolParams,
    trigger: SpiralTriggerKind,
    replaces_tool_id: Option<String>,
) -> String {
    write::arm_body(&params.into(), &trigger.into(), replaces_tool_id.as_deref())
}

/// Why a write didn't happen, as the person reads it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralToolWriteError {
    CapReached,
    Duplicate,
    /// The form closes and the list is read again.
    ReplacedGone,
    /// Ask for the consent once, then arm again.
    AiConsentRequired,
    DoesNotFireHere,
    AgentDoesNotJoinCalls,
    Forbidden,
    Server,
    Unknown,
}

/// A write that went through: `Applied`, `AwaitingConsent`, or a newer word,
/// all successes.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralToolWriteResult {
    Applied,
    AwaitingConsent,
    Other { status: String },
    Failed { error: SpiralToolWriteError },
}

/// How a write's answer reads, after the app's own retries (A3, A4).
///
/// `status` is the HTTP status, `0` when no answer came; `body` what came with
/// it, empty if nothing; `kind` the tool the write was about (`None` for a
/// turn-off, or a kind newer than this build). A refusal is its problem `type`
/// and its status together, never its prose.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tool_write_result(
    status: u16,
    body: String,
    kind: Option<SpiralToolKind>,
) -> SpiralToolWriteResult {
    match write::write_result(status, &body, kind.map(Into::into)) {
        Ok(ToolWriteStatus::Applied) => SpiralToolWriteResult::Applied,
        Ok(ToolWriteStatus::AwaitingConsent) => SpiralToolWriteResult::AwaitingConsent,
        Ok(ToolWriteStatus::Other(status)) => SpiralToolWriteResult::Other { status },
        Err(error) => SpiralToolWriteResult::Failed { error: error.into() },
    }
}

/// The error of a failed write whose problem `type` the app's generated
/// client already read; as [`spiral_tool_write_result`].
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tool_write_error(
    status: u16,
    problem_type: Option<String>,
    kind: Option<SpiralToolKind>,
) -> SpiralToolWriteError {
    ToolWriteError::of(status, problem_type.as_deref(), kind.map(Into::into)).into()
}

// MARK: - The arm form

/// The choices of «Who» (`ArmToolScope`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralToolFormScope {
    Anyone,
    NonSelfNonOwner,
    OwnerOnly,
    SpecificSenders,
    EveryoneExcept,
}

/// What the arm form holds. The members outlive a change of scope.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralToolForm {
    pub kind: SpiralToolKind,
    pub language: String,
    pub instruction: String,
    pub scope: SpiralToolFormScope,
    pub members: Vec<String>,
}

/// A new tool's form.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tool_form_new(kind: SpiralToolKind) -> SpiralToolForm {
    ToolForm::new(kind.into()).into()
}

/// The form of an armed tool; `None` when it isn't editable: its kind,
/// trigger or scope is newer than this build or can't be read. Such a tool is
/// only turned off.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tool_form_for_edit(
    params: SpiralToolParams,
    trigger: SpiralTriggerKind,
) -> Option<SpiralToolForm> {
    ToolForm::for_edit(&params.into(), &trigger.into()).map(Into::into)
}

/// Whether an armed tool may be edited here.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tool_is_editable(params: SpiralToolParams, trigger: SpiralTriggerKind) -> bool {
    form::is_editable(&params.into(), &trigger.into())
}

/// Whether «Turn on» or «Save» is enabled.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tool_form_can_submit(form: SpiralToolForm, is_submitting: bool) -> bool {
    ToolForm::from(form).can_submit(is_submitting)
}

/// What the form sends as `params`, trimmed.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tool_form_params(form: SpiralToolForm) -> SpiralToolParams {
    ToolForm::from(form).params().into()
}

/// What the form sends as `trigger`; a call tool's is `anyone`.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tool_form_trigger(form: SpiralToolForm) -> SpiralTriggerKind {
    ToolForm::from(form).trigger().into()
}

/// Whether a choice of «Who» takes people: the form shows its people row.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tool_form_scope_needs_members(scope: SpiralToolFormScope) -> bool {
    FormScope::from(scope).needs_members()
}

/// The choices of «Who» while `current` is chosen.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tool_form_offered_scopes(current: SpiralToolFormScope) -> Vec<SpiralToolFormScope> {
    FormScope::offered(current.into()).into_iter().map(Into::into).collect()
}

// MARK: - The banner

/// A tool as everyone in the room sees it (`ToolsBannerEntry.Tool`).
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralPublicTool {
    pub tool_id: Option<String>,
    pub kind: String,
    pub trigger: String,
    pub target_language: Option<String>,
}

/// An agent of the banner's seed.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralToolsSeedAgent {
    pub agent_user_id: String,
    pub owner_user_id: String,
    pub tools: Vec<SpiralPublicTool>,
}

/// The seed of a room's read.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tools_seed(room_tools: SpiralRoomTools) -> Vec<SpiralToolsSeedAgent> {
    banner::seed(&room_tools.into()).into_iter().map(Into::into).collect()
}

/// One item of the banner; `id` is stable while the tool is on.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralToolsBannerItem {
    pub id: String,
    pub agent_user_id: String,
    pub owner_user_id: String,
    pub tool: SpiralPublicTool,
}

/// One event of the loaded timeline, read once for the tools rules.
///
/// Make one per event with [`spiral_tools_timeline_event`] when the event
/// enters the window (or changes: an edit, a redaction), keep it by event,
/// and pass the window's in timeline order to [`spiral_tools_banner`],
/// [`spiral_tools_seed_rejoins`] and [`spiral_tools_newest_server_time`].
/// A membership item without its original JSON (the timeline redacted it
/// live) is made with `Room::spiral_tools_redacted_membership` instead, or
/// with [`spiral_tools_redacted_membership_event`] given the member state.
/// It is read for one account: make it again for another.
#[derive(uniffi::Object)]
pub struct SpiralToolsTimelineEvent {
    entry: TimelineEntry,
}

#[matrix_sdk_ffi_macros::export]
impl SpiralToolsTimelineEvent {
    /// The server's time of the event (ms), if it says one.
    pub fn origin_server_ts(&self) -> Option<i64> {
        self.entry.origin_server_ts
    }

    /// Whether the tools rules read anything of it: an agent's tools or a
    /// membership. The others still count for
    /// [`spiral_tools_newest_server_time`].
    pub fn is_read(&self) -> bool {
        self.entry.event.is_some()
    }
}

/// Read one timeline event's original JSON for `own_user_id`; never fails:
/// an event the rules don't read is kept for its time only.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tools_timeline_event(
    raw_json: String,
    own_user_id: String,
) -> Arc<SpiralToolsTimelineEvent> {
    Arc::new(SpiralToolsTimelineEvent { entry: TimelineEntry::parse(&raw_json, &own_user_id) })
}

/// One membership event of the loaded timeline whose original JSON the
/// timeline no longer holds, because it redacted the event live, read for
/// `own_user_id` with `member_state_json`: the room's current
/// `m.room.member` state event of `user_id` as JSON, `None` when there is
/// none. `Room::spiral_tools_redacted_membership` reads that state from the
/// room's store and calls this. Never fails: a state that isn't this event
/// leaves it a membership the rules read by the member's next one.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tools_redacted_membership_event(
    event_id: String,
    user_id: String,
    origin_server_ts_ms: i64,
    member_state_json: Option<String>,
    own_user_id: String,
) -> Arc<SpiralToolsTimelineEvent> {
    Arc::new(SpiralToolsTimelineEvent {
        entry: TimelineEntry::redacted_membership(
            &event_id,
            &user_id,
            origin_server_ts_ms,
            member_state_json.as_deref(),
            &own_user_id,
        ),
    })
}

#[matrix_sdk_ffi_macros::export]
impl Room {
    /// One membership event of the loaded timeline whose original JSON the
    /// timeline no longer holds, because it redacted the event live: a
    /// membership item (`RoomMembership` content) with no `original_json`.
    /// `user_id` is the item's member, `origin_server_ts_ms` its timestamp.
    ///
    /// A redaction keeps the membership and doesn't change the room's state,
    /// so the rules read it from the room's current member state while it is
    /// this event: a leave or kick redacted live still takes the agent's
    /// tools out of the banner. Once the member's membership has moved on,
    /// the banner reads it by the member's next membership in the window.
    /// Make it again when the item changes, as any other.
    ///
    /// A store read that fails is read once more; when that fails too, the
    /// answer is [`SpiralToolsRedactedMembershipError::StoreUnavailable`],
    /// never an event: ask again on the timeline's next diff.
    pub async fn spiral_tools_redacted_membership(
        &self,
        event_id: String,
        user_id: String,
        origin_server_ts_ms: i64,
    ) -> Result<Arc<SpiralToolsTimelineEvent>, SpiralToolsRedactedMembershipError> {
        let room = &self.inner;
        let user = ruma::UserId::parse(user_id.as_str()).ok();
        redacted_membership_with(
            || async {
                let Some(user) = &user else { return Ok(None) };
                let state = room
                    .get_state_event_static_for_key::<ruma::events::room::member::RoomMemberEventContent, _>(
                        &**user,
                    )
                    .await?;
                Ok::<_, matrix_sdk::Error>(match state {
                    Some(matrix_sdk_base::deserialized_responses::RawSyncOrStrippedState::Sync(
                        raw,
                    )) => Some(raw.json().get().to_owned()),
                    _ => None,
                })
            },
            &event_id,
            &user_id,
            origin_server_ts_ms,
            room.own_user_id().as_str(),
        )
        .await
    }
}

/// Why a redacted membership wasn't read.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error, uniffi::Error)]
pub enum SpiralToolsRedactedMembershipError {
    /// The room's store couldn't be read, twice in a row. It says neither
    /// «no membership» nor what the event was: ask again on the timeline's
    /// next diff, as for a membership the banner can't count yet.
    #[error("the room's member state can't be read: {reason}")]
    StoreUnavailable {
        /// The store's last error, for the logs.
        reason: String,
    },
}

/// [`Room::spiral_tools_redacted_membership`] with `read_member_state`, which
/// reads the member's current `m.room.member` state event as JSON (`None`
/// for none): read once more if it fails, and the error if that fails too.
async fn redacted_membership_with<F, Fut, E>(
    mut read_member_state: F,
    event_id: &str,
    user_id: &str,
    origin_server_ts_ms: i64,
    own_user_id: &str,
) -> Result<Arc<SpiralToolsTimelineEvent>, SpiralToolsRedactedMembershipError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<Option<String>, E>>,
    E: std::fmt::Display,
{
    let member_state_json = match read_member_state().await {
        Ok(state) => state,
        Err(error) => {
            tracing::warn!("Spiral tools: the member state can't be read, once more: {error}");
            read_member_state().await.map_err(|error| {
                tracing::warn!("Spiral tools: the member state can't be read: {error}");
                SpiralToolsRedactedMembershipError::StoreUnavailable { reason: error.to_string() }
            })?
        }
    };
    Ok(spiral_tools_redacted_membership_event(
        event_id.to_owned(),
        user_id.to_owned(),
        origin_server_ts_ms,
        member_state_json,
        own_user_id.to_owned(),
    ))
}

/// The banner's items.
///
/// `events` are every event of the loaded timeline
/// ([`spiral_tools_timeline_event`]), **in timeline order**: two membership
/// events in one millisecond are told apart by it (A9a). `seed` is
/// [`spiral_tools_seed`] of the room's read, and `seed_at_ms` the time that
/// read started, in ms **of the phone's clock** (the one time here that isn't
/// the server's); give an empty seed until one lands. Call it again whenever
/// the window changes (debounced by the app).
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tools_banner(
    events: Vec<Arc<SpiralToolsTimelineEvent>>,
    seed: Vec<SpiralToolsSeedAgent>,
    seed_at_ms: i64,
) -> Vec<SpiralToolsBannerItem> {
    let seed: Vec<SeedAgent> = seed.into_iter().map(Into::into).collect();
    banner::items(events.iter().map(|event| &event.entry), &seed, seed_at_ms)
        .into_iter()
        .map(Into::into)
        .collect()
}

/// The local agents' re-joins in the window the seed must be read again for,
/// by event id, in timeline order (A9b).
///
/// How to call it: when the first seed's read **starts**, take
/// [`spiral_tools_newest_server_time`] of the window then as `not_before_ms`
/// (not when the read lands: a kick and re-add arriving while it is out would
/// fall before that floor and never be read again), and count every join this
/// returns at that moment (with `not_before_ms` `None`) as covered. On each
/// later window, read the seed again for the joins returned that no landed
/// read covered yet, and count them covered once that read lands (or gives
/// up). Never compare the phone's clock with these times.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tools_seed_rejoins(
    events: Vec<Arc<SpiralToolsTimelineEvent>>,
    own_user_id: String,
    not_before_ms: Option<i64>,
) -> Vec<String> {
    banner::seed_rejoins(events.iter().map(|event| &event.entry), &own_user_id, not_before_ms)
}

/// The server's time (ms) of the newest event in the window; `None` for a
/// window without one, which a cold open waits out.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tools_newest_server_time(events: Vec<Arc<SpiralToolsTimelineEvent>>) -> Option<i64> {
    banner::newest_server_time(events.iter().map(|event| &event.entry))
}

// MARK: - The timeline's gray row

/// A tool's name before it is words: its kind, and the language of
/// `translate` and `live_translate`, or `rephrase`'s instruction in its
/// owner's list.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralToolLabel {
    /// The kind's tag, a newer one's included.
    pub kind: String,
    /// `None` for a kind newer than this build: a generic word, never the tag.
    pub tool_kind: Option<SpiralToolKind>,
    pub language: Option<String>,
    pub instruction: Option<String>,
}

/// One line of a gray row. Where `by_you`, the line says «You» and names no
/// agent; elsewhere the agent is the sender's disambiguated name.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralToolsRowLine {
    TurnedOn {
        by_you: bool,
        tool: SpiralToolLabel,
    },
    TurnedOff {
        by_you: bool,
        tool: SpiralToolLabel,
    },
    TurnedOffBySystem {
        tool: SpiralToolLabel,
    },
    LanguageChanged {
        by_you: bool,
        from: String,
        to: String,
    },
    Changed {
        by_you: bool,
        tool: SpiralToolLabel,
    },
    /// The agent's tools now; none is «turned all tools off».
    Snapshot {
        tools: Vec<SpiralToolLabel>,
    },
    /// «updated its tools»: the event can't be read.
    Updated,
}

/// A gray row. `is_by_you`: all of it is the reader's own doing, so it opens
/// no «New» and isn't counted.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralToolsRow {
    pub lines: Vec<SpiralToolsRowLine>,
    pub is_by_you: bool,
}

/// The row of a `com.spiral.tools` state event; `None` for no row.
/// `sender` and `state_key` are the timeline item's, `raw_json` its original
/// JSON if at hand: without it, one of this server's agents keyed by itself
/// is «updated» (A11).
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tools_state_row(
    raw_json: Option<String>,
    sender: String,
    state_key: String,
    own_user_id: String,
) -> Option<SpiralToolsRow> {
    ToolsRow::of_state(raw_json.as_deref(), &sender, &state_key, &own_user_id).map(Into::into)
}

/// The room's latest event, read once, with the room list's tools line for
/// that same event ([`Room::spiral_latest_tools_row_with_event`]).
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralLatestEventToolsRow {
    /// The latest event's id.
    pub event_id: String,
    /// The latest event's time (ms), as `latest_event()`'s `Remote`
    /// `timestamp` gives it for the same event.
    pub timestamp: u64,
    /// The latest event's sender, as `latest_event()`'s `Remote` `sender`
    /// gives it for the same event: the row's actor.
    pub sender: String,
    /// The row the timeline draws for this event when it is a
    /// `com.spiral.tools` state event; `None` when it draws none, or the
    /// event is anything else.
    pub row: Option<SpiralToolsRow>,
}

#[matrix_sdk_ffi_macros::export]
impl Room {
    /// The room list's line when the room's latest event is a
    /// `com.spiral.tools` state event: the row the timeline draws for it, the
    /// same function as `spiral_tools_state_row`, with the id and time of the
    /// event it was decided for, all from one read of the latest event.
    ///
    /// A second read after `latest_event()` could find a newer event and
    /// show its row under the older event's time. `latest_event()` carries no
    /// event id, so match on `timestamp` and `sender` together: draw the row
    /// only when both equal `latest_event()`'s `Remote` ones, so two tools
    /// changes in one millisecond by different agents never draw one's row
    /// under the other's name. Otherwise, or with `row` `None`, show
    /// `latest_event()` as for any other event (the latest event may have
    /// moved on since `latest_event()`, and the next room list diff brings
    /// it).
    ///
    /// The row is complete: it names its actor («Assistant turned on …»,
    /// «You turned on …»). Show it as the room's last line with no sender
    /// prefix, in group rooms too, where other last lines read «Ann: …».
    ///
    /// The SDK takes a tools event as the room's latest event only when the
    /// timeline draws a row for it (`latest_event_state_types`): one of this
    /// server's agents speaking for itself (keyed by its own sender, an
    /// `agent-` or `assistant-` user of this server), not redacted, and
    /// saying what changed or unreadable («updated its tools», A8a/A11). A
    /// republish that changed nothing (`changes: []`) draws no row, so it
    /// never becomes the latest event: the room keeps its last line and its
    /// place in the list. A person's own `com.spiral.tools` never does.
    ///
    /// Where the two still differ: a redacted tools event. The timeline draws
    /// «updated its tools» for it, while the room list goes back to the
    /// latest event before it.
    ///
    /// After the update that brings this rule, a room keeps the last line it
    /// had until its next event: the SDK works the latest event out again only
    /// when the room's events change, so an earlier tools change doesn't
    /// replace that line by itself.
    ///
    /// `None` when the latest event isn't a remote event with an id, a time
    /// and a sender (none yet, an invite, one of ours still sending). Ask when
    /// `latest_event()` is `Remote` with `State` content of type
    /// `com.spiral.tools`.
    pub fn spiral_latest_tools_row_with_event(&self) -> Option<SpiralLatestEventToolsRow> {
        latest_event_tools_row(&self.inner.latest_event(), self.inner.own_user_id().as_str())
    }
}

/// [`Room::spiral_latest_tools_row_with_event`] of one read `value`.
fn latest_event_tools_row(
    value: &LatestEventValue,
    own_user_id: &str,
) -> Option<SpiralLatestEventToolsRow> {
    let LatestEventValue::Remote(event) = value else {
        return None;
    };
    Some(SpiralLatestEventToolsRow {
        event_id: event.event_id()?.to_string(),
        timestamp: event.timestamp()?.0.into(),
        sender: event.sender()?.to_string(),
        row: latest_tools_row(event.raw().json().get(), own_user_id),
    })
}

/// The parts of an event that say whose tools event it is.
#[derive(serde::Deserialize)]
struct StateEventHead {
    #[serde(rename = "type")]
    event_type: String,
    sender: String,
    state_key: String,
}

/// The timeline's row of `raw_json` when it is a `com.spiral.tools` state
/// event ([`ToolsRow::of_state`]).
fn latest_tools_row(raw_json: &str, own_user_id: &str) -> Option<SpiralToolsRow> {
    let head: StateEventHead = serde_json::from_str(raw_json).ok()?;
    if head.event_type != spiral_platform::tools::event::STATE_TYPE {
        return None;
    }
    ToolsRow::of_state(Some(raw_json), &head.sender, &head.state_key, own_user_id).map(Into::into)
}

/// The state event types Spiral takes as a room's latest event, set on every
/// client this crate builds: `com.spiral.tools` of one of this server's
/// agents speaking for itself, when the timeline draws a row for it, so
/// «Assistant turned on …» can be a room's news and a republish that changed
/// nothing can't.
pub(crate) fn latest_event_state_types()
-> Vec<matrix_sdk_base::latest_event_state_types::LatestEventStateType> {
    vec![matrix_sdk_base::latest_event_state_types::LatestEventStateType {
        event_type: spiral_platform::tools::event::STATE_TYPE.to_owned(),
        sender_localpart_prefixes: spiral_platform::tools::AGENT_LOCALPART_PREFIXES
            .iter()
            .map(|prefix| (*prefix).to_owned())
            .collect(),
        accepts: Some(Arc::new(
            |raw: &ruma::serde::Raw<ruma::events::AnySyncTimelineEvent>,
             own_user_id: &ruma::UserId| {
                latest_tools_row(raw.json().get(), own_user_id.as_str()).is_some()
            },
        )),
    }]
}

/// The row of the `com.spiral.tools.changed` fallback; `None` for no row.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tools_fallback_row(
    raw_json: Option<String>,
    sender: String,
    own_user_id: String,
) -> Option<SpiralToolsRow> {
    ToolsRow::of_fallback(raw_json.as_deref(), &sender, &own_user_id).map(Into::into)
}

// MARK: - The chat's tools list

/// The line under a tool's title. `Runs` leaves out a half this build doesn't
/// know or may not say: another's audience is private.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralToolRowSubtitle {
    Runs {
        moment: Option<SpiralToolMoment>,
        audience: Option<SpiralAudienceScope>,
    },
    /// What it does, and «Can't be changed here»: the form can't say it, so
    /// a tap offers only to turn it off. `moment` is the trigger's.
    RunsNotEditable {
        moment: Option<SpiralToolMoment>,
        audience: SpiralAudienceScope,
    },
    NeedsUpdate,
    Unavailable,
}

/// A tool's row in the chat's tools.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralToolRow {
    pub title: SpiralToolLabel,
    pub subtitle: Option<SpiralToolRowSubtitle>,
}

/// The row of a tool of one of the person's own agents. `available_tool_kinds`
/// is that agent's catalogue's, `None` while it isn't read: a catalogue not
/// read never makes a row unavailable.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_own_tool_row(
    tool: SpiralRoomTool,
    available_tool_kinds: Option<Vec<String>>,
) -> SpiralToolRow {
    ToolRow::own(&tool.into(), available_tool_kinds.as_deref()).into()
}

/// The row of somebody else's tool.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_others_tool_row(tool: SpiralRoomTool) -> SpiralToolRow {
    ToolRow::others(&tool.into()).into()
}

/// What a tap on a tool's row opens.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralToolTap {
    EditForm {
        kind: SpiralToolKind,
    },
    CallTranslation,
    /// «Not available here»: Cancel or Turn off.
    UnavailableDialog,
    /// «Update Spiral»: Cancel or Turn off.
    NeedsUpdateDialog,
    /// «Can't be changed here» (a trigger of the other moment, a call tool
    /// for some speakers only; no update helps): Cancel or Turn off.
    NotEditableHereDialog,
    Detail,
}

/// What a tap on `tool`'s row opens. `is_mine` is the read's word, never the
/// owner's MXID; `available_tool_kinds` as for [`spiral_own_tool_row`].
#[matrix_sdk_ffi_macros::export]
pub fn spiral_tool_tap(
    tool: SpiralRoomTool,
    is_mine: bool,
    available_tool_kinds: Option<Vec<String>>,
) -> SpiralToolTap {
    ToolTap::of(&tool.into(), is_mine, available_tool_kinds.as_deref()).into()
}

// MARK: - The call translation

/// The chat's call translation (`NativeCallTranslationTool`).
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralCallTranslationTool {
    pub is_enabled: bool,
    pub language: String,
    pub translates_if_nobody_does: bool,
    pub tool_id: Option<String>,
    pub agent_id: Option<String>,
    /// Whether the screen may change the armed tool: not one set for some
    /// speakers only, which only turns off. Ignored in what is wanted.
    pub is_editable: bool,
}

/// What the room and the device say of the chat's call translation. Off is
/// `is_enabled` false with an empty language. Languages are read trimmed, and
/// a blank one is none: a tool armed with a blank language reads as no tool,
/// a blank listening language as none. `agent_id` is the picked own agent, if
/// any. The read's agent: the pick if it is an own agent in the room with a
/// live translation armed; else an own agent in the room with one; else the
/// pick if it is an own agent in the room; else the first own agent. An armed
/// own tool is never hidden from the screen, and a store can arm for the agent
/// read.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_call_translation_read(
    room_tools: SpiralRoomTools,
    agent_id: Option<String>,
    listen_language: Option<String>,
) -> SpiralCallTranslationTool {
    CallTranslationTool::read(&room_tools.into(), agent_id.as_deref(), listen_language.as_deref())
        .into()
}

/// What the app does next in a [`SpiralCallTranslationWrite`].
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralCallTranslationStep {
    /// Read the room's tools, then `room_read`: first, again after a
    /// duplicate arm, and again before storing translation off.
    ReadRoom,
    /// Arm, then `armed`. On `409 ai-consent-required` ask for the person's
    /// AI consent the app's way, at most once per store, arm again if they
    /// allow, and answer with how that went: `AiNotAllowed` if they don't.
    Arm { agent_id: String, language: String, replaces_tool_id: Option<String> },
    /// Turn it off, then `disabled`. Off means off: a store without a server
    /// tool turns off every own agent's live translation in the room, one
    /// `Disable` each; a store that turns it on first turns off every own one
    /// with a blank language.
    Disable { agent_id: String, tool_id: String },
    /// Keep `listen_language` on the device, or clear it: stored.
    Store { listen_language: Option<String> },
    /// The person didn't allow AI: nothing on the device, nothing said.
    AiNotAllowed,
    /// Failed: nothing on the device.
    Failed,
}

/// How an arm of the call translation went.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralCallTranslationArm {
    Armed,
    AiNotAllowed,
    Failed { error: SpiralToolWriteError },
}

/// One store of the chat's call translation, step by step, as iOS does it: a
/// new tool answered `Duplicate` is an edit of the one armed meanwhile, an
/// edit answered `ReplacedGone` arms a new one. Translation off reads the
/// room again once its tools are off: one armed or edited meanwhile on
/// another device is turned off too, and if a last read still shows one the
/// store fails, so the device never says off while a tool runs. A failed
/// read, a failed turn-off, or an own one that can't be turned off (no id,
/// or params this build can't read) fails it too.
///
/// How to use it: `start()`, then perform each step and give its answer to
/// the method the step names, until `Store`, `AiNotAllowed` or `Failed`. One
/// store at a time per chat; an answer out of turn fails the store.
#[derive(uniffi::Object)]
pub struct SpiralCallTranslationWrite {
    write: Mutex<CallTranslationWrite>,
    first: CallTranslationStep,
}

#[matrix_sdk_ffi_macros::export]
impl SpiralCallTranslationWrite {
    /// A store of `wanted`. Its `agent_id` is the picked own agent, if any:
    /// the room's read decides, and a pick that isn't among the room's own
    /// agents, or none, is the first own agent in the room. Its language is
    /// trimmed; a blank one with translation on fails.
    #[uniffi::constructor]
    pub fn new(wanted: SpiralCallTranslationTool) -> Self {
        let (write, first) = CallTranslationWrite::new(wanted.into());
        Self { write: Mutex::new(write), first }
    }

    /// The first step: always `ReadRoom`.
    pub fn start(&self) -> SpiralCallTranslationStep {
        self.first.clone().into()
    }

    /// The room's read, `None` when it failed, and the device's listening
    /// language for the chat.
    pub fn room_read(
        &self,
        room_tools: Option<SpiralRoomTools>,
        listen_language: Option<String>,
    ) -> SpiralCallTranslationStep {
        let room = room_tools.map(RoomTools::from);
        self.lock().room_read(room.as_ref(), listen_language.as_deref()).into()
    }

    /// How the arm went.
    pub fn armed(&self, arm: SpiralCallTranslationArm) -> SpiralCallTranslationStep {
        self.lock().armed(arm.into()).into()
    }

    /// The answer to the `Disable` (`DELETE …/tools/{tool_id}`), as it came:
    /// `status` is the HTTP status, `0` when none came, and `body` what came
    /// with it, empty if nothing. Rust reads it: only `{"status": "applied",
    /// "action_log_id": …}` is off (the backend's turn-off is idempotent, so a
    /// tool already off answers that too); anything else, `202
    /// awaiting_consent`, any `404`, `403`, `422`, `5xx` or no answer, is not.
    ///
    /// The next step is the next `Disable`, the arm or the store. When
    /// turning translation off, a turn-off that isn't off fails the store and
    /// nothing is written to the device: the tools turned off before stay
    /// off, the rest stay armed, and the next read shows them; a retry reads
    /// the room again. Turning it on first turns off own tools with a blank
    /// language, best effort: one that isn't off is skipped.
    pub fn disabled(&self, status: u16, body: String) -> SpiralCallTranslationStep {
        self.lock().disabled(CallTranslationDisable::of(status, &body)).into()
    }
}

impl SpiralCallTranslationWrite {
    /// The machine has no panic path; a poisoned lock is taken anyway.
    fn lock(&self) -> std::sync::MutexGuard<'_, CallTranslationWrite> {
        self.write.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

// MARK: - Conversions

impl From<ToolKind> for SpiralToolKind {
    fn from(kind: ToolKind) -> Self {
        match kind {
            ToolKind::Translate => Self::Translate,
            ToolKind::Simplify => Self::Simplify,
            ToolKind::Correct => Self::Correct,
            ToolKind::Rephrase => Self::Rephrase,
            ToolKind::Summarize => Self::Summarize,
            ToolKind::Custom => Self::Custom,
            ToolKind::LiveTranslate => Self::LiveTranslate,
            ToolKind::CallSummary => Self::CallSummary,
            ToolKind::CallRecording => Self::CallRecording,
        }
    }
}

impl From<SpiralToolKind> for ToolKind {
    fn from(kind: SpiralToolKind) -> Self {
        match kind {
            SpiralToolKind::Translate => Self::Translate,
            SpiralToolKind::Simplify => Self::Simplify,
            SpiralToolKind::Correct => Self::Correct,
            SpiralToolKind::Rephrase => Self::Rephrase,
            SpiralToolKind::Summarize => Self::Summarize,
            SpiralToolKind::Custom => Self::Custom,
            SpiralToolKind::LiveTranslate => Self::LiveTranslate,
            SpiralToolKind::CallSummary => Self::CallSummary,
            SpiralToolKind::CallRecording => Self::CallRecording,
        }
    }
}

impl From<ToolMoment> for SpiralToolMoment {
    fn from(moment: ToolMoment) -> Self {
        match moment {
            ToolMoment::Messages => Self::Messages,
            ToolMoment::Calls => Self::Calls,
        }
    }
}

impl From<ToolParams> for SpiralToolParams {
    fn from(params: ToolParams) -> Self {
        match params {
            ToolParams::Translate { target_language } => Self::Translate { target_language },
            ToolParams::Simplify => Self::Simplify,
            ToolParams::Correct => Self::Correct,
            ToolParams::Rephrase { instruction } => Self::Rephrase { instruction },
            ToolParams::Summarize => Self::Summarize,
            ToolParams::Custom { instruction } => Self::Custom { instruction },
            ToolParams::LiveTranslate { language } => Self::LiveTranslate { language },
            ToolParams::CallSummary => Self::CallSummary,
            ToolParams::CallRecording => Self::CallRecording,
            ToolParams::Unknown { kind } => Self::Unknown { kind },
        }
    }
}

impl From<SpiralToolParams> for ToolParams {
    fn from(params: SpiralToolParams) -> Self {
        match params {
            SpiralToolParams::Translate { target_language } => Self::Translate { target_language },
            SpiralToolParams::Simplify => Self::Simplify,
            SpiralToolParams::Correct => Self::Correct,
            SpiralToolParams::Rephrase { instruction } => Self::Rephrase { instruction },
            SpiralToolParams::Summarize => Self::Summarize,
            SpiralToolParams::Custom { instruction } => Self::Custom { instruction },
            SpiralToolParams::LiveTranslate { language } => Self::LiveTranslate { language },
            SpiralToolParams::CallSummary => Self::CallSummary,
            SpiralToolParams::CallRecording => Self::CallRecording,
            SpiralToolParams::Unknown { kind } => Self::Unknown { kind },
        }
    }
}

impl From<AudienceScope> for SpiralAudienceScope {
    fn from(scope: AudienceScope) -> Self {
        match scope {
            AudienceScope::Anyone => Self::Anyone,
            AudienceScope::OwnerOnly => Self::OwnerOnly,
            AudienceScope::NonSelfNonOwner => Self::NonSelfNonOwner,
            AudienceScope::SpecificSenders { members } => Self::SpecificSenders { members },
            AudienceScope::EveryoneExcept { members } => Self::EveryoneExcept { members },
            AudienceScope::Unknown { tag, members } => Self::Unknown { tag, members },
        }
    }
}

impl From<SpiralAudienceScope> for AudienceScope {
    fn from(scope: SpiralAudienceScope) -> Self {
        match scope {
            SpiralAudienceScope::Anyone => Self::Anyone,
            SpiralAudienceScope::OwnerOnly => Self::OwnerOnly,
            SpiralAudienceScope::NonSelfNonOwner => Self::NonSelfNonOwner,
            SpiralAudienceScope::SpecificSenders { members } => Self::SpecificSenders { members },
            SpiralAudienceScope::EveryoneExcept { members } => Self::EveryoneExcept { members },
            SpiralAudienceScope::Unknown { tag, members } => Self::Unknown { tag, members },
        }
    }
}

impl From<TriggerKind> for SpiralTriggerKind {
    fn from(trigger: TriggerKind) -> Self {
        match trigger {
            TriggerKind::OnMessage { sender_scope } => {
                Self::OnMessage { sender_scope: sender_scope.into() }
            }
            TriggerKind::OnVoiceCall { speaker_scope } => {
                Self::OnVoiceCall { speaker_scope: speaker_scope.into() }
            }
            TriggerKind::Unknown { kind } => Self::Unknown { kind },
        }
    }
}

impl From<SpiralTriggerKind> for TriggerKind {
    fn from(trigger: SpiralTriggerKind) -> Self {
        match trigger {
            SpiralTriggerKind::OnMessage { sender_scope } => {
                Self::OnMessage { sender_scope: sender_scope.into() }
            }
            SpiralTriggerKind::OnVoiceCall { speaker_scope } => {
                Self::OnVoiceCall { speaker_scope: speaker_scope.into() }
            }
            SpiralTriggerKind::Unknown { kind } => Self::Unknown { kind },
        }
    }
}

impl From<AppliesToViewer> for SpiralToolAppliesToViewer {
    fn from(applies: AppliesToViewer) -> Self {
        match applies {
            AppliesToViewer::Yes => Self::Yes,
            AppliesToViewer::No => Self::No,
            AppliesToViewer::NotApplicable => Self::NotApplicable,
            AppliesToViewer::Unknown => Self::Unknown,
        }
    }
}

impl From<SpiralToolAppliesToViewer> for AppliesToViewer {
    fn from(applies: SpiralToolAppliesToViewer) -> Self {
        match applies {
            SpiralToolAppliesToViewer::Yes => Self::Yes,
            SpiralToolAppliesToViewer::No => Self::No,
            SpiralToolAppliesToViewer::NotApplicable => Self::NotApplicable,
            SpiralToolAppliesToViewer::Unknown => Self::Unknown,
        }
    }
}

impl From<RoomTool> for SpiralRoomTool {
    fn from(tool: RoomTool) -> Self {
        Self {
            id: tool.row_id,
            tool_id: tool.id,
            tool_kind: tool.kind,
            trigger_kind: tool.trigger_kind,
            target_language: tool.target_language,
            params: tool.params.map(Into::into),
            trigger: tool.trigger.map(Into::into),
            applies_to_viewer: tool.applies_to_viewer.into(),
        }
    }
}

impl From<SpiralRoomTool> for RoomTool {
    fn from(tool: SpiralRoomTool) -> Self {
        Self {
            row_id: tool.id,
            id: tool.tool_id,
            kind: tool.tool_kind,
            trigger_kind: tool.trigger_kind,
            target_language: tool.target_language,
            params: tool.params.map(Into::into),
            trigger: tool.trigger.map(Into::into),
            applies_to_viewer: tool.applies_to_viewer.into(),
        }
    }
}

impl From<RoomTools> for SpiralRoomTools {
    fn from(room: RoomTools) -> Self {
        Self {
            room_id: room.room_id,
            agents: room
                .agents
                .into_iter()
                .map(|agent| SpiralRoomToolsAgent {
                    agent_id: agent.agent_id,
                    matrix_user_id: agent.matrix_user_id,
                    display_name: agent.display_name,
                    owner_user_id: agent.owner_user_id,
                    is_mine: agent.is_mine,
                    tools: agent.tools.into_iter().map(Into::into).collect(),
                })
                .collect(),
        }
    }
}

impl From<SpiralRoomTools> for RoomTools {
    fn from(room: SpiralRoomTools) -> Self {
        Self {
            room_id: room.room_id,
            agents: room
                .agents
                .into_iter()
                .map(|agent| RoomToolsAgent {
                    agent_id: agent.agent_id,
                    matrix_user_id: agent.matrix_user_id,
                    display_name: agent.display_name,
                    owner_user_id: agent.owner_user_id,
                    is_mine: agent.is_mine,
                    tools: agent.tools.into_iter().map(Into::into).collect(),
                })
                .collect(),
        }
    }
}

impl From<CatalogLanguage> for SpiralCatalogLanguage {
    fn from(language: CatalogLanguage) -> Self {
        Self { code: language.code, display_name: language.display_name }
    }
}

impl From<ToolWriteError> for SpiralToolWriteError {
    fn from(error: ToolWriteError) -> Self {
        match error {
            ToolWriteError::CapReached => Self::CapReached,
            ToolWriteError::Duplicate => Self::Duplicate,
            ToolWriteError::ReplacedGone => Self::ReplacedGone,
            ToolWriteError::AiConsentRequired => Self::AiConsentRequired,
            ToolWriteError::DoesNotFireHere => Self::DoesNotFireHere,
            ToolWriteError::AgentDoesNotJoinCalls => Self::AgentDoesNotJoinCalls,
            ToolWriteError::Forbidden => Self::Forbidden,
            ToolWriteError::Server => Self::Server,
            ToolWriteError::Unknown => Self::Unknown,
        }
    }
}

impl From<SpiralToolWriteError> for ToolWriteError {
    fn from(error: SpiralToolWriteError) -> Self {
        match error {
            SpiralToolWriteError::CapReached => Self::CapReached,
            SpiralToolWriteError::Duplicate => Self::Duplicate,
            SpiralToolWriteError::ReplacedGone => Self::ReplacedGone,
            SpiralToolWriteError::AiConsentRequired => Self::AiConsentRequired,
            SpiralToolWriteError::DoesNotFireHere => Self::DoesNotFireHere,
            SpiralToolWriteError::AgentDoesNotJoinCalls => Self::AgentDoesNotJoinCalls,
            SpiralToolWriteError::Forbidden => Self::Forbidden,
            SpiralToolWriteError::Server => Self::Server,
            SpiralToolWriteError::Unknown => Self::Unknown,
        }
    }
}

impl From<FormScope> for SpiralToolFormScope {
    fn from(scope: FormScope) -> Self {
        match scope {
            FormScope::Anyone => Self::Anyone,
            FormScope::NonSelfNonOwner => Self::NonSelfNonOwner,
            FormScope::OwnerOnly => Self::OwnerOnly,
            FormScope::SpecificSenders => Self::SpecificSenders,
            FormScope::EveryoneExcept => Self::EveryoneExcept,
        }
    }
}

impl From<SpiralToolFormScope> for FormScope {
    fn from(scope: SpiralToolFormScope) -> Self {
        match scope {
            SpiralToolFormScope::Anyone => Self::Anyone,
            SpiralToolFormScope::NonSelfNonOwner => Self::NonSelfNonOwner,
            SpiralToolFormScope::OwnerOnly => Self::OwnerOnly,
            SpiralToolFormScope::SpecificSenders => Self::SpecificSenders,
            SpiralToolFormScope::EveryoneExcept => Self::EveryoneExcept,
        }
    }
}

impl From<ToolForm> for SpiralToolForm {
    fn from(form: ToolForm) -> Self {
        Self {
            kind: form.kind.into(),
            language: form.language,
            instruction: form.instruction,
            scope: form.scope.into(),
            members: form.members,
        }
    }
}

impl From<SpiralToolForm> for ToolForm {
    fn from(form: SpiralToolForm) -> Self {
        Self {
            kind: form.kind.into(),
            language: form.language,
            instruction: form.instruction,
            scope: form.scope.into(),
            members: form.members,
        }
    }
}

impl From<PublicTool> for SpiralPublicTool {
    fn from(tool: PublicTool) -> Self {
        Self {
            tool_id: tool.id,
            kind: tool.kind,
            trigger: tool.trigger,
            target_language: tool.target_language,
        }
    }
}

impl From<SpiralPublicTool> for PublicTool {
    fn from(tool: SpiralPublicTool) -> Self {
        Self {
            id: tool.tool_id,
            kind: tool.kind,
            trigger: tool.trigger,
            target_language: tool.target_language,
        }
    }
}

impl From<SeedAgent> for SpiralToolsSeedAgent {
    fn from(agent: SeedAgent) -> Self {
        Self {
            agent_user_id: agent.agent_user_id,
            owner_user_id: agent.owner_user_id,
            tools: agent.tools.into_iter().map(Into::into).collect(),
        }
    }
}

impl From<SpiralToolsSeedAgent> for SeedAgent {
    fn from(agent: SpiralToolsSeedAgent) -> Self {
        Self {
            agent_user_id: agent.agent_user_id,
            owner_user_id: agent.owner_user_id,
            tools: agent.tools.into_iter().map(Into::into).collect(),
        }
    }
}

impl From<BannerItem> for SpiralToolsBannerItem {
    fn from(item: BannerItem) -> Self {
        Self {
            id: item.id,
            agent_user_id: item.agent_user_id,
            owner_user_id: item.owner_user_id,
            tool: item.tool.into(),
        }
    }
}

impl From<ToolLabel> for SpiralToolLabel {
    fn from(label: ToolLabel) -> Self {
        Self {
            tool_kind: ToolKind::from_wire(&label.kind).map(Into::into),
            kind: label.kind,
            language: label.language,
            instruction: label.instruction,
        }
    }
}

impl From<ToolsRowLine> for SpiralToolsRowLine {
    fn from(line: ToolsRowLine) -> Self {
        match line {
            ToolsRowLine::TurnedOn { by_you, tool } => Self::TurnedOn { by_you, tool: tool.into() },
            ToolsRowLine::TurnedOff { by_you, tool } => {
                Self::TurnedOff { by_you, tool: tool.into() }
            }
            ToolsRowLine::TurnedOffBySystem { tool } => {
                Self::TurnedOffBySystem { tool: tool.into() }
            }
            ToolsRowLine::LanguageChanged { by_you, from, to } => {
                Self::LanguageChanged { by_you, from, to }
            }
            ToolsRowLine::Changed { by_you, tool } => Self::Changed { by_you, tool: tool.into() },
            ToolsRowLine::Snapshot { tools } => {
                Self::Snapshot { tools: tools.into_iter().map(Into::into).collect() }
            }
            ToolsRowLine::Updated => Self::Updated,
        }
    }
}

impl From<ToolsRow> for SpiralToolsRow {
    fn from(row: ToolsRow) -> Self {
        Self { lines: row.lines.into_iter().map(Into::into).collect(), is_by_you: row.is_by_you }
    }
}

impl From<ToolRow> for SpiralToolRow {
    fn from(row: ToolRow) -> Self {
        Self {
            title: row.title.into(),
            subtitle: row.subtitle.map(|subtitle| match subtitle {
                ToolRowSubtitle::Runs { moment, audience } => SpiralToolRowSubtitle::Runs {
                    moment: moment.map(Into::into),
                    audience: audience.map(Into::into),
                },
                ToolRowSubtitle::RunsNotEditable { moment, audience } => {
                    SpiralToolRowSubtitle::RunsNotEditable {
                        moment: moment.map(Into::into),
                        audience: audience.into(),
                    }
                }
                ToolRowSubtitle::NeedsUpdate => SpiralToolRowSubtitle::NeedsUpdate,
                ToolRowSubtitle::Unavailable => SpiralToolRowSubtitle::Unavailable,
            }),
        }
    }
}

impl From<ToolTap> for SpiralToolTap {
    fn from(tap: ToolTap) -> Self {
        match tap {
            ToolTap::EditForm { kind } => Self::EditForm { kind: kind.into() },
            ToolTap::CallTranslation => Self::CallTranslation,
            ToolTap::UnavailableDialog => Self::UnavailableDialog,
            ToolTap::NeedsUpdateDialog => Self::NeedsUpdateDialog,
            ToolTap::NotEditableHereDialog => Self::NotEditableHereDialog,
            ToolTap::Detail => Self::Detail,
        }
    }
}

impl From<CallTranslationTool> for SpiralCallTranslationTool {
    fn from(tool: CallTranslationTool) -> Self {
        Self {
            is_enabled: tool.is_enabled,
            language: tool.language,
            translates_if_nobody_does: tool.translates_if_nobody_does,
            tool_id: tool.tool_id,
            agent_id: tool.agent_id,
            is_editable: tool.is_editable,
        }
    }
}

impl From<SpiralCallTranslationTool> for CallTranslationTool {
    fn from(tool: SpiralCallTranslationTool) -> Self {
        Self {
            is_enabled: tool.is_enabled,
            language: tool.language,
            translates_if_nobody_does: tool.translates_if_nobody_does,
            tool_id: tool.tool_id,
            agent_id: tool.agent_id,
            is_editable: tool.is_editable,
        }
    }
}

impl From<CallTranslationStep> for SpiralCallTranslationStep {
    fn from(step: CallTranslationStep) -> Self {
        match step {
            CallTranslationStep::ReadRoom => Self::ReadRoom,
            CallTranslationStep::Arm { agent_id, language, replaces_tool_id } => {
                Self::Arm { agent_id, language, replaces_tool_id }
            }
            CallTranslationStep::Disable { agent_id, tool_id } => {
                Self::Disable { agent_id, tool_id }
            }
            CallTranslationStep::Store { listen_language } => Self::Store { listen_language },
            CallTranslationStep::AiNotAllowed => Self::AiNotAllowed,
            CallTranslationStep::Failed => Self::Failed,
        }
    }
}

impl From<SpiralCallTranslationArm> for CallTranslationArm {
    fn from(arm: SpiralCallTranslationArm) -> Self {
        match arm {
            SpiralCallTranslationArm::Armed => Self::Armed,
            SpiralCallTranslationArm::AiNotAllowed => Self::AiNotAllowed,
            SpiralCallTranslationArm::Failed { error } => Self::Failed(error.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ME: &str = "@ann:h";
    const AGENT: &str = "@assistant-ann:h";

    fn state(content: &str) -> String {
        format!(
            r#"{{"type":"com.spiral.tools","state_key":"{AGENT}","sender":"{AGENT}","origin_server_ts":5,"content":{content}}}"#
        )
    }

    #[test]
    fn test_the_wire_round_trips_through_the_bindings() {
        let params = SpiralToolParams::Translate { target_language: "pt-BR".to_owned() };
        let json = spiral_tool_params_json(params.clone());
        assert_eq!(json, r#"{"kind":"translate","target_language":"pt-BR"}"#);
        assert_eq!(spiral_tool_params_from_json(json), Some(params));
        assert_eq!(spiral_tool_params_from_json("{}".to_owned()), None);

        let trigger = SpiralTriggerKind::OnMessage {
            sender_scope: SpiralAudienceScope::SpecificSenders { members: vec!["@b:h".to_owned()] },
        };
        let json = spiral_tool_trigger_json(trigger.clone());
        assert_eq!(spiral_tool_trigger_from_json(json), Some(trigger));
        // A1: a scope of a shape this build can't read is never anyone.
        assert_eq!(
            spiral_tool_trigger_from_json(r#"{"kind":"on_message","sender_scope":3}"#.to_owned()),
            Some(SpiralTriggerKind::OnMessage {
                sender_scope: SpiralAudienceScope::Unknown { tag: String::new(), members: vec![] }
            })
        );
    }

    #[test]
    fn test_a_read_tool_taps_and_rows_through_the_bindings() {
        let body = r#"{"room_id":"!r:h","agents":[{"agent_id":"a1","matrix_user_id":"@assistant-ann:h","display_name":"A","owner_user_id":"@ann:h","is_mine":true,"tools":[{"id":"t1","tool_kind":"live_translate","trigger_kind":"on_voice_call","target_language":"uk","params":{"kind":"live_translate","language":"uk"},"trigger":{"kind":"on_voice_call","speaker_scope":"anyone"},"applies_to_viewer":"not_applicable"}]}]}"#;
        let room = spiral_room_tools_parse(body.to_owned()).unwrap();
        let tool = room.agents[0].tools[0].clone();
        assert_eq!(tool.id, "t1");
        assert_eq!(spiral_tool_tap(tool.clone(), true, None), SpiralToolTap::CallTranslation);
        assert_eq!(
            spiral_tool_tap(tool.clone(), true, Some(vec!["simplify".to_owned()])),
            SpiralToolTap::UnavailableDialog
        );
        let row = spiral_own_tool_row(tool, None);
        assert_eq!(row.title.tool_kind, Some(SpiralToolKind::LiveTranslate));
        assert_eq!(row.title.language.as_deref(), Some("uk"));

        let seed = spiral_tools_seed(room.clone());
        let items = spiral_tools_banner(vec![], seed, 9);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].id, "@assistant-ann:h#t1");

        let read = spiral_call_translation_read(room, None, None);
        assert_eq!(read.tool_id.as_deref(), Some("t1"));
        assert!(read.translates_if_nobody_does);
    }

    #[test]
    fn test_the_room_lists_line_is_the_tools_row_of_the_latest_event() {
        let armed = state(
            r#"{"by":"@ann:h","at":1,"tools":[{"tool_id":"t1","tool":"simplify"}],"changes":[{"action":"armed","tool":"simplify","actor":"owner"}]}"#,
        );
        assert_eq!(
            latest_tools_row(&armed, ME),
            spiral_tools_state_row(
                Some(armed.clone()),
                AGENT.to_owned(),
                AGENT.to_owned(),
                ME.to_owned()
            )
        );
        assert!(matches!(
            latest_tools_row(&armed, ME).unwrap().lines[..],
            [SpiralToolsRowLine::TurnedOn { by_you: true, .. }]
        ));
        // Not one of this server's agents speaking for itself: no line.
        let forged =
            armed.replacen(&format!(r#""sender":"{AGENT}""#), r#""sender":"@mallory:h""#, 1);
        assert_eq!(latest_tools_row(&forged, ME), None);
        // Anything else is no tools line.
        let message = r#"{"type":"m.room.message","sender":"@b:h","event_id":"$m","origin_server_ts":5,"content":{"msgtype":"m.text","body":"hi"}}"#;
        assert_eq!(latest_tools_row(message, ME), None);
        assert_eq!(latest_tools_row("not json", ME), None);
    }

    #[test]
    fn test_the_room_lists_line_is_the_timelines_row_or_none() {
        let updated =
            Some(SpiralToolsRow { lines: vec![SpiralToolsRowLine::Updated], is_by_you: false });
        // It changed nothing: no row in the timeline, none in the list.
        let no_op = state(r#"{"by":"@ann:h","at":1,"tools":[],"changes":[]}"#);
        assert_eq!(
            spiral_tools_state_row(
                Some(no_op.clone()),
                AGENT.to_owned(),
                AGENT.to_owned(),
                ME.to_owned()
            ),
            None
        );
        assert_eq!(latest_tools_row(&no_op, ME), None);
        // It can't be read: «updated» in both.
        let unreadable = state(r#"{"tools":"not a list"}"#);
        assert_eq!(latest_tools_row(&unreadable, ME), updated);
        // A person's own event about themselves is no line.
        let ann = no_op.replace(AGENT, ME);
        assert_eq!(latest_tools_row(&ann, ME), None);
    }

    /// RELEASE-1.0.4 «The room list's tools line reads the latest event
    /// twice»: the room's latest event set to `raw`, as the SDK sets it.
    async fn set_latest_event(room: &Room, raw: Option<&str>) {
        use matrix_sdk_base::RoomInfoNotableUpdateReasons;

        let value = match raw {
            Some(raw) => LatestEventValue::Remote(
                matrix_sdk_base::deserialized_responses::TimelineEvent::from_plaintext(
                    ruma::serde::Raw::from_json_string(raw.to_owned()).unwrap(),
                ),
            ),
            None => LatestEventValue::None,
        };
        room.inner
            .update_room_info(|mut info| {
                info.set_latest_event(value);
                (info, RoomInfoNotableUpdateReasons::LATEST_EVENT)
            })
            .await;
    }

    /// The latest event's id, time and tools row come from one read: a row
    /// with the event it was decided for, and an event with no row says so
    /// with its own id and time.
    #[cfg(not(target_family = "wasm"))]
    #[tokio::test]
    async fn test_the_room_lists_tools_line_comes_with_its_event() {
        use matrix_sdk::test_utils::mocks::MatrixMockServer;
        use matrix_sdk_test::JoinedRoomBuilder;
        use ruma::room_id;

        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let me = client.user_id().unwrap().to_string();
        let room_id = room_id!("!r:localhost");
        server.sync_room(&client, JoinedRoomBuilder::new(room_id)).await;
        let room = Room::new(client.get_room(room_id).unwrap(), None);
        let agent = "@assistant-ann:localhost";

        // No latest event: nothing to say.
        set_latest_event(&room, None).await;
        assert_eq!(room.spiral_latest_tools_row_with_event(), None);

        // An agent's tools event: its row, with its id and time.
        let armed = format!(
            r#"{{"type":"com.spiral.tools","state_key":"{agent}","sender":"{agent}","event_id":"$t","origin_server_ts":5,"content":{{"by":"{me}","at":5,"tools":[{{"tool_id":"t1","tool":"simplify"}}],"changes":[{{"action":"armed","tool":"simplify","actor":"owner"}}]}}}}"#
        );
        set_latest_event(&room, Some(&armed)).await;
        let line = room.spiral_latest_tools_row_with_event().unwrap();
        assert_eq!(line.event_id, "$t");
        assert_eq!(line.timestamp, 5);
        assert_eq!(line.sender, agent);
        assert_eq!(
            line.row,
            spiral_tools_state_row(
                Some(armed.clone()),
                agent.to_owned(),
                agent.to_owned(),
                me.clone()
            )
        );
        assert!(matches!(
            line.row.unwrap().lines[..],
            [SpiralToolsRowLine::TurnedOn { by_you: true, .. }]
        ));

        // A message after it: its own id and time, and no row, never the
        // earlier tools event's row under the message's time.
        let message = r#"{"type":"m.room.message","sender":"@b:localhost","event_id":"$m","origin_server_ts":7,"content":{"msgtype":"m.text","body":"hi"}}"#;
        set_latest_event(&room, Some(message)).await;
        assert_eq!(
            room.spiral_latest_tools_row_with_event(),
            Some(SpiralLatestEventToolsRow {
                event_id: "$m".to_owned(),
                timestamp: 7,
                sender: "@b:localhost".to_owned(),
                row: None
            })
        );

        // Two agents' tools changes in one millisecond: the row comes with
        // its own sender, so an app that read the other one from
        // `latest_event()` sees the senders differ and draws no row.
        let other = "@assistant-bob:localhost";
        let first =
            armed.replace("$t", "$t1").replace("\"origin_server_ts\":5", "\"origin_server_ts\":9");
        let second = first.replace("$t1", "$t2").replace(agent, other);
        set_latest_event(&room, Some(&first)).await;
        let line = room.spiral_latest_tools_row_with_event().unwrap();
        assert_eq!((line.timestamp, line.sender.as_str()), (9, agent));
        assert!(line.row.is_some());
        set_latest_event(&room, Some(&second)).await;
        let line = room.spiral_latest_tools_row_with_event().unwrap();
        assert_eq!((line.event_id.as_str(), line.timestamp), ("$t2", 9), "the same millisecond");
        assert_eq!(line.sender, other, "but another sender: not the first one's row");
        assert_eq!(
            line.row,
            spiral_tools_state_row(Some(second), other.to_owned(), other.to_owned(), me.clone())
        );
    }

    #[test]
    fn test_the_latest_event_state_types_are_the_agents_tools() {
        let types = latest_event_state_types();
        assert_eq!(types.len(), 1);
        assert_eq!(types[0].event_type, "com.spiral.tools");
        assert_eq!(types[0].sender_localpart_prefixes, ["assistant-", "agent-"]);
        // The test takes an event exactly when the timeline draws a row for it.
        let accepts = types[0].accepts.clone().unwrap();
        let me = ruma::user_id!("@ann:h");
        let takes =
            |json: &str| accepts(&ruma::serde::Raw::from_json_string(json.to_owned()).unwrap(), me);
        let armed = state(
            r#"{"by":"@ann:h","at":1,"tools":[{"tool_id":"t1","tool":"simplify"}],"changes":[{"action":"armed","tool":"simplify","actor":"owner"}]}"#,
        );
        assert!(takes(&armed));
        // A republish that changed nothing: not the room's latest event.
        assert!(!takes(&state(r#"{"by":"@ann:h","at":2,"tools":[],"changes":[]}"#)));
        // The migration's republish says what the system turned off: it is.
        assert!(takes(&state(
            r#"{"by":"@ann:h","at":3,"tools":[],"changes":[{"action":"disabled","tool":"translate","target_language":"uk","actor":"system"}]}"#
        )));
        // No list of changes: the snapshot row. Unreadable: «updated».
        assert!(takes(&state(r#"{"by":"@ann:h","at":4,"tools":[]}"#)));
        assert!(takes(&state(r#"{"tools":"not a list"}"#)));
    }

    #[test]
    fn test_rows_and_the_banner_skip_an_unreadable_event() {
        let armed = state(
            r#"{"by":"@ann:h","at":1,"tools":[{"tool_id":"t1","tool":"simplify"}],"changes":[{"action":"armed","tool":"simplify","actor":"owner"}]}"#,
        );
        let redacted = state("{}");
        let row = spiral_tools_state_row(
            Some(armed.clone()),
            AGENT.to_owned(),
            AGENT.to_owned(),
            ME.to_owned(),
        )
        .unwrap();
        assert!(row.is_by_you);
        assert!(matches!(row.lines[..], [SpiralToolsRowLine::TurnedOn { by_you: true, .. }]));
        // A8a, A11.
        let row = spiral_tools_state_row(
            Some(redacted.clone()),
            AGENT.to_owned(),
            AGENT.to_owned(),
            ME.to_owned(),
        )
        .unwrap();
        assert_eq!(row.lines, vec![SpiralToolsRowLine::Updated]);
        let events = [armed, redacted]
            .into_iter()
            .map(|raw| spiral_tools_timeline_event(raw, ME.to_owned()))
            .collect::<Vec<_>>();
        assert!(events.iter().all(|event| event.origin_server_ts() == Some(5)));
        assert!(events[0].is_read() && !events[1].is_read());
        assert_eq!(spiral_tools_newest_server_time(events.clone()), Some(5));
        let items = spiral_tools_banner(events, vec![], 0);
        assert_eq!(items.len(), 1);
    }

    /// RELEASE-1.0.4 «Tools banner: an agent's leave redacted live»: the
    /// timeline drops a redacted event's JSON, the room's state keeps its
    /// membership.
    #[cfg(not(target_family = "wasm"))]
    #[tokio::test]
    async fn test_a_leave_redacted_live_is_read_from_the_rooms_state() {
        use matrix_sdk::test_utils::mocks::MatrixMockServer;
        use matrix_sdk_test::{JoinedRoomBuilder, event_factory::EventFactory};
        use ruma::{event_id, events::room::member::MembershipState, room_id, user_id};

        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let me = client.user_id().unwrap().to_string();
        let room_id = room_id!("!r:localhost");
        let agent = user_id!("@assistant-ann:localhost");
        let f = EventFactory::new().room(room_id).sender(agent);

        let join = f.member(agent).event_id(event_id!("$j")).server_ts(1000).into_raw_sync();
        let leave = f.member(agent).leave().event_id(event_id!("$l")).server_ts(3000);
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room_id)
                    .add_timeline_event(join.clone())
                    .add_timeline_event(leave.into_raw_sync()),
            )
            .await;
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room_id).add_timeline_event(
                    f.redaction(event_id!("$l")).event_id(event_id!("$x")).server_ts(4000),
                ),
            )
            .await;
        let room = Room::new(client.get_room(room_id).unwrap(), None);

        let armed = format!(
            r#"{{"type":"com.spiral.tools","state_key":"{agent}","sender":"{agent}","origin_server_ts":2000,"content":{{"at":2000,"tools":[{{"tool_id":"t1","tool":"summarize"}}]}}}}"#
        );
        let window = |redacted: Arc<SpiralToolsTimelineEvent>, rest: &[String]| {
            let mut events = vec![
                spiral_tools_timeline_event(join.json().get().to_owned(), me.clone()),
                spiral_tools_timeline_event(armed.clone(), me.clone()),
                redacted,
            ];
            events.extend(
                rest.iter().map(|raw| spiral_tools_timeline_event(raw.clone(), me.clone())),
            );
            events
        };

        let redacted = room
            .spiral_tools_redacted_membership("$l".to_owned(), agent.to_string(), 3000)
            .await
            .unwrap();
        assert!(redacted.is_read());
        assert_eq!(redacted.origin_server_ts(), Some(3000));
        assert_eq!(spiral_tools_banner(window(redacted, &[]), vec![], 0), vec![]);

        // The agent comes back: the state has moved on, and the window says
        // what the redacted event was.
        let rejoin = f
            .member(agent)
            .previous(MembershipState::Leave)
            .event_id(event_id!("$r"))
            .server_ts(5000)
            .into_raw_sync();
        server
            .sync_room(&client, JoinedRoomBuilder::new(room_id).add_timeline_event(rejoin.clone()))
            .await;
        let redacted = room
            .spiral_tools_redacted_membership("$l".to_owned(), agent.to_string(), 3000)
            .await
            .unwrap();
        assert!(redacted.is_read());
        let rejoin = rejoin.json().get().to_owned();
        assert_eq!(
            spiral_tools_banner(window(redacted.clone(), std::slice::from_ref(&rejoin)), vec![], 0),
            vec![]
        );
        assert_eq!(
            spiral_tools_seed_rejoins(window(redacted, &[rejoin]), me, None),
            vec!["$j".to_owned(), "$r".to_owned()]
        );
    }

    /// RELEASE-1.0.4 «A transient store error leaves a redacted agent leave
    /// uncounted»: the store read for a redacted membership, as
    /// `Room::spiral_tools_redacted_membership` makes it, answering with
    /// `answers` in turn. Returns the answer and how many reads were made.
    async fn redacted_leave_read_with(
        answers: Vec<Result<Option<String>, &'static str>>,
    ) -> (Result<Arc<SpiralToolsTimelineEvent>, SpiralToolsRedactedMembershipError>, usize) {
        let answers = std::cell::RefCell::new(answers.into_iter());
        let reads = std::cell::Cell::new(0);
        let answer = redacted_membership_with(
            || {
                reads.set(reads.get() + 1);
                let answer = answers.borrow_mut().next().expect("no more reads than answers");
                async move { answer }
            },
            "$l",
            AGENT,
            9,
            ME,
        )
        .await;
        (answer, reads.get())
    }

    fn redacted_leave_state() -> Option<String> {
        Some(format!(
            r#"{{"type":"m.room.member","state_key":"{AGENT}","sender":"{AGENT}","event_id":"$l","origin_server_ts":9,"content":{{"membership":"leave"}},"unsigned":{{"redacted_because":{{}}}}}}"#
        ))
    }

    /// The banner of a window where the agent armed a tool and `redacted`
    /// came after.
    fn banner_after_armed(redacted: Arc<SpiralToolsTimelineEvent>) -> Vec<String> {
        let armed = spiral_tools_timeline_event(
            state(r#"{"by":"@ann:h","at":1,"tools":[{"tool_id":"t1","tool":"simplify"}]}"#),
            ME.to_owned(),
        );
        spiral_tools_banner(vec![armed, redacted], vec![], 0)
            .into_iter()
            .map(|item| item.id)
            .collect()
    }

    /// Two failed reads in a row are the error, never an unsettled
    /// membership the apps would keep as read.
    #[tokio::test]
    async fn test_two_failed_member_state_reads_are_an_error_not_an_unsettled_membership() {
        let (answer, reads) =
            redacted_leave_read_with(vec![Err("store busy"), Err("store gone")]).await;
        assert_eq!(reads, 2);
        assert_eq!(
            answer.err(),
            Some(SpiralToolsRedactedMembershipError::StoreUnavailable {
                reason: "store gone".to_owned()
            })
        );
    }

    /// A failed read is read once more, and the leave it then finds counts.
    #[tokio::test]
    async fn test_a_failed_member_state_read_is_read_once_more() {
        let (answer, reads) =
            redacted_leave_read_with(vec![Err("store busy"), Ok(redacted_leave_state())]).await;
        assert_eq!(reads, 2);
        let redacted = answer.unwrap();
        assert!(redacted.is_read());
        assert_eq!(redacted.origin_server_ts(), Some(9));
        assert_eq!(banner_after_armed(redacted), Vec::<String>::new());
    }

    /// A read that answers is made once, a missing state included: that is
    /// an answer, not a failure.
    #[tokio::test]
    async fn test_a_member_state_read_that_answers_is_made_once() {
        let (answer, reads) = redacted_leave_read_with(vec![Ok(redacted_leave_state())]).await;
        assert_eq!(reads, 1);
        assert_eq!(banner_after_armed(answer.unwrap()), Vec::<String>::new());

        let (answer, reads) = redacted_leave_read_with(vec![Ok(None)]).await;
        assert_eq!(reads, 1);
        assert_eq!(banner_after_armed(answer.unwrap()), vec![format!("{AGENT}#t1")]);
    }

    /// The golden vectors with a membership the timeline redacted live
    /// (`{"redacted": {"event_id", "user", "ts"}}`, read with the vector's
    /// `memberState[user]`) run through the bindings as the apps call them.
    #[test]
    fn test_the_redacted_membership_vectors_run_through_the_bindings() {
        use serde_json::Value;

        const VECTORS: &str = include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../crates/spiral-platform/tests/vectors/room-tools.json"
        ));
        let text = |value: &Value, field: &str| value[field].as_str().unwrap().to_owned();
        let texts = |value: &Value| -> Vec<String> {
            value.as_array().unwrap().iter().map(|text| text.as_str().unwrap().to_owned()).collect()
        };

        let vectors: Vec<Value> = serde_json::from_str(VECTORS).unwrap();
        let mut ran = Vec::new();
        for vector in &vectors {
            let events = vector["events"].as_array();
            if !events
                .is_some_and(|events| events.iter().any(|event| event.get("redacted").is_some()))
            {
                continue;
            }
            let id = text(vector, "id");
            let me = text(vector, "me");
            let window: Vec<_> = events
                .unwrap()
                .iter()
                .map(|event| match event.get("redacted") {
                    Some(redacted) => {
                        let user = text(redacted, "user");
                        let member_state = vector["memberState"]
                            .get(&user)
                            .filter(|state| !state.is_null())
                            .map(Value::to_string);
                        spiral_tools_redacted_membership_event(
                            text(redacted, "event_id"),
                            user,
                            redacted["ts"].as_i64().unwrap(),
                            member_state,
                            me.clone(),
                        )
                    }
                    None => spiral_tools_timeline_event(event.to_string(), me.clone()),
                })
                .collect();
            match vector["area"].as_str().unwrap() {
                "banner" => {
                    let seed = vector["seed"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|agent| SpiralToolsSeedAgent {
                            agent_user_id: text(agent, "agent"),
                            owner_user_id: text(agent, "owner"),
                            tools: agent["tools"]
                                .as_array()
                                .unwrap()
                                .iter()
                                .map(|tool| SpiralPublicTool {
                                    tool_id: tool["id"].as_str().map(str::to_owned),
                                    kind: text(tool, "kind"),
                                    trigger: "on_message".to_owned(),
                                    target_language: tool["language"].as_str().map(str::to_owned),
                                })
                                .collect(),
                        })
                        .collect();
                    let items =
                        spiral_tools_banner(window, seed, vector["seedAt"].as_i64().unwrap());
                    let ids: Vec<_> = items.iter().map(|item| item.id.clone()).collect();
                    assert_eq!(ids, texts(&vector["items"]), "{id}");
                    if let Some(languages) = vector.get("languages") {
                        let got: Vec<_> =
                            items.iter().map(|item| item.tool.target_language.clone()).collect();
                        assert_eq!(serde_json::json!(got), *languages, "{id}");
                    }
                }
                "seedRejoin" => {
                    let joins = spiral_tools_seed_rejoins(window, me, vector["notBefore"].as_i64());
                    assert_eq!(joins, texts(&vector["joins"]), "{id}");
                }
                area => panic!("{id}: no binding runs the area {area}"),
            }
            ran.push(id);
        }
        // A tripwire: a new redacted vector is added to this list on purpose.
        let expected: Vec<_> = (23..=38)
            .map(|n| format!("banner-{n}"))
            .chain((12..=15).map(|n| format!("seedRejoin-{n}")))
            .collect();
        assert_eq!(ran, expected);
    }

    /// The constructor never fails: a member state it can't read, or a
    /// member that isn't a user id, leaves the event an unsettled redacted
    /// membership, which the banner doesn't count.
    #[test]
    fn test_a_redacted_membership_never_fails_on_bad_input() {
        let armed = spiral_tools_timeline_event(
            state(r#"{"by":"@ann:h","at":1,"tools":[{"tool_id":"t1","tool":"simplify"}]}"#),
            ME.to_owned(),
        );
        let leave = format!(
            r#"{{"type":"m.room.member","state_key":"{AGENT}","sender":"{AGENT}","event_id":"$l","origin_server_ts":9,"content":{{"membership":"leave"}}}}"#
        );
        let banner = |user: &str, member_state: Option<&str>| {
            let redacted = spiral_tools_redacted_membership_event(
                "$l".to_owned(),
                user.to_owned(),
                9,
                member_state.map(str::to_owned),
                ME.to_owned(),
            );
            assert!(redacted.is_read());
            assert_eq!(redacted.origin_server_ts(), Some(9));
            spiral_tools_banner(vec![armed.clone(), redacted], vec![], 0)
                .into_iter()
                .map(|item| item.id)
                .collect::<Vec<_>>()
        };
        let kept = vec![format!("{AGENT}#t1")];

        // Settled: the leave takes the agent's tools out.
        assert_eq!(banner(AGENT, Some(&leave)), Vec::<String>::new());
        // Unsettled: the banner leaves the redacted entry out.
        assert_eq!(banner(AGENT, Some("not json")), kept);
        assert_eq!(banner(AGENT, Some("[]")), kept);
        assert_eq!(banner("not a user id", Some(&leave)), kept);
        assert_eq!(banner("not a user id", None), kept);
    }

    #[test]
    fn test_writes_and_forms_through_the_bindings() {
        assert_eq!(
            spiral_tool_write_result(
                409,
                r#"{"type":"/errors/tool-duplicate"}"#.to_owned(),
                Some(SpiralToolKind::Translate)
            ),
            SpiralToolWriteResult::Failed { error: SpiralToolWriteError::Duplicate }
        );
        // A3: the type alone isn't enough.
        assert_eq!(
            spiral_tool_write_error(422, Some("/errors/tool-duplicate".to_owned()), None),
            SpiralToolWriteError::Unknown
        );
        let mut form = spiral_tool_form_new(SpiralToolKind::Rephrase);
        assert!(!spiral_tool_form_can_submit(form.clone(), false));
        form.instruction = " 👍🏽👍🏽 ".to_owned();
        assert!(spiral_tool_form_can_submit(form.clone(), false));
        assert_eq!(
            spiral_tool_form_params(form),
            SpiralToolParams::Rephrase { instruction: "👍🏽👍🏽".to_owned() }
        );
        assert_eq!(spiral_tool_form_offered_scopes(SpiralToolFormScope::Anyone).len(), 4);
        assert!(spiral_tool_form_scope_needs_members(SpiralToolFormScope::EveryoneExcept));
        assert!(!spiral_tool_form_scope_needs_members(SpiralToolFormScope::OwnerOnly));
    }

    #[test]
    fn test_a_flat_tag_reads_with_the_module_rule() {
        let member = || vec!["@a:s".to_owned()];
        // Android's ask: a member-less tag with members is never unknown.
        assert_eq!(spiral_tool_scope("anyone".to_owned(), member()), SpiralAudienceScope::Anyone);
        assert_eq!(
            spiral_tool_scope("owner_only".to_owned(), member()),
            SpiralAudienceScope::OwnerOnly
        );
        assert_eq!(
            spiral_tool_scope("specific_senders".to_owned(), member()),
            SpiralAudienceScope::SpecificSenders { members: member() }
        );
        assert_eq!(
            spiral_tool_scope("team".to_owned(), member()),
            SpiralAudienceScope::Unknown { tag: "team".to_owned(), members: member() }
        );
    }

    #[test]
    fn test_a_call_translation_store_recovers_from_a_duplicate() {
        let write = SpiralCallTranslationWrite::new(SpiralCallTranslationTool {
            is_enabled: true,
            language: "uk".to_owned(),
            translates_if_nobody_does: true,
            tool_id: None,
            // No pick: the room's first own agent, with no tool and no
            // listening language yet, is the one armed.
            agent_id: None,
            is_editable: true,
        });
        assert_eq!(write.start(), SpiralCallTranslationStep::ReadRoom);
        let body = r#"{"room_id":"!r:h","agents":[{"agent_id":"a1","matrix_user_id":"@assistant-ann:h","display_name":"A","owner_user_id":"@ann:h","is_mine":true,"tools":[]}]}"#;
        let room = spiral_room_tools_parse(body.to_owned()).unwrap();
        let read = spiral_call_translation_read(room.clone(), Some("gone".to_owned()), None);
        assert!(!read.is_enabled);
        assert_eq!(read.agent_id.as_deref(), Some("a1"));
        let step = write.room_read(Some(room), None);
        assert_eq!(
            step,
            SpiralCallTranslationStep::Arm {
                agent_id: "a1".to_owned(),
                language: "uk".to_owned(),
                replaces_tool_id: None
            }
        );
        let step = write
            .armed(SpiralCallTranslationArm::Failed { error: SpiralToolWriteError::Duplicate });
        assert_eq!(step, SpiralCallTranslationStep::ReadRoom);
        assert_eq!(write.room_read(None, None), SpiralCallTranslationStep::Failed);
    }

    #[test]
    fn test_the_kinds_through_the_bindings() {
        assert_eq!(spiral_tool_kinds().len(), 9);
        assert_eq!(spiral_tool_kind_wire(SpiralToolKind::LiveTranslate), "live_translate");
        assert_eq!(
            spiral_tool_kind_from_wire("call_summary".to_owned()),
            Some(SpiralToolKind::CallSummary)
        );
        assert_eq!(spiral_tool_kind_from_wire("hologram".to_owned()), None);
        assert_eq!(spiral_tool_kind_moment(SpiralToolKind::CallRecording), SpiralToolMoment::Calls);
        assert!(spiral_tool_kind_needs_language(SpiralToolKind::Translate));
        assert!(spiral_tool_kind_needs_instruction(SpiralToolKind::Custom));
        assert_eq!(spiral_tool_moment_wire(SpiralToolMoment::Calls), "on_voice_call");
        let label = spiral_tool_public_label("simplify".to_owned(), Some("uk".to_owned()));
        assert_eq!(label.tool_kind, Some(SpiralToolKind::Simplify));
        assert_eq!(label.language, None);
        let label =
            spiral_tool_own_label(SpiralToolParams::Rephrase { instruction: "polite".to_owned() });
        assert_eq!(label.instruction.as_deref(), Some("polite"));
    }

    #[test]
    fn test_a_call_tool_for_some_speakers_only_turns_off() {
        let tool = SpiralRoomTool {
            id: "t1".to_owned(),
            tool_id: Some("t1".to_owned()),
            tool_kind: "call_summary".to_owned(),
            trigger_kind: "on_voice_call".to_owned(),
            target_language: None,
            params: Some(SpiralToolParams::CallSummary),
            trigger: Some(SpiralTriggerKind::OnVoiceCall {
                speaker_scope: SpiralAudienceScope::OwnerOnly,
            }),
            applies_to_viewer: SpiralToolAppliesToViewer::NotApplicable,
        };
        assert_eq!(spiral_tool_tap(tool.clone(), true, None), SpiralToolTap::NotEditableHereDialog);
        assert!(matches!(
            spiral_own_tool_row(tool, None).subtitle,
            Some(SpiralToolRowSubtitle::RunsNotEditable { .. })
        ));
    }

    #[test]
    fn test_a_call_translation_turn_off_is_read_from_its_raw_answer() {
        let body = r#"{"room_id":"!r:h","agents":[{"agent_id":"a1","matrix_user_id":"@assistant-ann:h","display_name":"A","owner_user_id":"@ann:h","is_mine":true,"tools":[{"id":"t1","tool_kind":"live_translate","trigger_kind":"on_voice_call","target_language":"uk","params":{"kind":"live_translate","language":"uk"},"trigger":{"kind":"on_voice_call","speaker_scope":"anyone"},"applies_to_viewer":"not_applicable"}]}]}"#;
        let off = SpiralCallTranslationTool {
            is_enabled: false,
            language: String::new(),
            translates_if_nobody_does: false,
            tool_id: None,
            agent_id: Some("a1".to_owned()),
            is_editable: true,
        };
        let disable = SpiralCallTranslationStep::Disable {
            agent_id: "a1".to_owned(),
            tool_id: "t1".to_owned(),
        };
        for (status, answer, then) in [
            (404, "", SpiralCallTranslationStep::Failed),
            (
                202,
                r#"{"status":"awaiting_consent","action_log_id":"l"}"#,
                SpiralCallTranslationStep::Failed,
            ),
            (
                200,
                r#"{"status":"applied","action_log_id":"l"}"#,
                SpiralCallTranslationStep::ReadRoom,
            ),
        ] {
            let write = SpiralCallTranslationWrite::new(off.clone());
            assert_eq!(write.start(), SpiralCallTranslationStep::ReadRoom);
            assert_eq!(write.room_read(spiral_room_tools_parse(body.to_owned()), None), disable);
            assert_eq!(write.disabled(status, answer.to_owned()), then, "{status} {answer}");
            if then == SpiralCallTranslationStep::ReadRoom {
                // Off, read again: no own tool is left, so it is stored.
                let empty = r#"{"room_id":"!r:h","agents":[]}"#.to_owned();
                assert_eq!(
                    write.room_read(spiral_room_tools_parse(empty), None),
                    SpiralCallTranslationStep::Store { listen_language: None }
                );
            }
        }
    }
}
