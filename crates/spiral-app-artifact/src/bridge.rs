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

//! A post's bridge request, read and checked, and the reply it gets.
//!
//! A mounted post asks its host for something by a method (a capability's
//! wire name) and arguments, JSON text the post's own frame wrote: hostile.
//! [`bridge_request`] reads one into what the host should do, or the reply
//! that refuses it, so both apps refuse the same requests in the same words.
//! The answering itself (members, the state, the haptic, the viewer) stays
//! each app's.
//!
//! A reply is the envelope the shell reads: `{"ok":true,"data":…}` or
//! `{"ok":false,"code":…,"message":…}`. It carries no request id: each app's
//! relay pairs a reply with its request outside it.

use spiral_json::{Json, Numbers, Style};

use crate::Capability;

/// The most a request's arguments may weigh, in UTF-8 bytes of their JSON
/// text alone: 64 KiB, the shell's own bound. One more is refused before
/// anything else is looked at.
pub const MAX_BRIDGE_REQUEST_BYTES: usize = 64 * 1024;

/// The most the state a post keeps on this phone may weigh, in bytes of its
/// JSON as a state is measured (compact, keys sorted, every number a double,
/// `/` written `\/`): 8 KiB. A sealed move, not the post's data.
pub const MAX_PRIVATE_STATE_BYTES: usize = 8 * 1024;

/// The most of a refused method's name a reply repeats, in bytes: the frame
/// chooses the name.
pub const MAX_ECHOED_METHOD_BYTES: usize = 64;

/// What a post's request asks the host to do, once its method is granted
/// and its arguments are of the method's shape.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BridgeRequest {
    /// `app.context.read`.
    AppContext,
    /// `members.basic.read`.
    Members,
    /// `state.shared.read`.
    SharedRead,
    /// `state.shared.write`: an operation for the shared crate's
    /// `prepare_write`, and the summary that goes with it.
    SharedWrite {
        /// The `op` object, written compact with keys sorted and every
        /// number as a double writes it (`1.0` is `1`). Not bounded here:
        /// `prepare_write` refuses an action past its own limit.
        op_json: String,
        /// The `summary` object, written the same way; `None` when there is
        /// none or it is not an object.
        summary_json: Option<String>,
    },
    /// `state.private.read`.
    PrivateRead,
    /// `state.private.write`: the state to keep, replacing what was kept.
    PrivateWrite {
        /// The `state` object as measured: what is kept and read back.
        state_json: String,
    },
    /// `time.read`: answered by [`time_reply`].
    Time,
    /// `ui.haptic`, within the host's own bucket.
    Haptic {
        /// How strong.
        strength: HapticStrength,
    },
    /// `ui.expand`, if a touch backs it.
    Expand,
    /// Refused: the reply to send back, as it is.
    Refused {
        /// A failure envelope.
        reply_json: String,
    },
}

/// How a haptic feels. An unknown name is [`HapticStrength::Light`]: a post
/// from a newer runtime still feels alive.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HapticStrength {
    /// `light`, and anything unknown.
    Light,
    /// `medium`.
    Medium,
    /// `heavy`.
    Heavy,
    /// `success`.
    Success,
    /// `warning`.
    Warning,
}

impl HapticStrength {
    /// The five, in their wire order.
    pub const ALL: [Self; 5] =
        [Self::Light, Self::Medium, Self::Heavy, Self::Success, Self::Warning];

    /// The wire name.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Light => "light",
            Self::Medium => "medium",
            Self::Heavy => "heavy",
            Self::Success => "success",
            Self::Warning => "warning",
        }
    }

    /// The strength named, byte for byte; anything else is light.
    #[must_use]
    pub fn of(name: Option<&str>) -> Self {
        Self::ALL.into_iter().find(|strength| Some(strength.name()) == name).unwrap_or(Self::Light)
    }
}

/// Why a request failed, as the shell reads it. Any other word the shell
/// takes as [`BridgeCode::Unavailable`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BridgeCode {
    /// A write lost a race: read again and retry.
    Conflict,
    /// The post or its mount is gone.
    Gone,
    /// Well formed and refused: not granted, a wrong shape, a quota.
    Rejected,
    /// Not now: offline, torn down, not read yet.
    Unavailable,
    /// The post holds as many actions as a reader keeps: nothing more can
    /// be written on it.
    Full,
}

impl BridgeCode {
    /// The wire name.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Conflict => "conflict",
            Self::Gone => "gone",
            Self::Rejected => "rejected",
            Self::Unavailable => "unavailable",
            Self::Full => "full",
        }
    }
}

/// The words of a request past [`MAX_BRIDGE_REQUEST_BYTES`].
pub const TOO_LARGE_MESSAGE: &str = "request too large";
/// The words of a write that carries no operation.
pub const NOT_AN_OPERATION_MESSAGE: &str = "not an operation this runtime knows";
/// The words of a reply whose data is not JSON.
pub const NOT_ENCODED_MESSAGE: &str = "could not encode the reply";

/// The words of a private state that is not an object within
/// [`MAX_PRIVATE_STATE_BYTES`].
#[must_use]
pub fn private_state_message() -> String {
    format!("private state is an object of at most {MAX_PRIVATE_STATE_BYTES} bytes")
}

/// Read a post's request for `method` with `args_json`, from a post granted
/// `granted`. In this order, the first that fails refuses it, `rejected`:
///
/// 1. `args_json` past [`MAX_BRIDGE_REQUEST_BYTES`] UTF-8 bytes: «request too
///    large»;
/// 2. `method` not one of `granted`, by its wire name byte for byte (an unknown
///    method too): «not granted: `method`», the name cut to
///    [`MAX_ECHOED_METHOD_BYTES`];
/// 3. the arguments of a method that reads them:
///    - `state.shared.write`: an object whose `op` is an object, else «not an
///      operation this runtime knows»; a `summary` that is not an object is
///      left out;
///    - `state.private.write`: an object whose `state` is an object of at most
///      [`MAX_PRIVATE_STATE_BYTES`] as measured, else «private state is an
///      object of at most 8192 bytes»;
///    - `ui.haptic`: never refused, its strength light unless `strength` is
///      exactly another's name.
///
/// The other methods don't read their arguments: whatever they are, the
/// request is the method's. JSON is read as `spiral-json` reads it: no
/// member named twice, at most 127 levels, finite numbers.
#[must_use]
pub fn bridge_request(method: &str, args_json: &str, granted: &[Capability]) -> BridgeRequest {
    if args_json.len() > MAX_BRIDGE_REQUEST_BYTES {
        return refused(BridgeCode::Rejected, TOO_LARGE_MESSAGE);
    }
    let Some(capability) = Capability::from_name(method).filter(|named| granted.contains(named))
    else {
        return refused(BridgeCode::Rejected, &format!("not granted: {}", cut(method)));
    };
    match capability {
        Capability::AppContextRead => BridgeRequest::AppContext,
        Capability::MembersBasicRead => BridgeRequest::Members,
        Capability::StateSharedRead => BridgeRequest::SharedRead,
        Capability::StatePrivateRead => BridgeRequest::PrivateRead,
        Capability::TimeRead => BridgeRequest::Time,
        Capability::UiExpand => BridgeRequest::Expand,
        Capability::UiHaptic => {
            let args = Json::parse(args_json, Numbers::AsWritten);
            let strength = args
                .as_ref()
                .and_then(Json::as_object)
                .and_then(|members| members.get("strength"))
                .and_then(Json::as_str);
            BridgeRequest::Haptic { strength: HapticStrength::of(strength) }
        }
        Capability::StateSharedWrite => shared_write(args_json),
        Capability::StatePrivateWrite => private_write(args_json),
    }
}

/// The op and the summary are written again, so their text can grow past
/// the arguments' (`1e16` is written in 17 digits); what bounds an action
/// is `prepare_write`'s check of the content it builds, not this one.
fn shared_write(args_json: &str) -> BridgeRequest {
    let args = Json::parse(args_json, Numbers::Doubles);
    let Some(members) = args.as_ref().and_then(Json::as_object) else {
        return refused(BridgeCode::Rejected, NOT_AN_OPERATION_MESSAGE);
    };
    let Some(op) = members.get("op").filter(|op| op.as_object().is_some()) else {
        return refused(BridgeCode::Rejected, NOT_AN_OPERATION_MESSAGE);
    };
    let summary = members.get("summary").filter(|summary| summary.as_object().is_some());
    BridgeRequest::SharedWrite {
        op_json: op.encode(Style::State),
        summary_json: summary.map(|summary| summary.encode(Style::State)),
    }
}

fn private_write(args_json: &str) -> BridgeRequest {
    let args = Json::parse(args_json, Numbers::Doubles);
    let state = args
        .as_ref()
        .and_then(Json::as_object)
        .and_then(|members| members.get("state"))
        .filter(|state| state.as_object().is_some())
        .map(|state| state.encode(Style::State))
        .filter(|state_json| state_json.len() <= MAX_PRIVATE_STATE_BYTES);
    match state {
        Some(state_json) => BridgeRequest::PrivateWrite { state_json },
        None => refused(BridgeCode::Rejected, &private_state_message()),
    }
}

fn refused(code: BridgeCode, message: &str) -> BridgeRequest {
    BridgeRequest::Refused { reply_json: failure_reply(code, message) }
}

/// `text` cut to [`MAX_ECHOED_METHOD_BYTES`], on a character's boundary.
fn cut(text: &str) -> &str {
    let mut end = text.len().min(MAX_ECHOED_METHOD_BYTES);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text.get(..end).unwrap_or_default()
}

fn string(text: &str) -> String {
    Json::String(text.to_owned()).encode(Style::Content)
}

/// The reply to a request that succeeded: `{"ok":true,"data":…}`, `data`
/// the JSON text given exactly, or `null` for none. Data that is not one
/// JSON document as `spiral-json` reads it is never sent: the reply says
/// `unavailable`, «could not encode the reply».
///
/// The reply is JSON text for the shell to parse, never script: the data is
/// spliced in as given, so U+2028, `<` and `</script>` pass through. Hand it
/// over as a string (a message, a reply handler's value), never put it into
/// `evaluateJavascript`, a script element or any HTML.
#[must_use]
pub fn ok_reply(data_json: Option<&str>) -> String {
    match data_json {
        None => r#"{"ok":true,"data":null}"#.to_owned(),
        Some(data) if Json::parse(data, Numbers::AsWritten).is_some() => {
            format!(r#"{{"ok":true,"data":{data}}}"#)
        }
        Some(_) => failure_reply(BridgeCode::Unavailable, NOT_ENCODED_MESSAGE),
    }
}

/// The reply to a request that failed: `{"ok":false,"code":…,"message":…}`,
/// the message written as a JSON string (`/` as `\/`).
#[must_use]
pub fn failure_reply(code: BridgeCode, message: &str) -> String {
    format!(r#"{{"ok":false,"code":{},"message":{}}}"#, string(code.name()), string(message))
}

/// The largest time [`time_reply`] says, in milliseconds since the epoch:
/// 2^53 − 1, the largest integer a page's number holds exactly.
pub const MAX_TIME_MS: i64 = 9_007_199_254_740_991;

/// The reply to `time.read`: `{"ok":true,"data":{"now":…,"floor":…}}`, in
/// milliseconds since the epoch. `now` is the host's wall clock `wall_ms`,
/// never earlier than `floor_ms`, the newest `origin_server_ts` the post has
/// seen, so a phone whose clock is behind can't make a deadline that passed
/// look open. A clock before the epoch is read as 0, and both are held to
/// [`MAX_TIME_MS`], so the page reads each exactly.
#[must_use]
pub fn time_reply(wall_ms: i64, floor_ms: i64) -> String {
    let wall = wall_ms.clamp(0, MAX_TIME_MS);
    let floor = floor_ms.clamp(0, MAX_TIME_MS);
    let now = wall.max(floor);
    format!(r#"{{"ok":true,"data":{{"now":{now},"floor":{floor}}}}}"#)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_is_cut_on_a_character() {
        assert_eq!(cut("ab"), "ab");
        let long = "é".repeat(40);
        assert_eq!(cut(&long).len(), 64);
        let odd = format!("x{}", "é".repeat(40));
        assert_eq!(cut(&odd).len(), 63);
    }

    #[test]
    fn every_strength_reads_back() {
        for strength in HapticStrength::ALL {
            assert_eq!(HapticStrength::of(Some(strength.name())), strength);
        }
        assert_eq!(HapticStrength::of(None), HapticStrength::Light);
    }
}
