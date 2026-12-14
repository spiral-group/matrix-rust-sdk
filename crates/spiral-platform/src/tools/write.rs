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

//! The writes, `POST …/tools` (arm, edit) and `DELETE …/tools/{tool}` (turn
//! off): the arm's body and how an answer reads (W6 § 5).
//!
//! The HTTP and its retries stay in the apps (A4): an app sends the body,
//! and gives the answer's status and body here after its own retries.

use serde_json::{Map, Value};

use super::{ToolKind, ToolParams, TriggerKind, parse_object, string};

/// The body of `POST /agents/{id}/rooms/{room}/tools`. `replaces_tool_id`
/// makes it an edit, which works at the cap and isn't a duplicate of the tool
/// it replaces; a new tool leaves it out.
pub fn arm_body(
    params: &ToolParams,
    trigger: &TriggerKind,
    replaces_tool_id: Option<&str>,
) -> String {
    let mut body = Map::new();
    body.insert("params".to_owned(), params.to_json());
    body.insert("trigger".to_owned(), trigger.to_json());
    if let Some(id) = replaces_tool_id {
        body.insert("replaces_tool_id".to_owned(), id.into());
    }
    Value::Object(body).to_string()
}

/// Why a write didn't happen, as the person reads it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ToolWriteError {
    /// Five tools of the agent are on in this room. The app doesn't count
    /// them: it arms and shows this.
    CapReached,
    /// The same tool is on already.
    Duplicate,
    /// The edited tool was turned off elsewhere: the form closes and the list
    /// is read again.
    ReplacedGone,
    /// The kind needs the person's AI consent, which they haven't given:
    /// nothing changed, an edited tool stays as it was.
    AiConsentRequired,
    /// The tool would never fire in this room.
    DoesNotFireHere,
    /// What [`ToolWriteError::DoesNotFireHere`] can only mean for a call's
    /// summary or recording: those fire in every room for an agent that joins
    /// calls.
    AgentDoesNotJoinCalls,
    /// `403`.
    Forbidden,
    /// `5xx`.
    Server,
    /// Anything else: `400`, `401` after the app's retry, `404`, `415`, a
    /// `409` or `422` of another type, no answer, a body that can't be read.
    Unknown,
}

impl ToolWriteError {
    /// The error of an answer that wasn't a success (A3). A refusal is its
    /// problem `type` and its status together, never its prose and never the
    /// type alone: cap, duplicate, gone and consent are `409`s,
    /// does-not-fire-here a `422`.
    ///
    /// `status` is `0` when no answer came; `kind` is the tool the write was
    /// about, `None` for a kind newer than this build.
    pub fn of(status: u16, problem_type: Option<&str>, kind: Option<ToolKind>) -> Self {
        match (status, problem_type) {
            (409, Some("/errors/tool-cap-reached")) => Self::CapReached,
            (409, Some("/errors/tool-duplicate")) => Self::Duplicate,
            (409, Some("/errors/tool-replaced-gone")) => Self::ReplacedGone,
            (409, Some("/errors/ai-consent-required")) => Self::AiConsentRequired,
            (422, Some("/errors/tool-does-not-fire-here")) => match kind {
                Some(ToolKind::CallSummary | ToolKind::CallRecording) => {
                    Self::AgentDoesNotJoinCalls
                }
                _ => Self::DoesNotFireHere,
            },
            (403, _) => Self::Forbidden,
            (500.., _) => Self::Server,
            _ => Self::Unknown,
        }
    }

    /// Whether the form closes on it.
    pub fn closes_form(self) -> bool {
        self == Self::ReplacedGone
    }
}

/// What a write that went through did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ToolWriteStatus {
    /// The gate did it.
    Applied,
    /// The gate asked the owner first; a success for the app.
    AwaitingConsent,
    /// A word newer than this build; a success too.
    Other(String),
}

/// A write's answer as the app reads it: `status` is the HTTP status, `0`
/// when none came; `body` is what came with it. A `200` or `202` whose body
/// isn't `{status, action_log_id}` is [`ToolWriteError::Unknown`].
pub fn write_result(
    status: u16,
    body: &str,
    kind: Option<ToolKind>,
) -> Result<ToolWriteStatus, ToolWriteError> {
    let object = parse_object(body);
    if matches!(status, 200 | 202) {
        let object = object.ok_or(ToolWriteError::Unknown)?;
        string(&object, "action_log_id").ok_or(ToolWriteError::Unknown)?;
        return Ok(match string(&object, "status").ok_or(ToolWriteError::Unknown)? {
            "applied" => ToolWriteStatus::Applied,
            "awaiting_consent" => ToolWriteStatus::AwaitingConsent,
            other => ToolWriteStatus::Other(other.to_owned()),
        });
    }
    let problem_type = object.as_ref().and_then(|object| string(object, "type"));
    Err(ToolWriteError::of(status, problem_type, kind))
}
