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

//! Runs the room tools' golden vectors (`vectors/room-tools.json`): W6 § 14
//! and the rules of the operator's 2026-12-06 decisions. Each vector says
//! whether each app's behaviour changes when it takes this module.

use serde_json::{Value, json};
use spiral_platform::tools::{
    AppliesToViewer, AudienceScope, ToolKind, ToolParams, TriggerKind,
    banner::{self, SeedAgent},
    call_translation::{
        CallTranslationArm, CallTranslationDisable, CallTranslationStep, CallTranslationTool,
        CallTranslationWrite,
    },
    catalog::{ToolOffer, ToolsCatalog},
    event::{PublicTool, TimelineEntry, ToolLabel, ToolsTimelineEvent},
    form::{FormScope, ToolForm},
    is_local_agent,
    list::{ToolRow, ToolRowSubtitle, ToolTap},
    model::{RoomTool, RoomTools},
    row::{ToolsRow, ToolsRowLine},
    write::{ToolWriteError, ToolWriteStatus, arm_body, write_result},
};

const VECTORS: &str = include_str!("vectors/room-tools.json");

/// Runs one vector; an error says what differed.
type Run = fn(&Value) -> Result<(), String>;

/// The areas, with the number of their vectors.
const AREAS: &[(&str, usize, Run)] = &[
    ("params", 10, run_params),
    ("trigger", 7, run_trigger),
    ("scope", 11, run_scope),
    ("scopeOf", 6, run_scope_of),
    ("applies", 5, run_applies),
    ("offer", 5, run_offer),
    ("catalog", 2, run_catalog),
    ("write", 23, run_write),
    ("armBody", 2, run_arm_body),
    ("roomRead", 5, run_room_read),
    ("canSubmit", 12, run_can_submit),
    ("offeredScopes", 3, run_offered_scopes),
    ("forEdit", 9, run_for_edit),
    ("event", 15, run_event),
    ("banner", 38, run_banner),
    ("seedRejoin", 15, run_seed_rejoin),
    ("newestServerTime", 2, run_newest_server_time),
    ("isLocalAgent", 8, run_is_local_agent),
    ("rows", 21, run_rows),
    ("tap", 15, run_tap),
    ("toolRow", 11, run_tool_row),
    ("callTranslation", 50, run_call_translation),
    ("disableResult", 10, run_disable_result),
];

fn check(what: &str, got: &Value, expected: &Value) -> Result<(), String> {
    if got == expected { Ok(()) } else { Err(format!("{what}: got {got}, expected {expected}")) }
}

fn text<'a>(vector: &'a Value, field: &str) -> &'a str {
    vector[field].as_str().unwrap_or_else(|| panic!("{vector} has no {field}"))
}

fn texts(value: &Value) -> Vec<String> {
    value.as_array().unwrap().iter().map(|text| text.as_str().unwrap().to_owned()).collect()
}

/// An event of a vector: raw JSON text, an object to write as JSON, or none.
fn raw(event: &Value) -> Option<String> {
    match event {
        Value::Null => None,
        Value::String(raw) => Some(raw.clone()),
        object => Some(object.to_string()),
    }
}

fn kind(vector: &Value) -> ToolKind {
    ToolKind::from_wire(text(vector, "kind")).unwrap()
}

fn form_scope(tag: &str) -> FormScope {
    match tag {
        "anyone" => FormScope::Anyone,
        "non_self_non_owner" => FormScope::NonSelfNonOwner,
        "owner_only" => FormScope::OwnerOnly,
        "specific_senders" => FormScope::SpecificSenders,
        "everyone_except" => FormScope::EveryoneExcept,
        other => panic!("no scope {other}"),
    }
}

fn form_scope_tag(scope: FormScope) -> &'static str {
    match scope {
        FormScope::Anyone => "anyone",
        FormScope::NonSelfNonOwner => "non_self_non_owner",
        FormScope::OwnerOnly => "owner_only",
        FormScope::SpecificSenders => "specific_senders",
        FormScope::EveryoneExcept => "everyone_except",
    }
}

fn form(vector: &Value) -> ToolForm {
    let members = match &vector["members"] {
        Value::Number(count) => {
            (0..count.as_u64().unwrap()).map(|index| format!("@m{index}:s")).collect()
        }
        list => texts(list),
    };
    ToolForm {
        kind: kind(vector),
        language: vector["language"].as_str().unwrap_or_default().to_owned(),
        instruction: vector["instruction"].as_str().unwrap_or_default().to_owned(),
        scope: form_scope(text(vector, "scope")),
        members,
    }
}

fn wires(kinds: &[ToolKind]) -> Value {
    kinds.iter().map(|kind| kind.wire()).collect::<Vec<_>>().into()
}

fn run_params(vector: &Value) -> Result<(), String> {
    let mut form = ToolForm::new(kind(vector));
    form.language = text(vector, "language").to_owned();
    form.instruction = text(vector, "instruction").to_owned();
    let params = form.params();
    check("wire", &params.to_json(), &vector["wire"])?;
    check(
        "read back",
        &Value::Bool(ToolParams::from_json(Some(&vector["wire"])) == Some(params)),
        &Value::Bool(true),
    )
}

fn run_trigger(vector: &Value) -> Result<(), String> {
    let mut form = ToolForm::new(kind(vector));
    form.scope = form_scope(text(vector, "scope"));
    form.members = texts(&vector["members"]);
    let trigger = form.trigger();
    check("wire", &trigger.to_json(), &vector["wire"])?;
    check(
        "read back",
        &Value::Bool(TriggerKind::from_json(Some(&vector["wire"])) == Some(trigger)),
        &Value::Bool(true),
    )
}

fn run_scope(vector: &Value) -> Result<(), String> {
    let scope = AudienceScope::from_json(Some(&vector["wire"]));
    let got = json!({ "tag": scope.tag(), "members": scope.members(), "known": scope.is_known() });
    let expected =
        json!({ "tag": vector["tag"], "members": vector["members"], "known": vector["known"] });
    check("scope", &got, &expected)
}

/// The flat tag and members of `/agents/{id}/rooms`, read with
/// [`AudienceScope::of`] (`spiral_tool_scope`).
fn run_scope_of(vector: &Value) -> Result<(), String> {
    let scope = AudienceScope::of(text(vector, "flatTag"), texts(&vector["flatMembers"]));
    let got = json!({ "tag": scope.tag(), "members": scope.members(), "known": scope.is_known() });
    let expected =
        json!({ "tag": vector["tag"], "members": vector["members"], "known": vector["known"] });
    check("scope", &got, &expected)
}

fn run_applies(vector: &Value) -> Result<(), String> {
    let got = match AppliesToViewer::from_wire(vector["wire"].as_str()) {
        AppliesToViewer::Yes => "yes",
        AppliesToViewer::No => "no",
        AppliesToViewer::NotApplicable => "not_applicable",
        AppliesToViewer::Unknown => "unknown",
    };
    check("applies", &got.into(), &vector["applies"])
}

fn run_offer(vector: &Value) -> Result<(), String> {
    let offer = ToolOffer::of(&texts(&vector["available"]));
    let got = json!({
        "text": wires(&offer.text()),
        "calls": wires(&offer.calls()),
        "quick": wires(&offer.quick()),
        "hasMore": offer.has_more_than_quick(),
    });
    let expected = json!({
        "text": vector["text"], "calls": vector["calls"], "quick": vector["quick"], "hasMore": vector["hasMore"]
    });
    check("offer", &got, &expected)
}

fn run_catalog(vector: &Value) -> Result<(), String> {
    let got = ToolsCatalog::parse(&vector["body"].to_string()).map_or(Value::Null, |catalog| {
        let codes = |languages: &[spiral_platform::tools::catalog::CatalogLanguage]| {
            languages.iter().map(|language| language.code.clone()).collect::<Vec<_>>()
        };
        json!({
            "available": catalog.available_tool_kinds,
            "text": codes(&catalog.text_languages),
            "voice": codes(&catalog.voice_languages),
            "consent": ToolKind::ALL.into_iter().filter(|kind| catalog.needs_ai_consent(*kind)).map(ToolKind::wire).collect::<Vec<_>>(),
            "offer": wires(&catalog.offer().kinds),
        })
    });
    check("catalog", &got, &vector["expect"])
}

fn error_text(error: ToolWriteError) -> &'static str {
    match error {
        ToolWriteError::CapReached => "screen_arm_tool_error_cap_reached",
        ToolWriteError::Duplicate => "screen_arm_tool_error_duplicate",
        ToolWriteError::ReplacedGone => "screen_arm_tool_error_replaced_gone",
        ToolWriteError::AiConsentRequired => "ai_consent_required",
        ToolWriteError::DoesNotFireHere => "screen_arm_tool_error_does_not_fire_here",
        ToolWriteError::AgentDoesNotJoinCalls => "screen_arm_tool_error_agent_does_not_join_calls",
        ToolWriteError::Forbidden => "screen_arm_tool_error_forbidden",
        ToolWriteError::Server => "screen_arm_tool_error_server",
        ToolWriteError::Unknown => "error_unknown",
    }
}

fn run_write(vector: &Value) -> Result<(), String> {
    let status = u16::try_from(vector["status"].as_u64().unwrap()).unwrap();
    let body = raw(&vector["body"]).unwrap_or_default();
    let got = match write_result(status, &body, ToolKind::from_wire(text(vector, "kind"))) {
        Ok(ToolWriteStatus::Applied) => json!({ "status": "applied" }),
        Ok(ToolWriteStatus::AwaitingConsent) => json!({ "status": "awaiting_consent" }),
        Ok(ToolWriteStatus::Other(other)) => json!({ "status": other }),
        Err(error) => json!({ "error": error_text(error), "closes": error.closes_form() }),
    };
    check("result", &got, &vector["expect"])
}

fn run_arm_body(vector: &Value) -> Result<(), String> {
    let params = ToolParams::from_json(Some(&vector["params"])).unwrap();
    let trigger = TriggerKind::from_json(Some(&vector["trigger"])).unwrap();
    let body: Value =
        serde_json::from_str(&arm_body(&params, &trigger, vector["replaces"].as_str())).unwrap();
    check("body", &body, &vector["body"])
}

fn run_room_read(vector: &Value) -> Result<(), String> {
    let got = RoomTools::parse(&vector["body"].to_string()).map_or(Value::Null, |room| {
        room.agents
            .iter()
            .map(|agent| {
                let rows: Vec<_> = agent
                    .tools
                    .iter()
                    .map(|tool| {
                        json!([tool.row_id, tool.kind, tool.params.is_some(), tool.trigger.is_some(),
                            match tool.applies_to_viewer {
                                AppliesToViewer::Yes => "yes",
                                AppliesToViewer::No => "no",
                                AppliesToViewer::NotApplicable => "not_applicable",
                                AppliesToViewer::Unknown => "unknown",
                            }])
                    })
                    .collect();
                json!({ "agent": agent.agent_id, "mine": agent.is_mine, "owner": agent.owner_user_id, "rows": rows })
            })
            .collect::<Vec<_>>()
            .into()
    });
    check("read", &got, &vector["expect"])?;
    let Some(expected) = vector.get("ids") else { return Ok(()) };
    // Each agent's IDs as the read keeps them: `[agent_id, matrix_user_id,
    // owner_user_id]`, raw, whether they parse as MXIDs or not.
    let ids: Vec<Value> = RoomTools::parse(&vector["body"].to_string())
        .map(|room| room.agents)
        .unwrap_or_default()
        .into_iter()
        .map(|agent| json!([agent.agent_id, agent.matrix_user_id, agent.owner_user_id]))
        .collect();
    check("ids", &ids.into(), expected)
}

fn run_can_submit(vector: &Value) -> Result<(), String> {
    let got = form(vector).can_submit(vector["submitting"].as_bool().unwrap());
    check("ok", &got.into(), &vector["ok"])
}

fn run_offered_scopes(vector: &Value) -> Result<(), String> {
    let offered: Vec<_> = FormScope::offered(form_scope(text(vector, "current")))
        .into_iter()
        .map(form_scope_tag)
        .collect();
    check("offered", &offered.into(), &vector["offered"])
}

fn run_for_edit(vector: &Value) -> Result<(), String> {
    let params = ToolParams::from_json(Some(&vector["params"])).unwrap();
    let trigger = TriggerKind::from_json(Some(&vector["trigger"])).unwrap();
    let got = ToolForm::for_edit(&params, &trigger).map_or(Value::Null, |form| {
        json!({
            "kind": form.kind.wire(),
            "language": form.language,
            "instruction": form.instruction,
            "scope": form_scope_tag(form.scope),
            "members": form.members,
        })
    });
    check("form", &got, &vector["form"])
}

fn public_tool(tool: &PublicTool) -> Value {
    json!([tool.id, tool.kind, tool.trigger, tool.target_language])
}

fn run_event(vector: &Value) -> Result<(), String> {
    let got = match ToolsTimelineEvent::parse(&raw(&vector["event"]).unwrap(), "@me:h") {
        Some(ToolsTimelineEvent::Tools(event)) => json!({
            "agent": event.agent_user_id,
            "by": event.owner_user_id,
            "at": event.at,
            "ts": event.origin_server_ts,
            "tools": event.tools.iter().map(public_tool).collect::<Vec<_>>(),
            "changes": event.changes.map(|changes| changes.len()),
            "fallback": event.is_fallback,
        }),
        Some(ToolsTimelineEvent::Membership(membership)) => {
            json!({ "membership": membership.membership })
        }
        Some(ToolsTimelineEvent::RedactedMembership(_)) | None => Value::Null,
    };
    check("event", &got, &vector["expect"])
}

/// The window's events, each read once, as the apps keep them. An event
/// `{"redacted": {"event_id", "user", "ts"}}` is a membership the timeline
/// redacted live, its JSON gone: it is read with the room's current member
/// state of `user`, the vector's `memberState[user]` (none when missing).
fn timeline(vector: &Value, me: &str) -> Vec<TimelineEntry> {
    vector["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|event| {
            let Some(redacted) = event.get("redacted") else {
                return raw(event).map(|raw| TimelineEntry::parse(&raw, me));
            };
            let user = text(redacted, "user");
            let state = raw(&vector["memberState"][user]);
            Some(TimelineEntry::redacted_membership(
                text(redacted, "event_id"),
                user,
                redacted["ts"].as_i64().unwrap(),
                state.as_deref(),
                me,
            ))
        })
        .collect()
}

fn run_banner(vector: &Value) -> Result<(), String> {
    let me = text(vector, "me");
    let entries = timeline(vector, me);
    let seed: Vec<_> = vector["seed"]
        .as_array()
        .unwrap()
        .iter()
        .map(|agent| SeedAgent {
            agent_user_id: text(agent, "agent").to_owned(),
            owner_user_id: text(agent, "owner").to_owned(),
            tools: agent["tools"]
                .as_array()
                .unwrap()
                .iter()
                .map(|tool| PublicTool {
                    id: tool["id"].as_str().map(str::to_owned),
                    kind: text(tool, "kind").to_owned(),
                    trigger: "on_message".to_owned(),
                    target_language: tool["language"].as_str().map(str::to_owned),
                })
                .collect(),
        })
        .collect();
    let items = banner::items(&entries, &seed, vector["seedAt"].as_i64().unwrap());
    let ids: Vec<_> = items.iter().map(|item| item.id.clone()).collect();
    check("items", &ids.into(), &vector["items"])?;
    if let Some(languages) = vector.get("languages") {
        let got: Vec<_> = items.iter().map(|item| item.tool.target_language.clone()).collect();
        check("languages", &json!(got), languages)?;
    }
    Ok(())
}

fn run_seed_rejoin(vector: &Value) -> Result<(), String> {
    let me = text(vector, "me");
    let entries = timeline(vector, me);
    let joins = banner::seed_rejoins(&entries, me, vector["notBefore"].as_i64());
    check("joins", &joins.into(), &vector["joins"])
}

fn run_newest_server_time(vector: &Value) -> Result<(), String> {
    let entries = timeline(vector, "@me:h");
    check("newest", &json!(banner::newest_server_time(&entries)), &vector["expect"])
}

fn run_is_local_agent(vector: &Value) -> Result<(), String> {
    check("ok", &is_local_agent(text(vector, "user"), text(vector, "me")).into(), &vector["ok"])
}

/// A tool as the vectors name it: `kind`, `kind:language`, `kind|instruction`.
fn label(label: &ToolLabel) -> String {
    let mut name = label.kind.clone();
    if let Some(language) = &label.language {
        name = format!("{name}:{language}");
    }
    if let Some(instruction) = &label.instruction {
        name = format!("{name}|{instruction}");
    }
    name
}

/// A line as W6 § 14 writes it: its string's key and arguments.
fn line(line: &ToolsRowLine, agent: &str) -> Value {
    let (key, by_you, args): (&str, bool, Vec<String>) = match line {
        ToolsRowLine::TurnedOn { by_you, tool } => {
            ("state_event_spiral_tool_on", *by_you, vec![label(tool)])
        }
        ToolsRowLine::TurnedOff { by_you, tool } => {
            ("state_event_spiral_tool_off", *by_you, vec![label(tool)])
        }
        ToolsRowLine::TurnedOffBySystem { tool } => {
            return json!(["state_event_spiral_tool_off_by_system", label(tool), agent]);
        }
        ToolsRowLine::LanguageChanged { by_you, from, to } => {
            ("state_event_spiral_tool_language_changed", *by_you, vec![from.clone(), to.clone()])
        }
        ToolsRowLine::Changed { by_you, tool } => {
            ("state_event_spiral_tool_changed", *by_you, vec![label(tool)])
        }
        ToolsRowLine::Snapshot { tools } if tools.is_empty() => {
            return json!(["state_event_spiral_tools_off", agent]);
        }
        ToolsRowLine::Snapshot { tools } => {
            let names: Vec<_> = tools.iter().map(label).collect();
            return json!(["state_event_spiral_tools_active", agent, names.join(" · ")]);
        }
        ToolsRowLine::Updated => return json!(["state_event_spiral_tools_updated", agent]),
    };
    let mut parts =
        vec![Value::from(if by_you { format!("{key}_by_you") } else { key.to_owned() })];
    if !by_you {
        parts.push(agent.into());
    }
    parts.extend(args.into_iter().map(Value::from));
    parts.into()
}

fn run_rows(vector: &Value) -> Result<(), String> {
    let me = text(vector, "me");
    let sender = text(vector, "sender");
    let event = &vector["event"];
    let raw = raw(event);
    let is_fallback = event.get("type").and_then(Value::as_str) == Some("com.spiral.tools.changed");
    let row = if is_fallback {
        ToolsRow::of_fallback(raw.as_deref(), sender, me)
    } else {
        let state_key =
            vector["stateKey"].as_str().or_else(|| event["state_key"].as_str()).unwrap_or_default();
        ToolsRow::of_state(raw.as_deref(), sender, state_key, me)
    };
    let agent = text(vector, "senderName");
    let lines =
        row.as_ref().map_or(Value::Null, |row| row.lines.iter().map(|l| line(l, agent)).collect());
    check("lines", &lines, &vector["lines"])?;
    if let (Some(row), Some(by_you)) = (&row, vector.get("byYou")) {
        check("byYou", &row.is_by_you.into(), by_you)?;
    }
    Ok(())
}

fn tap_tool(vector: &Value) -> RoomTool {
    let trigger = TriggerKind::from_json(Some(&vector["trigger"]));
    RoomTool {
        row_id: "r".to_owned(),
        id: vector["toolId"].as_str().map(str::to_owned),
        kind: text(vector, "toolKind").to_owned(),
        trigger_kind: trigger
            .as_ref()
            .map_or("on_message", |trigger| trigger.wire_kind())
            .to_owned(),
        target_language: None,
        params: ToolParams::from_json(Some(&vector["params"])),
        trigger,
        applies_to_viewer: AppliesToViewer::Unknown,
    }
}

fn catalog(vector: &Value) -> Option<Vec<String>> {
    vector["catalog"].as_array().map(|_| texts(&vector["catalog"]))
}

fn run_tap(vector: &Value) -> Result<(), String> {
    let available = catalog(vector);
    let got = match ToolTap::of(
        &tap_tool(vector),
        vector["isMine"].as_bool().unwrap(),
        available.as_deref(),
    ) {
        ToolTap::EditForm { .. } => "form",
        ToolTap::CallTranslation => "callTranslation",
        ToolTap::UnavailableDialog => "unavailableDialog",
        ToolTap::NeedsUpdateDialog => "needsUpdateDialog",
        ToolTap::NotEditableHereDialog => "notEditableHereDialog",
        ToolTap::Detail => "detail",
    };
    check("opens", &got.into(), &vector["opens"])
}

fn run_tool_row(vector: &Value) -> Result<(), String> {
    let wire = &vector["tool"];
    let tool = RoomTool {
        row_id: "r".to_owned(),
        id: wire["id"].as_str().map(str::to_owned),
        kind: text(wire, "tool_kind").to_owned(),
        trigger_kind: text(wire, "trigger_kind").to_owned(),
        target_language: wire["target_language"].as_str().map(str::to_owned),
        params: ToolParams::from_json(wire.get("params")),
        trigger: TriggerKind::from_json(wire.get("trigger")),
        applies_to_viewer: AppliesToViewer::Unknown,
    };
    let available = catalog(vector);
    let row = if vector["isMine"].as_bool().unwrap() {
        ToolRow::own(&tool, available.as_deref())
    } else {
        ToolRow::others(&tool)
    };
    let subtitle = row.subtitle.map_or(Value::Null, |subtitle| match subtitle {
        ToolRowSubtitle::Runs { moment, audience } => {
            json!([
                "runs",
                moment.map(|moment| moment.wire()),
                audience.as_ref().map(AudienceScope::tag)
            ])
        }
        ToolRowSubtitle::RunsNotEditable { moment, audience } => {
            json!(["runsNotEditable", moment.map(|moment| moment.wire()), audience.tag()])
        }
        ToolRowSubtitle::NeedsUpdate => json!(["needsUpdate"]),
        ToolRowSubtitle::Unavailable => json!(["unavailable"]),
    });
    check("row", &json!({ "title": label(&row.title), "subtitle": subtitle }), &vector["row"])
}

/// The live translations of an own agent as the room's read has them, one or
/// a list; `scope` is the speakers, everyone when absent.
fn live_translate(armed: &Value) -> Vec<Value> {
    if let Some(several) = armed.as_array() {
        return several.iter().flat_map(live_translate).collect();
    }
    armed
        .as_object()
        .map(|armed| {
            let scope = armed.get("scope").cloned().unwrap_or_else(|| json!("anyone"));
            // `"unreadable": true`: params this build can't read (`null`).
            let params = if armed.get("unreadable").and_then(Value::as_bool).unwrap_or(false) {
                Value::Null
            } else {
                json!({ "kind": "live_translate", "language": armed["language"] })
            };
            json!({
                "id": armed["id"], "tool_kind": "live_translate", "trigger_kind": "on_voice_call",
                "target_language": armed["language"],
                "params": params,
                "trigger": { "kind": "on_voice_call", "speaker_scope": scope },
                "applies_to_viewer": "not_applicable",
            })
        })
        .into_iter()
        .collect()
}

/// The room: another's agent `b1`, then the person's agent `extraOwn` names,
/// with no tool, when it is set (a pick that joined the chat; first of the
/// own agents), then the person's other agent `a2` when `otherOwn` is set
/// (before `a1`, so a fallback to the first own agent finds it; with
/// `"otherOwnLater": true` only in the reads after the first, as when it was
/// armed elsewhere meanwhile; `otherOwnReread`, when set, is what it holds in
/// the reads after the first instead, `null` for nothing, as once it was
/// turned off), then the person's agent `a1` the screen is for.
fn call_room(vector: &Value, armed: &Value, no_own_agent: bool, reread: bool) -> RoomTools {
    let later = vector["otherOwnLater"].as_bool().unwrap_or(false);
    let other_own = match (reread, vector.get("otherOwnReread")) {
        (true, Some(reread)) => reread,
        _ if later && !reread => &Value::Null,
        _ => &vector["otherOwn"],
    };
    let other = json!({
        "agent_id": "b1", "matrix_user_id": "@assistant-bob:h", "display_name": "B", "is_mine": false,
        "tools": [{ "tool_kind": "live_translate", "trigger_kind": "on_voice_call", "target_language": "fr",
            "params": null, "trigger": null, "applies_to_viewer": "not_applicable" }],
    });
    let mut agents = vec![other];
    if let Some(extra) = vector.get("extraOwn") {
        agents.push(json!({
            "agent_id": extra.as_str().unwrap(), "matrix_user_id": "@assistant-ann-9:h", "display_name": "A9",
            "owner_user_id": "@ann:h", "is_mine": true, "tools": [],
        }));
    }
    if !other_own.is_null() {
        agents.push(json!({
            "agent_id": "a2", "matrix_user_id": "@assistant-ann-2:h", "display_name": "A2", "owner_user_id": "@ann:h",
            "is_mine": true, "tools": live_translate(other_own),
        }));
    }
    if !no_own_agent {
        agents.push(json!({
            "agent_id": "a1", "matrix_user_id": "@assistant-ann:h", "display_name": "A", "owner_user_id": "@ann:h",
            "is_mine": true, "tools": live_translate(armed),
        }));
    }
    RoomTools::parse(&json!({ "room_id": "!r:h", "agents": agents }).to_string()).unwrap()
}

/// A turn-off's answer, `{status, body}`, as Rust reads it.
fn disable_answer(answer: &Value) -> CallTranslationDisable {
    let status = u16::try_from(answer["status"].as_u64().expect("a status")).unwrap();
    CallTranslationDisable::of(status, &raw(&answer["body"]).unwrap_or_default())
}

fn run_disable_result(vector: &Value) -> Result<(), String> {
    let got = match disable_answer(vector) {
        CallTranslationDisable::Done => "done",
        CallTranslationDisable::Failed => "failed",
    };
    check("result", &got.into(), &vector["expect"])
}

fn run_call_translation(vector: &Value) -> Result<(), String> {
    let want = &vector["want"];
    let no_own_agent = vector["noOwnAgent"].as_bool().unwrap_or(false);
    // The screen's pick, `pick`: `{"agent": id}` picks that agent (it may
    // have left the chat, or joined it), `{"none": true}` picks none. Without
    // `pick`, the own agent `a1` (iOS opens the screen for one and says
    // which), or none when there is no own agent. `armAgent` is the agent
    // every arm and turn-off is for: `a1` unless said.
    let want_agent = match vector.get("pick") {
        None => (!no_own_agent).then(|| "a1".to_owned()),
        Some(pick) => match (pick.get("agent"), pick.get("none")) {
            (Some(agent), None) => Some(agent.as_str().unwrap().to_owned()),
            (None, Some(Value::Bool(true))) => None,
            _ => panic!("a pick is {{\"agent\": id}} or {{\"none\": true}}: {pick}"),
        },
    };
    let arm_agent = vector.get("armAgent").and_then(Value::as_str).unwrap_or("a1");
    let wanted = CallTranslationTool {
        is_enabled: want["on"].as_bool().unwrap(),
        language: text(want, "language").to_owned(),
        translates_if_nobody_does: want["fallback"].as_bool().unwrap(),
        tool_id: None,
        agent_id: want_agent.clone(),
        is_editable: true,
    };
    let listen = vector["listen"].as_str();
    if let Some(expected) = vector.get("read") {
        // What the screen shows before the store: the room's first read.
        let room = call_room(vector, &vector["armed"], no_own_agent, false);
        let read = CallTranslationTool::read(&room, want_agent.as_deref(), listen);
        let got = json!({
            "on": read.is_enabled, "language": read.language, "fallback": read.translates_if_nobody_does,
            "tool": read.tool_id, "agent": read.agent_id,
        });
        check("read", &got, expected)?;
    }
    let mut reads = vector["reads"].as_array().unwrap().iter();
    let mut arms = vector["arms"].as_array().unwrap().iter().map(|arm| arm.as_str().unwrap());
    // The answer to each turn-off, in order, `{status, body}` as the backend
    // or a proxy sent it, read by `CallTranslationDisable::of`. Without
    // `disables` every turn-off is answered `200 applied`; with it, every
    // answer is used.
    let applied = json!({ "status": 200, "body": { "status": "applied", "action_log_id": "l" } });
    let given: Vec<Value> = match vector.get("disables") {
        None => Vec::new(),
        Some(answers) => answers.as_array().expect("`disables` is an array").clone(),
    };
    let has_disables = vector.get("disables").is_some();
    let mut disables = given.iter();
    let mut calls: Vec<Value> = Vec::new();
    let (mut write, mut step) = CallTranslationWrite::new(wanted);
    let mut first = true;
    let mut last_room: Option<RoomTools> = None;
    let (outcome, device) = loop {
        step = match step {
            CallTranslationStep::ReadRoom => {
                let room = if first {
                    (!vector["firstReadFails"].as_bool().unwrap_or(false))
                        .then(|| call_room(vector, &vector["armed"], no_own_agent, false))
                } else {
                    calls.push(json!(["read"]));
                    // "gone": the agent the store is for is missing from this
                    // read; "fails": the read failed.
                    let read = reads.next().ok_or("a read with no answer left")?;
                    let gone = read == "gone";
                    let armed = if gone { &Value::Null } else { read };
                    (read != "fails").then(|| call_room(vector, armed, no_own_agent || gone, true))
                };
                first = false;
                last_room.clone_from(&room);
                write.room_read(room.as_ref(), listen)
            }
            CallTranslationStep::Arm { agent_id, language, replaces_tool_id } => {
                check("the arm's agent", &agent_id.into(), &arm_agent.into())?;
                calls.push(json!(["arm", language, replaces_tool_id]));
                write.armed(match arms.next().unwrap_or("ok") {
                    "ok" => CallTranslationArm::Armed,
                    "ai_not_allowed" => CallTranslationArm::AiNotAllowed,
                    "duplicate" => CallTranslationArm::Failed(ToolWriteError::Duplicate),
                    "replaced_gone" => CallTranslationArm::Failed(ToolWriteError::ReplacedGone),
                    "cap_reached" => CallTranslationArm::Failed(ToolWriteError::CapReached),
                    other => panic!("no arm answer {other}"),
                })
            }
            CallTranslationStep::Disable { agent_id, tool_id } => {
                // Each turn-off is for the own agent the tool is armed for.
                let owner = last_room.as_ref().and_then(|room| {
                    room.agents.iter().filter(|agent| agent.is_mine).find(|agent| {
                        agent.tools.iter().any(|tool| tool.id.as_deref() == Some(tool_id.as_str()))
                    })
                });
                let owner = owner.map(|agent| agent.agent_id.as_str());
                check("the turn-off's agent", &agent_id.as_str().into(), &owner.into())?;
                calls.push(json!(["disable", tool_id]));
                let answer = if has_disables {
                    disables.next().ok_or("a turn-off with no answer left")?
                } else {
                    &applied
                };
                write.disabled(disable_answer(answer))
            }
            CallTranslationStep::Store { listen_language } => {
                break ("stored", json!(listen_language));
            }
            CallTranslationStep::AiNotAllowed => break ("aiNotAllowed", json!("unchanged")),
            CallTranslationStep::Failed => break ("failed", json!("unchanged")),
        };
    };
    if disables.next().is_some() {
        return Err("turn-off answers left over".to_owned());
    }
    if reads.next().is_some() {
        return Err("reads left over".to_owned());
    }
    check("calls", &calls.into(), &vector["calls"])?;
    check("outcome", &outcome.into(), &vector["outcome"])?;
    check("device", &device, &vector["device"])
}

#[test]
fn test_the_vectors() {
    let vectors: Vec<Value> = serde_json::from_str(VECTORS).expect("the vectors are JSON");
    let mut failures = Vec::new();
    let mut ids = std::collections::HashSet::new();
    for vector in &vectors {
        let id = vector["id"].as_str().expect("every vector has an id");
        assert!(ids.insert(id), "two vectors are {id}");
    }
    for (area, count, run) in AREAS {
        let of_area: Vec<_> = vectors.iter().filter(|vector| vector["area"] == *area).collect();
        assert_eq!(of_area.len(), *count, "the vectors of {area}");
        for vector in of_area {
            for app in ["ios", "android"] {
                assert!(vector[app].is_string(), "{} says nothing of {app}", vector["id"]);
            }
            if let Err(failure) = run(vector) {
                failures.push(format!("{} ({}): {failure}", vector["id"], vector["from"]));
            }
        }
    }
    assert_eq!(vectors.len(), AREAS.iter().map(|(_, count, _)| count).sum::<usize>());
    assert!(failures.is_empty(), "{} failed:\n{}", failures.len(), failures.join("\n"));
}

#[test]
fn test_a_call_translation_answer_out_of_turn_fails() {
    let wanted = CallTranslationTool {
        is_enabled: true,
        language: "uk".to_owned(),
        translates_if_nobody_does: true,
        tool_id: None,
        agent_id: None,
        is_editable: true,
    };
    let (mut write, _) = CallTranslationWrite::new(wanted);
    assert_eq!(write.armed(CallTranslationArm::Armed), CallTranslationStep::Failed);
    assert_eq!(write.disabled(CallTranslationDisable::Done), CallTranslationStep::Failed);
}

#[test]
fn test_a_call_translation_answer_out_of_turn_fails_while_turning_off() {
    let room = |tool: Option<&str>| {
        let tools =
            tool.map_or_else(Vec::new, |id| live_translate(&json!({ "id": id, "language": "en" })));
        let agent = json!({
            "agent_id": "a1", "matrix_user_id": "@assistant-ann:h", "display_name": "A",
            "owner_user_id": "@ann:h", "is_mine": true, "tools": tools,
        });
        RoomTools::parse(&json!({ "room_id": "!r:h", "agents": [agent] }).to_string()).unwrap()
    };
    let off = CallTranslationTool {
        is_enabled: false,
        language: String::new(),
        translates_if_nobody_does: false,
        tool_id: None,
        agent_id: Some("a1".to_owned()),
        is_editable: true,
    };
    let disable = |tool: &str| CallTranslationStep::Disable {
        agent_id: "a1".to_owned(),
        tool_id: tool.to_owned(),
    };
    let checking_off = || {
        let (mut write, _) = CallTranslationWrite::new(off.clone());
        assert_eq!(write.room_read(Some(&room(Some("t1"))), None), disable("t1"));
        assert_eq!(write.disabled(CallTranslationDisable::Done), CallTranslationStep::ReadRoom);
        write
    };

    // While the room is read again: an arm's or a turn-off's answer fails the
    // store, and the read that comes after fails too.
    let mut write = checking_off();
    assert_eq!(write.armed(CallTranslationArm::Armed), CallTranslationStep::Failed);
    assert_eq!(write.room_read(Some(&room(None)), None), CallTranslationStep::Failed);
    let mut write = checking_off();
    assert_eq!(write.disabled(CallTranslationDisable::Done), CallTranslationStep::Failed);
    assert_eq!(write.room_read(Some(&room(None)), None), CallTranslationStep::Failed);

    // While the second pass turns tools off: a read fails the store, and the
    // turn-off's answer that comes after fails too.
    let mut write = checking_off();
    assert_eq!(write.room_read(Some(&room(Some("t2"))), None), disable("t2"));
    assert_eq!(write.room_read(Some(&room(None)), None), CallTranslationStep::Failed);
    assert_eq!(write.disabled(CallTranslationDisable::Done), CallTranslationStep::Failed);
}
