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

//! The vectors of the Agents tab.
//!
//! The core holds no values, so the runner keeps them and follows the
//! verdicts, as the app does.

use std::{
    collections::{BTreeMap, HashMap},
    time::Duration,
};

use serde_json::{Value, json};
use spiral_platform::{
    FailureCode,
    agents::{
        AgentsCore, AgentsEffect, AgentsResource, AgentsTicket, Outcome, ReadState, RetryTicket,
    },
    wire::{AgentsChange, SyncChange},
};

use crate::{
    array, check,
    connection::{parse_state, status},
    each, flag, owner, sorted, text,
};

struct Runner {
    core: AgentsCore,
    values: BTreeMap<String, Value>,
    effects: Vec<String>,
    /// The reads and the waits on their way, by resource.
    reads: HashMap<String, AgentsTicket>,
    retries: HashMap<String, RetryTicket>,
}

impl Runner {
    fn new(given: &Value) -> Self {
        let core = match given["retry_ms"].as_array() {
            None => AgentsCore::new(),
            Some(delays) => AgentsCore::with_retry_delays(
                delays
                    .iter()
                    .map(|delay| Duration::from_millis(delay.as_u64().unwrap()))
                    .collect::<Vec<_>>(),
            ),
        };
        Self {
            core,
            values: BTreeMap::new(),
            effects: Vec::new(),
            reads: HashMap::new(),
            retries: HashMap::new(),
        }
    }

    fn take(&mut self, effects: Vec<AgentsEffect>) {
        for effect in effects {
            match effect {
                AgentsEffect::Read { resource, ticket, limit } => {
                    let name = name(&resource);
                    let limit = limit.map(|limit| format!(":{limit}")).unwrap_or_default();
                    self.effects.push(format!("read:{name}{limit}"));
                    self.reads.insert(name, ticket);
                }
                AgentsEffect::Retry { resource, ticket, after } => {
                    let name = name(&resource);
                    self.effects.push(format!("retry:{name}:{}", after.as_millis()));
                    self.retries.insert(name, ticket);
                }
                AgentsEffect::CancelRetry { resource, ticket } => {
                    let name = name(&resource);
                    assert_eq!(self.retries.remove(&name), Some(ticket), "{name}");
                    self.effects.push(format!("cancel_retry:{name}"));
                }
            }
        }
    }

    fn perform(&mut self, op: &Value) -> Vec<AgentsEffect> {
        let core = &mut self.core;
        let resource = op["resource"].as_str();
        match (text(op, "op"), resource) {
            ("show", Some(name)) => core.show(parse(name), owner(op)),
            ("stop", Some(name)) => core.stop_showing(&parse(name), owner(op)),
            ("refresh", Some(name)) => core.refresh(&parse(name)),
            ("reread", Some(name)) => core.reread(&parse(name)),
            ("read_fresh", Some(name)) => core.read_fresh(&parse(name)),
            ("own_write", Some(name)) => {
                let (write, effects) = core.own_write(&parse(name));
                if write {
                    self.values.get_mut(name).unwrap()["v"] = op["v"].clone();
                }
                effects
            }
            ("retry_due", Some(name)) => {
                self.retries.remove(name).map_or_else(Vec::new, |ticket| core.retry_due(ticket))
            }
            ("finish", Some(name)) => self.finish(name, op),
            ("reread_stale_shown", None) => core.reread_stale_shown(),
            ("mark_everything_stale", None) => core.mark_everything_stale(),
            ("apply", None) => core.apply(array(op, "changes").iter().filter_map(change)),
            ("connection", None) => {
                core.set_connection(parse_state(text(op, "state")));
                Vec::new()
            }
            ("own_edit", None) => {
                let agent = text(op, "agent");
                let has_card = self
                    .values
                    .get("spaces")
                    .and_then(|spaces| spaces["agents"].as_array())
                    .is_some_and(|agents| agents.iter().any(|card| card == agent));
                let (edit, effects) = core.own_edit(agent, has_card);
                let mut write = |name: &str| {
                    self.values.get_mut(name).unwrap()["v"] = op["v"].clone();
                };
                if edit.write_agent {
                    write(&format!("agent|{agent}"));
                }
                if edit.write_card {
                    write("spaces");
                }
                effects
            }
            ("consent_written", None) => {
                if !flag(op, "ok") {
                    return core.consent_write_failed();
                }
                core.consent_written();
                self.values.insert("ai_consent".to_owned(), op["value"].clone());
                Vec::new()
            }
            _ => panic!("no such op: {op}"),
        }
    }

    fn finish(&mut self, name: &str, op: &Value) -> Vec<AgentsEffect> {
        let ticket = self.reads.remove(name).unwrap_or_else(|| panic!("{name} is not read"));
        let outcome = match text(op, "result") {
            "ok" => {
                let rows = op["value"]["ids"].as_array().map_or(0, Vec::len);
                Outcome::Read { rows: u32::try_from(rows).unwrap() }
            }
            "partial" => Outcome::PartlyRead,
            "not_found" => Outcome::NotFound,
            code => match code.strip_suffix("+retried") {
                // The app's own requests tried it again already.
                Some(code) => Outcome::FailedAfterRetries(FailureCode::new(code)),
                None => Outcome::Failed(FailureCode::new(code)),
            },
        };
        let needs_action = op.get("needs_action");
        let (verdict, effects) = self.core.finish(ticket, outcome, needs_action.is_some());
        if verdict.write {
            self.values.insert(name.to_owned(), op["value"].clone());
        }
        if verdict.write_needs_action {
            self.values.insert("needs_action".to_owned(), needs_action.unwrap().clone());
        }
        if verdict.gone {
            self.values.remove(name);
        }
        effects
    }

    /// What the runner holds of what `expected` names.
    fn get(&self, key: &str, expected: &Value) -> Value {
        let core = &self.core;
        match key {
            "values" => each(expected, |name, _| json!(self.values.get(name))),
            "failures" => {
                each(expected, |name, _| core.failure(&parse(name)).map(FailureCode::as_str).into())
            }
            "stale" => each(expected, |name, _| core.is_stale(&parse(name)).into()),
            "read_state" => each(expected, |name, _| match core.read_state(&parse(name)) {
                ReadState::Loading => "loading".into(),
                ReadState::Loaded => "loaded".into(),
                ReadState::Failed(_) => "failed".into(),
            }),
            "status" => status(core.status()),
            other => panic!("no such check: {other}"),
        }
    }
}

pub fn run(vector: &Value) -> Result<(), String> {
    let mut runner = Runner::new(&vector["given"]);
    for (index, step) in vector["steps"].as_array().unwrap().iter().enumerate() {
        let effects = runner.perform(&step["do"]);
        runner.take(effects);
        let Some(expect) = step["expect"].as_object() else { continue };
        for (key, expected) in expect {
            let (got, expected) = match key.as_str() {
                "effects" => {
                    let got = std::mem::take(&mut runner.effects).into();
                    (sorted(&got), sorted(expected))
                }
                _ => (runner.get(key, expected), expected.clone()),
            };
            check(&format!("step {index}, {key}"), &got, &expected)?;
        }
    }
    Ok(())
}

pub fn run_kinds(vector: &Value) -> Result<(), String> {
    for case in array(vector, "cases") {
        let mut core = AgentsCore::new();
        for resource in array(vector, "shown") {
            let effects = core.show(parse(resource.as_str().unwrap()), 1);
            let [AgentsEffect::Read { ticket, .. }] = effects[..] else {
                return Err(format!("{resource} was not read"));
            };
            assert!(core.finish(ticket, Outcome::Read { rows: 0 }, false).0.write);
        }
        let effects = core.apply(change(&case["change"]));
        let rereads: Vec<_> = effects
            .iter()
            .map(|effect| match effect {
                AgentsEffect::Read { resource, .. } => name(resource),
                other => panic!("{other:?}"),
            })
            .collect();
        check(&case["change"].to_string(), &sorted(&rereads.into()), &sorted(&case["rereads"]))?;
    }
    Ok(())
}

fn change(wire: &Value) -> Option<AgentsChange> {
    match SyncChange::decode(wire.clone()) {
        Some(SyncChange::Agents(change)) => Some(change),
        _ => None,
    }
}

fn parse(name: &str) -> AgentsResource {
    let owned = str::to_owned;
    match name.split('|').collect::<Vec<_>>()[..] {
        ["spaces"] => AgentsResource::Spaces,
        ["agent", agent] => AgentsResource::Agent(owned(agent)),
        ["activity", agent, filter] => {
            AgentsResource::Activity { agent: owned(agent), filter: owned(filter) }
        }
        ["usage", agent] => AgentsResource::Usage(owned(agent)),
        ["blocks", agent] => AgentsResource::Blocks(owned(agent)),
        ["outreach", agent, status] => AgentsResource::Outreach {
            agent: owned(agent),
            status: (status != "-").then(|| owned(status)),
        },
        ["needs_action"] => AgentsResource::NeedsAction,
        ["hub_activity"] => AgentsResource::HubActivity,
        ["public_profile", user] => AgentsResource::PublicProfile(owned(user)),
        ["room_tools", room] => AgentsResource::RoomTools(owned(room)),
        ["tools_catalog", agent, room] => {
            AgentsResource::ToolsCatalog { agent: owned(agent), room: owned(room) }
        }
        ["ai_consent"] => AgentsResource::AiConsent,
        ["edit_schema", agent] => AgentsResource::EditSchema(owned(agent)),
        ["approval", approval] => AgentsResource::Approval(owned(approval)),
        _ => panic!("no such resource: {name}"),
    }
}

fn name(resource: &AgentsResource) -> String {
    match resource {
        AgentsResource::Spaces => "spaces".to_owned(),
        AgentsResource::Agent(agent) => format!("agent|{agent}"),
        AgentsResource::Activity { agent, filter } => format!("activity|{agent}|{filter}"),
        AgentsResource::Usage(agent) => format!("usage|{agent}"),
        AgentsResource::Blocks(agent) => format!("blocks|{agent}"),
        AgentsResource::Outreach { agent, status } => {
            format!("outreach|{agent}|{}", status.as_deref().unwrap_or("-"))
        }
        AgentsResource::NeedsAction => "needs_action".to_owned(),
        AgentsResource::HubActivity => "hub_activity".to_owned(),
        AgentsResource::PublicProfile(user) => format!("public_profile|{user}"),
        AgentsResource::RoomTools(room) => format!("room_tools|{room}"),
        AgentsResource::ToolsCatalog { agent, room } => format!("tools_catalog|{agent}|{room}"),
        AgentsResource::AiConsent => "ai_consent".to_owned(),
        AgentsResource::EditSchema(agent) => format!("edit_schema|{agent}"),
        AgentsResource::Approval(approval) => format!("approval|{approval}"),
    }
}
