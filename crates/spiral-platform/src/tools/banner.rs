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

//! The banner over the timeline (W6 § 6): one item per tool that is on, from
//! the loaded timeline and a seed, the room's read taken at room open, for
//! agents whose event scrolled out of the window.
//!
//! When to read the seed, its retries, and the debounce stay in the app.

use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
};

use super::{
    event::{
        MembershipEvent, PublicTool, RedactedMembership, TimelineEntry, ToolsEvent,
        ToolsTimelineEvent,
    },
    is_local_agent,
    model::RoomTools,
};

/// An agent of the seed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SeedAgent {
    /// Its MXID.
    pub agent_user_id: String,
    /// Its owner's MXID; empty for a company's agent.
    pub owner_user_id: String,
    /// Its tools, in the read's order.
    pub tools: Vec<PublicTool>,
}

/// The seed of a room's read.
pub fn seed(room_tools: &RoomTools) -> Vec<SeedAgent> {
    room_tools
        .agents
        .iter()
        .map(|agent| SeedAgent {
            agent_user_id: agent.matrix_user_id.clone(),
            owner_user_id: agent.owner_user_id.clone().unwrap_or_default(),
            tools: agent
                .tools
                .iter()
                .map(|tool| PublicTool {
                    id: tool.id.clone(),
                    kind: tool.kind.clone(),
                    trigger: tool.trigger_kind.clone(),
                    target_language: tool.target_language.clone(),
                })
                .collect(),
        })
        .collect()
}

/// One item of the banner.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BannerItem {
    /// `"<agent's MXID>#<tool's id, or its place among the agent's tools>"`.
    pub id: String,
    /// The agent.
    pub agent_user_id: String,
    /// Its owner, from the event's `by` or the seed.
    pub owner_user_id: String,
    /// The tool.
    pub tool: PublicTool,
}

/// The banner's items, the agent changed last first, each agent's tools in
/// their order.
///
/// - The newest event per agent by `at` decides, state and fallback alike; of
///   two with one `at` the first met stays. An empty list is the newest and
///   drops the agent.
/// - The timeline speaks for every agent it has an event of, whatever the
///   seed's time; the seed speaks for the rest.
/// - A kick turns an agent's tools off without an event, so a tools event older
///   (server time) than the agent's latest leave or ban says nothing, and
///   neither does a seed read before it; one stamped in that same millisecond
///   still counts.
/// - An agent whose latest membership in the window is a leave or ban is
///   dropped; of two in one millisecond the later in timeline order wins (A9a).
///   No membership in the window keeps it.
/// - A membership redacted live counts as the membership it was: the room's
///   state says it while it is the member's current one
///   ([`TimelineEntry::redacted_membership`]), and the member's next membership
///   in the window says it after that (its `prev_content`); before a join that
///   doesn't say, it counts as a leave. Any other says nothing.
/// - Agents with the same time go by MXID.
///
/// `entries` are the loaded timeline's events read once each
/// ([`TimelineEntry::parse`]), in its order; `seed_at` is when the seed's read
/// started, in ms of the phone's clock, as iOS does: the one time here that
/// isn't the server's. A phone fast or slow only moves which of a removal and a
/// seed read close to it wins; the re-read on a re-join ([`seed_rejoins`]) puts
/// the seed right again.
pub fn items<'a, I>(entries: I, seed: &[SeedAgent], seed_at: i64) -> Vec<BannerItem>
where
    I: IntoIterator<Item = &'a TimelineEntry>,
    I::IntoIter: Clone + DoubleEndedIterator,
{
    let events = entries.into_iter().filter_map(|entry| entry.event.as_ref());
    let memberships = memberships(events.clone());
    let mut removed_at: HashMap<&str, i64> = HashMap::new();
    for membership in memberships.iter().filter(|membership| membership.is_removal()) {
        let time = removed_at.entry(&membership.user_id).or_insert(membership.origin_server_ts);
        *time = (*time).max(membership.origin_server_ts);
    }
    let predates_removal =
        |agent: &str, time: i64| removed_at.get(agent).is_some_and(|removed| time < *removed);

    let mut latest: HashMap<&str, (&str, i64, &[PublicTool])> = HashMap::new();
    for event in events.clone() {
        let ToolsTimelineEvent::Tools(ToolsEvent {
            agent_user_id,
            owner_user_id,
            at,
            origin_server_ts,
            tools,
            ..
        }) = event
        else {
            continue;
        };
        if predates_removal(agent_user_id, *origin_server_ts) {
            continue;
        }
        if latest.get(agent_user_id.as_str()).is_none_or(|(_, existing, _)| *existing < *at) {
            latest.insert(agent_user_id, (owner_user_id, *at, tools));
        }
    }
    for agent in seed {
        let id = agent.agent_user_id.as_str();
        if !latest.contains_key(id) && !predates_removal(id, seed_at) {
            latest.insert(id, (&agent.owner_user_id, seed_at, &agent.tools));
        }
    }

    let departed = departed(memberships.iter().map(Cow::as_ref));
    let mut agents: Vec<_> = latest
        .into_iter()
        .filter(|(agent, _)| !departed.contains(agent))
        .map(|(agent, (owner, at, tools))| (agent, owner, at, tools))
        .collect();
    // Each agent once, so the order is total.
    agents.sort_by(|a, b| b.2.cmp(&a.2).then_with(|| a.0.cmp(b.0)));
    agents
        .into_iter()
        .flat_map(|(agent, owner, _, tools)| {
            tools.iter().enumerate().map(move |(index, tool)| BannerItem {
                id: format!("{agent}#{}", tool.id.clone().unwrap_or_else(|| index.to_string())),
                agent_user_id: agent.to_owned(),
                owner_user_id: owner.to_owned(),
                tool: tool.clone(),
            })
        })
        .collect()
}

/// The window's memberships in timeline order, each redacted one the room's
/// state couldn't tell read from the member's next membership in the window
/// alone, as it was settled:
///
/// - when that one says what came before it (its `prev_content`), the redacted
///   one is that;
/// - when it is a `join` that doesn't say (the room's state keeps a redacted
///   copy, and a redaction drops `unsigned`), the redacted one is a leave:
///   before a join it was either the removal, so the join is a re-join, or a
///   name or avatar change;
/// - otherwise it is left out.
///
/// A redacted one settled this way says nothing of what came before it, so it
/// speaks for the redacted one before it only as its own membership: before
/// one settled as a leave, the earlier is left out, so of a run before a
/// silent join only the last counts and the removal's clock is at the latest;
/// before one settled as a join (from its next's `prev_content`), the earlier
/// counts as a leave, and both count.
///
/// The cost is accepted: a redacted name or avatar change just before a
/// redacted current join reads as a removal, so tools armed before it stay
/// out of the banner, live as they are, until the seed read again for that
/// join ([`seed_rejoins`] asks for it) speaks. A tool kept out is safer than
/// one shown after its agent left.
fn memberships<'a>(
    events: impl DoubleEndedIterator<Item = &'a ToolsTimelineEvent>,
) -> Vec<Cow<'a, MembershipEvent>> {
    /// The member's next membership, as far as it is known.
    #[derive(Clone, Copy)]
    struct Next<'a> {
        membership: Option<&'a str>,
        previous: Option<&'a str>,
    }

    // Read backwards: what each member's next membership says.
    let mut next: HashMap<&str, Next<'_>> = HashMap::new();
    let mut memberships = Vec::new();
    for event in events.rev() {
        match event {
            ToolsTimelineEvent::Membership(membership) => {
                next.insert(
                    &membership.user_id,
                    Next {
                        membership: Some(&membership.membership),
                        previous: membership.previous_membership.as_deref(),
                    },
                );
                memberships.push(Cow::Borrowed(membership));
            }
            ToolsTimelineEvent::RedactedMembership(RedactedMembership {
                user_id,
                event_id,
                origin_server_ts,
            }) => {
                let was = match next.get(user_id.as_str()) {
                    Some(Next { previous: Some(previous), .. }) => Some(*previous),
                    Some(Next { membership: Some("join"), previous: None }) => Some("leave"),
                    _ => None,
                };
                next.insert(user_id, Next { membership: was, previous: None });
                if let Some(was) = was {
                    memberships.push(Cow::Owned(MembershipEvent {
                        user_id: user_id.clone(),
                        membership: was.to_owned(),
                        origin_server_ts: *origin_server_ts,
                        event_id: Some(event_id.clone()),
                        previous_membership: None,
                    }));
                }
            }
            ToolsTimelineEvent::Tools(_) => {}
        }
    }
    memberships.reverse();
    memberships
}

/// Whose latest membership is a leave or ban; latest by server time, and of
/// two in one millisecond the later in timeline order (A9a).
fn departed<'a>(memberships: impl Iterator<Item = &'a MembershipEvent>) -> HashSet<&'a str> {
    let mut latest: HashMap<&str, &MembershipEvent> = HashMap::new();
    for membership in memberships {
        match latest.get(membership.user_id.as_str()) {
            Some(existing) if existing.origin_server_ts > membership.origin_server_ts => {}
            _ => {
                latest.insert(&membership.user_id, membership);
            }
        }
    }
    latest
        .into_iter()
        .filter(|(_, membership)| membership.is_removal())
        .map(|(user, _)| user)
        .collect()
}

/// The local agents' joins in the window the seed must be read again for
/// (A9b, as iOS), by event id, in timeline order: a kick and re-add publish
/// nothing, so a seed read before the re-join may still list the tools the
/// kick turned off.
///
/// The app remembers which joins a read covered and asks again only for the
/// rest; nothing here compares the phone's clock with the server's. Only a
/// real (re-)join counts: a `join` whose membership before (its
/// `prev_content`, else the agent's earlier event in the window) wasn't
/// `join`; a name or avatar change is a join after a join. A join the server
/// stamped before `not_before`, the server's time of the newest event in the
/// window when the first seed's read **started** ([`newest_server_time`]), is
/// history paginated in, not news. Take it at the start, not when the read
/// lands: a kick and re-add arriving while the read is out would fall before
/// a later floor and never be read again. A join without an event id can't be
/// remembered and is left out.
///
/// `entries` are the loaded timeline's events read once each
/// ([`TimelineEntry::parse`]) for `own_user_id`, in its order. A membership
/// redacted live counts as the one it was, as in [`items`]: a re-join
/// redacted live is still a re-join.
pub fn seed_rejoins<'a>(
    entries: impl IntoIterator<Item = &'a TimelineEntry, IntoIter: DoubleEndedIterator>,
    own_user_id: &str,
    not_before: Option<i64>,
) -> Vec<String> {
    let memberships = memberships(entries.into_iter().filter_map(|entry| entry.event.as_ref()));
    let mut previous: HashMap<&str, &str> = HashMap::new();
    let mut joins: Vec<String> = Vec::new();
    for membership in &memberships {
        let before = membership
            .previous_membership
            .as_deref()
            .or_else(|| previous.get(membership.user_id.as_str()).copied());
        let is_rejoin = membership.membership == "join" && before != Some("join");
        previous.insert(&membership.user_id, &membership.membership);
        let is_news = not_before.is_none_or(|floor| membership.origin_server_ts >= floor);
        if let Some(event_id) = &membership.event_id
            && is_rejoin
            && is_news
            && is_local_agent(&membership.user_id, own_user_id)
            && !joins.contains(event_id)
        {
            joins.push(event_id.clone());
        }
    }
    joins
}

/// The server's time (ms) of the newest event in the window: the floor of
/// [`seed_rejoins`]. `None` for a window without a timed event.
pub fn newest_server_time<'a>(entries: impl IntoIterator<Item = &'a TimelineEntry>) -> Option<i64> {
    entries.into_iter().filter_map(|entry| entry.origin_server_ts).max()
}
