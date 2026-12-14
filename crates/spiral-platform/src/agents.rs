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

//! The Agents tab's merge rules: which resource is read again, when, and
//! whether an answer may be written.
//!
//! A change names what to read again. What is shown is read once, coalesced;
//! what is not is read when it shows. The values stay with the app: each
//! answer gets a [`Verdict`], and the app writes what it says.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    time::Duration,
};

use crate::{
    connection::{ConnectionState, SyncStatus},
    error::FailureCode,
    wire::AgentsChange,
};

/// The most rows one read asks for.
pub const READ_LIMIT: u32 = 100;

/// The waits before a shown resource whose read failed is read again. After
/// the last one it waits for a resumed stream, the foreground or its next show.
/// A final answer, a `403` or a `404` ([`FailureCode::is_final`]), has none.
pub const RETRY_DELAYS: [Duration; 3] =
    [Duration::from_secs(2), Duration::from_secs(5), Duration::from_secs(15)];

/// Names a read, so that its answer finds it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct AgentsTicket(u64);

impl From<u64> for AgentsTicket {
    fn from(ticket: u64) -> Self {
        Self(ticket)
    }
}

impl From<AgentsTicket> for u64 {
    fn from(ticket: AgentsTicket) -> Self {
        ticket.0
    }
}

/// Names a wait before a retry, so that its end finds it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RetryTicket(u64);

impl From<u64> for RetryTicket {
    fn from(ticket: u64) -> Self {
        Self(ticket)
    }
}

impl From<RetryTicket> for u64 {
    fn from(ticket: RetryTicket) -> Self {
        ticket.0
    }
}

/// Names a screen that shows something. The app counts them up.
pub type Owner = u64;

/// What the Agents tab reads. Ids of agents are lower-case, as a change's are.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AgentsResource {
    /// The spaces and every space's agent cards.
    Spaces,
    /// One agent's read model, rooms and pending verifications.
    Agent(String),
    /// One agent's activity.
    Activity {
        /// The agent.
        agent: String,
        /// The app's name of the filter.
        filter: String,
    },
    /// One agent's usage.
    Usage(String),
    /// Whom one agent's owner blocked.
    Blocks(String),
    /// One agent's outreach.
    Outreach {
        /// The agent.
        agent: String,
        /// The app's name of the status asked for; `None` for all.
        status: Option<String>,
    },
    /// What waits for the owner, and the visitors' entries.
    NeedsAction,
    /// Every agent's activity.
    HubActivity,
    /// A person's or a public agent's profile, by MXID.
    PublicProfile(String),
    /// A room's tools.
    RoomTools(String),
    /// What an agent can do in a room.
    ToolsCatalog {
        /// The agent.
        agent: String,
        /// The room.
        room: String,
    },
    /// The person's AI consent. No change names it.
    AiConsent,
    /// What an agent's edit form may hold. No change names it.
    EditSchema(String),
    /// One approval, by its lower-case id, as its open card shows it: its
    /// `approval.changed` names it, a lost position too, and a read of it that
    /// failed is read again on a resumed stream (iOS `e27e31992`,
    /// `c1cb24752`).
    Approval(String),
}

impl AgentsResource {
    /// The rows a first read asks for, where the resource is a page that grows.
    fn page_size(&self) -> Option<u32> {
        match self {
            Self::Activity { .. } | Self::HubActivity => Some(25),
            Self::Blocks(_) => Some(50),
            _ => None,
        }
    }
}

/// How a read ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// It was read.
    Read {
        /// The rows of a page that grows; 0 for anything else.
        rows: u32,
    },
    /// Part of it was read, and the last of the rest was kept: to be shown and
    /// read again.
    PartlyRead,
    /// It is not there (a `404`): final, as [`FailureCode::NOT_FOUND`] is.
    NotFound,
    /// No answer. A final one ([`FailureCode::is_final`]) is not tried again
    /// on a timer.
    Failed(FailureCode),
    /// No answer, after the app's own requests tried it again (the tools
    /// catalog's `503`, waited out on its `Retry-After`): one retry layer, so
    /// the screen shows the failure and its Try again, and no wait of the
    /// core's follows (iOS `cf0675e26`, `9fc93fa5a`). A resumed stream, the
    /// foreground or the next show reads it again.
    FailedAfterRetries(FailureCode),
}

/// What the app does with an answer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[must_use]
pub struct Verdict {
    /// Write the value that was read. Otherwise something newer is held.
    pub write: bool,
    /// Write the answer's part into [`AgentsResource::NeedsAction`].
    pub write_needs_action: bool,
    /// Drop the value that is held: the agent is gone.
    pub gone: bool,
}

/// Where a resource stands for a screen.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadState {
    /// Nothing to show yet; a read is on its way or about to start.
    Loading,
    /// There is a value, also after a later failure.
    Loaded,
    /// Nothing to show: the last read failed. Never "nothing there".
    Failed(FailureCode),
}

/// Which of the values an own edit is written into at once.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[must_use]
pub struct OwnEdit {
    /// Into the agent's value; its rooms and verifications stay.
    pub write_agent: bool,
    /// Into its card; the card's counts stay.
    pub write_card: bool,
}

/// What to do. Every read's ticket must be answered once, also when the
/// request was cancelled. A ticket answered twice is ignored. If answers or the
/// ends of waits are lost, [`AgentsCore::abandon_requests`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AgentsEffect {
    /// Read the resource, then [`AgentsCore::finish`].
    Read {
        /// What to read.
        resource: AgentsResource,
        /// For the answer.
        ticket: AgentsTicket,
        /// How many rows to ask for, where that is asked.
        limit: Option<u32>,
    },
    /// Wait, then [`AgentsCore::retry_due`].
    Retry {
        /// What waits.
        resource: AgentsResource,
        /// For the end of the wait.
        ticket: RetryTicket,
        /// How long.
        after: Duration,
    },
    /// The wait is over before its time.
    CancelRetry {
        /// What waited.
        resource: AgentsResource,
        /// The wait's.
        ticket: RetryTicket,
    },
}

type Effects = Vec<AgentsEffect>;

/// A read on its way, with the generations it left at.
#[derive(Debug)]
struct Read {
    ticket: AgentsTicket,
    is_catch_up: bool,
    /// What it reads changed meanwhile: one more read after it.
    again: bool,
    own_writes: u64,
    needs_action_generation: u64,
    consent_generation: u64,
}

/// The Agents tab of a session.
#[derive(Debug)]
pub struct AgentsCore {
    retry_delays: Vec<Duration>,
    /// What has a value, with its rows.
    loaded: BTreeMap<AgentsResource, u32>,
    /// Why the last read failed; a read that succeeds ends it.
    failures: BTreeMap<AgentsResource, FailureCode>,
    connection: ConnectionState,
    /// Catch-up reads on their way.
    catch_up: usize,

    shown: BTreeMap<AgentsResource, BTreeSet<Owner>>,
    stale: BTreeSet<AgentsResource>,
    reads: BTreeMap<AgentsResource, Read>,
    /// Failed reads in a row of what is shown.
    failed_reads: HashMap<AgentsResource, usize>,
    retries: BTreeMap<AgentsResource, RetryTicket>,

    /// Moves whenever what waits may have changed: a hub answer to a request
    /// made before that is older and does not write it.
    needs_action_generation: u64,
    /// Moves with every consent written: an older read does not write.
    consent_generation: u64,
    /// Moves with each own edit written into a resource: an older read does
    /// not write.
    own_writes: HashMap<AgentsResource, u64>,

    last_ticket: u64,
}

impl Default for AgentsCore {
    fn default() -> Self {
        Self::new()
    }
}

impl AgentsCore {
    /// Nothing read, nothing shown.
    pub fn new() -> Self {
        Self::with_retry_delays(RETRY_DELAYS)
    }

    /// The same with other waits.
    pub fn with_retry_delays(retry_delays: impl Into<Vec<Duration>>) -> Self {
        Self {
            retry_delays: retry_delays.into(),
            loaded: BTreeMap::new(),
            failures: BTreeMap::new(),
            connection: ConnectionState::Idle,
            catch_up: 0,
            shown: BTreeMap::new(),
            stale: BTreeSet::new(),
            reads: BTreeMap::new(),
            failed_reads: HashMap::new(),
            retries: BTreeMap::new(),
            needs_action_generation: 0,
            consent_generation: 0,
            own_writes: HashMap::new(),
            last_ticket: 0,
        }
    }

    // What is held

    /// Where the resource stands.
    pub fn read_state(&self, resource: &AgentsResource) -> ReadState {
        if self.loaded.contains_key(resource) {
            return ReadState::Loaded;
        }
        match self.failures.get(resource) {
            Some(code) => ReadState::Failed(code.clone()),
            None => ReadState::Loading,
        }
    }

    /// Why its last read failed, also beside a value.
    pub fn failure(&self, resource: &AgentsResource) -> Option<&FailureCode> {
        self.failures.get(resource)
    }

    /// A read of it is on its way.
    pub fn is_reading(&self, resource: &AgentsResource) -> bool {
        self.reads.contains_key(resource)
    }

    /// It is read again when it shows.
    pub fn is_stale(&self, resource: &AgentsResource) -> bool {
        self.stale.contains(resource)
    }

    /// The line at the top of the Agents tab's screens.
    pub fn status(&self) -> Option<SyncStatus> {
        self.connection.status(self.catch_up > 0)
    }

    // What is shown

    /// A screen shows the resource: it is read now if it never was, or went
    /// stale.
    pub fn show(&mut self, resource: AgentsResource, owner: Owner) -> Vec<AgentsEffect> {
        let mut effects = Vec::new();
        self.shown.entry(resource.clone()).or_default().insert(owner);
        // A read on its way reads it for this screen too.
        let is_missing = !self.loaded.contains_key(&resource) && !self.is_reading(&resource);
        if is_missing || self.is_stale(&resource) {
            self.read_anew(&resource, &mut effects);
        }
        self.left(effects)
    }

    /// A screen no longer shows the resource.
    pub fn stop_showing(&mut self, resource: &AgentsResource, owner: Owner) -> Vec<AgentsEffect> {
        let mut effects = Vec::new();
        if let Some(owners) = self.shown.get_mut(resource) {
            owners.remove(&owner);
            if owners.is_empty() {
                self.shown.remove(resource);
                // Read when it shows again.
                self.end_retries(resource, &mut effects);
            }
        }
        effects
    }

    /// A screen came into view, or the person tapped Retry: it is read, or the
    /// read on its way answers for it.
    pub fn refresh(&mut self, resource: &AgentsResource) -> Vec<AgentsEffect> {
        if self.is_reading(resource) {
            self.forget_failure_of_nothing_shown(resource);
            return Vec::new();
        }
        self.reread(resource)
    }

    /// It is read by a request that leaves after this call: one more if one is
    /// on its way. The caller waits while [`AgentsCore::is_reading`].
    pub fn reread(&mut self, resource: &AgentsResource) -> Vec<AgentsEffect> {
        let mut effects = Vec::new();
        self.read_anew(resource, &mut effects);
        self.left(effects)
    }

    /// The app appended a page to what it holds, or took a row out of it.
    pub fn set_rows(&mut self, resource: &AgentsResource, rows: u32) {
        if let Some(held) = self.loaded.get_mut(resource) {
            *held = rows;
        }
    }

    // Writes

    /// The person edited an agent, and the server answered with it.
    /// `has_card`: a card of the spaces that are held is the agent's.
    pub fn own_edit(&mut self, agent: &str, has_card: bool) -> (OwnEdit, Vec<AgentsEffect>) {
        let mut effects = Vec::new();
        let resource = AgentsResource::Agent(agent.to_owned());
        let edit = OwnEdit {
            write_agent: self.loaded.contains_key(&resource),
            write_card: has_card && self.loaded.contains_key(&AgentsResource::Spaces),
        };
        if edit.write_agent {
            self.failures.remove(&resource);
        }
        if edit.write_card {
            self.failures.remove(&AgentsResource::Spaces);
        }
        for resource in [resource, AgentsResource::Spaces] {
            // A read that left before the edit does not put the older copy
            // back; the one after it follows what the answer doesn't carry.
            *self.own_writes.entry(resource.clone()).or_default() += 1;
            self.mark_stale(|known| *known == resource, &mut effects);
        }
        (edit, self.left(effects))
    }

    /// The person's own write answered, and its answer goes into the resource
    /// at once: `true` when a value is held to write it into, else nothing
    /// changes. A read that left before it does not put the older copy back;
    /// the read after it does, now if the resource is shown. E.g. the owner
    /// DM's re-invite, written into its agent as reachable, in the room the
    /// platform named (iOS `a2a9b9147`, `56527f51d`).
    pub fn own_write(&mut self, resource: &AgentsResource) -> (bool, Vec<AgentsEffect>) {
        let mut effects = Vec::new();
        if !self.loaded.contains_key(resource) {
            return (false, effects);
        }
        self.failures.remove(resource);
        *self.own_writes.entry(resource.clone()).or_default() += 1;
        self.mark_stale(|known| known == resource, &mut effects);
        (true, self.left(effects))
    }

    /// A read made now answers: one on its way answers for it, unless the
    /// person's own write since makes it drop its answer; then one more after
    /// it. The caller waits while [`AgentsCore::is_reading`]. For Message on
    /// the person's own agent, which must not trust a held page (iOS
    /// `e327569c6`, `6ed800322`).
    pub fn read_fresh(&mut self, resource: &AgentsResource) -> Vec<AgentsEffect> {
        let own_writes = self.own_writes(resource);
        match self.reads.get(resource) {
            Some(read) if read.own_writes == own_writes => Vec::new(),
            _ => self.reread(resource),
        }
    }

    /// The server took the person's consent or refusal: the app writes its
    /// answer.
    pub fn consent_written(&mut self) {
        self.consent_generation += 1;
        self.set_loaded(AgentsResource::AiConsent, 0);
        self.stale.remove(&AgentsResource::AiConsent);
    }

    /// The write of the consent failed, and may have landed: it is read again.
    pub fn consent_write_failed(&mut self) -> Vec<AgentsEffect> {
        let mut effects = Vec::new();
        self.mark_stale(|known| *known == AgentsResource::AiConsent, &mut effects);
        self.left(effects)
    }

    // The stream

    /// The connection's state was set.
    pub fn set_connection(&mut self, state: ConnectionState) {
        self.connection = state;
    }

    /// A resumed stream or the return to the foreground: what is shown and
    /// stale is read now, whether its retries are spent or not.
    pub fn reread_stale_shown(&mut self) -> Vec<AgentsEffect> {
        let mut effects = Vec::new();
        let resources: Vec<_> =
            self.stale.iter().filter(|stale| self.is_shown(stale)).cloned().collect();
        for resource in resources {
            self.end_retries(&resource, &mut effects);
            self.read(&resource, false, &mut effects);
        }
        self.left(effects)
    }

    /// Changes were missed: anything may be different. What is shown is read
    /// now, the rest when it shows.
    pub fn mark_everything_stale(&mut self) -> Vec<AgentsEffect> {
        let mut effects = Vec::new();
        self.stale.extend(self.loaded.keys().cloned());
        self.stale.extend(self.shown.keys().cloned());
        self.needs_action_generation += 1;
        let shown: Vec<_> = self.shown.keys().cloned().collect();
        for resource in shown {
            self.read(&resource, true, &mut effects);
        }
        self.left(effects)
    }

    /// Changes of the stream, in its order.
    pub fn apply(&mut self, changes: impl IntoIterator<Item = AgentsChange>) -> Vec<AgentsEffect> {
        let mut effects = Vec::new();
        for change in changes {
            self.mark_stale(|resource| names(&change, resource), &mut effects);
        }
        self.left(effects)
    }

    // The answers

    /// A read ended. `has_needs_action`: the answer to a read of
    /// [`AgentsResource::HubActivity`] holds what waits too.
    pub fn finish(
        &mut self,
        ticket: AgentsTicket,
        outcome: Outcome,
        has_needs_action: bool,
    ) -> (Verdict, Vec<AgentsEffect>) {
        let mut effects = Vec::new();
        let mut verdict = Verdict::default();
        let resource = self
            .reads
            .iter()
            .find(|(_, read)| read.ticket == ticket)
            .map(|(resource, _)| resource.clone());
        let Some(resource) = resource else { return (verdict, effects) };
        let Some(read) = self.reads.remove(&resource) else { return (verdict, effects) };
        if read.is_catch_up {
            self.catch_up = self.catch_up.saturating_sub(1);
        }

        let is_read = matches!(outcome, Outcome::Read { .. });
        if resource == AgentsResource::HubActivity
            && is_read
            && has_needs_action
            && read.needs_action_generation == self.needs_action_generation
        {
            verdict.write_needs_action = true;
            self.write_needs_action(&mut effects);
        }
        // A consent written meanwhile is the answer, also to a read that
        // failed.
        let is_answered_by_write = resource == AgentsResource::AiConsent
            && read.consent_generation != self.consent_generation
            && self.loaded.contains_key(&resource);

        match outcome {
            _ if is_answered_by_write => {
                self.failures.remove(&resource);
                self.end_retries(&resource, &mut effects);
            }
            Outcome::Read { rows } => {
                verdict.write = self.write_read(&resource, &read, rows);
                self.end_retries(&resource, &mut effects);
            }
            Outcome::PartlyRead => {
                verdict.write = self.write_read(&resource, &read, 0);
                // What was read shows; the rest is as after a failed read.
                self.stale.insert(resource.clone());
                self.schedule_retry(&resource, &mut effects);
            }
            Outcome::NotFound if matches!(resource, AgentsResource::Agent(_)) => {
                // Deleted elsewhere: an answer, not a read to try again.
                verdict.gone = true;
                self.end_retries(&resource, &mut effects);
                self.loaded.remove(&resource);
                self.failures.insert(resource.clone(), FailureCode::new(FailureCode::NOT_FOUND));
            }
            Outcome::NotFound => {
                let code = FailureCode::new(FailureCode::NOT_FOUND);
                self.failed_without_retry(&resource, code, &mut effects);
            }
            // A `403` or a `404`: the same read would get the same answer. The
            // failure shows, and the person's Retry or the next show reads it
            // again (the room tools of a visitor DM, which its owner may not
            // read, were asked for every 2, 5 and 15 s while it showed).
            Outcome::Failed(code) if code.is_final() => {
                self.failed_without_retry(&resource, code, &mut effects);
            }
            Outcome::Failed(code) => self.failed(&resource, code, &mut effects),
            Outcome::FailedAfterRetries(code) => {
                self.failed_without_retry(&resource, code, &mut effects);
            }
        }
        // An own edit that came while nobody showed or held the resource marked
        // nothing: without a read after this one, a screen that shows it since
        // would be left loading. (Not so on iOS, where it is.)
        let is_dropped = is_read && !is_answered_by_write && !verdict.write;
        if read.again || (is_dropped && self.is_shown(&resource)) {
            self.read(&resource, false, &mut effects);
        }
        (verdict, self.left(effects))
    }

    /// The wait of an [`AgentsEffect::Retry`] is over.
    pub fn retry_due(&mut self, ticket: RetryTicket) -> Vec<AgentsEffect> {
        let mut effects = Vec::new();
        let resource = self
            .retries
            .iter()
            .find(|(_, retry)| **retry == ticket)
            .map(|(resource, _)| resource.clone());
        if let Some(resource) = resource {
            self.retries.remove(&resource);
            if self.is_shown(&resource) && self.is_stale(&resource) {
                self.read(&resource, false, &mut effects);
            }
        }
        self.left(effects)
    }

    /// The session's screens start anew: everything read, shown, on its way
    /// and waited for is forgotten. Tickets go on counting, so no answer or
    /// end of a wait of before finds anything; the connection's state stays.
    pub fn forget(&mut self) {
        let fresh = Self::with_retry_delays(std::mem::take(&mut self.retry_delays));
        let (connection, last_ticket) = (self.connection, self.last_ticket);
        *self = Self { connection, last_ticket, ..fresh };
    }

    /// Nothing that is on its way will be answered, and no wait will end:
    /// whoever performed the effects is gone, and another one is ready. What
    /// is shown is asked for again, its retries anew; the rest is read when it
    /// shows. An answer or an end that comes after all is ignored.
    pub fn abandon_requests(&mut self) -> Vec<AgentsEffect> {
        let mut effects = Vec::new();
        self.catch_up = 0;
        self.retries.clear();
        self.failed_reads.clear();
        let reads = std::mem::take(&mut self.reads);
        for resource in reads.keys() {
            if self.loaded.contains_key(resource) || self.is_shown(resource) {
                self.stale.insert(resource.clone());
            }
        }
        let shown: Vec<_> =
            self.stale.iter().filter(|stale| self.is_shown(stale)).cloned().collect();
        for resource in shown {
            let is_catch_up = reads.get(&resource).is_some_and(|read| read.is_catch_up);
            self.read(&resource, is_catch_up, &mut effects);
        }
        self.left(effects)
    }

    // The rest

    fn next_ticket(&mut self) -> u64 {
        self.last_ticket += 1;
        self.last_ticket
    }

    fn is_shown(&self, resource: &AgentsResource) -> bool {
        self.shown.contains_key(resource)
    }

    /// Reads the resources that are known and match, if they are shown; marks
    /// the others. What nobody read or shows is read when it shows.
    fn mark_stale(&mut self, matches: impl Fn(&AgentsResource) -> bool, effects: &mut Effects) {
        let known: BTreeSet<_> = self
            .loaded
            .keys()
            .chain(self.shown.keys())
            .filter(|known| matches(known))
            .cloned()
            .collect();
        for resource in known {
            self.stale.insert(resource.clone());
            if resource == AgentsResource::NeedsAction {
                self.needs_action_generation += 1;
            }
            if self.is_shown(&resource) {
                self.read(&resource, false, effects);
            }
        }
    }

    /// A screen asks: with nothing shown it is loading again, not failed. The
    /// core's own reads leave a failure up until an answer, so that a failed
    /// page doesn't flicker at each retry.
    fn read_anew(&mut self, resource: &AgentsResource, effects: &mut Effects) {
        self.forget_failure_of_nothing_shown(resource);
        self.read(resource, false, effects);
    }

    fn forget_failure_of_nothing_shown(&mut self, resource: &AgentsResource) {
        if !self.loaded.contains_key(resource) {
            self.failures.remove(resource);
        }
    }

    fn read(&mut self, resource: &AgentsResource, is_catch_up: bool, effects: &mut Effects) {
        if let Some(read) = self.reads.get_mut(resource) {
            read.again = true;
            return;
        }
        self.stale.remove(resource);
        if *resource == AgentsResource::NeedsAction {
            self.needs_action_generation += 1;
        }
        self.catch_up += usize::from(is_catch_up);
        let ticket = AgentsTicket(self.next_ticket());
        let read = Read {
            ticket,
            is_catch_up,
            again: false,
            own_writes: self.own_writes(resource),
            needs_action_generation: self.needs_action_generation,
            consent_generation: self.consent_generation,
        };
        self.reads.insert(resource.clone(), read);
        let limit = self.limit(resource);
        effects.push(AgentsEffect::Read { resource: resource.clone(), ticket, limit });
    }

    /// The end of a call that may have started reads: the requests leave now.
    ///
    /// What waits may have moved after the hub's read was started and before
    /// the call ended (one frame, or a catch-up, marks both), and the hub's
    /// answer is no older than that. iOS takes the generation when the read's
    /// task starts, which is the same moment.
    fn left(&mut self, effects: Effects) -> Effects {
        let left_now = effects.iter().any(|effect| {
            matches!(effect, AgentsEffect::Read { resource: AgentsResource::HubActivity, .. })
        });
        if left_now && let Some(read) = self.reads.get_mut(&AgentsResource::HubActivity) {
            read.needs_action_generation = self.needs_action_generation;
        }
        effects
    }

    /// A page read again asks for as many rows as it holds, so a list that was
    /// scrolled keeps its length.
    fn limit(&self, resource: &AgentsResource) -> Option<u32> {
        match resource {
            // The whole set comes with any page of the activity.
            AgentsResource::NeedsAction => Some(1),
            AgentsResource::Outreach { .. } => Some(READ_LIMIT),
            _ => {
                let page = resource.page_size()?;
                let held = self.loaded.get(resource).copied().unwrap_or(0);
                Some(page.max(held).min(READ_LIMIT))
            }
        }
    }

    fn own_writes(&self, resource: &AgentsResource) -> u64 {
        self.own_writes.get(resource).copied().unwrap_or(0)
    }

    fn set_loaded(&mut self, resource: AgentsResource, rows: u32) {
        self.failures.remove(&resource);
        self.loaded.insert(resource, rows);
    }

    /// `false` when the person's own edit is newer than the read.
    fn write_read(&mut self, resource: &AgentsResource, read: &Read, rows: u32) -> bool {
        let is_newest = self.own_writes(resource) == read.own_writes;
        if is_newest {
            self.set_loaded(resource.clone(), rows);
        }
        is_newest
    }

    /// One request serves the hub and what waits.
    fn write_needs_action(&mut self, effects: &mut Effects) {
        let resource = AgentsResource::NeedsAction;
        self.set_loaded(resource.clone(), 0);
        if !self.is_reading(&resource) {
            self.stale.remove(&resource);
            self.end_retries(&resource, effects);
        }
    }

    /// What is shown stays.
    fn failed(&mut self, resource: &AgentsResource, code: FailureCode, effects: &mut Effects) {
        self.stale.insert(resource.clone());
        self.failures.insert(resource.clone(), code);
        self.schedule_retry(resource, effects);
    }

    /// What is shown stays, with no retry of the core's own: one set by an
    /// earlier failure is cancelled too. A resumed stream, the foreground or
    /// the next show reads it again.
    fn failed_without_retry(
        &mut self,
        resource: &AgentsResource,
        code: FailureCode,
        effects: &mut Effects,
    ) {
        self.end_retries(resource, effects);
        self.stale.insert(resource.clone());
        self.failures.insert(resource.clone(), code);
    }

    fn schedule_retry(&mut self, resource: &AgentsResource, effects: &mut Effects) {
        let attempt = self.failed_reads.get(resource).copied().unwrap_or(0);
        let Some(after) = self.retry_delays.get(attempt).copied() else { return };
        if !self.is_shown(resource) || self.retries.contains_key(resource) {
            return;
        }
        self.failed_reads.insert(resource.clone(), attempt + 1);
        let ticket = RetryTicket(self.next_ticket());
        self.retries.insert(resource.clone(), ticket);
        effects.push(AgentsEffect::Retry { resource: resource.clone(), ticket, after });
    }

    fn end_retries(&mut self, resource: &AgentsResource, effects: &mut Effects) {
        self.failed_reads.remove(resource);
        if let Some(ticket) = self.retries.remove(resource) {
            effects.push(AgentsEffect::CancelRetry { resource: resource.clone(), ticket });
        }
    }
}

/// Whether the change says to read the resource again.
fn names(change: &AgentsChange, resource: &AgentsResource) -> bool {
    use AgentsResource as Resource;

    let is_agent = |id: &String| *resource == Resource::Agent(id.clone());
    // No agent: any.
    let is_any =
        |named: &Option<String>, id: &String| named.as_ref().is_none_or(|named| named == id);
    match change {
        AgentsChange::AgentUpdated { agent, .. } | AgentsChange::AgentConfig { agent } => {
            *resource == Resource::Spaces || is_agent(agent)
        }
        AgentsChange::SpaceUpdated { .. } => *resource == Resource::Spaces,
        // A card counts the agent's rooms and tools.
        AgentsChange::AgentRooms { agent, room } => match resource {
            Resource::Spaces => true,
            Resource::Agent(id) => id == agent,
            Resource::RoomTools(id) => id == room,
            Resource::ToolsCatalog { agent: id, room: in_room } => id == agent && in_room == room,
            _ => false,
        },
        AgentsChange::AgentTools { agent, room } => match resource {
            Resource::Spaces => true,
            Resource::Agent(id) => id == agent,
            Resource::RoomTools(id) => id == room,
            _ => false,
        },
        AgentsChange::AgentActivity { agent } => match resource {
            Resource::HubActivity => true,
            Resource::Activity { agent: id, .. } => is_any(agent, id),
            _ => false,
        },
        AgentsChange::AgentUsage { agent } => {
            matches!(resource, Resource::Usage(id) if is_any(agent, id))
        }
        AgentsChange::AgentBlocks { agent } => {
            matches!(resource, Resource::Blocks(id) if id == agent)
        }
        AgentsChange::AgentOutreach { agent } => {
            matches!(resource, Resource::Outreach { agent: id, .. } if id == agent)
        }
        AgentsChange::ApprovalChanged { approval } => match resource {
            Resource::NeedsAction => true,
            Resource::Approval(id) => id == approval,
            _ => false,
        },
        AgentsChange::NotificationVisitor { .. } | AgentsChange::NotificationSeen => {
            *resource == Resource::NeedsAction
        }
        AgentsChange::VerificationChanged { agent, .. } => match resource {
            Resource::NeedsAction => true,
            Resource::Agent(id) => is_any(agent, id),
            _ => false,
        },
        // The change names the agent, the screen a person: every one that is open.
        AgentsChange::ProfilePublic { .. } => matches!(resource, Resource::PublicProfile(_)),
    }
}
