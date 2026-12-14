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

//! What must hold of the Agents tab beside the vectors.

use proptest::{collection::vec, prelude::*, sample::select};
use spiral_platform::{
    FailureCode,
    agents::{
        AgentsCore, AgentsEffect, AgentsResource, AgentsTicket, Outcome, RETRY_DELAYS, ReadState,
        RetryTicket, Verdict,
    },
    connection::ConnectionState,
    wire::AgentsChange,
};

const READ: Outcome = Outcome::Read { rows: 0 };
const WRITE: Verdict = Verdict { write: true, write_needs_action: false, gone: false };

fn agent(id: &str) -> AgentsResource {
    AgentsResource::Agent(id.to_owned())
}

fn failed() -> Outcome {
    Outcome::Failed(FailureCode::new("transport"))
}

fn approval() -> AgentsChange {
    AgentsChange::ApprovalChanged { approval: "ap1".to_owned() }
}

fn activity() -> AgentsChange {
    AgentsChange::AgentActivity { agent: None }
}

/// The resources that were asked for, with their tickets.
fn reads(effects: &[AgentsEffect]) -> Vec<(AgentsResource, AgentsTicket)> {
    effects
        .iter()
        .filter_map(|effect| match effect {
            AgentsEffect::Read { resource, ticket, .. } => Some((resource.clone(), *ticket)),
            _ => None,
        })
        .collect()
}

/// The ticket of the one read there is.
fn ticket(effects: &[AgentsEffect]) -> AgentsTicket {
    let reads = reads(effects);
    assert_eq!(reads.len(), 1, "{effects:?}");
    reads[0].1
}

/// A core that shows and has read these.
fn shown(resources: &[AgentsResource]) -> AgentsCore {
    let mut core = AgentsCore::new();
    for resource in resources {
        let effects = core.show(resource.clone(), 1);
        assert_eq!(core.finish(ticket(&effects), READ, false), (WRITE, vec![]));
    }
    core
}

/// The hub and what waits are read by one catch-up, or by one frame: both
/// requests leave after it, so the hub's answer is as new as the other's. If
/// the other fails, what waits is known all the same.
#[test]
fn test_a_hub_read_started_with_the_badge_s_still_writes_what_waits() {
    for start in [
        |core: &mut AgentsCore| core.mark_everything_stale(),
        |core: &mut AgentsCore| core.apply([activity(), approval()]),
        |core: &mut AgentsCore| core.apply([approval(), activity()]),
    ] {
        let mut core = shown(&[AgentsResource::NeedsAction, AgentsResource::HubActivity]);
        let reads = reads(&start(&mut core));
        let ticket = |resource| reads.iter().find(|(read, _)| *read == resource).unwrap().1;
        let (verdict, _) = core.finish(ticket(AgentsResource::HubActivity), READ, true);
        assert!(verdict.write_needs_action);
        // The badge's own answer is taken as it comes.
        let (verdict, _) = core.finish(ticket(AgentsResource::NeedsAction), READ, false);
        assert_eq!(verdict, WRITE);
    }
}

#[test]
fn test_a_hub_read_from_before_a_change_or_a_gap_does_not_write_what_waits() {
    for change in [
        |core: &mut AgentsCore| core.apply([approval()]),
        |core: &mut AgentsCore| core.reread(&AgentsResource::NeedsAction),
        |core: &mut AgentsCore| core.mark_everything_stale(),
    ] {
        let mut core = shown(&[AgentsResource::NeedsAction]);
        let hub = ticket(&core.show(AgentsResource::HubActivity, 1));
        change(&mut core);
        let (verdict, _) = core.finish(hub, READ, true);
        assert_eq!(verdict, WRITE);
    }
}

#[test]
fn test_a_hub_answer_without_what_waits_or_a_failed_one_writes_none() {
    for (outcome, has_needs_action) in [(READ, false), (failed(), true)] {
        let mut core = AgentsCore::new();
        let hub = ticket(&core.show(AgentsResource::HubActivity, 1));
        let (verdict, _) = core.finish(hub, outcome, has_needs_action);
        assert!(!verdict.write_needs_action);
        assert_eq!(core.read_state(&AgentsResource::NeedsAction), ReadState::Loading);
    }
}

/// What waits is being read itself: its own answer ends its retry, not the
/// hub's.
#[test]
fn test_a_hub_answer_leaves_the_retry_of_a_read_on_its_way() {
    let mut core = shown(&[AgentsResource::HubActivity]);
    let badge = ticket(&core.show(AgentsResource::NeedsAction, 1));
    let _ = core.finish(badge, failed(), false);
    let reads = reads(&core.mark_everything_stale());
    let ticket = |resource| reads.iter().find(|(read, _)| *read == resource).unwrap().1;
    let (verdict, effects) = core.finish(ticket(AgentsResource::HubActivity), READ, true);
    assert!(verdict.write_needs_action);
    assert_eq!(effects, []);
    let (_, effects) = core.finish(ticket(AgentsResource::NeedsAction), READ, false);
    assert!(matches!(effects[..], [AgentsEffect::CancelRetry { .. }]));
}

#[test]
fn test_retries_go_through_the_delays_once() {
    let mut core = AgentsCore::new();
    let resource = AgentsResource::Spaces;
    let mut read = ticket(&core.show(resource.clone(), 1));
    for delay in RETRY_DELAYS {
        let (_, effects) = core.finish(read, failed(), false);
        let [AgentsEffect::Retry { ticket: retry, after, .. }] = effects[..] else {
            panic!("{effects:?}");
        };
        assert_eq!(after, delay);
        read = ticket(&core.retry_due(retry));
        // Over once.
        assert_eq!(core.retry_due(retry), []);
    }
    assert_eq!(core.finish(read, failed(), false).1, []);

    // The return starts them anew, and an answer ends them.
    let read = ticket(&core.reread_stale_shown());
    let (_, effects) = core.finish(read, failed(), false);
    assert!(matches!(effects[..], [AgentsEffect::Retry { after, .. }] if after == RETRY_DELAYS[0]));
    let read = ticket(&core.refresh(&resource));
    let (_, effects) = core.finish(read, READ, false);
    assert!(matches!(effects[..], [AgentsEffect::CancelRetry { .. }]));
}

#[test]
fn test_a_wait_that_was_cancelled_does_not_end_the_next_one() {
    let mut core = AgentsCore::new();
    let retry = |effects: &[AgentsEffect]| match effects {
        [AgentsEffect::Retry { ticket, .. }] => *ticket,
        other => panic!("{other:?}"),
    };
    let read = ticket(&core.show(AgentsResource::Spaces, 1));
    let first = retry(&core.finish(read, failed(), false).1);
    core.stop_showing(&AgentsResource::Spaces, 1);
    let read = ticket(&core.show(AgentsResource::Spaces, 1));
    let second = retry(&core.finish(read, failed(), false).1);
    assert_eq!(core.retry_due(first), []);
    assert_eq!(reads(&core.retry_due(second)).len(), 1);
}

#[test]
fn test_a_page_asks_for_the_rows_it_holds_up_to_the_limit() {
    let blocks = AgentsResource::Blocks("a1".to_owned());
    let limit = |effects: &[AgentsEffect]| match effects {
        [AgentsEffect::Read { limit, ticket, .. }] => (limit.unwrap(), *ticket),
        other => panic!("{other:?}"),
    };
    let mut core = AgentsCore::new();
    let (rows, mut read) = limit(&core.show(blocks.clone(), 1));
    assert_eq!(rows, 50);
    for (held, expected) in [(10, 50), (60, 60), (100, 100), (250, 100)] {
        let _ = core.finish(read, Outcome::Read { rows: held }, false);
        (_, read) = limit(&core.refresh(&blocks));
        // Scrolled while the read is on its way, then read once more.
        core.set_rows(&blocks, held);
        core.refresh(&blocks);
        let _ = core.finish(read, failed(), false);
        let (rows, next) = limit(&core.refresh(&blocks));
        assert_eq!(rows, expected);
        read = next;
    }
}

/// A read that follows another in one call asks for the rows of its answer.
#[test]
fn test_the_read_after_a_read_asks_for_the_rows_it_gave() {
    let mut core = AgentsCore::new();
    let read = ticket(&core.show(AgentsResource::HubActivity, 1));
    core.apply([activity()]);
    let (_, effects) = core.finish(read, Outcome::Read { rows: 70 }, true);
    assert!(matches!(effects[..], [AgentsEffect::Read { limit: Some(70), .. }]));
}

#[test]
fn test_rows_of_what_is_not_held_are_not_held() {
    let mut core = AgentsCore::new();
    core.set_rows(&AgentsResource::HubActivity, 70);
    let effects = core.show(AgentsResource::HubActivity, 1);
    assert!(matches!(effects[..], [AgentsEffect::Read { limit: Some(25), .. }]));
}

#[test]
fn test_only_a_missing_agent_is_gone() {
    let mut core = shown(&[agent("a1"), AgentsResource::Spaces]);
    for (resource, ticket) in reads(&core.mark_everything_stale()) {
        let (verdict, effects) = core.finish(ticket, Outcome::NotFound, false);
        if resource == AgentsResource::Spaces {
            assert_eq!(verdict, Verdict::default());
            assert_eq!(core.read_state(&resource), ReadState::Loaded);
            assert!(core.is_stale(&resource));
            // Final: no wait follows.
            assert_eq!(effects, []);
        } else {
            assert_eq!(verdict, Verdict { gone: true, ..Verdict::default() });
            assert_eq!(effects, []);
            let not_found = FailureCode::new(FailureCode::NOT_FOUND);
            assert_eq!(core.read_state(&resource), ReadState::Failed(not_found));
            assert!(!core.is_stale(&resource));
        }
    }
}

#[test]
fn test_an_edit_of_an_agent_that_is_not_held_writes_nothing() {
    let mut core = AgentsCore::new();
    let (edit, effects) = core.own_edit("a1", true);
    assert!(!edit.write_agent && !edit.write_card);
    assert_eq!(effects, []);

    let mut core = shown(&[AgentsResource::Spaces]);
    let (edit, effects) = core.own_edit("a1", false);
    assert!(!edit.write_agent && !edit.write_card);
    assert_eq!(reads(&effects).len(), 1);
}

/// Not a rule of iOS, where the screen stays loading: an answer that an own
/// edit made older, and that nothing follows, is followed by a read.
#[test]
fn test_an_answer_dropped_with_nothing_after_it_is_read_again() {
    let mut core = AgentsCore::new();
    let read = ticket(&core.reread(&AgentsResource::Spaces));
    assert_eq!(core.own_edit("a1", false).1, [], "nobody shows or holds the spaces");
    assert_eq!(core.show(AgentsResource::Spaces, 1), [], "a read is on its way");
    let (verdict, effects) = core.finish(read, READ, false);
    assert!(!verdict.write);
    let _ = core.finish(ticket(&effects), READ, false);
    assert_eq!(core.read_state(&AgentsResource::Spaces), ReadState::Loaded);

    // Off screen it is read when it shows, and nobody's stale mark is left.
    let mut core = AgentsCore::new();
    let read = ticket(&core.reread(&AgentsResource::Spaces));
    let _ = core.own_edit("a1", false);
    assert_eq!(core.finish(read, READ, false).1, []);
    assert!(!core.is_stale(&AgentsResource::Spaces));
    assert_eq!(reads(&core.show(AgentsResource::Spaces, 1)).len(), 1);
}

/// Nor is a mark left behind where the resource is held: it was marked by the
/// edit itself.
#[test]
fn test_an_answer_dropped_off_screen_leaves_the_mark_of_the_edit() {
    let mut core = shown(&[AgentsResource::Spaces]);
    core.stop_showing(&AgentsResource::Spaces, 1);
    let read = ticket(&core.reread(&AgentsResource::Spaces));
    assert!(!core.is_stale(&AgentsResource::Spaces));
    let _ = core.own_edit("a1", false);
    let (verdict, effects) = core.finish(read, READ, false);
    assert!(!verdict.write);
    assert_eq!(effects, []);
    assert!(core.is_stale(&AgentsResource::Spaces));
}

/// Whoever performed the effects is gone with every answer and every wait.
#[test]
fn test_lost_requests_are_asked_for_again_where_they_show() {
    let mut core = shown(&[AgentsResource::Spaces, agent("a1"), agent("a2")]);
    core.set_connection(ConnectionState::Live);
    core.stop_showing(&agent("a2"), 1);
    core.refresh(&agent("a2"));
    core.reread(&AgentsResource::Usage("a3".to_owned()));
    // One waits for its retry, the others are being read.
    let spaces = ticket(&core.refresh(&AgentsResource::Spaces));
    let (_, effects) = core.finish(spaces, failed(), false);
    let [AgentsEffect::Retry { ticket: wait, .. }] = effects[..] else { panic!("{effects:?}") };
    core.apply([AgentsChange::VerificationChanged {
        verification: "v".to_owned(),
        agent: Some("a1".to_owned()),
    }]);
    core.mark_everything_stale();
    assert!(core.status().is_some());

    let effects = core.abandon_requests();
    let asked: Vec<_> = reads(&effects).into_iter().map(|(resource, _)| resource).collect();
    assert_eq!(asked, [AgentsResource::Spaces, agent("a1")]);
    assert_eq!(effects.len(), 2);
    assert!(core.is_stale(&agent("a2")), "off screen: read when it shows");
    assert!(!core.is_stale(&AgentsResource::Usage("a3".to_owned())), "nobody has it");
    assert!(core.status().is_some(), "the catch-up goes on");
    // What was lost and comes after all is ignored.
    assert_eq!(core.retry_due(wait), []);
    assert_eq!(core.finish(spaces, READ, false), (Verdict::default(), vec![]));

    for (resource, ticket) in reads(&effects) {
        let (verdict, effects) = core.finish(ticket, READ, false);
        assert_eq!((verdict, effects), (WRITE, vec![]), "{resource:?}");
    }
    assert_eq!(core.status(), None);
}

#[test]
fn test_the_retries_of_what_was_lost_start_anew() {
    let mut core = AgentsCore::new();
    let mut read = ticket(&core.show(AgentsResource::Spaces, 1));
    for _ in RETRY_DELAYS {
        let (_, effects) = core.finish(read, failed(), false);
        let [AgentsEffect::Retry { ticket: wait, .. }] = effects[..] else { panic!() };
        read = ticket(&core.retry_due(wait));
    }
    let read = ticket(&core.abandon_requests());
    let (_, effects) = core.finish(read, failed(), false);
    assert!(matches!(effects[..], [AgentsEffect::Retry { after, .. }] if after == RETRY_DELAYS[0]));
}

/// A wait that will never end doesn't stand in for the next one.
#[test]
fn test_a_lost_wait_does_not_hold_up_the_next_one() {
    let mut core = AgentsCore::new();
    let read = ticket(&core.show(AgentsResource::Spaces, 1));
    let _ = core.finish(read, failed(), false);
    let read = ticket(&core.abandon_requests());
    let (_, effects) = core.finish(read, failed(), false);
    assert!(matches!(effects[..], [AgentsEffect::Retry { after, .. }] if after == RETRY_DELAYS[0]));
    let read = ticket(&core.refresh(&AgentsResource::Spaces));
    let (_, effects) = core.finish(read, READ, false);
    assert!(matches!(effects[..], [AgentsEffect::CancelRetry { .. }]));
}

#[test]
fn test_nothing_on_its_way_is_nothing_to_abandon() {
    let mut core = shown(&resources());
    assert_eq!(core.abandon_requests(), []);
    assert_eq!(AgentsCore::new().abandon_requests(), []);
}

/// Nobody has read or shows what waits, so only the gap itself says that an
/// older hub answer is older.
#[test]
fn test_a_hub_read_from_before_a_gap_does_not_write_what_waits_that_nobody_has() {
    let mut core = AgentsCore::new();
    let hub = ticket(&core.show(AgentsResource::HubActivity, 1));
    core.mark_everything_stale();
    let (verdict, effects) = core.finish(hub, READ, true);
    assert_eq!(verdict, WRITE);
    // The read after the gap does.
    let (verdict, _) = core.finish(ticket(&effects), READ, true);
    assert!(verdict.write_needs_action);
}

#[test]
fn test_what_is_not_shown_is_not_retried() {
    let mut core = AgentsCore::new();
    for outcome in [failed(), Outcome::PartlyRead] {
        let read = ticket(&core.reread(&AgentsResource::Spaces));
        assert_eq!(core.finish(read, outcome, false).1, []);
        assert!(core.is_stale(&AgentsResource::Spaces));
    }
}

/// A `403` or a `404` is final: the failure stays, as it would after any
/// failed read, no wait follows, and the person's Retry or the next show reads
/// it again. The apps name a `403` `forbidden` and a `404` `not_found`, or
/// answer [`Outcome::NotFound`].
#[test]
fn test_a_refused_read_is_not_tried_again_on_a_timer() {
    let forbidden = FailureCode::new(FailureCode::FORBIDDEN);
    let not_found = FailureCode::new(FailureCode::NOT_FOUND);
    let answers = [
        (Outcome::Failed(forbidden.clone()), forbidden),
        (Outcome::Failed(not_found.clone()), not_found.clone()),
        (Outcome::NotFound, not_found),
    ];
    // A missing agent is gone instead (`test_only_a_missing_agent_is_gone`).
    let resources =
        resources().into_iter().filter(|resource| !matches!(resource, AgentsResource::Agent(_)));
    for resource in resources {
        for (outcome, code) in answers.clone() {
            let mut core = AgentsCore::new();
            let read = ticket(&core.show(resource.clone(), 1));
            let (verdict, effects) = core.finish(read, outcome.clone(), false);
            assert_eq!(
                (verdict, effects),
                (Verdict::default(), vec![]),
                "{resource:?} {outcome:?}"
            );
            assert_eq!(core.read_state(&resource), ReadState::Failed(code.clone()));
            assert!(core.is_stale(&resource));

            let read = ticket(&core.refresh(&resource));
            assert_eq!(core.finish(read, outcome.clone(), false).1, []);
            core.stop_showing(&resource, 1);
            let read = ticket(&core.show(resource.clone(), 1));
            assert_eq!(core.finish(read, outcome, false).1, []);
            assert_eq!(core.read_state(&resource), ReadState::Failed(code));
        }
    }
}

/// Only a `403` and a `404` are final: anything else is waited out.
#[test]
fn test_only_a_403_or_a_404_is_final() {
    for (name, is_final) in [
        (FailureCode::FORBIDDEN, true),
        (FailureCode::NOT_FOUND, true),
        ("forbidden", true),
        ("not_found", true),
        ("transport", false),
        ("server_500", false),
        ("server_503", false),
        ("unauthorized", false),
        ("failed", false),
        ("", false),
    ] {
        assert_eq!(FailureCode::new(name).is_final(), is_final, "{name}");
    }
}

fn resources() -> Vec<AgentsResource> {
    let owned = str::to_owned;
    vec![
        AgentsResource::Spaces,
        agent("a1"),
        agent("a2"),
        AgentsResource::Activity { agent: owned("a1"), filter: owned("all") },
        AgentsResource::Usage(owned("a1")),
        AgentsResource::Blocks(owned("a1")),
        AgentsResource::Outreach { agent: owned("a1"), status: None },
        AgentsResource::NeedsAction,
        AgentsResource::HubActivity,
        AgentsResource::PublicProfile(owned("@ann:spiral.md")),
        AgentsResource::RoomTools(owned("!r")),
        AgentsResource::ToolsCatalog { agent: owned("a1"), room: owned("!r") },
        AgentsResource::AiConsent,
        AgentsResource::EditSchema(owned("a1")),
    ]
}

fn any_change() -> impl Strategy<Value = AgentsChange> {
    let agent = || select(vec!["a1", "a2"]).prop_map(str::to_owned);
    let maybe = || prop::option::of(select(vec!["a1", "a2"]).prop_map(str::to_owned));
    let room = || "!r".to_owned();
    prop_oneof![
        agent().prop_map(|agent| AgentsChange::AgentUpdated { agent, space: None }),
        agent().prop_map(|agent| AgentsChange::AgentConfig { agent }),
        Just(AgentsChange::SpaceUpdated { space: "s1".to_owned() }),
        agent().prop_map(move |agent| AgentsChange::AgentRooms { agent, room: room() }),
        agent().prop_map(move |agent| AgentsChange::AgentTools { agent, room: room() }),
        maybe().prop_map(|agent| AgentsChange::AgentActivity { agent }),
        maybe().prop_map(|agent| AgentsChange::AgentUsage { agent }),
        agent().prop_map(|agent| AgentsChange::AgentBlocks { agent }),
        agent().prop_map(|agent| AgentsChange::AgentOutreach { agent }),
        Just(approval()),
        maybe().prop_map(|agent| AgentsChange::VerificationChanged {
            verification: "v".to_owned(),
            agent
        }),
        Just(AgentsChange::NotificationVisitor { message: None }),
        Just(AgentsChange::NotificationSeen),
        agent().prop_map(|agent| AgentsChange::ProfilePublic { agent }),
    ]
}

/// Something that happens to the Agents tab.
#[derive(Clone, Debug)]
enum Op {
    Apply(Vec<AgentsChange>),
    Everything,
    RereadStaleShown,
    Show(AgentsResource, u64),
    Stop(AgentsResource, u64),
    Refresh(AgentsResource),
    Reread(AgentsResource),
    OwnEdit(bool),
    ConsentWritten(bool),
    /// Every read and every wait is lost.
    Abandon,
    /// A wait is over: the index.
    Retry(prop::sample::Index),
    /// Answers a read on its way: the index, and how.
    Answer(prop::sample::Index, u8),
}

fn any_op() -> impl Strategy<Value = Op> {
    let resource = || select(resources());
    prop_oneof![
        4 => vec(any_change(), 0..4).prop_map(Op::Apply),
        1 => Just(Op::Everything),
        1 => Just(Op::RereadStaleShown),
        4 => (resource(), 0..2u64).prop_map(|(resource, owner)| Op::Show(resource, owner)),
        2 => (resource(), 0..2u64).prop_map(|(resource, owner)| Op::Stop(resource, owner)),
        1 => resource().prop_map(Op::Refresh),
        1 => resource().prop_map(Op::Reread),
        1 => any::<bool>().prop_map(Op::OwnEdit),
        1 => any::<bool>().prop_map(Op::ConsentWritten),
        1 => Just(Op::Abandon),
        2 => any::<prop::sample::Index>().prop_map(Op::Retry),
        8 => (any::<prop::sample::Index>(), any::<u8>()).prop_map(|(at, how)| Op::Answer(at, how)),
    ]
}

/// A core with the reads and the waits on their way.
struct Driven {
    core: AgentsCore,
    reads: Vec<(AgentsResource, AgentsTicket)>,
    waits: Vec<(AgentsResource, RetryTicket)>,
}

impl Driven {
    fn take(&mut self, effects: Vec<AgentsEffect>) -> Result<(), TestCaseError> {
        for effect in effects {
            match effect {
                AgentsEffect::Read { resource, ticket, .. } => {
                    // One read of a thing at a time.
                    prop_assert!(self.reads.iter().all(|(read, _)| *read != resource));
                    self.reads.push((resource, ticket));
                }
                AgentsEffect::Retry { resource, ticket, .. } => {
                    prop_assert!(self.waits.iter().all(|(wait, _)| *wait != resource));
                    self.waits.push((resource, ticket));
                }
                AgentsEffect::CancelRetry { resource, ticket } => {
                    let held = self.waits.len();
                    self.waits.retain(|wait| *wait != (resource.clone(), ticket));
                    prop_assert_eq!(self.waits.len() + 1, held);
                }
            }
        }
        Ok(())
    }

    fn answer(
        &mut self,
        read: &(AgentsResource, AgentsTicket),
        how: u8,
    ) -> Result<(), TestCaseError> {
        let outcome = match how % 4 {
            0 => Outcome::Read { rows: u32::from(how) },
            1 => Outcome::PartlyRead,
            2 => Outcome::NotFound,
            _ => failed(),
        };
        let (_, effects) = self.core.finish(read.1, outcome.clone(), how > 100);
        // Answered again: ignored.
        prop_assert_eq!(self.core.finish(read.1, outcome, true), (Verdict::default(), vec![]));
        self.take(effects)
    }

    fn perform(&mut self, op: Op) -> Result<(), TestCaseError> {
        let core = &mut self.core;
        let effects = match op {
            Op::Apply(changes) => core.apply(changes),
            Op::Everything => core.mark_everything_stale(),
            Op::RereadStaleShown => core.reread_stale_shown(),
            Op::Show(resource, owner) => core.show(resource, owner),
            Op::Stop(resource, owner) => core.stop_showing(&resource, owner),
            Op::Refresh(resource) => core.refresh(&resource),
            Op::Reread(resource) => core.reread(&resource),
            Op::OwnEdit(has_card) => core.own_edit("a1", has_card).1,
            Op::ConsentWritten(true) => {
                core.consent_written();
                Vec::new()
            }
            Op::ConsentWritten(false) => core.consent_write_failed(),
            Op::Abandon => {
                let effects = core.abandon_requests();
                for (_, ticket) in std::mem::take(&mut self.waits) {
                    prop_assert_eq!(core.retry_due(ticket), []);
                }
                for (_, ticket) in std::mem::take(&mut self.reads) {
                    let ignored = (Verdict::default(), vec![]);
                    prop_assert_eq!(core.finish(ticket, READ, true), ignored);
                }
                effects
            }
            Op::Retry(at) => {
                if self.waits.is_empty() {
                    return Ok(());
                }
                let (_, ticket) = self.waits.remove(at.index(self.waits.len()));
                core.retry_due(ticket)
            }
            Op::Answer(at, how) => {
                if self.reads.is_empty() {
                    return Ok(());
                }
                let read = self.reads.remove(at.index(self.reads.len()));
                return self.answer(&read, how);
            }
        };
        self.take(effects)
    }
}

proptest! {
    /// Whatever happens in whatever order: no panic, one read and one wait of
    /// a thing at a time; and once every read is answered nothing is on its
    /// way, nothing shown is stale or without a value, and the line at the top
    /// is gone.
    #[test]
    fn test_everything_settles(ops in vec(any_op(), 0..80)) {
        let mut driven =
            Driven { core: AgentsCore::new(), reads: Vec::new(), waits: Vec::new() };
        for op in ops {
            driven.perform(op)?;
            for resource in resources() {
                let is_reading = driven.reads.iter().any(|(read, _)| *read == resource);
                prop_assert_eq!(driven.core.is_reading(&resource), is_reading);
            }
        }
        driven.core.set_connection(ConnectionState::Live);
        for resource in resources() {
            driven.perform(Op::Show(resource, 7))?;
        }
        driven.perform(Op::RereadStaleShown)?;
        for _ in 0..100 {
            let Some(read) = driven.reads.pop() else { break };
            driven.answer(&read, 0)?;
        }
        prop_assert!(driven.reads.is_empty());
        // A wait that a written consent left behind has nothing to do.
        for (_, ticket) in std::mem::take(&mut driven.waits) {
            prop_assert_eq!(driven.core.retry_due(ticket), vec![]);
        }
        prop_assert_eq!(driven.core.status(), None);
        for resource in resources() {
            prop_assert_eq!(driven.core.read_state(&resource), ReadState::Loaded);
            prop_assert!(!driven.core.is_stale(&resource));
        }
    }

    /// A frame delivered again, or cut in two, asks for one more read of each
    /// thing at most, and leaves the same stale.
    #[test]
    fn test_a_frame_delivered_again_asks_for_no_other_read(frame in vec(any_change(), 0..10), on_screen in vec(any::<bool>(), 14)) {
        let (mut once, mut twice) = (shown(&resources()), shown(&resources()));
        for (resource, stays) in resources().iter().zip(on_screen) {
            if !stays {
                once.stop_showing(resource, 1);
                twice.stop_showing(resource, 1);
            }
        }
        let effects = once.apply(frame.clone());
        let mut again = twice.apply(frame.clone());
        prop_assert_eq!(&again, &effects);
        again.extend(twice.apply(frame.clone()));
        prop_assert_eq!(&again, &effects, "what is on its way is not asked for twice");

        let (middle, end) = frame.split_at(frame.len() / 2);
        let mut cut = shown(&resources());
        let mut whole = shown(&resources());
        let mut cut_effects = cut.apply(middle.to_vec());
        cut_effects.extend(cut.apply(end.to_vec()));
        prop_assert_eq!(reads(&cut_effects), reads(&whole.apply(frame)));

        for resource in resources() {
            prop_assert_eq!(once.is_reading(&resource), twice.is_reading(&resource));
            // What is being read is read once more after that.
            let is_stale = once.is_stale(&resource) || once.is_reading(&resource);
            prop_assert_eq!(is_stale, twice.is_stale(&resource));
        }
    }

    /// A read from before an own edit never writes, the one after it does.
    #[test]
    fn test_a_read_from_before_an_own_edit_never_writes(edits in 1usize..4, rows in 0u32..9) {
        let mut core = shown(&[agent("a1"), AgentsResource::Spaces]);
        let first = ticket(&core.refresh(&agent("a1")));
        for _ in 0..edits {
            let (edit, _) = core.own_edit("a1", true);
            prop_assert!(edit.write_agent && edit.write_card);
        }
        let (verdict, effects) = core.finish(first, Outcome::Read { rows }, false);
        prop_assert!(!verdict.write);
        let (verdict, effects) = core.finish(ticket(&effects), Outcome::Read { rows }, false);
        prop_assert!(verdict.write);
        prop_assert_eq!(effects, vec![]);
    }
}

#[test]
fn test_the_delays_are_the_app_s() {
    assert_eq!(RETRY_DELAYS.map(|delay| delay.as_secs()), [2, 5, 15]);
}

/// The session's screens start anew: nothing of before is held, shown or
/// waited for, and no answer of before does anything.
#[test]
fn test_a_forgotten_agents_tab_holds_nothing_and_ignores_answers_of_before() {
    let mut core = shown(&[AgentsResource::Spaces]);
    let effects = core.show(agent("a1"), 1);
    let old = ticket(&effects);

    core.forget();

    assert_eq!(core.read_state(&AgentsResource::Spaces), ReadState::Loading);
    assert_eq!(core.finish(old, READ, false), (Verdict::default(), vec![]));
    assert!(!core.is_reading(&agent("a1")));
    let new = ticket(&core.show(agent("a1"), 2));
    assert!(u64::from(new) > u64::from(old), "tickets never repeat");
    assert_eq!(core.apply([approval()]), vec![], "nothing of before is shown");
}
