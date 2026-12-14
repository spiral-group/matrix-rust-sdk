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

//! The backend's side of the contract (R1 § 9, 6): its frames as it writes
//! them decode, and every kind it can send is one this crate knows.

use std::collections::BTreeSet;

use sha2::{Digest, Sha256};
use spiral_platform::{
    sse::SseParser,
    wire::{AgentsChange, SyncChange, SyncFrame},
};

/// A byte-for-byte copy of `matrix-agent-platform`
/// `tests/contract/platform-sync.sse`, which the backend writes from its own
/// types (`src/api/routes/sync.rs` `contract_fixture`, at 7fcef847).
const FRAMES: &[u8] = include_bytes!("contract/changes.sse");

/// The SHA-256 of that file, so a hand edit here fails.
const FRAMES_SHA256: &str = "bb25f23cb16e2d61f0fd5675509ba79025f2bf187b1578ada81ccba9df4bb59b";

/// `matrix-agent-platform` `src/domain/sync.rs` `pub mod kind`, at fceaa7a0.
const BACKEND_KINDS: [&str; 26] = [
    "feed.post_published",
    "feed.post_state",
    "feed.post_updated",
    "feed.counts",
    "feed.comment_added",
    "feed.comment_removed",
    "feed.viewer_like",
    "feed.hidden",
    "feed.unhidden",
    "feed.blocks",
    "feed.activity",
    "feed.notice",
    "agent.updated",
    "agent.config",
    "space.updated",
    "agent.rooms",
    "agent.tools",
    "agent.activity",
    "agent.usage",
    "agent.blocks",
    "agent.outreach",
    "approval.changed",
    "verification.changed",
    "notification.visitor",
    "notification.seen",
    "profile.public",
];

fn frames() -> Vec<SyncFrame> {
    let mut events = Vec::new();
    SseParser::new().push(FRAMES, &mut events).unwrap();
    events.iter().map(|event| SyncFrame::decode(&event.event, &event.data).unwrap()).collect()
}

#[test]
fn test_the_fixture_is_the_backends_file_unedited() {
    let sha256: String = Sha256::digest(FRAMES).iter().map(|byte| format!("{byte:02x}")).collect();

    assert_eq!(
        sha256, FRAMES_SHA256,
        "tests/contract/changes.sse is not the backend's file: copy it again, byte for byte, \
         from matrix-agent-platform/tests/contract/platform-sync.sse and pin its SHA-256 here"
    );
}

#[test]
fn test_the_backends_frames_decode_in_order() {
    let positions: Vec<_> = frames().iter().map(|frame| frame.position().to_owned()).collect();

    assert_eq!(positions, ["8123-0", "8125-4417", "8126-4431", "8200-0"]);
}

#[test]
fn test_the_backends_usage_change_names_its_agent() {
    let usage: Vec<_> = frames()
        .into_iter()
        .filter_map(|frame| match frame {
            SyncFrame::Changes { changes, .. } => Some(changes),
            _ => None,
        })
        .flatten()
        .filter_map(|change| match change {
            SyncChange::Agents(AgentsChange::AgentUsage { agent }) => Some(agent),
            _ => None,
        })
        .collect();

    assert_eq!(usage, [Some("7d0f5c2e-1a2b-4c3d-8e9f-0a1b2c3d4e5f".to_owned())]);
}

#[test]
fn test_every_kind_the_backend_sends_is_known_with_what_it_must_name() {
    let mut known = BTreeSet::new();
    for frame in frames() {
        let SyncFrame::Changes { changes, .. } = frame else { continue };
        for change in changes {
            let kind = match &change {
                SyncChange::Feed(change) => change.kind(),
                SyncChange::Agents(change) => change.kind(),
                SyncChange::Other { kind } => panic!("{kind} is not known"),
            };
            assert!(known.insert(kind), "{kind} twice");
        }
    }

    assert_eq!(known, BTreeSet::from(BACKEND_KINDS));
}
