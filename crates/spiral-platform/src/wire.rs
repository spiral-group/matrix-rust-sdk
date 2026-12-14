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

//! The frames of the sync stream.
//!
//! A change names what changed, by id; only the values that are the same for
//! every viewer come in it. What this build does not know, or can not read, is
//! skipped.

use serde::Deserialize;
use serde_json::Value;

/// A frame of the stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SyncFrame {
    /// The stream follows from `position`. It comes first, always.
    Ready {
        /// The position the stream starts at.
        position: String,
        /// No position was sent: read what is shown, then follow.
        fresh: bool,
    },
    /// The changes since the last position.
    Changes {
        /// The position after them.
        position: String,
        /// What changed, in the server's order.
        changes: Vec<SyncChange>,
    },
    /// The log does not hold what changed since the position that was sent:
    /// read what is shown, then follow from this one.
    Limited {
        /// The position to follow from.
        position: String,
    },
}

/// One change of a frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SyncChange {
    /// One of the feed's.
    Feed(FeedChange),
    /// One of the Agents tab's.
    Agents(AgentsChange),
    /// A kind newer than this build, or one missing what it must name: nothing
    /// acts on it.
    Other {
        /// The kind on the wire.
        kind: String,
    },
}

/// A post's numbers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    /// Likes.
    pub likes: i64,
    /// Comments.
    pub comments: i64,
    /// Shares.
    pub shares: i64,
}

/// Where a post stands for this viewer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PostState {
    /// Anyone who may, sees it.
    Visible,
    /// Under review; seen by its author only.
    Held,
    /// Its author is deactivated.
    HiddenAuthor,
    /// Seen by its author only.
    Removed,
    /// Not there for this viewer.
    Gone,
    /// A state newer than this build: not available either.
    Other(String),
}

impl From<&str> for PostState {
    fn from(wire: &str) -> Self {
        match wire {
            "visible" => Self::Visible,
            "held" => Self::Held,
            "hidden_author" => Self::HiddenAuthor,
            "removed" => Self::Removed,
            "gone" => Self::Gone,
            other => Self::Other(other.to_owned()),
        }
    }
}

/// A change of the feed. Ids are lower-cased, like every id the app holds;
/// Matrix user and room ids stay as they are.
#[derive(Clone, Debug, PartialEq, Eq)]
#[expect(missing_docs, reason = "the fields are the ids of the kind's contract")]
pub enum FeedChange {
    /// `feed.post_published`
    PostPublished { post: String, author: String },
    /// `feed.post_state`, as this viewer may see it.
    PostState { post: String, state: PostState },
    /// `feed.post_updated`
    PostUpdated { post: String },
    /// `feed.counts`
    Counts { post: String, counts: Counts },
    /// `feed.comment_added`
    CommentAdded { post: String, comment: Option<String> },
    /// `feed.comment_removed`
    CommentRemoved { post: String, comment: Option<String> },
    /// `feed.viewer_like`: the person's own, from any device.
    ViewerLike { post: String, liked: bool },
    /// `feed.hidden`
    Hidden { post: String },
    /// `feed.unhidden`
    Unhidden { post: String },
    /// `feed.blocks`: the person's own blocks changed.
    Blocks,
    /// `feed.activity`
    Activity,
    /// `feed.notice`
    Notice,
}

/// A change of the Agents tab.
#[derive(Clone, Debug, PartialEq, Eq)]
#[expect(missing_docs, reason = "the fields are the ids of the kind's contract")]
pub enum AgentsChange {
    /// `agent.updated`
    AgentUpdated { agent: String, space: Option<String> },
    /// `agent.config`
    AgentConfig { agent: String },
    /// `space.updated`
    SpaceUpdated { space: String },
    /// `agent.rooms`
    AgentRooms { agent: String, room: String },
    /// `agent.tools`
    AgentTools { agent: String, room: String },
    /// `agent.activity`; no agent: every agent's.
    AgentActivity { agent: Option<String> },
    /// `agent.usage`; no agent: every agent's.
    AgentUsage { agent: Option<String> },
    /// `agent.blocks`
    AgentBlocks { agent: String },
    /// `agent.outreach`
    AgentOutreach { agent: String },
    /// `approval.changed`
    ApprovalChanged { approval: String },
    /// `verification.changed`; no agent: any agent's.
    VerificationChanged { verification: String, agent: Option<String> },
    /// `notification.visitor`
    NotificationVisitor { message: Option<String> },
    /// `notification.seen`
    NotificationSeen,
    /// `profile.public`: the agent's profile moved.
    ProfilePublic { agent: String },
}

impl SyncFrame {
    /// A frame by its event and data. `None` for one this build does not know
    /// or can not read: it is skipped and changes nothing, the position
    /// included.
    pub fn decode(event: &str, data: &str) -> Option<Self> {
        match event {
            "ready" => {
                let wire: WireReady = serde_json::from_str(data).ok()?;
                Some(Self::Ready { position: wire.position.0, fresh: wire.fresh })
            }
            "changes" => {
                let wire: WireChanges = serde_json::from_str(data).ok()?;
                let changes = wire.changes.into_iter().filter_map(SyncChange::decode).collect();
                Some(Self::Changes { position: wire.position.0, changes })
            }
            "limited" => {
                let wire: WireLimited = serde_json::from_str(data).ok()?;
                Some(Self::Limited { position: wire.position.0 })
            }
            _ => None,
        }
    }

    /// The position after this frame.
    pub fn position(&self) -> &str {
        match self {
            Self::Ready { position, .. }
            | Self::Changes { position, .. }
            | Self::Limited { position } => position,
        }
    }
}

impl SyncChange {
    /// A change on its own. `None` for one without a kind or with a field of
    /// the wrong type.
    pub fn decode(value: Value) -> Option<Self> {
        let wire: WireChange = serde_json::from_value(value).ok()?;
        // The fields are moved out below; the kind outlives them.
        let kind = wire.kind.clone();
        Some(wire.into_change().unwrap_or(Self::Other { kind }))
    }

    /// The kind on the wire.
    pub fn kind(&self) -> &str {
        match self {
            Self::Feed(change) => change.kind(),
            Self::Agents(change) => change.kind(),
            Self::Other { kind } => kind,
        }
    }
}

impl FeedChange {
    /// The kind on the wire.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::PostPublished { .. } => "feed.post_published",
            Self::PostState { .. } => "feed.post_state",
            Self::PostUpdated { .. } => "feed.post_updated",
            Self::Counts { .. } => "feed.counts",
            Self::CommentAdded { .. } => "feed.comment_added",
            Self::CommentRemoved { .. } => "feed.comment_removed",
            Self::ViewerLike { .. } => "feed.viewer_like",
            Self::Hidden { .. } => "feed.hidden",
            Self::Unhidden { .. } => "feed.unhidden",
            Self::Blocks => "feed.blocks",
            Self::Activity => "feed.activity",
            Self::Notice => "feed.notice",
        }
    }
}

impl AgentsChange {
    /// The kind on the wire.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::AgentUpdated { .. } => "agent.updated",
            Self::AgentConfig { .. } => "agent.config",
            Self::SpaceUpdated { .. } => "space.updated",
            Self::AgentRooms { .. } => "agent.rooms",
            Self::AgentTools { .. } => "agent.tools",
            Self::AgentActivity { .. } => "agent.activity",
            Self::AgentUsage { .. } => "agent.usage",
            Self::AgentBlocks { .. } => "agent.blocks",
            Self::AgentOutreach { .. } => "agent.outreach",
            Self::ApprovalChanged { .. } => "approval.changed",
            Self::VerificationChanged { .. } => "verification.changed",
            Self::NotificationVisitor { .. } => "notification.visitor",
            Self::NotificationSeen => "notification.seen",
            Self::ProfilePublic { .. } => "profile.public",
        }
    }
}

#[derive(Deserialize)]
struct WireReady {
    position: WirePosition,
    fresh: bool,
}

#[derive(Deserialize)]
struct WireChanges {
    position: WirePosition,
    /// Decoded one by one: one that does not decode is dropped, the rest
    /// stands.
    changes: Vec<Value>,
}

#[derive(Deserialize)]
struct WireLimited {
    position: WirePosition,
}

/// Opaque. A string on the wire; a number is taken as its digits. It goes back
/// in a header, so what can't stand in one, or would count as none, is no
/// position.
#[derive(Deserialize)]
#[serde(try_from = "WirePositionValue")]
struct WirePosition(String);

#[derive(Deserialize)]
#[serde(untagged)]
enum WirePositionValue {
    Text(String),
    Number(i64),
}

impl TryFrom<WirePositionValue> for WirePosition {
    type Error = &'static str;

    fn try_from(value: WirePositionValue) -> Result<Self, Self::Error> {
        let position = match value {
            WirePositionValue::Text(text) => text,
            WirePositionValue::Number(number) => number.to_string(),
        };
        if position.trim().is_empty() || position.contains(char::is_control) {
            return Err("not a position");
        }
        Ok(Self(position))
    }
}

#[derive(Deserialize)]
struct WireChange {
    kind: String,
    post: Option<String>,
    author: Option<String>,
    state: Option<String>,
    likes: Option<i64>,
    comments: Option<i64>,
    shares: Option<i64>,
    comment: Option<String>,
    // Not used, but a wrong type in it drops the change, as on iOS.
    #[serde(rename = "parent")]
    _parent: Option<String>,
    liked: Option<bool>,
    agent: Option<String>,
    space: Option<String>,
    room: Option<String>,
    approval: Option<String>,
    verification: Option<String>,
    message: Option<String>,
}

impl WireChange {
    /// `None` for a kind this build does not know, or one missing what it must
    /// name.
    fn into_change(self) -> Option<SyncChange> {
        let lowercase = |id: Option<String>| id.map(|id| id.to_lowercase());
        let post = lowercase(self.post);
        let comment = lowercase(self.comment);
        let agent = lowercase(self.agent);
        let space = lowercase(self.space);

        let feed = |change| Some(SyncChange::Feed(change));
        let agents = |change| Some(SyncChange::Agents(change));
        match self.kind.as_str() {
            "feed.post_published" => {
                feed(FeedChange::PostPublished { post: post?, author: self.author? })
            }
            "feed.post_state" => feed(FeedChange::PostState {
                post: post?,
                state: PostState::from(self.state?.as_str()),
            }),
            "feed.post_updated" => feed(FeedChange::PostUpdated { post: post? }),
            "feed.counts" => feed(FeedChange::Counts {
                post: post?,
                counts: Counts {
                    likes: self.likes?,
                    comments: self.comments?,
                    shares: self.shares?,
                },
            }),
            "feed.comment_added" => feed(FeedChange::CommentAdded { post: post?, comment }),
            "feed.comment_removed" => feed(FeedChange::CommentRemoved { post: post?, comment }),
            "feed.viewer_like" => feed(FeedChange::ViewerLike { post: post?, liked: self.liked? }),
            "feed.hidden" => feed(FeedChange::Hidden { post: post? }),
            "feed.unhidden" => feed(FeedChange::Unhidden { post: post? }),
            "feed.blocks" => feed(FeedChange::Blocks),
            "feed.activity" => feed(FeedChange::Activity),
            "feed.notice" => feed(FeedChange::Notice),
            "agent.updated" => agents(AgentsChange::AgentUpdated { agent: agent?, space }),
            "agent.config" => agents(AgentsChange::AgentConfig { agent: agent? }),
            "space.updated" => agents(AgentsChange::SpaceUpdated { space: space? }),
            "agent.rooms" => agents(AgentsChange::AgentRooms { agent: agent?, room: self.room? }),
            "agent.tools" => agents(AgentsChange::AgentTools { agent: agent?, room: self.room? }),
            "agent.activity" => agents(AgentsChange::AgentActivity { agent }),
            "agent.usage" => agents(AgentsChange::AgentUsage { agent }),
            "agent.blocks" => agents(AgentsChange::AgentBlocks { agent: agent? }),
            "agent.outreach" => agents(AgentsChange::AgentOutreach { agent: agent? }),
            "approval.changed" => {
                agents(AgentsChange::ApprovalChanged { approval: lowercase(self.approval)? })
            }
            "verification.changed" => agents(AgentsChange::VerificationChanged {
                verification: lowercase(self.verification)?,
                agent,
            }),
            "notification.visitor" => {
                agents(AgentsChange::NotificationVisitor { message: lowercase(self.message) })
            }
            "notification.seen" => agents(AgentsChange::NotificationSeen),
            "profile.public" => agents(AgentsChange::ProfilePublic { agent: agent? }),
            _ => None,
        }
    }
}
