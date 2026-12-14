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

//! The feed's merge rules: what the app read of posts, lists and comments,
//! what the stream said since, and what the person sent that the server has
//! not answered yet.
//!
//! A change either sets a value (counts, a state, the person's like) or marks
//! a post or a list stale. A stale thing on screen is read again once,
//! coalesced; one off screen is read when it shows. A failed read leaves what
//! was shown.
//!
//! Ids of posts and comments are lower-case UUIDv7s, which sort by time.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, btree_map};

use crate::{
    connection::{ConnectionState, SyncStatus},
    error::FailureCode,
    wire::{Counts, FeedChange, PostState},
};

/// The "new posts" pill counts at most this many.
pub const NEW_POSTS_CAP: usize = 99;

/// The posts the pill remembers. Beyond them it counts no more, and shows its
/// cap all the same.
pub const NEW_POSTS_KEPT: usize = 1_000;

/// The posts whose facts are kept.
pub const FACTS_CAP: usize = 5_000;

/// Names a request, so that its answer finds it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct FeedTicket(u64);

impl From<u64> for FeedTicket {
    fn from(ticket: u64) -> Self {
        Self(ticket)
    }
}

impl From<FeedTicket> for u64 {
    fn from(ticket: FeedTicket) -> Self {
        ticket.0
    }
}

/// Names a screen that shows something. The app counts them up.
pub type Owner = u64;

/// A list the person can have on screen.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FeedList {
    /// Everyone's posts.
    Latest,
    /// The person's own posts in every state.
    OwnPosts,
    /// One author's posts, by their MXID.
    Author(String),
    /// A post's comments.
    Comments(String),
    /// Who liked a post.
    Likers(String),
    /// The person's activity.
    Activity,
    /// The moderation notices.
    Notices,
}

/// What the bell counts. It is read with its list when that shows, else on its
/// own.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Badge {
    /// Unread activity.
    Activity,
    /// Unread notices.
    Notices,
}

impl Badge {
    const ALL: [Self; 2] = [Self::Activity, Self::Notices];

    fn list(self) -> FeedList {
        match self {
            Self::Activity => FeedList::Activity,
            Self::Notices => FeedList::Notices,
        }
    }

    fn of(list: &FeedList) -> Option<Self> {
        match list {
            FeedList::Activity => Some(Self::Activity),
            FeedList::Notices => Some(Self::Notices),
            _ => None,
        }
    }
}

/// A list as it was read.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FeedListValues {
    /// The ids, in order.
    pub ids: Vec<String>,
    /// Where the next page starts; `None` at the end.
    pub next_cursor: Option<String>,
}

/// The person's like and the number of likes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Likes {
    /// The number of likes.
    pub likes: i64,
    /// The person likes the post.
    pub liked: bool,
}

/// What merges of a post.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PostValues {
    /// Its id.
    pub id: String,
    /// Its author's MXID.
    pub author_id: String,
    /// The person is its author.
    pub is_author: bool,
    /// Where it stands.
    pub state: PostState,
    /// Its numbers.
    pub counts: Counts,
    /// The person likes it.
    pub liked: bool,
    /// The person hid it.
    pub hidden: bool,
}

impl PostValues {
    fn likes(&self) -> Likes {
        Likes { likes: self.counts.likes, liked: self.liked }
    }

    fn set_likes(&mut self, likes: Likes) {
        self.counts.likes = likes.likes;
        self.liked = likes.liked;
    }
}

/// What merges of a comment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommentValues {
    /// Its id.
    pub id: String,
    /// Anyone sees it, so it counts on the post.
    pub is_visible: bool,
    /// The comment it replies to.
    pub reply_to: Option<String>,
}

/// Where something the person sent stands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Delivery {
    /// On its way.
    Sending,
    /// It stays on screen with Retry.
    Failed(FailureCode),
}

/// A post on its way.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingPost {
    /// The idempotency key, which is the composer's draft key.
    pub key: String,
    /// Where it stands.
    pub delivery: Delivery,
}

/// A comment on its way.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingComment {
    /// The idempotency key.
    pub key: String,
    /// The post it is on.
    pub post: String,
    /// Where it stands.
    pub delivery: Delivery,
}

/// The answer to [`FeedEffect::ReadPost`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PostAnswer {
    /// The post.
    Read(PostValues),
    /// It is not there for this viewer.
    NotFound,
    /// No answer.
    Failed,
}

/// The answer to [`FeedEffect::CreatePost`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CreatePostAnswer {
    /// The post as the server made it.
    Made(PostValues),
    /// An earlier text was made with the key; this one gets another.
    KeyReused {
        /// The key this text is sent with from now on.
        new_key: String,
    },
    /// Refused, or no answer.
    Failed(FailureCode),
}

/// The answer to [`FeedEffect::CreateComment`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CreateCommentAnswer {
    /// The comment as the server made it.
    Made(CommentValues),
    /// Refused, or no answer.
    Failed(FailureCode),
}

/// How a like ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LikeOutcome {
    /// The server's answer.
    Answered(Likes),
    /// Refused: what was shown before it.
    Refused {
        /// What to go back to.
        rollback: Likes,
    },
}

/// What to do. Every ticket must be answered once, also when the request was
/// cancelled: what it reads isn't read again before. A ticket answered twice
/// is ignored. If answers are lost, [`FeedCore::abandon_requests`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FeedEffect {
    /// Read a list that is shown, [`FeedCore::set_list`] it, then
    /// [`FeedCore::finish_list`].
    ReadList {
        /// The list.
        list: FeedList,
        /// For the answer.
        ticket: FeedTicket,
    },
    /// Read one post, then [`FeedCore::finish_post`].
    ReadPost {
        /// The post.
        post: String,
        /// For the answer.
        ticket: FeedTicket,
    },
    /// Read a badge's count, then [`FeedCore::finish_badge`].
    ReadBadge {
        /// The badge.
        badge: Badge,
        /// For the answer.
        ticket: FeedTicket,
    },
    /// Send the post with this key, then [`FeedCore::finish_create_post`].
    CreatePost {
        /// The pending post.
        key: String,
        /// For the answer.
        ticket: FeedTicket,
    },
    /// Send the comment with this key, then
    /// [`FeedCore::finish_create_comment`].
    CreateComment {
        /// The pending comment.
        key: String,
        /// The post it is on.
        post: String,
        /// For the answer.
        ticket: FeedTicket,
    },
    /// Save the text that had `previous_key` as the draft with `key`, if the
    /// draft is still the one with `previous_key`: one the person wrote since
    /// is theirs and stays.
    SaveDraft {
        /// The draft's key.
        key: String,
        /// The key the text had.
        previous_key: String,
    },
    /// Delete the draft, if it is the one with this key and holds the text
    /// the row had: a longer text the person kept typing under the key (too
    /// long to post yet) is theirs and stays.
    DeleteDraft {
        /// The draft's key.
        key: String,
    },
}

type Effects = Vec<FeedEffect>;

/// What the stream, or the person's own confirmed action, said of a post last.
/// A read that may have started before it must not undo it.
#[derive(Clone, Debug, Default)]
struct PostFacts {
    state: Option<PostState>,
    counts: Option<Counts>,
    hidden: Option<bool>,
    liked: Option<bool>,
    /// The last write. The post's entry in the index of writes.
    version: u64,
    counts_version: u64,
    liked_version: u64,
}

impl PostFacts {
    fn set_counts(&mut self, counts: Counts) {
        self.counts = Some(counts);
        self.counts_version = self.version;
    }

    fn set_liked(&mut self, liked: bool) {
        self.liked = Some(liked);
        self.liked_version = self.version;
    }

    /// The like as it was said after `clock`, over `likes`.
    fn likes_said_since(&self, clock: u64, likes: Likes) -> Likes {
        let counts = self.counts.filter(|_| self.counts_version > clock);
        let liked = self.liked.filter(|_| self.liked_version > clock);
        Likes {
            likes: counts.map_or(likes.likes, |counts| counts.likes),
            liked: liked.unwrap_or(likes.liked),
        }
    }

    /// What was said of the like, with when; the rest is `counts`, a read's.
    fn keep_like_over(&mut self, counts: Counts) {
        self.state = None;
        self.hidden = None;
        if let Some(said) = &mut self.counts {
            *said = Counts { likes: said.likes, ..counts };
        }
    }

    fn apply_to(&self, post: &mut PostValues) {
        if let Some(state) = &self.state {
            post.state = state.clone();
        }
        if let Some(counts) = self.counts {
            post.counts = counts;
        }
        if let Some(hidden) = self.hidden {
            post.hidden = hidden;
        }
        if let Some(liked) = self.liked {
            post.liked = liked;
        }
    }
}

/// The facts of the posts last written, with the clock of their writes.
#[derive(Debug)]
struct Facts {
    by_post: HashMap<String, PostFacts>,
    by_version: BTreeMap<u64, String>,
    clock: u64,
    cap: usize,
}

impl Facts {
    fn with_cap(cap: usize) -> Self {
        Self { by_post: HashMap::new(), by_version: BTreeMap::new(), clock: 0, cap }
    }

    fn get(&self, post: &str) -> Option<&PostFacts> {
        self.by_post.get(post)
    }

    fn version(&self, post: &str) -> Option<u64> {
        self.get(post).map(|facts| facts.version)
    }

    /// Writes a fact and answers with the post whose facts went for it.
    fn record(&mut self, post: &str, write: impl FnOnce(&mut PostFacts)) -> Option<String> {
        self.clock += 1;
        let facts = self.by_post.entry(post.to_owned()).or_default();
        self.by_version.remove(&facts.version);
        // First: the fields written below are stamped with this write.
        facts.version = self.clock;
        write(facts);
        self.by_version.insert(self.clock, post.to_owned());

        if self.by_post.len() <= self.cap {
            return None;
        }
        let (_, oldest) = self.by_version.pop_first()?;
        self.by_post.remove(&oldest);
        Some(oldest)
    }

    fn keep_like_over(&mut self, post: &str, counts: Counts) {
        if let Some(facts) = self.by_post.get_mut(post) {
            facts.keep_like_over(counts);
        }
    }

    fn remove(&mut self, post: &str) {
        if let Some(facts) = self.by_post.remove(post) {
            self.by_version.remove(&facts.version);
        }
    }

    fn clear(&mut self) {
        self.by_post.clear();
        self.by_version.clear();
    }
}

/// A read on its way.
#[derive(Debug)]
struct Read {
    is_catch_up: bool,
    /// What it reads changed meanwhile: one more read after it.
    again: bool,
    /// A resumed stream came while it was on its way: one more read if it
    /// fails, as a stale screen gets on a resumed stream.
    again_if_failed: bool,
}

#[derive(Debug)]
struct PostRead {
    read: Read,
    /// The version of the post's facts when it started.
    facts_version: Option<u64>,
}

#[derive(Clone, Debug)]
enum Request {
    List(FeedList),
    Post(String),
    Badge(Badge),
    CreatePost { key: String },
    CreateComment { key: String },
}

/// A badge read on its way.
#[derive(Debug, Default)]
struct BadgeRead {
    /// What it counts changed meanwhile: one more read after it, as a list's
    /// `Read::again`.
    again: bool,
    /// A resumed stream came while it was on its way: one more read if it
    /// fails, as a list's and a post's.
    again_if_failed: bool,
}

/// The feed of a session.
#[derive(Debug)]
pub struct FeedCore {
    me: String,
    posts: HashMap<String, PostValues>,
    comments: HashMap<String, CommentValues>,
    lists: BTreeMap<FeedList, FeedListValues>,
    /// Newest first.
    pending_posts: Vec<PendingPost>,
    /// Oldest first.
    pending_comments: Vec<PendingComment>,
    /// Posts published after Latest was read.
    new_posts: HashSet<String>,
    connection: ConnectionState,
    /// Catch-up reads on their way.
    catch_up: usize,

    /// The facts' clock when each like on its way began.
    likes_in_flight: HashMap<String, u64>,
    facts: Facts,
    stale_lists: BTreeSet<FeedList>,
    /// Lists a screen showed this session. A first read of theirs may be on
    /// its way, which the app performs on its own: a change marks them as if
    /// they were held. Only `forget` clears it.
    seen_lists: BTreeSet<FeedList>,
    stale_posts: HashSet<String>,
    /// Someone else's posts seen before and released since: the
    /// `feed.post_published` that follows is no new post.
    released_posts: HashSet<String>,
    shown_lists: BTreeMap<FeedList, BTreeSet<Owner>>,
    shown_posts: BTreeMap<String, BTreeSet<Owner>>,

    list_reads: BTreeMap<FeedList, Read>,
    post_reads: HashMap<String, PostRead>,
    /// The badges on their way.
    badge_reads: BTreeMap<Badge, BadgeRead>,
    /// The badges read in this session.
    badges_read: BTreeSet<Badge>,
    /// The badges whose last read failed: read again on a resumed stream.
    failed_badges: BTreeSet<Badge>,
    /// The posts whose own last read failed: read again on a resumed stream
    /// while shown. A post a list holds is otherwise read with the list.
    failed_posts: HashSet<String>,
    /// Keys a post was sent with: the server may hold a post made with them.
    /// A key a row left (`KeyReused`, `revise_post`) stays: it is only asked
    /// about for a row under it, and a row back under it (`restore_post`) was
    /// sent with it. Gone with the row (`Made`, `discard_post`) or `forget`.
    sent_post_keys: HashSet<String>,
    requests: HashMap<FeedTicket, Request>,
    last_ticket: FeedTicket,
}

impl FeedCore {
    /// The feed of the person with this MXID.
    pub fn new(me: impl Into<String>) -> Self {
        Self::with_facts_cap(me, FACTS_CAP)
    }

    /// The same with the facts of at most `cap` posts.
    pub fn with_facts_cap(me: impl Into<String>, cap: usize) -> Self {
        Self {
            me: me.into(),
            posts: HashMap::new(),
            comments: HashMap::new(),
            lists: BTreeMap::new(),
            pending_posts: Vec::new(),
            pending_comments: Vec::new(),
            new_posts: HashSet::new(),
            connection: ConnectionState::Idle,
            catch_up: 0,
            likes_in_flight: HashMap::new(),
            facts: Facts::with_cap(cap),
            stale_lists: BTreeSet::new(),
            seen_lists: BTreeSet::new(),
            stale_posts: HashSet::new(),
            released_posts: HashSet::new(),
            shown_lists: BTreeMap::new(),
            shown_posts: BTreeMap::new(),
            list_reads: BTreeMap::new(),
            post_reads: HashMap::new(),
            badge_reads: BTreeMap::new(),
            badges_read: BTreeSet::new(),
            failed_badges: BTreeSet::new(),
            failed_posts: HashSet::new(),
            sent_post_keys: HashSet::new(),
            requests: HashMap::new(),
            last_ticket: FeedTicket::default(),
        }
    }

    // What is held

    /// A post.
    pub fn post(&self, id: &str) -> Option<&PostValues> {
        self.posts.get(id)
    }

    /// A comment.
    pub fn comment(&self, id: &str) -> Option<&CommentValues> {
        self.comments.get(id)
    }

    /// A list; `None` before it was read.
    pub fn list(&self, list: &FeedList) -> Option<&FeedListValues> {
        self.lists.get(list)
    }

    /// The posts on their way, newest first.
    pub fn pending_posts(&self) -> &[PendingPost] {
        &self.pending_posts
    }

    /// The comments on their way, of every post, oldest first.
    pub fn pending_comments(&self) -> &[PendingComment] {
        &self.pending_comments
    }

    /// What the pill shows.
    pub fn new_posts_count(&self) -> usize {
        self.new_posts.len().min(NEW_POSTS_CAP)
    }

    /// The line at the top of the feed's screens.
    pub fn status(&self) -> Option<SyncStatus> {
        self.connection.status(self.catch_up > 0)
    }

    /// The list is read again when it shows.
    pub fn is_stale(&self, list: &FeedList) -> bool {
        self.stale_lists.contains(list)
    }

    /// A like of the post is on its way.
    pub fn is_like_in_flight(&self, post: &str) -> bool {
        self.likes_in_flight.contains_key(post)
    }

    // Writes from reads

    /// Posts as a read gave them. What the stream said since wins; a like on
    /// its way keeps what the app shows for it.
    pub fn upsert(&mut self, posts: impl IntoIterator<Item = PostValues>) {
        for mut post in posts {
            if let Some(facts) = self.facts.get(&post.id) {
                facts.apply_to(&mut post);
            }
            if self.likes_in_flight.contains_key(&post.id)
                && let Some(shown) = self.posts.get(&post.id)
            {
                post.set_likes(shown.likes());
            }
            self.stale_posts.remove(&post.id);
            self.failed_posts.remove(&post.id);
            self.posts.insert(post.id.clone(), post);
        }
    }

    /// Comments as a read gave them.
    pub fn upsert_comments(&mut self, comments: impl IntoIterator<Item = CommentValues>) {
        for comment in comments {
            self.comments.insert(comment.id.clone(), comment);
        }
    }

    /// A list as it was read, without the posts the stream took out of it
    /// since. A post that isn't held stays in it.
    ///
    /// A mark made while the list was off screen stays: the page may have
    /// been read before the change, and only a read the core starts clears a
    /// mark. Such a page set its badge from before the change too, so the
    /// badge is read again after it.
    pub fn set_list(
        &mut self,
        list: FeedList,
        mut ids: Vec<String>,
        next_cursor: Option<String>,
    ) -> Vec<FeedEffect> {
        let mut effects = Vec::new();
        ids.retain(|id| self.is_listable(id, &list));
        if !self.is_list_shown(&list)
            && self.stale_lists.contains(&list)
            && let Some(badge) = Badge::of(&list)
        {
            self.reread_badge(badge, &mut effects);
        }
        if list == FeedList::Latest {
            // What the person sees now is read: the pill counts from here.
            for id in &ids {
                self.new_posts.remove(id);
            }
        }
        self.lists.insert(list, FeedListValues { ids, next_cursor });
        effects
    }

    /// Posts read above the top of Latest that don't move it: for the pill.
    pub fn add_new_posts(&mut self, ids: impl IntoIterator<Item = String>) {
        for id in ids {
            self.add_new_post(id);
        }
    }

    fn add_new_post(&mut self, id: String) {
        if self.new_posts.len() < NEW_POSTS_KEPT && !self.holds(&FeedList::Latest, &id) {
            self.new_posts.insert(id);
        }
    }

    /// The pill was tapped, or Latest was read from its top.
    pub fn clear_new_posts(&mut self) {
        self.new_posts.clear();
    }

    // What is shown

    /// A screen shows the list: what went stale off screen is read now.
    pub fn show_list(&mut self, list: FeedList, owner: Owner) -> Vec<FeedEffect> {
        let mut effects = Vec::new();
        self.seen_lists.insert(list.clone());
        self.shown_lists.entry(list.clone()).or_default().insert(owner);
        self.reread_list_if_shown(&list, false, &mut effects);
        effects
    }

    /// A screen no longer shows the list.
    pub fn stop_showing_list(&mut self, list: &FeedList, owner: Owner) {
        if let Some(owners) = self.shown_lists.get_mut(list) {
            owners.remove(&owner);
            if owners.is_empty() {
                self.shown_lists.remove(list);
            }
        }
    }

    /// A screen shows the post on its own.
    pub fn show_post(&mut self, post: &str, owner: Owner) -> Vec<FeedEffect> {
        let mut effects = Vec::new();
        self.shown_posts.entry(post.to_owned()).or_default().insert(owner);
        self.reread_post_if_shown(post, false, &mut effects);
        effects
    }

    /// A screen no longer shows the post on its own.
    pub fn stop_showing_post(&mut self, post: &str, owner: Owner) {
        if let Some(owners) = self.shown_posts.get_mut(post) {
            owners.remove(&owner);
            if owners.is_empty() {
                self.shown_posts.remove(post);
            }
        }
    }

    // The stream

    /// The connection's state was set, to the same one too.
    pub fn set_connection(&mut self, state: ConnectionState) -> Vec<FeedEffect> {
        let mut effects = Vec::new();
        self.connection = state;
        // A stream that never gets ready would leave the bell unread.
        if matches!(state, ConnectionState::Waiting { .. } | ConnectionState::Refused) {
            for badge in Badge::ALL {
                if !self.badges_read.contains(&badge) && !self.is_list_shown(&badge.list()) {
                    self.read_badge(badge, &mut effects);
                }
            }
        }
        effects
    }

    /// Changes were missed: anything may be different. What is shown is read
    /// now, the rest when it shows.
    pub fn mark_everything_stale(&mut self) -> Vec<FeedEffect> {
        let mut effects = Vec::new();
        // What the stream said is no newer than the reads that follow.
        self.facts.clear();
        self.stale_lists.extend(self.lists.keys().cloned());
        self.stale_lists.extend(self.shown_lists.keys().cloned());
        self.stale_lists.extend(self.seen_lists.iter().cloned());
        self.stale_posts.extend(self.posts.keys().cloned());

        let shown_lists: Vec<_> = self.shown_lists.keys().cloned().collect();
        for list in &shown_lists {
            self.reread_list_if_shown(list, true, &mut effects);
        }
        // A post in a list being read comes with it.
        let shown_posts: Vec<_> = self
            .shown_posts
            .keys()
            .filter(|post| !shown_lists.iter().any(|list| self.holds(list, post)))
            .cloned()
            .collect();
        for post in shown_posts {
            self.reread_post_if_shown(&post, true, &mut effects);
        }
        // A badge on its way may have been answered before what was missed:
        // read once more after it, as a list.
        for badge in Badge::ALL {
            if !self.is_list_shown(&badge.list()) {
                self.reread_badge(badge, &mut effects);
            }
        }
        effects
    }

    /// A resumed stream or the return to the foreground: a shown list that is
    /// stale (its read failed, while the stream was down or before), a post
    /// whose own read failed while it shows, and a badge whose read failed
    /// are read now; one on its way is read once more if it fails. A post a
    /// list holds is not read on its own for being stale: the list's reads
    /// bring it, and a long list kept past its first page would otherwise be
    /// read post by post. The Agents tab's rule, which the feed lacked (W4
    /// § 8.1, 1.0.4 defect 19).
    pub fn reread_stale_shown(&mut self) -> Vec<FeedEffect> {
        let mut effects = Vec::new();
        let lists: Vec<_> = self.shown_lists.keys().cloned().collect();
        for list in &lists {
            if let Some(read) = self.list_reads.get_mut(list) {
                read.again_if_failed = true;
            } else if self.stale_lists.contains(list) {
                self.reread_list_if_shown(list, false, &mut effects);
            }
        }
        let mut posts: Vec<_> = self
            .stale_posts
            .iter()
            // A post on its way is read once more if it fails, as below.
            .filter(|post| {
                self.shown_posts.contains_key(*post)
                    || self.failed_posts.contains(*post)
                    || self.post_reads.contains_key(*post)
            })
            .filter(|post| self.is_post_shown(post))
            // A post in a list being read comes with it.
            .filter(|post| !self.list_reads.keys().any(|list| self.holds(list, post)))
            .cloned()
            .collect();
        posts.sort_unstable();
        for post in posts {
            if let Some(PostRead { read, .. }) = self.post_reads.get_mut(&post) {
                read.again_if_failed = true;
            } else {
                self.reread_post_if_shown(&post, false, &mut effects);
            }
        }
        for badge in Badge::ALL {
            if self.is_list_shown(&badge.list()) {
                continue;
            }
            if let Some(read) = self.badge_reads.get_mut(&badge) {
                read.again_if_failed = true;
            } else if self.failed_badges.contains(&badge) {
                self.read_badge(badge, &mut effects);
            }
        }
        effects
    }

    /// Changes of the stream, in its order.
    pub fn apply(&mut self, changes: impl IntoIterator<Item = FeedChange>) -> Vec<FeedEffect> {
        let mut effects = Vec::new();
        for change in changes {
            self.apply_one(change, &mut effects);
        }
        effects
    }

    fn apply_one(&mut self, change: FeedChange, effects: &mut Effects) {
        match change {
            FeedChange::PostPublished { post, author } => {
                self.post_published(post, author, effects);
            }
            FeedChange::PostState { post, state } => self.post_state(&post, state, effects),
            FeedChange::PostUpdated { post } => self.mark_post_stale(&post, effects),
            FeedChange::Counts { post, counts } => self.counts(post, counts, effects),
            FeedChange::CommentAdded { post, .. } | FeedChange::CommentRemoved { post, .. } => {
                self.mark_list_stale(FeedList::Comments(post), effects);
            }
            FeedChange::ViewerLike { post, liked } => {
                self.record(&post, |facts| facts.set_liked(liked), effects);
                if !self.likes_in_flight.contains_key(&post)
                    && let Some(post) = self.posts.get_mut(&post)
                {
                    post.liked = liked;
                }
            }
            FeedChange::Hidden { post } => self.apply_hidden(&post, true, effects),
            FeedChange::Unhidden { post } => self.apply_hidden(&post, false, effects),
            FeedChange::Blocks => {
                // A list a screen showed but whose first page isn't held yet
                // is marked like a held one: that page may predate the block.
                let mut lists: BTreeSet<_> = self
                    .lists
                    .keys()
                    .chain(self.shown_lists.keys())
                    .chain(self.seen_lists.iter())
                    .cloned()
                    .collect();
                // A block moves the server's unread count both ways, so the
                // Feed badge is read as on `FeedChange::Activity`, also when
                // Activity was never held this session.
                lists.insert(FeedList::Activity);
                for list in lists {
                    if list != FeedList::Notices {
                        self.mark_list_stale(list, effects);
                    }
                }
            }
            FeedChange::Activity => self.mark_list_stale(FeedList::Activity, effects),
            FeedChange::Notice => self.mark_list_stale(FeedList::Notices, effects),
        }
    }

    fn post_published(&mut self, post: String, author: String, effects: &mut Effects) {
        let is_released = self.released_posts.remove(&post);
        let is_mine = author == self.me || self.posts.get(&post).is_some_and(|post| post.is_author);
        if !is_released && !is_mine {
            self.add_new_post(post);
        }
        let is_me = author == self.me;
        self.mark_list_stale(FeedList::Author(author), effects);
        if is_me {
            self.mark_list_stale(FeedList::OwnPosts, effects);
        }
    }

    fn post_state(&mut self, id: &str, state: PostState, effects: &mut Effects) {
        let is_visible = state == PostState::Visible;
        if !is_visible {
            self.new_posts.remove(id);
            self.released_posts.remove(id);
        }
        self.record(id, |facts| facts.state = Some(state.clone()), effects);
        let Some(post) = self.posts.get_mut(id) else { return };
        let was_visible = post.state == PostState::Visible;
        let needs_reason = matches!(state, PostState::Held | PostState::Removed);
        post.state = state;
        let (is_author, is_hidden) = (post.is_author, post.hidden);
        let author_list = FeedList::Author(post.author_id.clone());

        if !is_visible {
            self.remove_from_lists(id, is_author);
            if is_author && needs_reason {
                // The author's banner says why: that comes with the post.
                self.mark_post_stale(id, effects);
            }
            return;
        }
        if was_visible {
            return;
        }
        // Released.
        if !is_author {
            self.released_posts.insert(id.to_owned());
            // An open post screen reads it again: a block hides it there too.
            self.mark_post_stale(id, effects);
        }
        if is_hidden {
            return;
        }
        if is_author {
            self.insert_in_place(id, &FeedList::Latest);
            self.insert_in_place(id, &author_list);
        } else {
            // Only the server knows the blocks both ways and the languages.
            self.mark_list_stale(FeedList::Latest, effects);
            self.mark_list_stale(author_list, effects);
        }
    }

    fn counts(&mut self, id: String, counts: Counts, effects: &mut Effects) {
        self.record(&id, |facts| facts.set_counts(counts), effects);
        let Some(post) = self.posts.get_mut(&id) else { return };
        let likes_moved = post.counts.likes != counts.likes;
        // A like on its way shows the app's count until its answer.
        let likes =
            if self.likes_in_flight.contains_key(&id) { post.counts.likes } else { counts.likes };
        post.counts = Counts { likes, ..counts };
        if likes_moved {
            self.mark_list_stale(FeedList::Likers(id), effects);
        }
    }

    // The answers of reads

    /// The list a [`FeedEffect::ReadList`] ticket reads, while its answer is
    /// awaited: an answer to anything else writes nothing.
    pub fn awaited_list(&self, ticket: FeedTicket) -> Option<FeedList> {
        match self.requests.get(&ticket)? {
            Request::List(list) => Some(list.clone()),
            _ => None,
        }
    }

    /// A list was read (and set), or could not be.
    pub fn finish_list(&mut self, ticket: FeedTicket, is_read: bool) -> Vec<FeedEffect> {
        let mut effects = Vec::new();
        let Some(Request::List(list)) = self.requests.get(&ticket).cloned() else {
            return effects;
        };
        self.requests.remove(&ticket);
        let Some(read) = self.list_reads.remove(&list) else { return effects };
        self.end_catch_up(&read);
        if !is_read {
            // Read when it next shows; what is shown stays.
            self.stale_lists.insert(list.clone());
        }
        if read.again || (!is_read && read.again_if_failed) {
            self.stale_lists.insert(list.clone());
            self.reread_list_if_shown(&list, false, &mut effects);
        }
        effects
    }

    /// A post was read, or could not be.
    pub fn finish_post(&mut self, ticket: FeedTicket, answer: PostAnswer) -> Vec<FeedEffect> {
        let mut effects = Vec::new();
        let Some(Request::Post(id)) = self.requests.get(&ticket).cloned() else {
            return effects;
        };
        self.requests.remove(&ticket);
        let Some(PostRead { read, facts_version }) = self.post_reads.remove(&id) else {
            return effects;
        };
        self.end_catch_up(&read);
        let answer_failed = matches!(answer, PostAnswer::Failed);
        match answer {
            PostAnswer::Read(post) => {
                // Newer than what was said before it started, not than what
                // was said since.
                if self.facts.version(&id) == facts_version {
                    if self.likes_in_flight.contains_key(&id) {
                        self.facts.keep_like_over(&id, post.counts);
                    } else {
                        self.facts.remove(&id);
                    }
                }
                self.upsert([post]);
            }
            PostAnswer::NotFound => {
                // No fact: it may be a block that the person lifts later, with
                // no change to say so.
                if let Some(post) = self.posts.get_mut(&id) {
                    post.state = PostState::Gone;
                    self.remove_from_lists(&id, false);
                }
            }
            PostAnswer::Failed => {}
        }
        if answer_failed {
            self.failed_posts.insert(id.clone());
        } else {
            self.failed_posts.remove(&id);
        }
        if read.again || (answer_failed && read.again_if_failed) {
            self.stale_posts.insert(id.clone());
            self.reread_post_if_shown(&id, false, &mut effects);
        }
        effects
    }

    /// A badge was read, or could not be. What it counts changed while it
    /// was on its way, or it failed after a resumed stream came during it:
    /// it is read once more, unless its list now shows and brings it.
    pub fn finish_badge(&mut self, ticket: FeedTicket, is_read: bool) -> Vec<FeedEffect> {
        let mut effects = Vec::new();
        let Some(Request::Badge(badge)) = self.requests.get(&ticket).cloned() else {
            return effects;
        };
        self.requests.remove(&ticket);
        let read = self.badge_reads.remove(&badge).unwrap_or_default();
        let again = read.again || (!is_read && read.again_if_failed);
        if is_read {
            self.badges_read.insert(badge);
            self.failed_badges.remove(&badge);
        } else {
            self.failed_badges.insert(badge);
        }
        if again && !self.is_list_shown(&badge.list()) {
            self.read_badge(badge, &mut effects);
        }
        effects
    }

    /// The session's screens start anew: everything read, shown, sent and on
    /// its way is forgotten. Tickets go on counting, so no answer of before
    /// finds a request; the connection's state stays.
    pub fn forget(&mut self) {
        let fresh = Self::with_facts_cap(std::mem::take(&mut self.me), self.facts.cap);
        let (connection, last_ticket) = (self.connection, self.last_ticket);
        *self = Self { connection, last_ticket, ..fresh };
    }

    /// Nothing that is on its way will be answered: whoever performed the
    /// effects is gone, and another one is ready. What is shown is asked for
    /// again; the rest is read when it shows. What the person sent has failed,
    /// and keeps its key. An answer that comes after all is ignored.
    pub fn abandon_requests(&mut self) -> Vec<FeedEffect> {
        let mut effects = Vec::new();
        self.requests.clear();
        self.catch_up = 0;

        for (list, read) in std::mem::take(&mut self.list_reads) {
            self.stale_lists.insert(list.clone());
            self.reread_list_if_shown(&list, read.is_catch_up, &mut effects);
        }
        // A like's answer too: only a read can say whether it was taken.
        let likes = std::mem::take(&mut self.likes_in_flight).into_keys();
        let reads = std::mem::take(&mut self.post_reads)
            .into_iter()
            .map(|(post, PostRead { read, .. })| (post, read.is_catch_up));
        let mut posts: BTreeMap<_, _> = likes.map(|post| (post, false)).collect();
        posts.extend(reads);
        for (post, is_catch_up) in posts {
            if self.posts.contains_key(&post) {
                self.stale_posts.insert(post.clone());
                self.reread_post_if_shown(&post, is_catch_up, &mut effects);
            }
        }
        for badge in std::mem::take(&mut self.badge_reads).into_keys() {
            if !self.is_list_shown(&badge.list()) {
                self.read_badge(badge, &mut effects);
            }
        }

        let posts = self.pending_posts.iter_mut().map(|pending| &mut pending.delivery);
        let comments = self.pending_comments.iter_mut().map(|pending| &mut pending.delivery);
        for delivery in posts.chain(comments) {
            if *delivery == Delivery::Sending {
                *delivery = Delivery::Failed(FailureCode::new(FailureCode::ABANDONED));
            }
        }
        effects
    }

    // The person's own changes

    /// `false` when a like of the post is on its way already.
    pub fn begin_like(&mut self, post: &str) -> bool {
        if self.likes_in_flight.contains_key(post) {
            return false;
        }
        self.likes_in_flight.insert(post.to_owned(), self.facts.clock);
        true
    }

    /// The like as the app shows it before the server's answer.
    pub fn set_likes(&mut self, post: &str, likes: Likes) {
        if let Some(post) = self.posts.get_mut(post) {
            post.set_likes(likes);
        }
    }

    /// The like ended. Its answer is recorded, so that a read in flight does
    /// not undo it; a refusal is not. What the stream said since the like
    /// began is newer than either.
    pub fn end_like(&mut self, post: &str, outcome: LikeOutcome) -> Vec<FeedEffect> {
        let mut effects = Vec::new();
        let Some(began) = self.likes_in_flight.remove(post) else { return effects };
        let likes = match outcome {
            LikeOutcome::Answered(answer) => {
                self.record(
                    post,
                    |facts| {
                        if facts.liked_version <= began {
                            facts.set_liked(answer.liked);
                        }
                        if facts.counts_version <= began
                            && let Some(counts) = facts.counts
                        {
                            facts.set_counts(Counts { likes: answer.likes, ..counts });
                        }
                    },
                    &mut effects,
                );
                answer
            }
            LikeOutcome::Refused { rollback } => rollback,
        };
        let shown =
            self.facts.get(post).map_or(likes, |facts| facts.likes_said_since(began, likes));
        self.set_likes(post, shown);
        effects
    }

    /// The person hid the post, or shows it again, and the server said yes.
    pub fn set_hidden(&mut self, post: &str, hidden: bool) -> Vec<FeedEffect> {
        let mut effects = Vec::new();
        self.apply_hidden(post, hidden, &mut effects);
        effects
    }

    fn apply_hidden(&mut self, id: &str, hidden: bool, effects: &mut Effects) {
        self.record(id, |facts| facts.hidden = Some(hidden), effects);
        let post = self.posts.get_mut(id);
        let author_list = post.map(|post| {
            post.hidden = hidden;
            FeedList::Author(post.author_id.clone())
        });
        if hidden {
            self.remove_from_lists(id, true);
            return;
        }
        // Its place may be on any page: the lists are read again.
        self.mark_list_stale(FeedList::Latest, effects);
        if let Some(list) = author_list {
            self.mark_list_stale(list, effects);
        }
    }

    /// The person deleted their post.
    pub fn remove_post(&mut self, post: &str) -> Vec<FeedEffect> {
        let mut effects = Vec::new();
        self.record(post, |facts| facts.state = Some(PostState::Gone), &mut effects);
        self.remove_from_lists(post, false);
        self.posts.remove(post);
        self.new_posts.remove(post);
        effects
    }

    /// The person publishes a post, or sends one again. A failed post whose
    /// text the person changed is [`FeedCore::revise_post`]d first.
    pub fn publish(&mut self, key: &str) -> Vec<FeedEffect> {
        let mut effects = Vec::new();
        self.sent_post_keys.insert(key.to_owned());
        match self.pending_posts.iter_mut().find(|pending| pending.key == key) {
            Some(pending) => pending.delivery = Delivery::Sending,
            None => self
                .pending_posts
                .insert(0, PendingPost { key: key.to_owned(), delivery: Delivery::Sending }),
        }
        let ticket = self.request(Request::CreatePost { key: key.to_owned() });
        effects.push(FeedEffect::CreatePost { key: key.to_owned(), ticket });
        effects
    }

    /// Retry: the same key, so the server answers the post it may have made.
    pub fn retry_post(&mut self, key: &str) -> Vec<FeedEffect> {
        let is_failed = self
            .pending_posts
            .iter()
            .any(|pending| pending.key == key && pending.delivery != Delivery::Sending);
        if is_failed { self.publish(key) } else { Vec::new() }
    }

    /// The person gave up on it.
    pub fn discard_post(&mut self, key: &str) -> Vec<FeedEffect> {
        let held = self.pending_posts.len();
        self.pending_posts
            .retain(|pending| pending.key != key || pending.delivery == Delivery::Sending);
        if self.pending_posts.len() == held {
            return Vec::new();
        }
        self.sent_post_keys.remove(key);
        vec![FeedEffect::DeleteDraft { key: key.to_owned() }]
    }

    /// The person changed, in the composer, the text of a post that failed: a
    /// row holds one text under one key, and what it shows is what it sends.
    /// A key never sent takes the new text as it is. One that was sent may
    /// have made the old text on the server, its answer lost: the new text
    /// goes under `new_key` (a fresh one of the app's) in the row's place, and
    /// Latest and the person's own posts are read again, so that a post the
    /// old key made shows and can be deleted. A post on its way is not
    /// revised: the composer keeps an edit of it under a key of its own.
    /// Returns the key the text is under from now on. The app keeps the new
    /// text under it, in the row and, if the draft holds `key`, in the draft
    /// too, there and then: no effect moves the draft, as it holds the old
    /// text's key and only the app holds the new text (iOS `b4bca8320`,
    /// `7e2dd8e46`, `019cdff57`).
    pub fn revise_post(&mut self, key: &str, new_key: &str) -> (String, Vec<FeedEffect>) {
        let mut effects = Vec::new();
        let is_sent = self.sent_post_keys.contains(key);
        let row = self
            .pending_posts
            .iter_mut()
            .find(|pending| pending.key == key && pending.delivery != Delivery::Sending);
        let Some(row) = row.filter(|_| is_sent) else { return (key.to_owned(), effects) };
        row.key = new_key.to_owned();
        self.mark_list_stale(FeedList::Latest, &mut effects);
        self.mark_list_stale(FeedList::OwnPosts, &mut effects);
        (new_key.to_owned(), effects)
    }

    /// The person gave up the edit of a failed post (Discard, or the text
    /// cleared): the row under `from` goes back under `original`, the key the
    /// composer opened it with, so that its Retry never sends the text given
    /// up. The app puts the row's text and the draft back. `false` when the
    /// row is gone or on its way.
    pub fn restore_post(&mut self, original: &str, from: &str) -> bool {
        let row = self
            .pending_posts
            .iter_mut()
            .find(|pending| pending.key == from && pending.delivery != Delivery::Sending);
        let Some(row) = row else { return false };
        row.key = original.to_owned();
        true
    }

    /// The server answered a post.
    pub fn finish_create_post(
        &mut self,
        ticket: FeedTicket,
        answer: CreatePostAnswer,
    ) -> Vec<FeedEffect> {
        let mut effects = Vec::new();
        let Some(Request::CreatePost { key }) = self.requests.get(&ticket).cloned() else {
            return effects;
        };
        self.requests.remove(&ticket);
        match answer {
            CreatePostAnswer::Made(post) => {
                self.pending_posts.retain(|pending| pending.key != key);
                self.sent_post_keys.remove(&key);
                effects.push(FeedEffect::DeleteDraft { key });
                let (id, is_visible) = (post.id.clone(), post.state == PostState::Visible);
                self.upsert([post]);
                self.insert_at_top(&id, &FeedList::OwnPosts);
                if is_visible {
                    self.insert_at_top(&id, &FeedList::Latest);
                }
            }
            CreatePostAnswer::KeyReused { new_key } => {
                // The earlier text was made: it is read in.
                self.mark_list_stale(FeedList::Latest, &mut effects);
                self.mark_list_stale(FeedList::OwnPosts, &mut effects);
                if let Some(pending) =
                    self.pending_posts.iter_mut().find(|pending| pending.key == key)
                {
                    *pending = PendingPost {
                        key: new_key.clone(),
                        delivery: Delivery::Failed(FailureCode::new(
                            FailureCode::IDEMPOTENCY_KEY_REUSED,
                        )),
                    };
                }
                effects.push(FeedEffect::SaveDraft { key: new_key, previous_key: key });
            }
            CreatePostAnswer::Failed(code) => {
                if let Some(pending) =
                    self.pending_posts.iter_mut().find(|pending| pending.key == key)
                {
                    pending.delivery = Delivery::Failed(code);
                }
            }
        }
        effects
    }

    /// The person sends a comment, or sends one again.
    pub fn send_comment(&mut self, key: &str, post: &str) -> Vec<FeedEffect> {
        match self.pending_comments.iter_mut().find(|pending| pending.key == key) {
            Some(pending) => pending.delivery = Delivery::Sending,
            None => self.pending_comments.push(PendingComment {
                key: key.to_owned(),
                post: post.to_owned(),
                delivery: Delivery::Sending,
            }),
        }
        let ticket = self.request(Request::CreateComment { key: key.to_owned() });
        vec![FeedEffect::CreateComment { key: key.to_owned(), post: post.to_owned(), ticket }]
    }

    /// Retry: the same key.
    pub fn retry_comment(&mut self, key: &str) -> Vec<FeedEffect> {
        let post = self
            .pending_comments
            .iter()
            .find(|pending| pending.key == key && pending.delivery != Delivery::Sending)
            .map(|pending| pending.post.clone());
        post.map_or_else(Vec::new, |post| self.send_comment(key, &post))
    }

    /// The person gave up on it.
    pub fn discard_comment(&mut self, key: &str) {
        self.pending_comments
            .retain(|pending| pending.key != key || pending.delivery == Delivery::Sending);
    }

    /// The server answered a comment.
    pub fn finish_create_comment(&mut self, ticket: FeedTicket, answer: CreateCommentAnswer) {
        let Some(Request::CreateComment { key }) = self.requests.get(&ticket).cloned() else {
            return;
        };
        self.requests.remove(&ticket);
        let Some(index) = self.pending_comments.iter().position(|pending| pending.key == key)
        else {
            return;
        };
        match answer {
            CreateCommentAnswer::Made(comment) => {
                let pending = self.pending_comments.remove(index);
                self.add_comment(comment, pending.post);
            }
            CreateCommentAnswer::Failed(code) => {
                if let Some(pending) = self.pending_comments.get_mut(index) {
                    pending.delivery = Delivery::Failed(code);
                }
            }
        }
    }

    /// The server's copy, in its place; a visible one counts on the post, for
    /// now: the stream's counts stay the word.
    fn add_comment(&mut self, comment: CommentValues, post: String) {
        let (id, is_visible) = (comment.id.clone(), comment.is_visible);
        let is_new = self.comments.insert(id.clone(), comment).is_none();
        if is_new
            && is_visible
            && let Some(post) = self.posts.get_mut(&post)
        {
            post.counts.comments = post.counts.comments.saturating_add(1);
        }
        if let Some(list) = self.lists.get_mut(&FeedList::Comments(post))
            && !list.ids.contains(&id)
        {
            list.ids.push(id);
            list.ids.sort_unstable();
        }
    }

    /// The person deleted a comment; replies to it lose what they reply to.
    pub fn remove_comment(&mut self, comment: &str, post: &str) {
        if let Some(list) = self.lists.get_mut(&FeedList::Comments(post.to_owned())) {
            list.ids.retain(|id| id != comment);
        }
        let removed = self.comments.remove(comment);
        for reply in self.comments.values_mut() {
            if reply.reply_to.as_deref() == Some(comment) {
                reply.reply_to = None;
            }
        }
        if removed.is_some_and(|comment| comment.is_visible)
            && let Some(post) = self.posts.get_mut(post)
        {
            post.counts.comments = post.counts.comments.saturating_sub(1).max(0);
        }
    }

    // The rest

    fn request(&mut self, request: Request) -> FeedTicket {
        self.last_ticket = FeedTicket(self.last_ticket.0 + 1);
        self.requests.insert(self.last_ticket, request);
        self.last_ticket
    }

    fn end_catch_up(&mut self, read: &Read) {
        if read.is_catch_up {
            self.catch_up = self.catch_up.saturating_sub(1);
        }
    }

    /// Writes a fact. The post whose facts went for it is as after a gap.
    fn record(&mut self, post: &str, write: impl FnOnce(&mut PostFacts), effects: &mut Effects) {
        if let Some(evicted) = self.facts.record(post, write) {
            self.mark_post_stale(&evicted, effects);
        }
    }

    fn holds(&self, list: &FeedList, post: &str) -> bool {
        self.lists.get(list).is_some_and(|list| list.ids.iter().any(|id| id == post))
    }

    fn is_list_shown(&self, list: &FeedList) -> bool {
        self.shown_lists.contains_key(list)
    }

    fn is_post_shown(&self, post: &str) -> bool {
        self.shown_posts.contains_key(post)
            || self.shown_lists.keys().any(|list| self.holds(list, post))
    }

    /// Latest and an author's list hold visible posts the person has not
    /// hidden; their own list every state they can see.
    fn is_listable(&self, post: &str, list: &FeedList) -> bool {
        let Some(post) = self.posts.get(post) else { return true };
        match list {
            FeedList::Latest | FeedList::Author(_) => {
                post.state == PostState::Visible && !post.hidden
            }
            FeedList::OwnPosts => post.state != PostState::Gone,
            FeedList::Comments(_)
            | FeedList::Likers(_)
            | FeedList::Activity
            | FeedList::Notices => true,
        }
    }

    /// A list no screen showed and nobody read isn't marked: it is read when
    /// it opens. One a screen showed is, held or not: its first page, the
    /// app's own read, may be from before the change.
    fn mark_list_stale(&mut self, list: FeedList, effects: &mut Effects) {
        let is_shown = self.is_list_shown(&list);
        if !is_shown && let Some(badge) = Badge::of(&list) {
            self.reread_badge(badge, effects);
        }
        if is_shown || self.lists.contains_key(&list) || self.seen_lists.contains(&list) {
            self.stale_lists.insert(list.clone());
            self.reread_list_if_shown(&list, false, effects);
        }
    }

    fn mark_post_stale(&mut self, post: &str, effects: &mut Effects) {
        if self.posts.contains_key(post) {
            self.stale_posts.insert(post.to_owned());
            self.reread_post_if_shown(post, false, effects);
        }
    }

    fn reread_list_if_shown(&mut self, list: &FeedList, is_catch_up: bool, effects: &mut Effects) {
        if !self.stale_lists.contains(list) || !self.is_list_shown(list) {
            return;
        }
        if let Some(read) = self.list_reads.get_mut(list) {
            read.again = true;
            return;
        }
        self.stale_lists.remove(list);
        self.list_reads
            .insert(list.clone(), Read { is_catch_up, again: false, again_if_failed: false });
        self.catch_up += usize::from(is_catch_up);
        let ticket = self.request(Request::List(list.clone()));
        effects.push(FeedEffect::ReadList { list: list.clone(), ticket });
    }

    /// The post stays stale until it is written.
    fn reread_post_if_shown(&mut self, post: &str, is_catch_up: bool, effects: &mut Effects) {
        if !self.stale_posts.contains(post) || !self.is_post_shown(post) {
            return;
        }
        if let Some(PostRead { read, .. }) = self.post_reads.get_mut(post) {
            read.again = true;
            return;
        }
        let read = Read { is_catch_up, again: false, again_if_failed: false };
        let facts_version = self.facts.version(post);
        self.post_reads.insert(post.to_owned(), PostRead { read, facts_version });
        self.catch_up += usize::from(is_catch_up);
        let ticket = self.request(Request::Post(post.to_owned()));
        effects.push(FeedEffect::ReadPost { post: post.to_owned(), ticket });
    }

    /// A read of the badge, unless one is on its way.
    fn read_badge(&mut self, badge: Badge, effects: &mut Effects) {
        if let btree_map::Entry::Vacant(read) = self.badge_reads.entry(badge) {
            read.insert(BadgeRead::default());
            let ticket = self.request(Request::Badge(badge));
            effects.push(FeedEffect::ReadBadge { badge, ticket });
        }
    }

    /// What the badge counts changed: a read now, or one more after the
    /// read on its way, which may have been answered before the change.
    fn reread_badge(&mut self, badge: Badge, effects: &mut Effects) {
        if let Some(read) = self.badge_reads.get_mut(&badge) {
            read.again = true;
        } else {
            self.read_badge(badge, effects);
        }
    }

    fn remove_from_lists(&mut self, post: &str, keeping_own: bool) {
        for (list, values) in &mut self.lists {
            let holds_posts = match list {
                FeedList::Latest | FeedList::Author(_) => true,
                FeedList::OwnPosts => !keeping_own,
                _ => false,
            };
            if holds_posts {
                values.ids.retain(|id| id != post);
            }
        }
    }

    /// Where the server lists it, newest id first, when that is within the
    /// pages read; else it comes with its page.
    fn insert_in_place(&mut self, post: &str, list: &FeedList) {
        let Some(values) = self.lists.get_mut(list) else { return };
        if values.ids.iter().any(|id| id == post) {
            return;
        }
        match values.ids.iter().position(|id| id.as_str() < post) {
            Some(index) => values.ids.insert(index, post.to_owned()),
            None if values.next_cursor.is_none() => values.ids.push(post.to_owned()),
            None => {}
        }
    }

    fn insert_at_top(&mut self, post: &str, list: &FeedList) {
        if let Some(values) = self.lists.get_mut(list)
            && !values.ids.iter().any(|id| id == post)
        {
            values.ids.insert(0, post.to_owned());
        }
    }
}
