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

// Spiral (R1, ADR-0092): the platform sync and its stores' merge core for the
// apps.
//
// The rules are `spiral-platform`'s pure machines; its driver runs one task
// per session that opens the stream through this client's HTTP stack, with
// this client's tokens. What the cores ask for (a read, a send, a wait before
// a retry) is handed to the app through `SpiralPlatformEffects`, which
// performs it with its own REST client and answers with the ticket. Content
// (texts, names, media, agents' values) never comes here: the cores merge only
// what decides what to read and whether an answer may be written.
//
// Every mutating call is one atomic step, synchronous and quick. Effects are
// delivered after the step, in order, from the session's task. An answer that
// is several writes is one call (`finish_list` takes the page; `finish` and
// `own_edit` write the app's value through a writer, under the lock), so no
// other step comes between its parts. A writer must not call the cores: such
// a call is refused and logged instead of deadlocking.
//
// `tools` is the other half: the room tools' rules, pure functions over what
// the apps read (1.0.4, DECISIONS 2026-12-06). `age_gate` is the rule of who
// may use the app where a law on app stores and age applies (1.0.5).

mod age_gate;
mod tools;

use std::{
    collections::HashMap,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc, LazyLock, Mutex, PoisonError, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use spiral_platform::{
    FailureCode,
    agents::{
        AgentsCore, AgentsEffect, AgentsResource, AgentsTicket, Outcome, OwnEdit, ReadState,
        RetryTicket, Verdict,
    },
    connection::{ConnectionState, SyncStatus},
    driver::{AgentsView, AgentsViewValue, EffectSink, FeedView, FeedViewValue, PlatformSync},
    feed::{
        Badge, CommentValues, CreateCommentAnswer, CreatePostAnswer, Delivery, FeedCore,
        FeedEffect, FeedList, FeedTicket, LikeOutcome, Likes, PendingComment, PendingPost,
        PostAnswer, PostValues,
    },
    transport::{PlatformConfig, TokenFuture, TokenSource, Transport},
    wire::{Counts, PostState},
};
pub(crate) use tools::latest_event_state_types;
use tracing::{error, warn};
use url::Url;

use crate::{
    client::Client, error::ClientError, runtime::get_runtime_handle, task_handle::TaskHandle,
};

// ---------------------------------------------------------------------------
// Tokens
// ---------------------------------------------------------------------------

/// How long the request that lets the SDK refresh a token may take.
const REFRESH_TIMEOUT: Duration = Duration::from_secs(15);

/// The refresh of one session, shared by every caller of it.
#[derive(Default)]
struct Refresh {
    /// One refresh at a time.
    gate: tokio::sync::Mutex<()>,
    /// Refreshes made, so a waiter knows one ended while it waited.
    done: AtomicU64,
    /// The token the last refresh found nothing newer than.
    no_newer_than: Mutex<Option<String>>,
}

/// The refreshes of the sessions alive, for the stream and the app's REST
/// client alike. Keyed by user and device (`Client` has no field of ours), and
/// held weakly: a session's entry goes when the last caller of it does.
static REFRESHES: LazyLock<Mutex<HashMap<String, Weak<Refresh>>>> = LazyLock::new(Default::default);

/// This session's refresh: shared when the client has a session, its own
/// otherwise (a session-less client has no token to refresh, and must not
/// share one entry with every other).
fn refresh_for(client: &matrix_sdk::Client) -> Arc<Refresh> {
    let (Some(user), Some(device)) = (client.user_id(), client.device_id()) else {
        return Arc::default();
    };
    let key = format!("{user}|{device}");
    let mut refreshes = REFRESHES.lock().unwrap_or_else(PoisonError::into_inner);
    refreshes.retain(|_, refresh| refresh.strong_count() > 0);
    if let Some(refresh) = refreshes.get(&key).and_then(Weak::upgrade) {
        return refresh;
    }
    let refresh = Arc::new(Refresh::default());
    refreshes.insert(key, Arc::downgrade(&refresh));
    refresh
}

/// The session's tokens, through a weak reference: a sync never keeps a
/// signed-out session's client alive, and is stopped and started again freely
/// while the session lives.
///
/// The SDK keeps its tokens in memory after a sign-out, and says nothing of a
/// local one: the app must `stop()` the sync on sign-out. What it does say is
/// a token the server rejected that no refresh mended
/// (`SessionChange::UnknownToken`, a sign-out elsewhere): from then on there
/// is no session here, until the tokens are refreshed.
struct ClientTokens {
    client: matrix_sdk::WeakClient,
    refresh: Arc<Refresh>,
    session_changes: Mutex<tokio::sync::broadcast::Receiver<matrix_sdk::SessionChange>>,
    rejected: AtomicBool,
}

impl ClientTokens {
    fn new(client: &matrix_sdk::Client) -> Self {
        Self {
            client: client.downgrade(),
            refresh: refresh_for(client),
            session_changes: Mutex::new(client.subscribe_to_session_changes()),
            rejected: AtomicBool::new(false),
        }
    }

    /// The client, while it lives and its session wasn't rejected.
    fn client(&self) -> Option<matrix_sdk::Client> {
        use tokio::sync::broadcast::error::TryRecvError;
        let mut changes = self.session_changes.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            match changes.try_recv() {
                Ok(matrix_sdk::SessionChange::UnknownToken(_)) => {
                    self.rejected.store(true, Ordering::SeqCst);
                }
                Ok(matrix_sdk::SessionChange::TokensRefreshed) => {
                    self.rejected.store(false, Ordering::SeqCst);
                }
                Err(TryRecvError::Lagged(_)) => {}
                Err(TryRecvError::Empty | TryRecvError::Closed) => break,
            }
        }
        if self.rejected.load(Ordering::SeqCst) {
            return None;
        }
        self.client.get()
    }

    async fn newer(&self, rejected: &str) -> Option<String> {
        let client = self.client()?;
        let differs = |client: &matrix_sdk::Client| {
            client.access_token().filter(|token| token.as_str() != rejected)
        };
        if let Some(token) = differs(&client) {
            return Some(token);
        }
        let refresh = &self.refresh;
        let seen = refresh.done.load(Ordering::SeqCst);
        let _one_at_a_time = refresh.gate.lock().await;
        // Another caller may have refreshed while this one waited.
        if let Some(token) = differs(&client) {
            return Some(token);
        }
        let no_newer = |refresh: &Refresh| {
            refresh.no_newer_than.lock().unwrap_or_else(PoisonError::into_inner).clone()
        };
        if refresh.done.load(Ordering::SeqCst) != seen
            && no_newer(refresh).as_deref() == Some(rejected)
        {
            // A refresh for this very token ended while this one waited, and
            // found nothing newer: asking again would find nothing either.
            return None;
        }
        // An authenticated request, not a refresh: the SDK refreshes only when
        // the server also says the token is dead, and its own rules decide
        // about a refresh token that is refused. Nothing here signs out.
        match tokio::time::timeout(REFRESH_TIMEOUT, client.whoami()).await {
            Ok(Ok(_)) => {}
            Ok(Err(_)) | Err(_) => warn!("the request that refreshes the access token failed"),
        }
        let newer = differs(&client);
        *refresh.no_newer_than.lock().unwrap_or_else(PoisonError::into_inner) =
            newer.is_none().then(|| rejected.to_owned());
        refresh.done.fetch_add(1, Ordering::SeqCst);
        newer
    }
}

impl TokenSource for ClientTokens {
    fn current(&self) -> Option<String> {
        self.client()?.access_token()
    }

    fn newer_than<'a>(&'a self, rejected: &'a str) -> TokenFuture<'a> {
        Box::pin(self.newer(rejected))
    }
}

#[matrix_sdk_ffi_macros::export]
impl Client {
    /// A token that differs from `rejected`, for a request the platform
    /// refused with `401`: the one held now if it differs, else what the SDK
    /// holds after an authenticated Matrix request, one at a time with every
    /// other caller of this session. `None`: no newer token; the `401` stands.
    pub async fn spiral_newer_access_token(&self, rejected: String) -> Option<String> {
        ClientTokens::new(&self.inner).newer(&rejected).await
    }

    /// The platform sync of this session. One per session, never for another
    /// account: it reads this client's tokens while the session lives.
    pub fn spiral_platform_sync(
        &self,
        config: SpiralPlatformConfig,
        me: String,
        effects: Box<dyn SpiralPlatformEffects>,
    ) -> Result<Arc<SpiralPlatformSync>, ClientError> {
        let base_url = Url::parse(&config.base_url)
            .map_err(|_| ClientError::from_str("the platform URL is not a URL", None))?;
        let transport = Transport::new(
            self.inner.http_client().clone(),
            PlatformConfig { base_url, user_agent: config.user_agent },
            Arc::new(ClientTokens::new(&self.inner)),
        );
        Ok(Arc::new(SpiralPlatformSync::new(transport, &me, config.language, effects)))
    }
}

// ---------------------------------------------------------------------------
// The sync
// ---------------------------------------------------------------------------

/// Where the platform is.
#[derive(Clone, Debug, uniffi::Record)]
pub struct SpiralPlatformConfig {
    /// The platform's base URL; the stream is `{base_url}/api/v1/sync`.
    pub base_url: String,
    /// The app's language (not the device's list), for `Accept-Language`.
    pub language: Option<String>,
    /// A `User-Agent` of the app's, when the client should not send its own.
    pub user_agent: Option<String>,
}

/// Where the app performs what the cores ask for. Called from the session's
/// task, never under the cores' lock. Implementations must not throw: a
/// batch whose call fails is lost.
#[matrix_sdk_ffi_macros::export(callback_interface)]
pub trait SpiralPlatformEffects: Send + Sync {
    /// Reads and sends for the feed, in order. Every ticket is answered once,
    /// also when the request was cancelled.
    fn on_feed_effects(&self, effects: Vec<SpiralFeedEffect>);
    /// Reads and waits for the Agents tab, in order.
    fn on_agents_effects(&self, effects: Vec<SpiralAgentsEffect>);
}

struct Sink(Box<dyn SpiralPlatformEffects>);

impl EffectSink for Sink {
    fn feed_effects(&self, effects: Vec<FeedEffect>) {
        self.0.on_feed_effects(effects.into_iter().map(Into::into).collect());
    }

    fn agents_effects(&self, effects: Vec<AgentsEffect>) {
        self.0.on_agents_effects(effects.into_iter().map(Into::into).collect());
    }
}

/// Where the connection stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralSyncState {
    /// Not started, in the background, or no sync on this backend.
    Idle,
    /// A stream is being opened.
    Connecting,
    /// Live.
    Live,
    /// The last stream failed; the next attempt waits.
    Waiting {
        /// Failures in a row.
        attempt: u32,
        /// On the network, not on the server's answer.
        offline: bool,
    },
    /// Refused in a way waiting does not mend soon; tried again quietly.
    Refused,
}

impl From<ConnectionState> for SpiralSyncState {
    fn from(state: ConnectionState) -> Self {
        match state {
            ConnectionState::Idle => Self::Idle,
            ConnectionState::Connecting => Self::Connecting,
            ConnectionState::Live => Self::Live,
            ConnectionState::Waiting { attempt, offline } => Self::Waiting { attempt, offline },
            ConnectionState::Refused => Self::Refused,
        }
    }
}

/// The line at the top of a store's screens.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralSyncStatus {
    /// "Updating…"
    Updating,
    /// "No connection"
    NoConnection,
}

impl From<SyncStatus> for SpiralSyncStatus {
    fn from(status: SyncStatus) -> Self {
        match status {
            SyncStatus::Updating => Self::Updating,
            SyncStatus::NoConnection => Self::NoConnection,
        }
    }
}

/// Hears the connection's state.
#[matrix_sdk_ffi_macros::export(callback_interface)]
pub trait SpiralSyncStateListener: Send + Sync {
    /// The state now; the same state is not told twice in a row.
    fn on_update(&self, state: SpiralSyncState);
}

/// The platform sync of one session.
#[derive(uniffi::Object)]
pub struct SpiralPlatformSync {
    sync: Arc<PlatformSync>,
    feed: Arc<SpiralFeedCore>,
    agents: Arc<SpiralAgentsCore>,
}

impl SpiralPlatformSync {
    fn new(
        transport: Transport,
        me: &str,
        language: Option<String>,
        effects: Box<dyn SpiralPlatformEffects>,
    ) -> Self {
        let sync = Arc::new(PlatformSync::new(
            transport,
            me,
            language,
            Arc::new(Sink(effects)),
            &get_runtime_handle(),
        ));
        Self {
            feed: Arc::new(SpiralFeedCore { sync: sync.clone() }),
            agents: Arc::new(SpiralAgentsCore { sync: sync.clone() }),
            sync,
        }
    }
}

/// A call refused because it came from inside a step (a writer that called
/// the cores): logged by the driver, and answered with nothing.
fn or_default<T: Default>(result: Result<T, spiral_platform::driver::Reentrant>) -> T {
    result.unwrap_or_default()
}

#[matrix_sdk_ffi_macros::export]
impl SpiralPlatformSync {
    /// The session starts, after its stores; `in_background` opens nothing yet.
    /// A second start does nothing.
    pub fn start(&self, in_background: bool) {
        or_default(self.sync.start(in_background));
    }

    /// The session's screens are gone (a sign-out, or an activity made
    /// anew): the stream closes. The position is kept, so a later `start`
    /// resumes.
    ///
    /// **On a sign-out this call is required**, before the logout request,
    /// then drop the object. The SDK keeps the tokens in memory after a
    /// logout, so the sync can't see a local sign-out by itself: without
    /// `stop()` its stream would go on telling that account's changes until
    /// the server ends it. (It does see a client that is gone, and a token
    /// the server rejected that no refresh mended.)
    pub fn stop(&self) {
        or_default(self.sync.stop());
    }

    /// The app came to the foreground, or left it.
    pub fn set_foreground(&self, foreground: bool) {
        or_default(self.sync.set_foreground(foreground));
    }

    /// The app's language changed: the stream is opened anew in it.
    pub fn set_language(&self, language: Option<String>) {
        or_default(self.sync.set_language(language));
    }

    /// The network came back: a wait for it ends now. Safe on every callback.
    pub fn retry_now(&self) {
        or_default(self.sync.retry_now());
    }

    /// The state now, then each change, until the handle is dropped (a change
    /// already being told when it is dropped may still arrive).
    pub fn subscribe_state(&self, listener: Box<dyn SpiralSyncStateListener>) -> Arc<TaskHandle> {
        let (state, mut subscriber) = self.sync.subscribe_state();
        // Sent before the task is spawned, so no change can overtake it.
        tell(|| listener.on_update(state.into()));
        Arc::new(TaskHandle::new(get_runtime_handle().spawn(async move {
            while let Some(state) = subscriber.next().await {
                tell(|| listener.on_update(state.into()));
            }
        })))
    }

    /// The feed's core.
    pub fn feed(&self) -> Arc<SpiralFeedCore> {
        self.feed.clone()
    }

    /// The Agents tab's core.
    pub fn agents(&self) -> Arc<SpiralAgentsCore> {
        self.agents.clone()
    }
}

/// Calls the app; a throw there loses that call, not the listener.
fn tell(call: impl FnOnce()) {
    if catch_unwind(AssertUnwindSafe(call)).is_err() {
        error!("a platform sync listener failed");
    }
}

// ---------------------------------------------------------------------------
// The feed
// ---------------------------------------------------------------------------

/// A list a screen can show.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralFeedList {
    /// Everyone's posts.
    Latest,
    /// The person's own posts in every state.
    OwnPosts,
    /// One author's posts.
    Author {
        /// The author's MXID.
        author: String,
    },
    /// A post's comments.
    Comments {
        /// The post.
        post: String,
    },
    /// Who liked a post.
    Likers {
        /// The post.
        post: String,
    },
    /// The person's activity.
    Activity,
    /// The moderation notices.
    Notices,
}

impl From<SpiralFeedList> for FeedList {
    fn from(list: SpiralFeedList) -> Self {
        match list {
            SpiralFeedList::Latest => Self::Latest,
            SpiralFeedList::OwnPosts => Self::OwnPosts,
            SpiralFeedList::Author { author } => Self::Author(author),
            SpiralFeedList::Comments { post } => Self::Comments(post),
            SpiralFeedList::Likers { post } => Self::Likers(post),
            SpiralFeedList::Activity => Self::Activity,
            SpiralFeedList::Notices => Self::Notices,
        }
    }
}

impl From<FeedList> for SpiralFeedList {
    fn from(list: FeedList) -> Self {
        match list {
            FeedList::Latest => Self::Latest,
            FeedList::OwnPosts => Self::OwnPosts,
            FeedList::Author(author) => Self::Author { author },
            FeedList::Comments(post) => Self::Comments { post },
            FeedList::Likers(post) => Self::Likers { post },
            FeedList::Activity => Self::Activity,
            FeedList::Notices => Self::Notices,
        }
    }
}

/// What the bell counts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralBadge {
    /// Unread activity.
    Activity,
    /// Unread notices.
    Notices,
}

impl From<Badge> for SpiralBadge {
    fn from(badge: Badge) -> Self {
        match badge {
            Badge::Activity => Self::Activity,
            Badge::Notices => Self::Notices,
        }
    }
}

/// Where a post stands for this viewer.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralPostState {
    /// Anyone who may, sees it.
    Visible,
    /// Under review.
    Held,
    /// Its author is deactivated.
    HiddenAuthor,
    /// Seen by its author only.
    Removed,
    /// Not there for this viewer.
    Gone,
    /// Newer than this build: not available either.
    Other {
        /// The wire's name.
        name: String,
    },
}

impl From<SpiralPostState> for PostState {
    fn from(state: SpiralPostState) -> Self {
        match state {
            SpiralPostState::Visible => Self::Visible,
            SpiralPostState::Held => Self::Held,
            SpiralPostState::HiddenAuthor => Self::HiddenAuthor,
            SpiralPostState::Removed => Self::Removed,
            SpiralPostState::Gone => Self::Gone,
            SpiralPostState::Other { name } => Self::Other(name),
        }
    }
}

impl From<PostState> for SpiralPostState {
    fn from(state: PostState) -> Self {
        match state {
            PostState::Visible => Self::Visible,
            PostState::Held => Self::Held,
            PostState::HiddenAuthor => Self::HiddenAuthor,
            PostState::Removed => Self::Removed,
            PostState::Gone => Self::Gone,
            PostState::Other(name) => Self::Other { name },
        }
    }
}

/// A post's numbers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, uniffi::Record)]
pub struct SpiralCounts {
    /// Likes.
    pub likes: i64,
    /// Comments.
    pub comments: i64,
    /// Shares.
    pub shares: i64,
}

/// What merges of a post. Its content stays with the app, by `id`.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralPostValues {
    /// Its id, lower-case.
    pub id: String,
    /// Its author's MXID.
    pub author_id: String,
    /// The person is its author.
    pub is_author: bool,
    /// Where it stands.
    pub state: SpiralPostState,
    /// Its numbers.
    pub counts: SpiralCounts,
    /// The person likes it.
    pub liked: bool,
    /// The person hid it.
    pub hidden: bool,
}

impl From<SpiralPostValues> for PostValues {
    fn from(post: SpiralPostValues) -> Self {
        Self {
            id: post.id,
            author_id: post.author_id,
            is_author: post.is_author,
            state: post.state.into(),
            counts: Counts {
                likes: post.counts.likes,
                comments: post.counts.comments,
                shares: post.counts.shares,
            },
            liked: post.liked,
            hidden: post.hidden,
        }
    }
}

impl From<PostValues> for SpiralPostValues {
    fn from(post: PostValues) -> Self {
        Self {
            id: post.id,
            author_id: post.author_id,
            is_author: post.is_author,
            state: post.state.into(),
            counts: SpiralCounts {
                likes: post.counts.likes,
                comments: post.counts.comments,
                shares: post.counts.shares,
            },
            liked: post.liked,
            hidden: post.hidden,
        }
    }
}

/// What merges of a comment.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralCommentValues {
    /// Its id.
    pub id: String,
    /// Anyone sees it, so it counts on the post.
    pub is_visible: bool,
    /// The comment it replies to.
    pub reply_to: Option<String>,
}

impl From<SpiralCommentValues> for CommentValues {
    fn from(comment: SpiralCommentValues) -> Self {
        Self { id: comment.id, is_visible: comment.is_visible, reply_to: comment.reply_to }
    }
}

impl From<CommentValues> for SpiralCommentValues {
    fn from(comment: CommentValues) -> Self {
        Self { id: comment.id, is_visible: comment.is_visible, reply_to: comment.reply_to }
    }
}

/// The person's like and the number of likes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralLikes {
    /// The number of likes.
    pub likes: i64,
    /// The person likes the post.
    pub liked: bool,
}

impl From<SpiralLikes> for Likes {
    fn from(likes: SpiralLikes) -> Self {
        Self { likes: likes.likes, liked: likes.liked }
    }
}

/// Where something the person sent stands.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralDelivery {
    /// On its way.
    Sending,
    /// It stays on screen with Retry.
    Failed {
        /// The app's own name of the failure; `abandoned` when its answer will
        /// not come.
        code: String,
    },
}

impl From<Delivery> for SpiralDelivery {
    fn from(delivery: Delivery) -> Self {
        match delivery {
            Delivery::Sending => Self::Sending,
            Delivery::Failed(code) => Self::Failed { code: code.as_str().to_owned() },
        }
    }
}

/// A post on its way.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralPendingPost {
    /// The idempotency key, the composer's draft key.
    pub key: String,
    /// Where it stands.
    pub delivery: SpiralDelivery,
}

impl From<PendingPost> for SpiralPendingPost {
    fn from(pending: PendingPost) -> Self {
        Self { key: pending.key, delivery: pending.delivery.into() }
    }
}

/// A comment on its way.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralPendingComment {
    /// The idempotency key.
    pub key: String,
    /// The post it is on.
    pub post: String,
    /// Where it stands.
    pub delivery: SpiralDelivery,
}

impl From<PendingComment> for SpiralPendingComment {
    fn from(pending: PendingComment) -> Self {
        Self { key: pending.key, post: pending.post, delivery: pending.delivery.into() }
    }
}

/// A list as it was read.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralFeedListView {
    /// The ids, in order.
    pub ids: Vec<String>,
    /// Where the next page starts; `None` at the end.
    pub next_cursor: Option<String>,
    /// It is read again when it shows.
    pub is_stale: bool,
}

/// A list's ids and where it goes on.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralFeedListValues {
    /// The ids, in order.
    pub ids: Vec<String>,
    /// Where the next page starts; `None` at the end.
    pub next_cursor: Option<String>,
}

/// How a list's read ended, as the app's reconciliation decided it.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralFeedListAnswer {
    /// What the list holds now, with what was read for it.
    Read {
        /// The list.
        list: SpiralFeedListValues,
        /// The posts read for it, their content already with the app.
        posts: Vec<SpiralPostValues>,
        /// The comments read for it.
        comments: Vec<SpiralCommentValues>,
        /// Posts above the top of Latest that don't move it: for the pill.
        new_posts: Vec<String>,
    },
    /// Read, and the list stays as it is.
    Kept,
    /// No answer.
    Failed,
}

/// Turns a list's read into its answer, inside the step, with what the list
/// holds then: nothing that came meanwhile is lost. Called under the cores'
/// lock: it must be quick and pure, must not throw and must not call the
/// cores.
#[matrix_sdk_ffi_macros::export(callback_interface)]
pub trait SpiralFeedListAnswerer: Send + Sync {
    /// The answer, given what the list holds; `held` is `None` before it was
    /// read.
    fn answer(&self, held: Option<SpiralFeedListValues>) -> SpiralFeedListAnswer;
}

/// The answer to a read of one post.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralPostAnswer {
    /// The post.
    Read {
        /// Its values.
        post: SpiralPostValues,
    },
    /// Not there for this viewer.
    NotFound,
    /// No answer.
    Failed,
}

impl From<SpiralPostAnswer> for PostAnswer {
    fn from(answer: SpiralPostAnswer) -> Self {
        match answer {
            SpiralPostAnswer::Read { post } => Self::Read(post.into()),
            SpiralPostAnswer::NotFound => Self::NotFound,
            SpiralPostAnswer::Failed => Self::Failed,
        }
    }
}

/// The answer to a post sent.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralCreatePostAnswer {
    /// The post as the server made it.
    Made {
        /// Its values.
        post: SpiralPostValues,
    },
    /// An earlier text was made with the key.
    KeyReused {
        /// The key this text is sent with from now on.
        new_key: String,
    },
    /// Refused, or no answer.
    Failed {
        /// The app's own name of the failure.
        code: String,
    },
}

impl From<SpiralCreatePostAnswer> for CreatePostAnswer {
    fn from(answer: SpiralCreatePostAnswer) -> Self {
        match answer {
            SpiralCreatePostAnswer::Made { post } => Self::Made(post.into()),
            SpiralCreatePostAnswer::KeyReused { new_key } => Self::KeyReused { new_key },
            SpiralCreatePostAnswer::Failed { code } => Self::Failed(FailureCode::new(code)),
        }
    }
}

/// The answer to a comment sent.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralCreateCommentAnswer {
    /// The comment as the server made it.
    Made {
        /// Its values.
        comment: SpiralCommentValues,
    },
    /// Refused, or no answer.
    Failed {
        /// The app's own name of the failure.
        code: String,
    },
}

impl From<SpiralCreateCommentAnswer> for CreateCommentAnswer {
    fn from(answer: SpiralCreateCommentAnswer) -> Self {
        match answer {
            SpiralCreateCommentAnswer::Made { comment } => Self::Made(comment.into()),
            SpiralCreateCommentAnswer::Failed { code } => Self::Failed(FailureCode::new(code)),
        }
    }
}

/// How a like ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralLikeOutcome {
    /// The server's answer.
    Answered {
        /// What it said.
        likes: SpiralLikes,
    },
    /// Refused: what was shown before it.
    Refused {
        /// What to go back to.
        rollback: SpiralLikes,
    },
}

impl From<SpiralLikeOutcome> for LikeOutcome {
    fn from(outcome: SpiralLikeOutcome) -> Self {
        match outcome {
            SpiralLikeOutcome::Answered { likes } => Self::Answered(likes.into()),
            SpiralLikeOutcome::Refused { rollback } => Self::Refused { rollback: rollback.into() },
        }
    }
}

/// What the feed asks the app to do. Tickets are the feed's own: never give
/// one to the Agents tab.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralFeedEffect {
    /// Read the first page of a list that is shown, then `finish_list`.
    ReadList {
        /// The list.
        list: SpiralFeedList,
        /// For the answer.
        ticket: u64,
    },
    /// Read one post, then `finish_post`.
    ReadPost {
        /// The post.
        post: String,
        /// For the answer.
        ticket: u64,
    },
    /// Read a badge's count, then `finish_badge`.
    ReadBadge {
        /// The badge.
        badge: SpiralBadge,
        /// For the answer.
        ticket: u64,
    },
    /// Send the post of this draft key, then `finish_create_post`.
    CreatePost {
        /// The key.
        key: String,
        /// For the answer.
        ticket: u64,
    },
    /// Send the comment with this key, then `finish_create_comment`.
    CreateComment {
        /// The key.
        key: String,
        /// The post it is on.
        post: String,
        /// For the answer.
        ticket: u64,
    },
    /// Save the text that had `previous_key` as the draft with `key`, if the
    /// draft is still the one with `previous_key`.
    SaveDraft {
        /// The draft's key.
        key: String,
        /// The key the text had.
        previous_key: String,
    },
    /// Delete the draft, if it is the one with this key and holds the row's
    /// text: a longer one the person kept typing stays.
    DeleteDraft {
        /// The draft's key.
        key: String,
    },
}

impl From<FeedEffect> for SpiralFeedEffect {
    fn from(effect: FeedEffect) -> Self {
        match effect {
            FeedEffect::ReadList { list, ticket } => {
                Self::ReadList { list: list.into(), ticket: ticket.into() }
            }
            FeedEffect::ReadPost { post, ticket } => Self::ReadPost { post, ticket: ticket.into() },
            FeedEffect::ReadBadge { badge, ticket } => {
                Self::ReadBadge { badge: badge.into(), ticket: ticket.into() }
            }
            FeedEffect::CreatePost { key, ticket } => {
                Self::CreatePost { key, ticket: ticket.into() }
            }
            FeedEffect::CreateComment { key, post, ticket } => {
                Self::CreateComment { key, post, ticket: ticket.into() }
            }
            FeedEffect::SaveDraft { key, previous_key } => Self::SaveDraft { key, previous_key },
            FeedEffect::DeleteDraft { key } => Self::DeleteDraft { key },
        }
    }
}

/// What a screen follows of the feed.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralFeedView {
    /// A list.
    List {
        /// Which.
        list: SpiralFeedList,
    },
    /// One post's values.
    Post {
        /// Its id.
        id: String,
    },
    /// What the person sent that is on its way.
    Pending,
    /// The pill's count.
    NewPosts,
    /// The line at the top.
    Status,
}

impl From<SpiralFeedView> for FeedView {
    fn from(view: SpiralFeedView) -> Self {
        match view {
            SpiralFeedView::List { list } => Self::List(list.into()),
            SpiralFeedView::Post { id } => Self::Post(id),
            SpiralFeedView::Pending => Self::Pending,
            SpiralFeedView::NewPosts => Self::NewPosts,
            SpiralFeedView::Status => Self::Status,
        }
    }
}

/// What a [`SpiralFeedView`] shows now.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralFeedViewValue {
    /// A list; `None` before it was read. Not `List`: in Kotlin a case of
    /// that name hides `kotlin.collections.List` from the other cases'
    /// fields, and the bindings don't compile.
    ListView {
        /// As read.
        list: Option<SpiralFeedListView>,
    },
    /// A post; `None` when it isn't held.
    Post {
        /// Its values.
        post: Option<SpiralPostValues>,
    },
    /// On its way.
    Pending {
        /// Posts, newest first.
        posts: Vec<SpiralPendingPost>,
        /// Comments of every post, oldest first.
        comments: Vec<SpiralPendingComment>,
    },
    /// The pill.
    NewPosts {
        /// At most 99.
        count: u32,
    },
    /// The line.
    Status {
        /// `None`: no line.
        status: Option<SpiralSyncStatus>,
    },
}

impl From<FeedViewValue> for SpiralFeedViewValue {
    fn from(value: FeedViewValue) -> Self {
        match value {
            FeedViewValue::List(list) => Self::ListView {
                list: list.map(|list| SpiralFeedListView {
                    ids: list.values.ids,
                    next_cursor: list.values.next_cursor,
                    is_stale: list.is_stale,
                }),
            },
            FeedViewValue::Post(post) => Self::Post { post: post.map(Into::into) },
            FeedViewValue::Pending { posts, comments } => Self::Pending {
                posts: posts.into_iter().map(Into::into).collect(),
                comments: comments.into_iter().map(Into::into).collect(),
            },
            FeedViewValue::NewPosts(count) => {
                Self::NewPosts { count: u32::try_from(count).unwrap_or(u32::MAX) }
            }
            FeedViewValue::Status(status) => Self::Status { status: status.map(Into::into) },
        }
    }
}

/// Hears a feed view.
#[matrix_sdk_ffi_macros::export(callback_interface)]
pub trait SpiralFeedListener: Send + Sync {
    /// The view now; never the same value twice in a row.
    fn on_update(&self, value: SpiralFeedViewValue);
}

/// The feed's merge core. Each call is one atomic step.
#[derive(uniffi::Object)]
pub struct SpiralFeedCore {
    sync: Arc<PlatformSync>,
}

impl SpiralFeedCore {
    fn step<R: Default>(&self, step: impl FnOnce(&mut FeedCore) -> (R, Vec<FeedEffect>)) -> R {
        or_default(self.sync.feed(step))
    }

    fn effects(&self, step: impl FnOnce(&mut FeedCore) -> Vec<FeedEffect>) {
        self.step(|core| ((), step(core)));
    }

    fn write(&self, step: impl FnOnce(&mut FeedCore)) {
        self.step(|core| {
            ((), {
                step(core);
                Vec::new()
            })
        });
    }

    /// A read: no step, no view refreshed.
    fn read<R: Default>(&self, read: impl FnOnce(&FeedCore) -> R) -> R {
        or_default(self.sync.feed_read(read))
    }
}

#[matrix_sdk_ffi_macros::export]
impl SpiralFeedCore {
    /// Posts as a read gave them; their content goes into the app's map
    /// first. What the stream said since wins.
    pub fn upsert(&self, posts: Vec<SpiralPostValues>) {
        self.write(|core| core.upsert(posts.into_iter().map(Into::into)));
    }

    /// Comments as a read gave them.
    pub fn upsert_comments(&self, comments: Vec<SpiralCommentValues>) {
        self.write(|core| core.upsert_comments(comments.into_iter().map(Into::into)));
    }

    /// A list the app read on its own (the first page, or one appended),
    /// with its posts, in one step. A change while the list was off screen
    /// stays marked: the page may be from before it, and only a read the core
    /// starts clears the mark. Such a page set its badge from before the
    /// change, so the core may ask for the badge again (`ReadBadge`): the
    /// step's effects go to the sink like any other step's.
    pub fn set_list(
        &self,
        list: SpiralFeedList,
        values: SpiralFeedListValues,
        posts: Vec<SpiralPostValues>,
    ) {
        self.effects(|core| {
            core.upsert(posts.into_iter().map(Into::into));
            core.set_list(list.into(), values.ids, values.next_cursor)
        });
    }

    /// The end of `ReadList`: `answerer` turns the read into the answer with
    /// what the list holds, and it is written, all in one step. A ticket
    /// answered already, or of before `forget`, calls nothing and writes
    /// nothing. A `Read` answer is written as `set_list` writes a page, so it
    /// may ask for the list's badge again (`ReadBadge`) in the same step.
    pub fn finish_list(&self, ticket: u64, answerer: Box<dyn SpiralFeedListAnswerer>) {
        self.effects(|core| {
            let ticket = FeedTicket::from(ticket);
            let Some(list) = core.awaited_list(ticket) else { return Vec::new() };
            let held = core.list(&list).map(|values| SpiralFeedListValues {
                ids: values.ids.clone(),
                next_cursor: values.next_cursor.clone(),
            });
            let answer =
                catch_unwind(AssertUnwindSafe(|| answerer.answer(held))).unwrap_or_else(|_| {
                    error!("a list's answerer failed; the read counts as failed");
                    SpiralFeedListAnswer::Failed
                });
            let mut effects = Vec::new();
            let is_read = match answer {
                SpiralFeedListAnswer::Read { list: values, posts, comments, new_posts } => {
                    core.upsert(posts.into_iter().map(Into::into));
                    core.upsert_comments(comments.into_iter().map(Into::into));
                    effects = core.set_list(list, values.ids, values.next_cursor);
                    core.add_new_posts(new_posts);
                    true
                }
                SpiralFeedListAnswer::Kept => true,
                SpiralFeedListAnswer::Failed => false,
            };
            effects.extend(core.finish_list(ticket, is_read));
            effects
        });
    }

    /// The answer to `ReadPost`.
    pub fn finish_post(&self, ticket: u64, answer: SpiralPostAnswer) {
        self.effects(|core| core.finish_post(ticket.into(), answer.into()));
    }

    /// The answer to `ReadBadge`: `read` when the count was read.
    pub fn finish_badge(&self, ticket: u64, read: bool) {
        self.effects(|core| core.finish_badge(ticket.into(), read));
    }

    /// Posts read above the top of Latest that don't move it: for the pill.
    pub fn add_new_posts(&self, ids: Vec<String>) {
        self.write(|core| core.add_new_posts(ids));
    }

    /// The pill was tapped, or Latest was read from its top.
    pub fn clear_new_posts(&self) {
        self.write(FeedCore::clear_new_posts);
    }

    /// A screen shows the list; `owner` is the app's number for the screen.
    pub fn show_list(&self, list: SpiralFeedList, owner: u64) {
        self.effects(|core| core.show_list(list.into(), owner));
    }

    /// A screen no longer shows the list.
    pub fn stop_showing_list(&self, list: SpiralFeedList, owner: u64) {
        self.write(|core| core.stop_showing_list(&list.into(), owner));
    }

    /// A screen shows the post on its own.
    pub fn show_post(&self, post: String, owner: u64) {
        self.effects(|core| core.show_post(&post, owner));
    }

    /// A screen no longer shows the post.
    pub fn stop_showing_post(&self, post: String, owner: u64) {
        self.write(|core| core.stop_showing_post(&post, owner));
    }

    /// `false` when a like of the post is on its way already.
    pub fn begin_like(&self, post: String) -> bool {
        self.step(|core| (core.begin_like(&post), Vec::new()))
    }

    /// The like as the app shows it before the server's answer.
    pub fn set_likes(&self, post: String, likes: SpiralLikes) {
        self.write(|core| core.set_likes(&post, likes.into()));
    }

    /// The like ended.
    pub fn end_like(&self, post: String, outcome: SpiralLikeOutcome) {
        self.effects(|core| core.end_like(&post, outcome.into()));
    }

    /// The person hid the post or shows it again, and the server said yes.
    pub fn set_hidden(&self, post: String, hidden: bool) {
        self.effects(|core| core.set_hidden(&post, hidden));
    }

    /// The person deleted their post.
    pub fn remove_post(&self, post: String) {
        self.effects(|core| core.remove_post(&post));
    }

    /// The person publishes the draft with this key.
    pub fn publish(&self, key: String) {
        self.effects(|core| core.publish(&key));
    }

    /// Retry a failed post: the same key. `false` when it isn't a failed one.
    pub fn retry_post(&self, key: String) -> bool {
        self.step(|core| {
            let effects = core.retry_post(&key);
            (!effects.is_empty(), effects)
        })
    }

    /// The person gave up on a failed post. `false` when it isn't a failed
    /// one.
    pub fn discard_post(&self, key: String) -> bool {
        self.step(|core| {
            let effects = core.discard_post(&key);
            (!effects.is_empty(), effects)
        })
    }

    /// The person changed the text of a failed post: the key the text is
    /// under from now on, `new_key` (a fresh one) when the old one was sent.
    /// Then `publish` with it, or keep the draft under it: if the draft holds
    /// `key`, save the new text under the returned key yourself, at once (no
    /// effect moves it). A call from inside a sink or a
    /// view's refresh changes nothing and returns `key`: never send an edited
    /// text under it then.
    pub fn revise_post(&self, key: String, new_key: String) -> String {
        let fallback = key.clone();
        let revised = self.step(|core| {
            let (key, effects) = core.revise_post(&key, &new_key);
            (Some(key), effects)
        });
        revised.unwrap_or(fallback)
    }

    /// The edit of a failed post was given up: the row under `from` goes back
    /// under `original`. `false` when the row is gone or on its way.
    pub fn restore_post(&self, original: String, from: String) -> bool {
        self.step(|core| (core.restore_post(&original, &from), Vec::new()))
    }

    /// The answer to `CreatePost`.
    pub fn finish_create_post(&self, ticket: u64, answer: SpiralCreatePostAnswer) {
        self.effects(|core| core.finish_create_post(ticket.into(), answer.into()));
    }

    /// The person sends a comment.
    pub fn send_comment(&self, key: String, post: String) {
        self.effects(|core| core.send_comment(&key, &post));
    }

    /// Retry a failed comment: the same key. `false` when it isn't a failed
    /// one.
    pub fn retry_comment(&self, key: String) -> bool {
        self.step(|core| {
            let effects = core.retry_comment(&key);
            (!effects.is_empty(), effects)
        })
    }

    /// The person gave up on a failed comment. `false` when it isn't a failed
    /// one.
    pub fn discard_comment(&self, key: String) -> bool {
        self.step(|core| {
            let held = core.pending_comments().len();
            core.discard_comment(&key);
            (core.pending_comments().len() != held, Vec::new())
        })
    }

    /// The answer to `CreateComment`.
    pub fn finish_create_comment(&self, ticket: u64, answer: SpiralCreateCommentAnswer) {
        self.write(|core| core.finish_create_comment(ticket.into(), answer.into()));
    }

    /// The person deleted a comment.
    pub fn remove_comment(&self, comment: String, post: String) {
        self.write(|core| core.remove_comment(&comment, &post));
    }

    /// The runner of effects was replaced: nothing it had will be answered.
    /// Call once the new runner is ready.
    pub fn abandon_requests(&self) {
        self.effects(FeedCore::abandon_requests);
    }

    /// The session's feed screens start anew: nothing of before is held, and
    /// nothing it asked for that wasn't delivered will be.
    pub fn forget(&self) {
        or_default(self.sync.forget_feed());
    }

    /// A post's values.
    pub fn post(&self, id: String) -> Option<SpiralPostValues> {
        self.read(|core| core.post(&id).cloned().map(Into::into))
    }

    /// A comment's values.
    pub fn comment(&self, id: String) -> Option<SpiralCommentValues> {
        self.read(|core| core.comment(&id).cloned().map(Into::into))
    }

    /// A list as read; `None` before it was.
    pub fn list(&self, list: SpiralFeedList) -> Option<SpiralFeedListView> {
        let list = FeedList::from(list);
        self.read(|core| {
            core.list(&list).map(|values| SpiralFeedListView {
                ids: values.ids.clone(),
                next_cursor: values.next_cursor.clone(),
                is_stale: core.is_stale(&list),
            })
        })
    }

    /// A like of the post is on its way.
    pub fn is_like_in_flight(&self, post: String) -> bool {
        self.read(|core| core.is_like_in_flight(&post))
    }

    /// The posts on their way, newest first.
    pub fn pending_posts(&self) -> Vec<SpiralPendingPost> {
        self.read(|core| core.pending_posts().iter().cloned().map(Into::into).collect())
    }

    /// The comments on their way, of every post, oldest first.
    pub fn pending_comments(&self) -> Vec<SpiralPendingComment> {
        self.read(|core| core.pending_comments().iter().cloned().map(Into::into).collect())
    }

    /// What the pill shows, at most 99.
    pub fn new_posts_count(&self) -> u32 {
        self.read(|core| u32::try_from(core.new_posts_count()).unwrap_or(u32::MAX))
    }

    /// The line at the top of the feed's screens.
    pub fn status(&self) -> Option<SpiralSyncStatus> {
        self.read(|core| core.status().map(Into::into))
    }

    /// The view now, then each change, until the handle is dropped (a change
    /// already being told when it is dropped may still arrive). Refused from
    /// inside a step (an answerer or a writer).
    pub fn subscribe(
        &self,
        view: SpiralFeedView,
        listener: Box<dyn SpiralFeedListener>,
    ) -> Result<Arc<TaskHandle>, ClientError> {
        let (value, mut subscriber) =
            self.sync.subscribe_feed(view.into()).map_err(ClientError::from_err)?;
        // Sent before the task is spawned, so no change can overtake it.
        tell(|| listener.on_update(value.into()));
        Ok(Arc::new(TaskHandle::new(get_runtime_handle().spawn(async move {
            while let Some(value) = subscriber.next().await {
                tell(|| listener.on_update(value.into()));
            }
        }))))
    }
}

// ---------------------------------------------------------------------------
// The Agents tab
// ---------------------------------------------------------------------------

/// What the Agents tab reads. Ids of agents are lower-case.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralAgentsResource {
    /// The spaces and their agent cards.
    Spaces,
    /// One agent's read model, rooms and pending verifications.
    Agent {
        /// The agent.
        agent: String,
    },
    /// One agent's activity.
    Activity {
        /// The agent.
        agent: String,
        /// The app's name of the filter.
        filter: String,
    },
    /// One agent's usage.
    Usage {
        /// The agent.
        agent: String,
    },
    /// Whom one agent's owner blocked.
    Blocks {
        /// The agent.
        agent: String,
    },
    /// One agent's outreach.
    Outreach {
        /// The agent.
        agent: String,
        /// The status asked for; `None` for all.
        status: Option<String>,
    },
    /// What waits for the owner.
    NeedsAction,
    /// Every agent's activity.
    HubActivity,
    /// A profile, by MXID.
    PublicProfile {
        /// The MXID.
        user: String,
    },
    /// A room's tools.
    RoomTools {
        /// The room.
        room: String,
    },
    /// What an agent can do in a room.
    ToolsCatalog {
        /// The agent.
        agent: String,
        /// The room.
        room: String,
    },
    /// The person's AI consent.
    AiConsent,
    /// What an agent's edit form may hold.
    EditSchema {
        /// The agent.
        agent: String,
    },
    /// One approval, as its open card shows it.
    Approval {
        /// The approval's lower-case id.
        approval: String,
    },
}

impl From<SpiralAgentsResource> for AgentsResource {
    fn from(resource: SpiralAgentsResource) -> Self {
        use SpiralAgentsResource as R;
        match resource {
            R::Spaces => Self::Spaces,
            R::Agent { agent } => Self::Agent(agent),
            R::Activity { agent, filter } => Self::Activity { agent, filter },
            R::Usage { agent } => Self::Usage(agent),
            R::Blocks { agent } => Self::Blocks(agent),
            R::Outreach { agent, status } => Self::Outreach { agent, status },
            R::NeedsAction => Self::NeedsAction,
            R::HubActivity => Self::HubActivity,
            R::PublicProfile { user } => Self::PublicProfile(user),
            R::RoomTools { room } => Self::RoomTools(room),
            R::ToolsCatalog { agent, room } => Self::ToolsCatalog { agent, room },
            R::AiConsent => Self::AiConsent,
            R::EditSchema { agent } => Self::EditSchema(agent),
            R::Approval { approval } => Self::Approval(approval),
        }
    }
}

impl From<AgentsResource> for SpiralAgentsResource {
    fn from(resource: AgentsResource) -> Self {
        use AgentsResource as R;
        match resource {
            R::Spaces => Self::Spaces,
            R::Agent(agent) => Self::Agent { agent },
            R::Activity { agent, filter } => Self::Activity { agent, filter },
            R::Usage(agent) => Self::Usage { agent },
            R::Blocks(agent) => Self::Blocks { agent },
            R::Outreach { agent, status } => Self::Outreach { agent, status },
            R::NeedsAction => Self::NeedsAction,
            R::HubActivity => Self::HubActivity,
            R::PublicProfile(user) => Self::PublicProfile { user },
            R::RoomTools(room) => Self::RoomTools { room },
            R::ToolsCatalog { agent, room } => Self::ToolsCatalog { agent, room },
            R::AiConsent => Self::AiConsent,
            R::EditSchema(agent) => Self::EditSchema { agent },
            R::Approval(approval) => Self::Approval { approval },
        }
    }
}

/// How a read ended.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralAgentsOutcome {
    /// It was read.
    Read {
        /// The rows of a page that grows; 0 for anything else.
        rows: u32,
    },
    /// Part of it was read: to be shown and read again.
    PartlyRead,
    /// It is not there.
    NotFound,
    /// No answer.
    Failed {
        /// The app's own name of the failure. Two names mean something to the
        /// core: `forbidden` (a `403`) and `not_found` (a `404`) are final, so
        /// no wait of the core's follows; a Retry or the next show reads again.
        code: String,
    },
    /// No answer, after the app's own requests tried it again (the tools
    /// catalog's `503`): no wait of the core's follows.
    FailedAfterRetries {
        /// The app's own name of the failure.
        code: String,
    },
}

impl From<SpiralAgentsOutcome> for Outcome {
    fn from(outcome: SpiralAgentsOutcome) -> Self {
        match outcome {
            SpiralAgentsOutcome::Read { rows } => Self::Read { rows },
            SpiralAgentsOutcome::PartlyRead => Self::PartlyRead,
            SpiralAgentsOutcome::NotFound => Self::NotFound,
            SpiralAgentsOutcome::Failed { code } => Self::Failed(FailureCode::new(code)),
            SpiralAgentsOutcome::FailedAfterRetries { code } => {
                Self::FailedAfterRetries(FailureCode::new(code))
            }
        }
    }
}

/// What the app does with an answer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, uniffi::Record)]
pub struct SpiralVerdict {
    /// Write the value that was read; otherwise something newer is held.
    pub write: bool,
    /// Write the answer's part into what waits.
    pub write_needs_action: bool,
    /// Drop the value held: the agent is gone.
    pub gone: bool,
}

impl From<Verdict> for SpiralVerdict {
    fn from(verdict: Verdict) -> Self {
        Self {
            write: verdict.write,
            write_needs_action: verdict.write_needs_action,
            gone: verdict.gone,
        }
    }
}

/// Which values an own edit is written into at once.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, uniffi::Record)]
pub struct SpiralOwnEdit {
    /// Into the agent's value.
    pub write_agent: bool,
    /// Into its card.
    pub write_card: bool,
}

impl From<OwnEdit> for SpiralOwnEdit {
    fn from(edit: OwnEdit) -> Self {
        Self { write_agent: edit.write_agent, write_card: edit.write_card }
    }
}

/// Where a resource stands for a screen.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralReadState {
    /// Nothing to show yet.
    Loading,
    /// There is a value.
    Loaded,
    /// Nothing to show: the last read failed. Never "nothing there".
    Failed {
        /// The app's own name of the failure.
        code: String,
    },
}

impl From<ReadState> for SpiralReadState {
    fn from(state: ReadState) -> Self {
        match state {
            ReadState::Loading => Self::Loading,
            ReadState::Loaded => Self::Loaded,
            ReadState::Failed(code) => Self::Failed { code: code.as_str().to_owned() },
        }
    }
}

/// What the Agents tab asks the app to do. Its tickets are its own; a read's
/// and a wait's are kept apart too.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralAgentsEffect {
    /// Read the resource, then `finish`.
    Read {
        /// What.
        resource: SpiralAgentsResource,
        /// A read's ticket.
        ticket: u64,
        /// Rows to ask for, where that is asked.
        limit: Option<u32>,
    },
    /// Wait, then `retry_due`.
    Retry {
        /// What waits.
        resource: SpiralAgentsResource,
        /// A wait's ticket.
        ticket: u64,
        /// How long.
        after_ms: u64,
    },
    /// The wait is over before its time.
    CancelRetry {
        /// What waited.
        resource: SpiralAgentsResource,
        /// The wait's ticket.
        ticket: u64,
    },
}

impl From<AgentsEffect> for SpiralAgentsEffect {
    fn from(effect: AgentsEffect) -> Self {
        match effect {
            AgentsEffect::Read { resource, ticket, limit } => {
                Self::Read { resource: resource.into(), ticket: ticket.into(), limit }
            }
            AgentsEffect::Retry { resource, ticket, after } => Self::Retry {
                resource: resource.into(),
                ticket: ticket.into(),
                after_ms: u64::try_from(after.as_millis()).unwrap_or(u64::MAX),
            },
            AgentsEffect::CancelRetry { resource, ticket } => {
                Self::CancelRetry { resource: resource.into(), ticket: ticket.into() }
            }
        }
    }
}

/// What a screen follows of the Agents tab.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralAgentsView {
    /// Where a resource stands.
    Resource {
        /// Which.
        resource: SpiralAgentsResource,
    },
    /// The line at the top.
    Status,
}

impl From<SpiralAgentsView> for AgentsView {
    fn from(view: SpiralAgentsView) -> Self {
        match view {
            SpiralAgentsView::Resource { resource } => Self::Resource(resource.into()),
            SpiralAgentsView::Status => Self::Status,
        }
    }
}

/// What a [`SpiralAgentsView`] shows now.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralAgentsViewValue {
    /// A resource.
    Resource {
        /// Loading, loaded or failed.
        state: SpiralReadState,
        /// A read is on its way.
        is_reading: bool,
        /// Why the last read failed, also beside a value.
        failure: Option<String>,
    },
    /// The line.
    Status {
        /// `None`: no line.
        status: Option<SpiralSyncStatus>,
    },
}

impl From<AgentsViewValue> for SpiralAgentsViewValue {
    fn from(value: AgentsViewValue) -> Self {
        match value {
            AgentsViewValue::Resource { state, is_reading, failure } => Self::Resource {
                state: state.into(),
                is_reading,
                failure: failure.map(|code| code.as_str().to_owned()),
            },
            AgentsViewValue::Status(status) => Self::Status { status: status.map(Into::into) },
        }
    }
}

/// Hears an Agents view.
#[matrix_sdk_ffi_macros::export(callback_interface)]
pub trait SpiralAgentsListener: Send + Sync {
    /// The view now; never the same value twice in a row.
    fn on_update(&self, value: SpiralAgentsViewValue);
}

/// Writes an answer's value into the app's map, as the verdict says. Called
/// under the cores' lock, so that no other step comes between the verdict and
/// the write: it must be quick, must not throw and must not call the cores.
#[matrix_sdk_ffi_macros::export(callback_interface)]
pub trait SpiralAgentsAnswerWriter: Send + Sync {
    /// Follow the verdict.
    fn write(&self, verdict: SpiralVerdict);
}

/// Writes the person's consent, as the server took it, into the app's map.
/// Called under the cores' lock, as [`SpiralAgentsAnswerWriter`].
#[matrix_sdk_ffi_macros::export(callback_interface)]
pub trait SpiralConsentWriter: Send + Sync {
    /// Write it.
    fn write(&self);
}

/// Writes an own edit into the app's map, as told. Called under the cores'
/// lock, as [`SpiralAgentsAnswerWriter`].
#[matrix_sdk_ffi_macros::export(callback_interface)]
pub trait SpiralOwnEditWriter: Send + Sync {
    /// Write the edit where told.
    fn write(&self, edit: SpiralOwnEdit);
}

/// Writes the person's own write into the app's map. Called under the cores'
/// lock, as [`SpiralAgentsAnswerWriter`], and only when a value is held.
#[matrix_sdk_ffi_macros::export(callback_interface)]
pub trait SpiralOwnWriteWriter: Send + Sync {
    /// Write it.
    fn write(&self);
}

/// The Agents tab's merge core. Each call is one atomic step.
#[derive(uniffi::Object)]
pub struct SpiralAgentsCore {
    sync: Arc<PlatformSync>,
}

impl SpiralAgentsCore {
    fn step<R: Default>(&self, step: impl FnOnce(&mut AgentsCore) -> (R, Vec<AgentsEffect>)) -> R {
        or_default(self.sync.agents(step))
    }

    fn effects(&self, step: impl FnOnce(&mut AgentsCore) -> Vec<AgentsEffect>) {
        self.step(|core| ((), step(core)));
    }

    /// A read: no step, no view refreshed.
    fn read<R: Default>(&self, read: impl FnOnce(&AgentsCore) -> R) -> R {
        or_default(self.sync.agents_read(read))
    }
}

#[matrix_sdk_ffi_macros::export]
impl SpiralAgentsCore {
    /// A screen shows the resource; `owner` is the app's number for it.
    pub fn show(&self, resource: SpiralAgentsResource, owner: u64) {
        self.effects(|core| core.show(resource.into(), owner));
    }

    /// A screen no longer shows the resource.
    pub fn stop_showing(&self, resource: SpiralAgentsResource, owner: u64) {
        self.effects(|core| core.stop_showing(&resource.into(), owner));
    }

    /// A screen came into view, or the person tapped Retry.
    pub fn refresh(&self, resource: SpiralAgentsResource) {
        self.effects(|core| core.refresh(&resource.into()));
    }

    /// Read by a request that leaves after this call (pull to refresh).
    pub fn reread(&self, resource: SpiralAgentsResource) {
        self.effects(|core| core.reread(&resource.into()));
    }

    /// The app appended a page to what it holds, or took a row out.
    pub fn set_rows(&self, resource: SpiralAgentsResource, rows: u32) {
        self.step(|core| {
            ((), {
                core.set_rows(&resource.into(), rows);
                Vec::new()
            })
        });
    }

    /// The answer to `Read`, and the write of its value through `writer`, in
    /// one step. `has_needs_action`: a hub answer holds what waits too.
    pub fn finish(
        &self,
        ticket: u64,
        outcome: SpiralAgentsOutcome,
        has_needs_action: bool,
        writer: Box<dyn SpiralAgentsAnswerWriter>,
    ) {
        self.effects(|core| {
            let (verdict, effects) =
                core.finish(AgentsTicket::from(ticket), outcome.into(), has_needs_action);
            if verdict != Verdict::default() {
                tell(|| writer.write(verdict.into()));
            }
            effects
        });
    }

    /// The person edited an agent and the server answered with it: written
    /// through `writer` in the same step.
    pub fn own_edit(&self, agent: String, has_card: bool, writer: Box<dyn SpiralOwnEditWriter>) {
        self.effects(|core| {
            let (edit, effects) = core.own_edit(&agent, has_card);
            tell(|| writer.write(edit.into()));
            effects
        });
    }

    /// The person's own write answered (the owner DM's re-invite): written
    /// through `writer` in the same step when a value is held, so no read that
    /// left before can write over it. `false` when nothing is held: nothing
    /// is written.
    pub fn own_write(
        &self,
        resource: SpiralAgentsResource,
        writer: Box<dyn SpiralOwnWriteWriter>,
    ) -> bool {
        self.step(|core| {
            let (write, effects) = core.own_write(&resource.into());
            if write {
                tell(|| writer.write());
            }
            (write, effects)
        })
    }

    /// A read made now answers: one on its way answers for it, unless an own
    /// write since drops its answer. Wait while `is_reading`.
    pub fn read_fresh(&self, resource: SpiralAgentsResource) {
        self.effects(|core| core.read_fresh(&resource.into()));
    }

    /// The server took the person's consent or refusal: written through
    /// `writer` in the same step, so no read that left before can write over
    /// it.
    pub fn consent_written(&self, writer: Box<dyn SpiralConsentWriter>) {
        self.step(|core| {
            ((), {
                tell(|| writer.write());
                core.consent_written();
                Vec::new()
            })
        });
    }

    /// The write of the consent failed, and may have landed.
    pub fn consent_write_failed(&self) {
        self.effects(AgentsCore::consent_write_failed);
    }

    /// The wait of a `Retry` is over.
    pub fn retry_due(&self, ticket: u64) {
        self.effects(|core| core.retry_due(RetryTicket::from(ticket)));
    }

    /// The runner of effects was replaced: nothing it had will be answered and
    /// no wait of it will end. Call once the new runner is ready.
    pub fn abandon_requests(&self) {
        self.effects(AgentsCore::abandon_requests);
    }

    /// The session's Agents screens start anew.
    pub fn forget(&self) {
        or_default(self.sync.forget_agents());
    }

    /// Where the resource stands.
    pub fn read_state(&self, resource: SpiralAgentsResource) -> SpiralReadState {
        let resource = resource.into();
        self.sync
            .agents_read(|core| core.read_state(&resource).into())
            .unwrap_or(SpiralReadState::Loading)
    }

    /// Why its last read failed, also beside a value.
    pub fn failure(&self, resource: SpiralAgentsResource) -> Option<String> {
        let resource = resource.into();
        self.read(|core| core.failure(&resource).map(|code| code.as_str().to_owned()))
    }

    /// The line at the top of the Agents tab's screens.
    pub fn status(&self) -> Option<SpiralSyncStatus> {
        self.read(|core| core.status().map(Into::into))
    }

    /// A read of it is on its way.
    pub fn is_reading(&self, resource: SpiralAgentsResource) -> bool {
        let resource = resource.into();
        self.read(|core| core.is_reading(&resource))
    }

    /// It is read again when it shows.
    pub fn is_stale(&self, resource: SpiralAgentsResource) -> bool {
        let resource = resource.into();
        self.read(|core| core.is_stale(&resource))
    }

    /// The view now, then each change, until the handle is dropped (a change
    /// already being told when it is dropped may still arrive). Refused from
    /// inside a step (an answerer or a writer).
    pub fn subscribe(
        &self,
        view: SpiralAgentsView,
        listener: Box<dyn SpiralAgentsListener>,
    ) -> Result<Arc<TaskHandle>, ClientError> {
        let (value, mut subscriber) =
            self.sync.subscribe_agents(view.into()).map_err(ClientError::from_err)?;
        // Sent before the task is spawned, so no change can overtake it.
        tell(|| listener.on_update(value.into()));
        Ok(Arc::new(TaskHandle::new(get_runtime_handle().spawn(async move {
            while let Some(value) = subscriber.next().await {
                tell(|| listener.on_update(value.into()));
            }
        }))))
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{Mutex as StdMutex, mpsc},
        time::Instant,
    };

    use matrix_sdk::test_utils::mocks::MatrixMockServer;
    use matrix_sdk_common::cross_process_lock::CrossProcessLockConfig;
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{header, method, path},
    };

    use super::*;

    const ME: &str = "@me:spiral.md";
    const WAIT: Duration = Duration::from_secs(5);

    /// Tells every batch of effects.
    struct Effects(StdMutex<mpsc::Sender<SpiralEffectsBatch>>);

    enum SpiralEffectsBatch {
        Feed(Vec<SpiralFeedEffect>),
        Agents(Vec<SpiralAgentsEffect>),
    }

    impl SpiralPlatformEffects for Effects {
        fn on_feed_effects(&self, effects: Vec<SpiralFeedEffect>) {
            let _ = self.0.lock().unwrap().send(SpiralEffectsBatch::Feed(effects));
        }

        fn on_agents_effects(&self, effects: Vec<SpiralAgentsEffect>) {
            let _ = self.0.lock().unwrap().send(SpiralEffectsBatch::Agents(effects));
        }
    }

    struct Listener<T>(StdMutex<mpsc::Sender<T>>);

    impl SpiralSyncStateListener for Listener<SpiralSyncState> {
        fn on_update(&self, state: SpiralSyncState) {
            let _ = self.0.lock().unwrap().send(state);
        }
    }

    impl SpiralFeedListener for Listener<SpiralFeedViewValue> {
        fn on_update(&self, value: SpiralFeedViewValue) {
            let _ = self.0.lock().unwrap().send(value);
        }
    }

    fn listener<T>() -> (Box<Listener<T>>, mpsc::Receiver<T>) {
        let (sender, receiver) = mpsc::channel();
        (Box::new(Listener(StdMutex::new(sender))), receiver)
    }

    struct Token;

    impl TokenSource for Token {
        fn current(&self) -> Option<String> {
            Some("t1".to_owned())
        }

        fn newer_than<'a>(&'a self, _rejected: &'a str) -> TokenFuture<'a> {
            Box::pin(async { None })
        }
    }

    /// A sync whose stream goes nowhere: port 9 of localhost refuses.
    fn sync() -> (SpiralPlatformSync, mpsc::Receiver<SpiralEffectsBatch>) {
        let (sender, receiver) = mpsc::channel();
        let config = PlatformConfig {
            base_url: Url::parse("http://127.0.0.1:9").unwrap(),
            user_agent: None,
        };
        let transport = Transport::new(reqwest_client(), config, Arc::new(Token));
        let effects = Box::new(Effects(StdMutex::new(sender)));
        (SpiralPlatformSync::new(transport, ME, None, effects), receiver)
    }

    fn reqwest_client() -> matrix_sdk::reqwest::Client {
        matrix_sdk::reqwest::Client::new()
    }

    fn feed_batch(receiver: &mpsc::Receiver<SpiralEffectsBatch>) -> Vec<SpiralFeedEffect> {
        loop {
            match receiver.recv_timeout(WAIT).expect("a batch") {
                SpiralEffectsBatch::Feed(effects) => return effects,
                SpiralEffectsBatch::Agents(_) => {}
            }
        }
    }

    fn agents_batch(receiver: &mpsc::Receiver<SpiralEffectsBatch>) -> Vec<SpiralAgentsEffect> {
        loop {
            match receiver.recv_timeout(WAIT).expect("a batch") {
                SpiralEffectsBatch::Agents(effects) => return effects,
                SpiralEffectsBatch::Feed(_) => {}
            }
        }
    }

    fn post(id: &str) -> SpiralPostValues {
        SpiralPostValues {
            id: id.to_owned(),
            author_id: "@ann:spiral.md".to_owned(),
            is_author: false,
            state: SpiralPostState::Visible,
            counts: SpiralCounts::default(),
            liked: false,
            hidden: false,
        }
    }

    fn values(ids: &[&str]) -> SpiralFeedListValues {
        SpiralFeedListValues {
            ids: ids.iter().map(|id| (*id).to_owned()).collect(),
            next_cursor: None,
        }
    }

    fn posts(ids: &[&str]) -> Vec<SpiralPostValues> {
        ids.iter().map(|id| post(id)).collect()
    }

    /// Answers with `ids` and tells what it was given as held.
    struct Answerer {
        ids: Vec<&'static str>,
        held: StdMutex<mpsc::Sender<Option<SpiralFeedListValues>>>,
        feed: Arc<SpiralFeedCore>,
    }

    impl SpiralFeedListAnswerer for Answerer {
        fn answer(&self, held: Option<SpiralFeedListValues>) -> SpiralFeedListAnswer {
            // An answerer that calls the cores is refused, not deadlocked.
            let _ = self.feed.post("p1".to_owned());
            let _ = self.held.lock().unwrap().send(held);
            SpiralFeedListAnswer::Read {
                list: values(&self.ids),
                posts: posts(&self.ids),
                comments: Vec::new(),
                new_posts: Vec::new(),
            }
        }
    }

    fn answerer(
        feed: &Arc<SpiralFeedCore>,
        ids: &[&'static str],
    ) -> (Box<Answerer>, mpsc::Receiver<Option<SpiralFeedListValues>>) {
        let (sender, held) = mpsc::channel();
        let answerer =
            Answerer { ids: ids.to_vec(), held: StdMutex::new(sender), feed: feed.clone() };
        (Box::new(answerer), held)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_state_is_sent_first_and_no_more_after_its_handle_goes() {
        let (sync, _effects) = sync();
        let (listener, states) = listener();

        let handle = sync.subscribe_state(listener);

        assert_eq!(states.try_recv(), Ok(SpiralSyncState::Idle), "before subscribe returned");
        sync.start(false);
        assert_eq!(states.recv_timeout(WAIT), Ok(SpiralSyncState::Connecting));
        assert!(matches!(states.recv_timeout(WAIT), Ok(SpiralSyncState::Waiting { .. })));
        // A cancel lands when the task next waits: let it.
        drop(handle);
        std::thread::sleep(Duration::from_millis(100));
        sync.set_foreground(false);
        std::thread::sleep(Duration::from_millis(200));
        let after: Vec<_> = states.try_iter().collect();
        assert!(
            !after.contains(&SpiralSyncState::Idle),
            "nothing is told after the handle is dropped: {after:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_feed_view_is_sent_first_and_no_more_after_its_handle_goes() {
        let (sync, _effects) = sync();
        let feed = sync.feed();
        let (listener, views) = listener();

        let handle = feed
            .subscribe(SpiralFeedView::List { list: SpiralFeedList::Latest }, listener)
            .unwrap();

        assert_eq!(views.try_recv(), Ok(SpiralFeedViewValue::ListView { list: None }));
        feed.set_list(SpiralFeedList::Latest, values(&["p1"]), posts(&["p1"]));
        let SpiralFeedViewValue::ListView { list: Some(list) } = views.recv_timeout(WAIT).unwrap()
        else {
            panic!("the list as read");
        };
        assert_eq!(list.ids, ["p1"]);
        // A cancel lands when the task next waits: let it.
        drop(handle);
        std::thread::sleep(Duration::from_millis(100));
        feed.set_list(SpiralFeedList::Latest, values(&["p2"]), posts(&["p2"]));
        std::thread::sleep(Duration::from_millis(200));
        assert!(views.try_recv().is_err());
    }

    /// The first page of a list a screen showed, written while the list is
    /// stale and off screen: the app set the bell from it, so the core asks
    /// for the badge again, through the sink like any step's effects, though
    /// `set_list` itself returns nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stale_page_written_off_screen_reads_its_badge_again() {
        let (sync, effects) = sync();
        let feed = sync.feed();
        let activity_badge = |batch: Vec<SpiralFeedEffect>| {
            batch.into_iter().find_map(|effect| match effect {
                SpiralFeedEffect::ReadBadge { badge: SpiralBadge::Activity, ticket } => {
                    Some(ticket)
                }
                _ => None,
            })
        };
        feed.show_list(SpiralFeedList::Activity, 1);
        feed.stop_showing_list(SpiralFeedList::Activity, 1);
        feed.effects(|core| core.apply([spiral_platform::wire::FeedChange::Blocks]));
        let ticket = activity_badge(feed_batch(&effects)).expect("the block reads the badge");
        feed.finish_badge(ticket, true);

        feed.set_list(SpiralFeedList::Activity, values(&[]), posts(&[]));
        assert!(
            activity_badge(feed_batch(&effects)).is_some(),
            "the badge is read again after the page"
        );
    }

    /// A list read again, so its ticket: Latest shown, and a post shown again
    /// in it marks it stale.
    fn list_ticket(
        feed: &Arc<SpiralFeedCore>,
        effects: &mpsc::Receiver<SpiralEffectsBatch>,
    ) -> u64 {
        feed.set_list(SpiralFeedList::Latest, values(&["p1"]), posts(&["p1"]));
        feed.show_list(SpiralFeedList::Latest, 1);
        feed.set_hidden("p1".to_owned(), false);
        let batch = feed_batch(effects);
        batch
            .iter()
            .find_map(|effect| match effect {
                SpiralFeedEffect::ReadList { list: SpiralFeedList::Latest, ticket } => {
                    Some(*ticket)
                }
                _ => None,
            })
            .unwrap_or_else(|| panic!("Latest is read again: {batch:?}"))
    }

    /// A read of Activity, answered after the screen left it and a change
    /// marked it stale: the page answered set the bell from before the
    /// change, so the answer's step asks for the badge again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stale_list_answered_off_screen_reads_its_badge_again() {
        let (sync, effects) = sync();
        let feed = sync.feed();
        let blocks =
            || feed.effects(|core| core.apply([spiral_platform::wire::FeedChange::Blocks]));
        let activity_badge = |batch: &[SpiralFeedEffect]| {
            batch.iter().find_map(|effect| match effect {
                SpiralFeedEffect::ReadBadge { badge: SpiralBadge::Activity, ticket } => {
                    Some(*ticket)
                }
                _ => None,
            })
        };
        feed.set_list(SpiralFeedList::Activity, values(&["p1"]), posts(&["p1"]));
        feed.show_list(SpiralFeedList::Activity, 1);
        blocks();
        let batch = feed_batch(&effects);
        let ticket = batch
            .iter()
            .find_map(|effect| match effect {
                SpiralFeedEffect::ReadList { list: SpiralFeedList::Activity, ticket } => {
                    Some(*ticket)
                }
                _ => None,
            })
            .unwrap_or_else(|| panic!("the shown Activity is read again: {batch:?}"));
        assert_eq!(activity_badge(&batch), None, "a shown list's badge isn't read");

        feed.stop_showing_list(SpiralFeedList::Activity, 1);
        blocks();
        // Off screen now: the change reads the badge (the list's read is on
        // its way already). That read finishes before the answer.
        let batch = feed_batch(&effects);
        let badge = activity_badge(&batch).unwrap_or_else(|| panic!("the badge: {batch:?}"));
        feed.finish_badge(badge, true);

        let (answer, _held) = answerer(&feed, &["p1"]);
        feed.finish_list(ticket, answer);
        let batch = feed_batch(&effects);
        assert!(activity_badge(&batch).is_some(), "the answer asks for the badge: {batch:?}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_list_answer_is_one_step_and_a_second_answer_writes_nothing() {
        let (sync, effects) = sync();
        let feed = sync.feed();
        let ticket = list_ticket(&feed, &effects);

        let (first, held) = answerer(&feed, &["p2", "p1"]);
        feed.finish_list(ticket, first);

        assert_eq!(held.try_recv(), Ok(Some(values(&["p1"]))), "it saw what the list held");
        assert_eq!(feed.list(SpiralFeedList::Latest).unwrap().ids, ["p2", "p1"]);
        assert!(feed.post("p2".to_owned()).is_some(), "the posts came with the list");
        let (second, held) = answerer(&feed, &["p3"]);
        feed.finish_list(ticket, second);
        assert!(held.try_recv().is_err(), "a second answer asks nothing");
        assert_eq!(feed.list(SpiralFeedList::Latest).unwrap().ids, ["p2", "p1"]);
        assert!(feed.post("p3".to_owned()).is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_list_answer_of_before_forget_writes_nothing() {
        let (sync, effects) = sync();
        let feed = sync.feed();
        let ticket = list_ticket(&feed, &effects);

        feed.forget();
        let (late, _held) = answerer(&feed, &["p2"]);
        feed.finish_list(ticket, late);

        assert!(feed.list(SpiralFeedList::Latest).is_none());
        assert!(feed.post("p2".to_owned()).is_none());
    }

    struct Writer {
        verdicts: StdMutex<mpsc::Sender<SpiralVerdict>>,
        agents: Arc<SpiralAgentsCore>,
    }

    impl SpiralAgentsAnswerWriter for Writer {
        fn write(&self, verdict: SpiralVerdict) {
            // A writer that calls the cores is refused, not deadlocked.
            let _ = self.agents.is_reading(SpiralAgentsResource::Spaces);
            let _ = self.verdicts.lock().unwrap().send(verdict);
        }
    }

    fn read_ticket(effects: &[SpiralAgentsEffect]) -> u64 {
        effects
            .iter()
            .find_map(|effect| match effect {
                SpiralAgentsEffect::Read { ticket, .. } => Some(*ticket),
                _ => None,
            })
            .expect("a read")
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_agents_answer_is_written_in_its_step_and_a_writer_cannot_deadlock() {
        let (sync, effects) = sync();
        let agents = sync.agents();
        agents.show(SpiralAgentsResource::Spaces, 1);
        let ticket = read_ticket(&agents_batch(&effects));
        let (sender, verdicts) = mpsc::channel();
        let writer = Writer { verdicts: StdMutex::new(sender), agents: agents.clone() };

        agents.finish(ticket, SpiralAgentsOutcome::Read { rows: 0 }, false, Box::new(writer));

        assert_eq!(
            verdicts.try_recv(),
            Ok(SpiralVerdict { write: true, write_needs_action: false, gone: false }),
            "written before finish returned"
        );
        assert_eq!(agents.read_state(SpiralAgentsResource::Spaces), SpiralReadState::Loaded);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_agents_answer_of_before_forget_writes_nothing() {
        let (sync, effects) = sync();
        let agents = sync.agents();
        agents.show(SpiralAgentsResource::Spaces, 1);
        let ticket = read_ticket(&agents_batch(&effects));
        let (sender, verdicts) = mpsc::channel();
        let writer = Writer { verdicts: StdMutex::new(sender), agents: agents.clone() };

        agents.forget();
        agents.finish(ticket, SpiralAgentsOutcome::Read { rows: 0 }, false, Box::new(writer));

        assert!(verdicts.try_recv().is_err());
        assert_eq!(agents.read_state(SpiralAgentsResource::Spaces), SpiralReadState::Loading);
    }

    struct EditWriter(StdMutex<mpsc::Sender<SpiralOwnEdit>>);

    impl SpiralOwnEditWriter for EditWriter {
        fn write(&self, edit: SpiralOwnEdit) {
            let _ = self.0.lock().unwrap().send(edit);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_own_edit_is_written_where_told_in_its_step() {
        let (sync, effects) = sync();
        let agents = sync.agents();
        agents.show(SpiralAgentsResource::Agent { agent: "a1".to_owned() }, 1);
        let ticket = read_ticket(&agents_batch(&effects));
        let (sender, _verdicts) = mpsc::channel();
        let writer = Writer { verdicts: StdMutex::new(sender), agents: agents.clone() };
        agents.finish(ticket, SpiralAgentsOutcome::Read { rows: 0 }, false, Box::new(writer));
        let (sender, edits) = mpsc::channel();

        agents.own_edit("a1".to_owned(), true, Box::new(EditWriter(StdMutex::new(sender))));

        assert_eq!(
            edits.try_recv(),
            Ok(SpiralOwnEdit { write_agent: true, write_card: false }),
            "written before own_edit returned; no card, as the spaces aren't held"
        );
    }

    struct ConsentWriter(StdMutex<mpsc::Sender<()>>);

    impl SpiralConsentWriter for ConsentWriter {
        fn write(&self) {
            let _ = self.0.lock().unwrap().send(());
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_consent_read_from_before_the_consent_writes_nothing_over_it() {
        let (sync, effects) = sync();
        let agents = sync.agents();
        agents.show(SpiralAgentsResource::AiConsent, 1);
        let older = read_ticket(&agents_batch(&effects));
        let (sender, written) = mpsc::channel();

        agents.consent_written(Box::new(ConsentWriter(StdMutex::new(sender))));
        assert_eq!(written.try_recv(), Ok(()), "written in its step");
        let (sender, verdicts) = mpsc::channel();
        let writer = Writer { verdicts: StdMutex::new(sender), agents: agents.clone() };
        agents.finish(older, SpiralAgentsOutcome::Read { rows: 0 }, false, Box::new(writer));

        assert!(verdicts.try_recv().is_err(), "the older read writes nothing");
        assert_eq!(agents.read_state(SpiralAgentsResource::AiConsent), SpiralReadState::Loaded);
    }

    struct Subscriber {
        feed: Arc<SpiralFeedCore>,
        refused: StdMutex<mpsc::Sender<bool>>,
    }

    impl SpiralAgentsAnswerWriter for Subscriber {
        fn write(&self, _verdict: SpiralVerdict) {
            let (listener, _values) = listener::<SpiralFeedViewValue>();
            let refused = self.feed.subscribe(SpiralFeedView::NewPosts, listener).is_err();
            let _ = self.refused.lock().unwrap().send(refused);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_subscribe_refused_inside_a_step_says_so() {
        let (sync, effects) = sync();
        let agents = sync.agents();
        agents.show(SpiralAgentsResource::Spaces, 1);
        let ticket = read_ticket(&agents_batch(&effects));
        let (sender, refused) = mpsc::channel();
        let writer = Subscriber { feed: sync.feed(), refused: StdMutex::new(sender) };

        agents.finish(ticket, SpiralAgentsOutcome::Read { rows: 0 }, false, Box::new(writer));

        assert_eq!(refused.try_recv(), Ok(true));
    }

    struct OwnWriteWriter(StdMutex<mpsc::Sender<()>>);

    impl SpiralOwnWriteWriter for OwnWriteWriter {
        fn write(&self) {
            let _ = self.0.lock().unwrap().send(());
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_own_write_is_written_in_its_step_only_over_a_value() {
        let (sync, effects) = sync();
        let agents = sync.agents();
        let agent = SpiralAgentsResource::Agent { agent: "a1".to_owned() };
        let (sender, writes) = mpsc::channel();

        let held = agents
            .own_write(agent.clone(), Box::new(OwnWriteWriter(StdMutex::new(sender.clone()))));
        assert!(!held);
        assert!(writes.try_recv().is_err(), "nothing held, nothing written");

        agents.show(agent.clone(), 1);
        let ticket = read_ticket(&agents_batch(&effects));
        let (verdicts, _) = mpsc::channel();
        let writer = Writer { verdicts: StdMutex::new(verdicts), agents: agents.clone() };
        agents.finish(ticket, SpiralAgentsOutcome::Read { rows: 0 }, false, Box::new(writer));

        let held = agents.own_write(agent.clone(), Box::new(OwnWriteWriter(StdMutex::new(sender))));
        assert!(held);
        assert_eq!(writes.try_recv(), Ok(()), "written before own_write returned");
        // The read after it, of a shown agent, is on its way; a fresh read
        // joins it.
        assert!(agents.is_reading(agent.clone()));
        agents.read_fresh(agent.clone());
        assert!(agents.is_reading(agent));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_approval_and_a_failure_retried_by_the_app_cross_over() {
        let (sync, effects) = sync();
        let agents = sync.agents();
        let approval = SpiralAgentsResource::Approval { approval: "ap1".to_owned() };
        agents.show(approval.clone(), 1);
        let batch = agents_batch(&effects);
        assert!(
            matches!(&batch[..], [SpiralAgentsEffect::Read { resource, .. }] if *resource == approval),
            "{batch:?}"
        );
        let (verdicts, _) = mpsc::channel();
        let writer = Writer { verdicts: StdMutex::new(verdicts), agents: agents.clone() };

        agents.finish(
            read_ticket(&batch),
            SpiralAgentsOutcome::FailedAfterRetries { code: "server_503".to_owned() },
            false,
            Box::new(writer),
        );

        assert_eq!(agents.failure(approval.clone()), Some("server_503".to_owned()));
        assert!(agents.is_stale(approval));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_edited_failed_post_sent_before_goes_under_its_new_key_and_back() {
        let (sync, effects) = sync();
        let feed = sync.feed();
        feed.publish("k1".to_owned());
        let ticket = loop {
            let created = feed_batch(&effects).into_iter().find_map(|effect| match effect {
                SpiralFeedEffect::CreatePost { ticket, .. } => Some(ticket),
                _ => None,
            });
            if let Some(ticket) = created {
                break ticket;
            }
        };
        feed.finish_create_post(
            ticket,
            SpiralCreatePostAnswer::Failed { code: "transport".to_owned() },
        );

        assert_eq!(feed.revise_post("k1".to_owned(), "k2".to_owned()), "k2");
        assert_eq!(feed.pending_posts()[0].key, "k2");
        assert_eq!(feed.revise_post("k9".to_owned(), "k3".to_owned()), "k9", "no such row");
        assert!(feed.restore_post("k1".to_owned(), "k2".to_owned()));
        assert_eq!(feed.pending_posts()[0].key, "k1");
        assert!(!feed.restore_post("k1".to_owned(), "k2".to_owned()), "no row under k2 now");

        // The caller moves the draft: no effect saves one. A post sent after
        // marks the end of what the calls above sent the sink.
        feed.publish("k5".to_owned());
        loop {
            let batch = feed_batch(&effects);
            assert!(
                !batch.iter().any(|effect| matches!(effect, SpiralFeedEffect::SaveDraft { .. })),
                "{batch:?}"
            );
            if batch.iter().any(
                |effect| matches!(effect, SpiralFeedEffect::CreatePost { key, .. } if key == "k5"),
            ) {
                break;
            }
        }
    }

    async fn client_for(server: &MatrixMockServer) -> Client {
        let sdk = server
            .client_builder()
            .on_builder(|b| b.cross_process_store_config(CrossProcessLockConfig::SingleProcess))
            .build()
            .await;
        Client::new(sdk, None, None, None).await.unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_newer_token_is_the_one_held_when_it_differs() {
        let server = MatrixMockServer::new().await;
        let client = client_for(&server).await;
        let held = client.inner.access_token().unwrap();

        assert_eq!(client.spiral_newer_access_token("old".to_owned()).await, Some(held));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn waiters_on_a_refresh_that_found_nothing_newer_do_not_ask_again() {
        let server = MatrixMockServer::new().await;
        Mock::given(method("GET"))
            .and(path("/_matrix/client/v3/account/whoami"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({ "user_id": "@example:localhost" }))
                    .set_delay(Duration::from_millis(300)),
            )
            .expect(1)
            .mount(server.server())
            .await;
        let client = client_for(&server).await;
        let held = client.inner.access_token().unwrap();

        let (first, second, third) = tokio::join!(
            client.spiral_newer_access_token(held.clone()),
            client.spiral_newer_access_token(held.clone()),
            client.spiral_newer_access_token(held.clone()),
        );

        assert_eq!((first, second, third), (None, None, None));
        server.server().verify().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_dead_token_is_refreshed_through_the_sdk() {
        use matrix_sdk::{
            store::RoomLoadSettings,
            test_utils::client::{mock_prev_session_tokens_with_refresh, oauth::mock_session},
        };

        let server = MatrixMockServer::new().await;
        server
            .mock_who_am_i()
            .expect_access_token("prev-access-token")
            .error_unknown_token(true)
            .expect(1)
            .mount()
            .await;
        server.mock_who_am_i().ok().mount().await;
        let oauth = server.oauth();
        oauth.mock_server_metadata().ok().mount().await;
        oauth.mock_token().ok_with_tokens("fresh-token", "fresh-refresh").expect(1).mount().await;
        let sdk = server
            .client_builder()
            .unlogged()
            .on_builder(|builder| builder.handle_refresh_tokens())
            .build()
            .await;
        sdk.oauth()
            .restore_session(
                mock_session(mock_prev_session_tokens_with_refresh()),
                RoomLoadSettings::default(),
            )
            .await
            .unwrap();
        let tokens = ClientTokens::new(&sdk);

        let newer = tokens.newer_than("prev-access-token").await;

        assert_eq!(newer.as_deref(), Some("fresh-token"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_token_the_server_rejected_is_no_session() {
        let server = MatrixMockServer::new().await;
        server.mock_who_am_i().error_unknown_token(false).mount().await;
        let sdk = server.client_builder().build().await;
        let tokens = ClientTokens::new(&sdk);
        assert!(tokens.current().is_some());

        // Any request the server answers M_UNKNOWN_TOKEN, with no refresh.
        let _ = sdk.whoami().await;

        assert_eq!(tokens.current(), None, "a rejected session stops the sync");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_sessions_refresh_entry_goes_with_its_last_caller() {
        let server = MatrixMockServer::new().await;
        // A session of its own: the other tests' clients share the default one.
        let sdk = server
            .client_builder()
            .logged_in_with_token(
                "entry-token".to_owned(),
                matrix_sdk::ruma::owned_user_id!("@refresh-entry:localhost"),
                matrix_sdk::ruma::owned_device_id!("REFRESHENTRY"),
            )
            .build()
            .await;
        let key = format!("{}|{}", sdk.user_id().unwrap(), sdk.device_id().unwrap());
        let live = |key: &str| {
            REFRESHES.lock().unwrap().get(key).is_some_and(|refresh| refresh.strong_count() > 0)
        };
        let tokens = ClientTokens::new(&sdk);
        let other = ClientTokens::new(&sdk);
        assert!(Arc::ptr_eq(&tokens.refresh, &other.refresh), "one refresh per session");
        assert!(live(&key));

        drop((tokens, other));

        assert!(!live(&key));
        let bare = matrix_sdk::Client::builder()
            .homeserver_url("http://127.0.0.1:9")
            .build()
            .await
            .unwrap();
        let first = ClientTokens::new(&bare);
        let second = ClientTokens::new(&bare);
        assert!(!Arc::ptr_eq(&first.refresh, &second.refresh), "no session, nothing shared");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_sync_opens_with_the_sessions_token() {
        let server = MatrixMockServer::new().await;
        let client = client_for(&server).await;
        let token = client.inner.access_token().unwrap();
        let platform = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/api/v1/sync"))
            .and(header("authorization", format!("Bearer {token}").as_str()))
            .respond_with(ResponseTemplate::new(200).set_body_raw(
                "event: ready\ndata: {\"position\": \"1-0\", \"fresh\": true}\n\n",
                "text/event-stream",
            ))
            .expect(1..)
            .mount(&platform)
            .await;
        let (sender, _effects) = mpsc::channel();
        let config =
            SpiralPlatformConfig { base_url: platform.uri(), language: None, user_agent: None };
        let sync = client
            .spiral_platform_sync(config, ME.to_owned(), Box::new(Effects(StdMutex::new(sender))))
            .unwrap();
        let (listener, states) = listener();
        let _handle = sync.subscribe_state(listener);

        sync.start(false);

        // Live lasts as long as the mock's one-frame body, too short to be
        // told on its own (a listener hears the latest state); the early end
        // after `ready` waits as a failure that is not a refusal, which a
        // refused token would be.
        let deadline = Instant::now() + WAIT;
        loop {
            let state = states.recv_timeout(WAIT).unwrap();
            assert_ne!(state, SpiralSyncState::Refused);
            if state == (SpiralSyncState::Waiting { attempt: 1, offline: false }) {
                break;
            }
            assert!(Instant::now() < deadline, "the stream never opened");
        }
        platform.verify().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_tokens_keep_no_session_alive() {
        // A bare client: one built for a session runs tasks of its own that
        // hold it a while longer.
        let sdk = matrix_sdk::Client::builder()
            .homeserver_url("http://127.0.0.1:9")
            .build()
            .await
            .unwrap();
        let tokens = ClientTokens::new(&sdk);
        assert!(tokens.client().is_some());

        drop(sdk);

        assert!(tokens.client().is_none(), "the sync holds the client weakly");
        assert_eq!(tokens.newer_than("old").await, None);
    }
}
