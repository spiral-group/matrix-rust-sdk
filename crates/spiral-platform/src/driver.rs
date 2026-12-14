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

//! What runs the machines: one task per session that opens streams, waits,
//! feeds the frames to the connection and the cores, and hands the app what
//! the cores ask for.
//!
//! The connection and both cores sit behind one lock. Every step under it is
//! short and never waits for I/O. What a step asks of the app is delivered
//! after the lock is released, in the order of the steps, by the session's
//! task. A stream or a wait names its epoch, and only a stream or a wait of the
//! current one can still speak: an earlier one was dropped.

use std::{
    cell::Cell,
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
};

use eyeball::{SharedObservable, Subscriber};
use futures_util::FutureExt;
use tokio::{runtime::Handle, sync::mpsc, task::JoinHandle, time::Instant};

use crate::{
    FailureCode, SyncError,
    agents::{AgentsCore, AgentsEffect, AgentsResource, ReadState},
    connection::{ConnEffect, ConnInput, Connection, ConnectionState, Epoch, SyncStatus},
    feed::{
        FeedCore, FeedEffect, FeedList, FeedListValues, PendingComment, PendingPost, PostValues,
    },
    transport::Transport,
    wire::{SyncChange, SyncFrame},
};

/// Where the app performs what the cores ask for. Called from the session's
/// task, never under the lock, so it may call the cores back. It must not
/// panic; one that does loses that batch, not the next.
pub trait EffectSink: Send + Sync + 'static {
    /// Reads and sends for the feed, in order.
    fn feed_effects(&self, effects: Vec<FeedEffect>);
    /// Reads and waits for the Agents tab, in order.
    fn agents_effects(&self, effects: Vec<AgentsEffect>);
}

/// A call into the cores from inside one of their own steps: refused, since
/// the lock is held.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the platform sync was called from inside its own step")]
pub struct Reentrant;

/// What a screen can follow of the feed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FeedView {
    /// A list as it was read.
    List(FeedList),
    /// One post's values.
    Post(String),
    /// What the person sent that is on its way.
    Pending,
    /// The pill's count.
    NewPosts,
    /// The line at the top.
    Status,
}

/// A list on screen.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListView {
    /// As it was read.
    pub values: FeedListValues,
    /// It is read again when it shows.
    pub is_stale: bool,
}

/// What a [`FeedView`] shows now.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FeedViewValue {
    /// A list; `None` before it was read.
    List(Option<ListView>),
    /// A post; `None` when it isn't held.
    Post(Option<PostValues>),
    /// On its way.
    Pending {
        /// Posts, newest first.
        posts: Vec<PendingPost>,
        /// Comments of every post, oldest first.
        comments: Vec<PendingComment>,
    },
    /// The pill.
    NewPosts(usize),
    /// The line.
    Status(Option<SyncStatus>),
}

/// What a screen can follow of the Agents tab.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AgentsView {
    /// Where a resource stands.
    Resource(AgentsResource),
    /// The line at the top.
    Status,
}

/// What an [`AgentsView`] shows now.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AgentsViewValue {
    /// A resource.
    Resource {
        /// Loading, loaded or failed.
        state: ReadState,
        /// A read is on its way.
        is_reading: bool,
        /// Why the last read failed, also beside a value.
        failure: Option<FailureCode>,
    },
    /// The line.
    Status(Option<SyncStatus>),
}

impl FeedView {
    fn value(&self, core: &FeedCore) -> FeedViewValue {
        match self {
            Self::List(list) => {
                FeedViewValue::List(core.list(list).map(|values| ListView {
                    values: values.clone(),
                    is_stale: core.is_stale(list),
                }))
            }
            Self::Post(id) => FeedViewValue::Post(core.post(id).cloned()),
            Self::Pending => FeedViewValue::Pending {
                posts: core.pending_posts().to_vec(),
                comments: core.pending_comments().to_vec(),
            },
            Self::NewPosts => FeedViewValue::NewPosts(core.new_posts_count()),
            Self::Status => FeedViewValue::Status(core.status()),
        }
    }
}

impl AgentsView {
    fn value(&self, core: &AgentsCore) -> AgentsViewValue {
        match self {
            Self::Resource(resource) => AgentsViewValue::Resource {
                state: core.read_state(resource),
                is_reading: core.is_reading(resource),
                failure: core.failure(resource).cloned(),
            },
            Self::Status => AgentsViewValue::Status(core.status()),
        }
    }
}

/// The machines of a session, under one lock.
struct Cores {
    connection: Connection,
    feed: FeedCore,
    agents: AgentsCore,
    feed_views: Vec<(FeedView, SharedObservable<FeedViewValue>)>,
    agents_views: Vec<(AgentsView, SharedObservable<AgentsViewValue>)>,
}

impl Cores {
    /// Every view followed gets its value; one nobody follows any more goes.
    fn refresh_views(&mut self) {
        let Self { feed, agents, feed_views, agents_views, .. } = self;
        feed_views.retain(|(view, observable)| {
            observable.set_if_not_eq(view.value(feed));
            observable.subscriber_count() > 0
        });
        agents_views.retain(|(view, observable)| {
            observable.set_if_not_eq(view.value(agents));
            observable.subscriber_count() > 0
        });
    }
}

/// What the session's task does to the network and the clock.
enum Io {
    Open { epoch: Epoch, since: Option<String> },
    Close,
    Sleep { epoch: Epoch, duration: std::time::Duration },
}

/// A batch for the app, with the era of its core: a batch of a core that has
/// forgotten since is not delivered.
enum Outgoing {
    Feed { era: u64, effects: Vec<FeedEffect> },
    Agents { era: u64, effects: Vec<AgentsEffect> },
}

thread_local! {
    /// This thread holds the lock of some session's cores.
    static IN_STEP: Cell<bool> = const { Cell::new(false) };
}

/// Holds the lock and marks the thread as in a step, also while it unwinds.
struct Step<'a> {
    cores: MutexGuard<'a, Cores>,
}

impl Drop for Step<'_> {
    fn drop(&mut self) {
        IN_STEP.with(|in_step| in_step.set(false));
    }
}

struct Shared {
    cores: Mutex<Cores>,
    io: mpsc::UnboundedSender<Io>,
    outbox: mpsc::UnboundedSender<Outgoing>,
    state: SharedObservable<ConnectionState>,
    language: Mutex<Option<String>>,
    feed_era: AtomicU64,
    agents_era: AtomicU64,
}

impl Shared {
    fn lock(&self) -> Result<Step<'_>, Reentrant> {
        if IN_STEP.with(Cell::get) {
            tracing::error!("the platform sync was called from inside its own step; refused");
            return Err(Reentrant);
        }
        // A step that panicked left the machines as they were between two
        // statements; that is still better than an app that can't go on.
        let cores = self.cores.lock().unwrap_or_else(PoisonError::into_inner);
        IN_STEP.with(|in_step| in_step.set(true));
        Ok(Step { cores })
    }

    fn language(&self) -> Option<String> {
        self.language.lock().unwrap_or_else(PoisonError::into_inner).clone()
    }

    fn send_feed(&self, effects: Vec<FeedEffect>) {
        if !effects.is_empty() {
            let era = self.feed_era.load(Ordering::SeqCst);
            // The task ends only with the session: a send after it is for no
            // one.
            let _ = self.outbox.send(Outgoing::Feed { era, effects });
        }
    }

    fn send_agents(&self, effects: Vec<AgentsEffect>) {
        if !effects.is_empty() {
            let era = self.agents_era.load(Ordering::SeqCst);
            let _ = self.outbox.send(Outgoing::Agents { era, effects });
        }
    }

    /// One input of the connection, and all it leads to.
    fn input(&self, input: ConnInput) -> Result<(), Reentrant> {
        let mut step = self.lock()?;
        let effects = step.cores.connection.step(input, Instant::now().into_std());
        for effect in effects {
            self.perform(&mut step.cores, effect);
        }
        step.cores.refresh_views();
        Ok(())
    }

    /// A [`ConnInput::Fault`] for the connection alone: its waits and the
    /// state are set, the cores are not touched.
    fn fault_connection_only(&self) {
        let mut cores = self.cores.lock().unwrap_or_else(PoisonError::into_inner);
        for effect in cores.connection.step(ConnInput::Fault, Instant::now().into_std()) {
            match effect {
                ConnEffect::State(state) => {
                    self.state.set_if_not_eq(state);
                }
                ConnEffect::Open { epoch, since } => {
                    let _ = self.io.send(Io::Open { epoch, since });
                }
                ConnEffect::Close => {
                    let _ = self.io.send(Io::Close);
                }
                ConnEffect::Sleep { epoch, duration } => {
                    let _ = self.io.send(Io::Sleep { epoch, duration });
                }
                ConnEffect::FeedStale
                | ConnEffect::AgentsStale
                | ConnEffect::FeedRereadStaleShown
                | ConnEffect::AgentsRereadStaleShown
                | ConnEffect::FeedApply(_)
                | ConnEffect::AgentsApply(_) => {}
            }
        }
    }

    fn perform(&self, cores: &mut Cores, effect: ConnEffect) {
        match effect {
            ConnEffect::State(state) => {
                tracing::debug!(?state, "platform sync state");
                // Every assignment, the same state too: the feed reads its
                // badges on each failed attempt.
                self.send_feed(cores.feed.set_connection(state));
                cores.agents.set_connection(state);
                self.state.set_if_not_eq(state);
            }
            ConnEffect::Open { epoch, since } => {
                let _ = self.io.send(Io::Open { epoch, since });
            }
            ConnEffect::Close => {
                let _ = self.io.send(Io::Close);
            }
            ConnEffect::Sleep { epoch, duration } => {
                let _ = self.io.send(Io::Sleep { epoch, duration });
            }
            ConnEffect::FeedStale => self.send_feed(cores.feed.mark_everything_stale()),
            ConnEffect::AgentsStale => self.send_agents(cores.agents.mark_everything_stale()),
            ConnEffect::FeedRereadStaleShown => self.send_feed(cores.feed.reread_stale_shown()),
            ConnEffect::AgentsRereadStaleShown => {
                self.send_agents(cores.agents.reread_stale_shown());
            }
            ConnEffect::FeedApply(changes) => self.send_feed(cores.feed.apply(changes)),
            ConnEffect::AgentsApply(changes) => self.send_agents(cores.agents.apply(changes)),
        }
    }
}

/// The platform sync of one session. Dropping it ends its task.
pub struct PlatformSync {
    shared: Arc<Shared>,
    task: JoinHandle<()>,
}

impl std::fmt::Debug for PlatformSync {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PlatformSync").finish_non_exhaustive()
    }
}

impl Drop for PlatformSync {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl PlatformSync {
    /// The sync of the person with the MXID `me`, in `language`, with its
    /// task on `runtime`. Nothing is opened before [`PlatformSync::start`].
    pub fn new(
        transport: Transport,
        me: &str,
        language: Option<String>,
        sink: Arc<dyn EffectSink>,
        runtime: &Handle,
    ) -> Self {
        Self::with_cores(transport, FeedCore::new(me), AgentsCore::new(), language, sink, runtime)
    }

    /// The same with cores of other limits or waits.
    pub fn with_cores(
        transport: Transport,
        feed: FeedCore,
        agents: AgentsCore,
        language: Option<String>,
        sink: Arc<dyn EffectSink>,
        runtime: &Handle,
    ) -> Self {
        Self::with_machines(transport, Connection::new(), feed, agents, language, sink, runtime)
    }

    /// The same with a connection of other waits too (its jitter, in tests).
    pub fn with_machines(
        transport: Transport,
        connection: Connection,
        feed: FeedCore,
        agents: AgentsCore,
        language: Option<String>,
        sink: Arc<dyn EffectSink>,
        runtime: &Handle,
    ) -> Self {
        let (io, io_rx) = mpsc::unbounded_channel();
        let (outbox, outbox_rx) = mpsc::unbounded_channel();
        let shared = Arc::new(Shared {
            cores: Mutex::new(Cores {
                connection,
                feed,
                agents,
                feed_views: Vec::new(),
                agents_views: Vec::new(),
            }),
            io,
            outbox,
            state: SharedObservable::new(ConnectionState::Idle),
            language: Mutex::new(language),
            feed_era: AtomicU64::new(0),
            agents_era: AtomicU64::new(0),
        });
        let task = runtime.spawn(run(shared.clone(), transport, sink, io_rx, outbox_rx));
        Self { shared, task }
    }

    // The lifecycle

    /// The session starts; `in_background` opens nothing yet. A second start
    /// does nothing.
    pub fn start(&self, in_background: bool) -> Result<(), Reentrant> {
        self.shared.input(ConnInput::Start { background: in_background })
    }

    /// The session ends. The position is kept, but a session is never started
    /// again with another account.
    pub fn stop(&self) -> Result<(), Reentrant> {
        self.shared.input(ConnInput::Stop)
    }

    /// The app came to the foreground, or left it.
    pub fn set_foreground(&self, foreground: bool) -> Result<(), Reentrant> {
        self.shared.input(if foreground { ConnInput::Foreground } else { ConnInput::Background })
    }

    /// The network came back: a wait for it ends now. Safe on every network
    /// callback.
    pub fn retry_now(&self) -> Result<(), Reentrant> {
        self.shared.input(ConnInput::RetryNow)
    }

    /// The app's language changed: the stream is asked for anew, since the
    /// server picks what it announces by it.
    pub fn set_language(&self, language: Option<String>) -> Result<(), Reentrant> {
        let changed = {
            let mut held = self.shared.language.lock().unwrap_or_else(PoisonError::into_inner);
            let changed = *held != language;
            *held = language;
            changed
        };
        if changed { self.shared.input(ConnInput::Reopen) } else { Ok(()) }
    }

    /// Where the connection stands now, and from here on; a state equal to
    /// the one told last is not told again.
    pub fn subscribe_state(&self) -> (ConnectionState, Latest<ConnectionState>) {
        let subscriber = self.shared.state.subscribe();
        let first = self.shared.state.get();
        (first, Latest::new(first, subscriber))
    }

    // The cores

    /// One atomic step of the feed. What it asks for is delivered after it.
    pub fn feed<R>(
        &self,
        step: impl FnOnce(&mut FeedCore) -> (R, Vec<FeedEffect>),
    ) -> Result<R, Reentrant> {
        let mut held = self.shared.lock()?;
        let (result, effects) = step(&mut held.cores.feed);
        self.shared.send_feed(effects);
        held.cores.refresh_views();
        Ok(result)
    }

    /// What the feed holds, read without a step: no view is refreshed, so a
    /// screen that reads many rows holds the lock only for the reads.
    pub fn feed_read<R>(&self, read: impl FnOnce(&FeedCore) -> R) -> Result<R, Reentrant> {
        let held = self.shared.lock()?;
        Ok(read(&held.cores.feed))
    }

    /// What the Agents tab holds, read as [`PlatformSync::feed_read`].
    pub fn agents_read<R>(&self, read: impl FnOnce(&AgentsCore) -> R) -> Result<R, Reentrant> {
        let held = self.shared.lock()?;
        Ok(read(&held.cores.agents))
    }

    /// One atomic step of the Agents tab. What it asks for is delivered after
    /// it.
    pub fn agents<R>(
        &self,
        step: impl FnOnce(&mut AgentsCore) -> (R, Vec<AgentsEffect>),
    ) -> Result<R, Reentrant> {
        let mut held = self.shared.lock()?;
        let (result, effects) = step(&mut held.cores.agents);
        self.shared.send_agents(effects);
        held.cores.refresh_views();
        Ok(result)
    }

    /// The feed's screens start anew: nothing of before is held, and nothing
    /// it asked for whose delivery hadn't begun will be. A batch whose
    /// delivery began just before may still reach the app; its tickets are
    /// answered to nothing.
    pub fn forget_feed(&self) -> Result<(), Reentrant> {
        let mut held = self.shared.lock()?;
        held.cores.feed.forget();
        self.shared.feed_era.fetch_add(1, Ordering::SeqCst);
        held.cores.refresh_views();
        Ok(())
    }

    /// The Agents tab's screens start anew, as [`PlatformSync::forget_feed`].
    pub fn forget_agents(&self) -> Result<(), Reentrant> {
        let mut held = self.shared.lock()?;
        held.cores.agents.forget();
        self.shared.agents_era.fetch_add(1, Ordering::SeqCst);
        held.cores.refresh_views();
        Ok(())
    }

    /// What `view` shows now, and from here on: the latest, never a value
    /// twice. It is followed while the subscriber lives.
    pub fn subscribe_feed(
        &self,
        view: FeedView,
    ) -> Result<(FeedViewValue, Latest<FeedViewValue>), Reentrant> {
        let mut held = self.shared.lock()?;
        let value = view.value(&held.cores.feed);
        let observable = SharedObservable::new(value.clone());
        let subscriber = observable.subscribe();
        held.cores.feed_views.push((view, observable));
        Ok((value.clone(), Latest::new(value, subscriber)))
    }

    /// The same for the Agents tab.
    pub fn subscribe_agents(
        &self,
        view: AgentsView,
    ) -> Result<(AgentsViewValue, Latest<AgentsViewValue>), Reentrant> {
        let mut held = self.shared.lock()?;
        let value = view.value(&held.cores.agents);
        let observable = SharedObservable::new(value.clone());
        let subscriber = observable.subscribe();
        held.cores.agents_views.push((view, observable));
        Ok((value.clone(), Latest::new(value, subscriber)))
    }

    /// The views followed, of both cores, as of the last step: one whose
    /// subscriber went is let go at the next step, not at a read.
    pub fn views_followed(&self) -> Result<usize, Reentrant> {
        let held = self.shared.lock()?;
        Ok(held.cores.feed_views.len() + held.cores.agents_views.len())
    }
}

/// The changes of a value after the one told first: the latest each time, and
/// never one equal to the one told before it.
pub struct Latest<T> {
    last: T,
    subscriber: Subscriber<T>,
}

impl<T: std::fmt::Debug> std::fmt::Debug for Latest<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Latest").field("last", &self.last).finish_non_exhaustive()
    }
}

impl<T: Clone + PartialEq + Send + Sync + 'static> Latest<T> {
    /// After `first`, which was told already.
    pub fn new(first: T, subscriber: Subscriber<T>) -> Self {
        Self { last: first, subscriber }
    }

    /// The next value that differs from the last one told; `None` when the
    /// value is gone.
    pub async fn next(&mut self) -> Option<T> {
        loop {
            let value = self.subscriber.next().await?;
            if value != self.last {
                self.last = value.clone();
                return Some(value);
            }
        }
    }
}

type Activity = Pin<Box<dyn Future<Output = ConnInput> + Send>>;

/// The session's task: delivers the batches, opens and drops streams, waits.
async fn run(
    shared: Arc<Shared>,
    transport: Transport,
    sink: Arc<dyn EffectSink>,
    mut io: mpsc::UnboundedReceiver<Io>,
    mut outbox: mpsc::UnboundedReceiver<Outgoing>,
) {
    let mut activity: Option<Activity> = None;
    loop {
        tokio::select! {
            // What the app was asked for goes first: it was asked earlier.
            biased;
            Some(outgoing) = outbox.recv() => deliver(&shared, sink.as_ref(), outgoing),
            command = io.recv() => match command {
                None => break,
                Some(Io::Open { epoch, since }) => {
                    activity = Some(guarded(epoch, stream(shared.clone(), transport.clone(), epoch, since)));
                }
                Some(Io::Close) => activity = None,
                Some(Io::Sleep { epoch, duration }) => {
                    activity = Some(guarded(epoch, async move {
                        tokio::time::sleep(duration).await;
                        ConnInput::WaitElapsed { epoch }
                    }));
                }
            },
            input = async { Some(activity.as_mut()?.await) }, if activity.is_some() => {
                activity = None;
                if let Some(input) = input {
                    step_contained(&shared, input);
                }
            }
        }
    }
}

/// A step the task runs itself. A panic in it would end the task, and the
/// sync with it, for the session: it is caught, and the connection waits as
/// after a failure and tries again (R1 § 8).
fn step_contained(shared: &Shared, input: ConnInput) {
    // Only the connection's own calls are refused, and this is none of them.
    let stepped = catch_unwind(AssertUnwindSafe(|| {
        #[cfg(test)]
        tests::panic_if_asked(&input);
        let _ = shared.input(input);
    }));
    if stepped.is_ok() {
        return;
    }
    tracing::error!("a platform sync step panicked; the stream is opened again later");
    let recovered = catch_unwind(AssertUnwindSafe(|| {
        #[cfg(test)]
        tests::panic_if_asked(&ConnInput::Fault);
        let _ = shared.input(ConnInput::Fault);
    }));
    if recovered.is_ok() {
        return;
    }
    // The panic is in what the cores do with the connection's effects: the
    // connection alone schedules the retry, and the cores hear of the state at
    // the next step.
    tracing::error!("the platform sync's recovery panicked; the stores are left out of it");
    if catch_unwind(AssertUnwindSafe(|| shared.fault_connection_only())).is_err() {
        tracing::error!("the platform sync stopped; it opens again when it is stopped and started");
    }
}

/// A stream or a wait whose panic is a broken stream, not a dead task.
fn guarded(epoch: Epoch, activity: impl Future<Output = ConnInput> + Send + 'static) -> Activity {
    Box::pin(AssertUnwindSafe(activity).catch_unwind().map(move |ended| {
        ended.unwrap_or_else(|_| {
            tracing::error!("the platform sync stream panicked; it is opened again later");
            ConnInput::Broke { epoch, error: SyncError::BadResponse }
        })
    }))
}

async fn stream(
    shared: Arc<Shared>,
    transport: Transport,
    epoch: Epoch,
    since: Option<String>,
) -> ConnInput {
    let language = shared.language();
    let mut stream = match transport.open(since.as_deref(), language.as_deref()).await {
        Ok(stream) => stream,
        Err(error) => {
            tracing::debug!(%error, "the platform sync stream was not opened");
            return ConnInput::OpenFailed { epoch, error };
        }
    };
    loop {
        match stream.next_frame().await {
            Ok(Some(frame)) => {
                log_unknown_kinds(&frame);
                let _ = shared.input(ConnInput::Frame { epoch, frame });
            }
            Ok(None) => return ConnInput::Ended { epoch },
            Err(error) => {
                tracing::debug!(%error, "the platform sync stream broke off");
                return ConnInput::Broke { epoch, error };
            }
        }
    }
}

/// A kind this build doesn't know is told by its name only (W4 § 3, 5): no
/// id, no content, and no more of the name than a kind's.
fn log_unknown_kinds(frame: &SyncFrame) {
    let SyncFrame::Changes { changes, .. } = frame else { return };
    for change in changes {
        if let SyncChange::Other { kind } = change {
            let kind: String = kind
                .chars()
                .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
                .take(64)
                .collect();
            tracing::info!(%kind, "a sync change of a kind this build does not know; skipped");
        }
    }
}

/// A batch is delivered unless its core forgot since. The check is not under
/// the lock, so a `forget` that comes during a delivery doesn't hold it back.
fn deliver(shared: &Shared, sink: &dyn EffectSink, outgoing: Outgoing) {
    let delivered = match outgoing {
        Outgoing::Feed { era, effects } => {
            if era != shared.feed_era.load(Ordering::SeqCst) {
                return;
            }
            catch_unwind(AssertUnwindSafe(|| sink.feed_effects(effects)))
        }
        Outgoing::Agents { era, effects } => {
            if era != shared.agents_era.load(Ordering::SeqCst) {
                return;
            }
            catch_unwind(AssertUnwindSafe(|| sink.agents_effects(effects)))
        }
    };
    if delivered.is_err() {
        tracing::error!("the app's effect sink panicked; that batch is lost");
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use eyeball::SharedObservable;

    use super::*;

    /// The next step the task runs on an open that failed panics, once.
    static PANIC_ON_OPEN_FAILED: AtomicBool = AtomicBool::new(false);
    /// The recovery after it panics too, once.
    static PANIC_ON_FAULT: AtomicBool = AtomicBool::new(false);
    /// The tests that set the flags run one at a time.
    static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    pub(super) fn panic_if_asked(input: &ConnInput) {
        let flag = match input {
            ConnInput::OpenFailed { .. } => &PANIC_ON_OPEN_FAILED,
            ConnInput::Fault => &PANIC_ON_FAULT,
            _ => return,
        };
        if flag.swap(false, Ordering::SeqCst) {
            panic!("a step that panics");
        }
    }

    #[tokio::test]
    async fn test_a_value_equal_to_the_one_told_is_not_told_again() {
        let observable = SharedObservable::new(1);
        let subscriber = observable.subscribe();
        // Set between the subscription and the read of the first value, as a
        // step on another thread may: the first value told is already 2.
        observable.set(2);
        let mut latest = Latest::new(observable.get(), subscriber);

        let repeated =
            tokio::time::timeout(std::time::Duration::from_millis(100), latest.next()).await;

        assert!(repeated.is_err(), "nothing newer than 2 was told: {repeated:?}");
    }

    /// A step the task runs itself panics: the task lives, waits and opens
    /// again.
    #[tokio::test]
    async fn test_a_panic_in_a_step_of_the_task_is_a_failure_tried_again() {
        let _one = ONE_AT_A_TIME.lock().await;
        PANIC_ON_OPEN_FAILED.store(true, Ordering::SeqCst);
        opens_again_after_the_first_failure().await;
    }

    /// The recovery panics too: the connection alone recovers.
    #[tokio::test]
    async fn test_a_panic_in_the_recovery_too_still_opens_again() {
        let _one = ONE_AT_A_TIME.lock().await;
        PANIC_ON_OPEN_FAILED.store(true, Ordering::SeqCst);
        PANIC_ON_FAULT.store(true, Ordering::SeqCst);
        opens_again_after_the_first_failure().await;
        assert!(!PANIC_ON_FAULT.load(Ordering::SeqCst), "the recovery did panic");
    }

    async fn opens_again_after_the_first_failure() {
        use std::sync::atomic::AtomicUsize;

        use tokio::{io::AsyncWriteExt, net::TcpListener};
        use url::Url;

        use crate::transport::{PlatformConfig, Timings, TokenFuture, TokenSource};

        struct Token;
        impl TokenSource for Token {
            fn current(&self) -> Option<String> {
                Some("t1".to_owned())
            }
            fn newer_than<'a>(&'a self, _rejected: &'a str) -> TokenFuture<'a> {
                Box::pin(async { None })
            }
        }
        struct Sink;
        impl EffectSink for Sink {
            fn feed_effects(&self, _: Vec<FeedEffect>) {}
            fn agents_effects(&self, _: Vec<AgentsEffect>) {}
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let opened = Arc::new(AtomicUsize::new(0));
        let counted = opened.clone();
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let answer: &[u8] = if counted.fetch_add(1, Ordering::SeqCst) == 0 {
                    b"HTTP/1.1 500 X\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                } else {
                    b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\n\r\nevent: ready\ndata: {\"position\": \"1-0\", \"fresh\": true}\n\n"
                };
                tokio::spawn(async move {
                    let mut head = [0u8; 1024];
                    let _ = tokio::io::AsyncReadExt::read(&mut socket, &mut head).await;
                    let _ = socket.write_all(answer).await;
                    tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                });
            }
        });
        let config = PlatformConfig { base_url: Url::parse(&base).unwrap(), user_agent: None };
        let transport = Transport::with_timings(
            reqwest::Client::new(),
            config,
            Arc::new(Token),
            Timings { idle: std::time::Duration::from_secs(30), ..Timings::default() },
        );
        let sync =
            PlatformSync::new(transport, "@me:spiral.md", None, Arc::new(Sink), &Handle::current());

        sync.start(false).unwrap();

        let (mut state, mut states) = sync.subscribe_state();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while state != ConnectionState::Live {
                state = states.next().await.unwrap();
            }
        })
        .await
        .expect("the task lived and opened again");
        assert_eq!(opened.load(Ordering::SeqCst), 2);
    }
}
