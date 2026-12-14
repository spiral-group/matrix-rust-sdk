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

//! The connection to the sync stream.
//!
//! One stream is open while the app is in the foreground, none in the
//! background. The last position is kept in memory and resumed from. The
//! server ends a healthy stream every 30 minutes, which reconnects after a
//! short random wait and says nothing; a stream that fails, or ends right
//! away, waits, longer each time, and a little more at random.
//!
//! The random part (W4 § 8.4, 1.0.4 defect 21): a deploy ends every stream at
//! once, and without it every client would be back in the same second. It is
//! the one input that is not given by a [`ConnInput`]: a [`Jitter`] draws it,
//! at random unless the connection is made with another one.

use std::{
    hash::{BuildHasher, Hasher, RandomState},
    time::{Duration, Instant},
};

use crate::{
    error::SyncError,
    wire::{AgentsChange, FeedChange, SyncChange, SyncFrame},
};

/// A ready stream that ends sooner than this is a failure, not the server's
/// end, or a server that ends every stream would spin us.
pub const MINIMUM_HEALTHY_LIFE: Duration = Duration::from_secs(5);

/// The wait after `failures` failures in a row: 1, 2, 4 … 60 s.
pub fn backoff(failures: u32) -> Duration {
    Duration::from_secs((1 << failures.saturating_sub(1).min(6)).min(60))
}

/// The same after a refusal, which is tried again quietly: 5, 10, 20, 30 min.
pub fn refusal_backoff(failures: u32) -> Duration {
    Duration::from_secs((300 << failures.saturating_sub(1).min(3)).min(30 * 60))
}

/// The most a reconnect waits on top of its wait: a stream the server ended
/// waits from zero to this, a failed one its backoff and as much again.
pub const MAX_RECONNECT_JITTER: Duration = Duration::from_secs(2);

/// Draws the random part of the wait before a reconnect. What it draws is
/// taken up to [`MAX_RECONNECT_JITTER`].
pub struct Jitter(Box<dyn FnMut() -> Duration + Send>);

impl Jitter {
    /// From zero to [`MAX_RECONNECT_JITTER`], at random, by the millisecond.
    pub fn random() -> Self {
        Self(Box::new(|| {
            // Each `RandomState` is keyed anew: its hash of nothing is a fresh
            // random number, with no dependency for it.
            let random = RandomState::new().build_hasher().finish();
            let most = u64::try_from(MAX_RECONNECT_JITTER.as_millis()).unwrap_or(u64::MAX);
            Duration::from_millis(random % most.saturating_add(1))
        }))
    }

    /// Always `wait`: for tests and the vectors.
    pub fn fixed(wait: Duration) -> Self {
        Self(Box::new(move || wait))
    }

    /// What `draw` gives each time: for tests.
    pub fn from_fn(draw: impl FnMut() -> Duration + Send + 'static) -> Self {
        Self(Box::new(draw))
    }

    fn draw(&mut self) -> Duration {
        (self.0)().min(MAX_RECONNECT_JITTER)
    }
}

impl Default for Jitter {
    fn default() -> Self {
        Self::random()
    }
}

impl std::fmt::Debug for Jitter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Jitter").finish_non_exhaustive()
    }
}

/// Where the connection stands.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ConnectionState {
    /// Not started, in the background, or no sync on this backend.
    #[default]
    Idle,
    /// A stream is being opened.
    Connecting,
    /// The server sent `ready`: what follows is live.
    Live,
    /// The last stream failed; the next attempt waits.
    Waiting {
        /// Failures in a row.
        attempt: u32,
        /// It failed on the network, not on the server's answer.
        offline: bool,
    },
    /// The server refused in a way waiting does not mend soon. It is tried
    /// again quietly, and at once on the return to the foreground.
    Refused,
}

/// The line at the top of the screens.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SyncStatus {
    /// "Updating…"
    Updating,
    /// "No connection"
    NoConnection,
}

impl ConnectionState {
    /// The line this state shows; `catching_up` while the reads of a fresh
    /// `ready` or of `limited` run.
    pub fn status(self, catching_up: bool) -> Option<SyncStatus> {
        match self {
            Self::Idle | Self::Refused => None,
            Self::Connecting => Some(SyncStatus::Updating),
            Self::Waiting { offline: true, .. } => Some(SyncStatus::NoConnection),
            // The server is there but busy: the connection is fine.
            Self::Waiting { offline: false, .. } => Some(SyncStatus::Updating),
            Self::Live => catching_up.then_some(SyncStatus::Updating),
        }
    }
}

/// Names one stream, or one wait between two. What an earlier one still says
/// is told by it, and does nothing: no closed stream opens another, and the
/// position never goes back to a closed stream's.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Epoch(u64);

/// What happened.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConnInput {
    /// The session starts. A second start does nothing.
    Start {
        /// The app was launched into the background.
        background: bool,
    },
    /// The session ends.
    Stop,
    /// The app left the foreground.
    Background,
    /// The app is in the foreground.
    Foreground,
    /// The network came back. It ends a wait for the network, and only that: a
    /// wait the server asked for, and a refusal's, stay.
    RetryNow,
    /// The stream must be asked for anew (the app's language changed).
    Reopen,
    /// The stream sent a frame.
    Frame {
        /// The stream's.
        epoch: Epoch,
        /// The frame.
        frame: SyncFrame,
    },
    /// The server ended the stream.
    Ended {
        /// The stream's.
        epoch: Epoch,
    },
    /// The stream broke off.
    Broke {
        /// The stream's.
        epoch: Epoch,
        /// Why.
        error: SyncError,
    },
    /// The stream could not be opened.
    OpenFailed {
        /// The stream's.
        epoch: Epoch,
        /// Why.
        error: SyncError,
    },
    /// The wait of an [`ConnEffect::Sleep`] is over.
    WaitElapsed {
        /// The wait's.
        epoch: Epoch,
    },
    /// A step failed (the driver caught a panic in it): whatever ran is
    /// dropped, and the connection waits as after a failure.
    Fault,
}

/// What to do, in this order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConnEffect {
    /// The state was set, to the one before too: a store that waits for each
    /// failed attempt hears of every one.
    State(ConnectionState),
    /// Open a stream. Its end is [`ConnInput::Ended`], [`ConnInput::Broke`] or
    /// [`ConnInput::OpenFailed`].
    Open {
        /// For what the stream says.
        epoch: Epoch,
        /// The position to resume from.
        since: Option<String>,
    },
    /// Drop the stream, the open or the wait in progress.
    Close,
    /// Wait, then give [`ConnInput::WaitElapsed`].
    Sleep {
        /// For the end of the wait.
        epoch: Epoch,
        /// How long.
        duration: Duration,
    },
    /// Everything the feed holds is stale.
    FeedStale,
    /// Everything the Agents tab holds is stale.
    AgentsStale,
    /// Read again what the feed shows and is stale: a read that failed while
    /// the stream was down, or before (1.0.4 defect 19).
    FeedRereadStaleShown,
    /// Read again what the Agents tab shows and is stale.
    AgentsRereadStaleShown,
    /// Changes for the feed.
    FeedApply(Vec<FeedChange>),
    /// Changes for the Agents tab.
    AgentsApply(Vec<AgentsChange>),
}

impl ConnInput {
    /// The stream's or the wait's that says it.
    fn epoch(&self) -> Option<Epoch> {
        match self {
            Self::Frame { epoch, .. }
            | Self::Ended { epoch }
            | Self::Broke { epoch, .. }
            | Self::OpenFailed { epoch, .. }
            | Self::WaitElapsed { epoch } => Some(*epoch),
            Self::Start { .. }
            | Self::Stop
            | Self::Background
            | Self::Foreground
            | Self::RetryNow
            | Self::Reopen
            | Self::Fault => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
enum Run {
    /// Nothing is open and nothing waits.
    #[default]
    Off,
    /// A stream is open or being opened.
    Stream { ready_at: Option<Instant> },
    /// Between two attempts.
    Wait {
        /// After a refusal, or the server's end: the next attempt keeps
        /// saying nothing.
        is_quiet: bool,
    },
}

/// The connection.
#[derive(Debug, Default)]
pub struct Connection {
    is_started: bool,
    is_active: bool,
    state: ConnectionState,
    position: Option<String>,
    run: Run,
    /// The last stream's or wait's. What runs is never an earlier one.
    epoch: Epoch,
    /// Failures in a row, of both kinds.
    failures: u32,
    /// The random part of each wait before a reconnect.
    jitter: Jitter,
}

impl Connection {
    /// A connection that was not started, whose reconnects wait at random.
    pub fn new() -> Self {
        Self::default()
    }

    /// The same, whose reconnects wait what `jitter` draws.
    pub fn with_jitter(jitter: Jitter) -> Self {
        Self { jitter, ..Self::default() }
    }

    /// Where the connection stands.
    pub fn state(&self) -> ConnectionState {
        self.state
    }

    /// The last position the server gave.
    pub fn position(&self) -> Option<&str> {
        self.position.as_deref()
    }

    /// Takes an input and answers with what to do. `now` only measures a
    /// stream's life. An input of another epoch than the current one's, or one
    /// that can't be meant for where the connection is, does nothing.
    pub fn step(&mut self, input: ConnInput, now: Instant) -> Vec<ConnEffect> {
        let mut effects = Vec::new();
        match input {
            ConnInput::Start { background } => {
                if !self.is_started {
                    self.is_started = true;
                    self.is_active = !background;
                    self.connect(&mut effects);
                }
            }
            _ if !self.is_started => {}
            _ if input.epoch().is_some_and(|epoch| epoch != self.epoch) => {}
            ConnInput::Stop => {
                self.is_started = false;
                self.disconnect(&mut effects);
            }
            ConnInput::Background => {
                self.is_active = false;
                self.disconnect(&mut effects);
            }
            ConnInput::Foreground => {
                self.is_active = true;
                effects
                    .extend([ConnEffect::FeedRereadStaleShown, ConnEffect::AgentsRereadStaleShown]);
                // A stream that is up keeps going.
                if !matches!(self.state, ConnectionState::Live | ConnectionState::Connecting) {
                    self.connect(&mut effects);
                }
            }
            ConnInput::RetryNow => {
                // The count stays: a network that comes and goes waits longer
                // each time too.
                if matches!(self.state, ConnectionState::Waiting { offline: true, .. }) {
                    self.close(&mut effects);
                    self.set_state(ConnectionState::Connecting, &mut effects);
                    self.open(&mut effects);
                }
            }
            ConnInput::Reopen => {
                // A wait opens the next stream anew anyway.
                if matches!(self.run, Run::Stream { .. }) {
                    effects.push(ConnEffect::Close);
                    self.open(&mut effects);
                }
            }
            ConnInput::Frame { frame, .. } => self.frame(frame, now, &mut effects),
            ConnInput::Ended { .. } => self.ended(None, now, &mut effects),
            ConnInput::Broke { error, .. } => self.ended(Some(error), now, &mut effects),
            ConnInput::OpenFailed { error, .. } => self.open_failed(error, &mut effects),
            ConnInput::Fault => {
                if self.is_active {
                    self.close(&mut effects);
                    self.failures = self.failures.saturating_add(1);
                    if self.state == ConnectionState::Refused {
                        // Still refused: the refusal's quiet wait, not a
                        // minute's.
                        let duration = refusal_backoff(self.failures);
                        self.wait(ConnectionState::Refused, duration, true, &mut effects);
                    } else {
                        let state =
                            ConnectionState::Waiting { attempt: self.failures, offline: false };
                        self.wait(state, backoff(self.failures), false, &mut effects);
                    }
                }
            }
            ConnInput::WaitElapsed { .. } => {
                if let Run::Wait { is_quiet } = self.run {
                    if !is_quiet {
                        self.set_state(ConnectionState::Connecting, &mut effects);
                    }
                    self.open(&mut effects);
                }
            }
        }
        effects
    }

    fn set_state(&mut self, state: ConnectionState, effects: &mut Vec<ConnEffect>) {
        self.state = state;
        effects.push(ConnEffect::State(state));
    }

    fn next_epoch(&mut self) -> Epoch {
        self.epoch = Epoch(self.epoch.0 + 1);
        self.epoch
    }

    fn close(&mut self, effects: &mut Vec<ConnEffect>) {
        if !matches!(std::mem::take(&mut self.run), Run::Off) {
            effects.push(ConnEffect::Close);
        }
    }

    fn connect(&mut self, effects: &mut Vec<ConnEffect>) {
        if !self.is_active {
            return;
        }
        self.close(effects);
        self.failures = 0;
        self.set_state(ConnectionState::Connecting, effects);
        self.open(effects);
    }

    fn disconnect(&mut self, effects: &mut Vec<ConnEffect>) {
        self.close(effects);
        self.set_state(ConnectionState::Idle, effects);
    }

    fn open(&mut self, effects: &mut Vec<ConnEffect>) {
        self.run = Run::Stream { ready_at: None };
        let epoch = self.next_epoch();
        effects.push(ConnEffect::Open { epoch, since: self.position.clone() });
    }

    /// Sets the state, then waits `duration` and a random part.
    fn wait(
        &mut self,
        state: ConnectionState,
        duration: Duration,
        is_quiet: bool,
        effects: &mut Vec<ConnEffect>,
    ) {
        self.set_state(state, effects);
        self.sleep(duration, is_quiet, effects);
    }

    fn sleep(&mut self, duration: Duration, is_quiet: bool, effects: &mut Vec<ConnEffect>) {
        self.run = Run::Wait { is_quiet };
        let epoch = self.next_epoch();
        let duration = duration.saturating_add(self.jitter.draw());
        effects.push(ConnEffect::Sleep { epoch, duration });
    }

    fn frame(&mut self, frame: SyncFrame, now: Instant, effects: &mut Vec<ConnEffect>) {
        let Run::Stream { ready_at } = &mut self.run else { return };
        self.position = Some(frame.position().to_owned());
        match frame {
            SyncFrame::Ready { fresh, .. } => {
                ready_at.get_or_insert(now);
                self.set_state(ConnectionState::Live, effects);
                if fresh {
                    effects.extend([ConnEffect::FeedStale, ConnEffect::AgentsStale]);
                } else {
                    // What failed to read while the stream was down is read
                    // now, in both.
                    effects.extend([
                        ConnEffect::FeedRereadStaleShown,
                        ConnEffect::AgentsRereadStaleShown,
                    ]);
                }
            }
            SyncFrame::Limited { .. } => {
                effects.extend([ConnEffect::FeedStale, ConnEffect::AgentsStale]);
            }
            SyncFrame::Changes { changes, .. } => {
                let mut feed = Vec::new();
                let mut agents = Vec::new();
                for change in changes {
                    match change {
                        SyncChange::Feed(change) => feed.push(change),
                        SyncChange::Agents(change) => agents.push(change),
                        SyncChange::Other { .. } => {}
                    }
                }
                if !feed.is_empty() {
                    effects.push(ConnEffect::FeedApply(feed));
                }
                if !agents.is_empty() {
                    effects.push(ConnEffect::AgentsApply(agents));
                }
            }
        }
    }

    fn ended(&mut self, error: Option<SyncError>, now: Instant, effects: &mut Vec<ConnEffect>) {
        let Run::Stream { ready_at } = self.run else { return };
        if error == Some(SyncError::NoSession) {
            self.stop_until_foreground(effects);
            return;
        }
        let was_healthy = ready_at.is_some_and(|ready_at| {
            now.saturating_duration_since(ready_at) >= MINIMUM_HEALTHY_LIFE
        });
        if was_healthy {
            self.failures = 0;
        }
        if error.is_none() && was_healthy {
            // The server's end. The screens say nothing of it: the state
            // stays, through a quiet wait of only the random part, so that a
            // deploy doesn't bring everybody back in the same second.
            self.sleep(Duration::ZERO, true, effects);
            return;
        }
        if error == Some(SyncError::EventTooLong) {
            // A gap: the fresh start reads what is shown.
            self.position = None;
        }
        self.failures = self.failures.saturating_add(1);
        let state = ConnectionState::Waiting {
            attempt: self.failures,
            // Only the network is offline: not a stream the server ended early.
            offline: error == Some(SyncError::Transport),
        };
        self.wait(state, backoff(self.failures), false, effects);
    }

    /// Nothing runs and nothing is tried again; the next foreground does.
    fn stop_until_foreground(&mut self, effects: &mut Vec<ConnEffect>) {
        self.run = Run::Off;
        self.set_state(ConnectionState::Idle, effects);
    }

    fn open_failed(&mut self, error: SyncError, effects: &mut Vec<ConnEffect>) {
        if !matches!(self.run, Run::Stream { .. }) {
            return;
        }
        if error == SyncError::InvalidPosition && self.position.is_some() {
            // Another deploy or a restore: a fresh start reads what is shown.
            self.position = None;
            self.open(effects);
            return;
        }
        if matches!(error, SyncError::Unavailable | SyncError::NoSession) {
            self.stop_until_foreground(effects);
            return;
        }
        self.failures = self.failures.saturating_add(1);
        if error.is_refusal() {
            let duration = refusal_backoff(self.failures);
            self.wait(ConnectionState::Refused, duration, true, effects);
        } else {
            let duration =
                backoff(self.failures).max(error.retry_after().unwrap_or(Duration::ZERO));
            let state = ConnectionState::Waiting {
                attempt: self.failures,
                offline: error == SyncError::Transport,
            };
            self.wait(state, duration, false, effects);
        }
    }
}
