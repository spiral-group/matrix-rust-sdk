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

//! What must hold of the connection beside the vectors.

use std::time::{Duration, Instant};

use proptest::{collection::vec, prelude::*, sample::Index};
use spiral_platform::{
    MAX_RETRY_AFTER, SyncError,
    connection::{
        ConnEffect, ConnInput, Connection, ConnectionState, Epoch, Jitter, MAX_RECONNECT_JITTER,
        backoff, refusal_backoff,
    },
    sse::{MAX_EVENT_BYTES, SseParser},
    wire::{FeedChange, SyncChange, SyncFrame},
};

const LIVE: ConnEffect = ConnEffect::State(ConnectionState::Live);
const IDLE: ConnEffect = ConnEffect::State(ConnectionState::Idle);
const CONNECTING: ConnEffect = ConnEffect::State(ConnectionState::Connecting);

/// A connection with the stream or the wait that runs.
struct Test {
    connection: Connection,
    now: Instant,
    epoch: Epoch,
}

impl Test {
    fn with_jitter(jitter: Duration) -> Self {
        Self {
            connection: Connection::with_jitter(Jitter::fixed(jitter)),
            now: Instant::now(),
            epoch: Epoch::default(),
        }
    }

    fn started() -> Self {
        Self::started_with_jitter(Duration::ZERO)
    }

    fn started_with_jitter(jitter: Duration) -> Self {
        let mut test = Self::with_jitter(jitter);
        test.step(ConnInput::Start { background: false });
        test
    }

    /// A ready stream, at `p0`.
    fn live() -> Self {
        let mut test = Self::started();
        test.frame(ready("p0", true));
        test
    }

    /// The effects, all of one epoch, so that they compare.
    fn step(&mut self, input: ConnInput) -> Vec<ConnEffect> {
        let mut effects = self.connection.step(input, self.now);
        for effect in &mut effects {
            if let ConnEffect::Open { epoch, .. } | ConnEffect::Sleep { epoch, .. } = effect {
                self.epoch = std::mem::take(epoch);
            }
        }
        effects
    }

    fn frame(&mut self, frame: SyncFrame) -> Vec<ConnEffect> {
        self.step(ConnInput::Frame { epoch: self.epoch, frame })
    }

    fn ended(&mut self) -> Vec<ConnEffect> {
        self.step(ConnInput::Ended { epoch: self.epoch })
    }

    fn broke(&mut self, error: SyncError) -> Vec<ConnEffect> {
        self.step(ConnInput::Broke { epoch: self.epoch, error })
    }

    fn open_failed(&mut self, error: SyncError) -> Vec<ConnEffect> {
        self.step(ConnInput::OpenFailed { epoch: self.epoch, error })
    }

    fn wait_elapsed(&mut self) -> Vec<ConnEffect> {
        self.step(ConnInput::WaitElapsed { epoch: self.epoch })
    }

    /// Everything the stream or wait of `epoch` could say does nothing.
    fn assert_is_deaf_to(&mut self, epoch: Epoch) {
        let before = (self.connection.state(), self.connection.position().map(str::to_owned));
        for input in [
            ConnInput::Frame { epoch, frame: ready("late", true) },
            ConnInput::Frame { epoch, frame: SyncFrame::Limited { position: "late".to_owned() } },
            ConnInput::Frame {
                epoch,
                frame: SyncFrame::Changes { position: "late".to_owned(), changes: vec![] },
            },
            ConnInput::Ended { epoch },
            ConnInput::Broke { epoch, error: SyncError::EventTooLong },
            ConnInput::OpenFailed { epoch, error: SyncError::InvalidPosition },
            ConnInput::WaitElapsed { epoch },
        ] {
            assert_eq!(self.step(input.clone()), [], "{input:?}");
        }
        let after = (self.connection.state(), self.connection.position().map(str::to_owned));
        assert_eq!(after, before);
    }
}

fn ready(position: &str, fresh: bool) -> SyncFrame {
    SyncFrame::Ready { position: position.to_owned(), fresh }
}

fn open(since: Option<&str>) -> ConnEffect {
    ConnEffect::Open { epoch: Epoch::default(), since: since.map(str::to_owned) }
}

fn sleep(duration: Duration) -> ConnEffect {
    ConnEffect::Sleep { epoch: Epoch::default(), duration }
}

fn waiting(attempt: u32, offline: bool) -> ConnectionState {
    ConnectionState::Waiting { attempt, offline }
}

#[test]
fn test_the_state_is_set_before_the_stores_act() {
    let mut test = Test::started();
    assert_eq!(
        test.frame(ready("p0", true)),
        [LIVE, ConnEffect::FeedStale, ConnEffect::AgentsStale]
    );
}

#[test]
fn test_each_refused_attempt_says_so() {
    let mut test = Test::started();
    for attempt in 1..4 {
        let refused = ConnEffect::State(ConnectionState::Refused);
        assert_eq!(
            test.open_failed(SyncError::Unauthorized),
            [refused, sleep(refusal_backoff(attempt))]
        );
        // Quietly: it stays refused while it opens.
        assert_eq!(test.wait_elapsed(), [open(None)]);
    }
}

#[test]
fn test_a_second_start_does_nothing() {
    assert_eq!(Test::live().step(ConnInput::Start { background: true }), []);
}

#[test]
fn test_the_foreground_leaves_a_stream_that_is_up_alone() {
    for mut test in [Test::started(), Test::live()] {
        let state = test.connection.state();
        assert_eq!(
            test.step(ConnInput::Foreground),
            [ConnEffect::FeedRereadStaleShown, ConnEffect::AgentsRereadStaleShown]
        );
        assert_eq!(test.connection.state(), state);
    }
}

#[test]
fn test_the_return_to_the_foreground_starts_the_count_anew() {
    let mut test = Test::started();
    for _ in 0..4 {
        test.open_failed(SyncError::Transport);
        test.wait_elapsed();
    }
    test.open_failed(SyncError::Transport);
    test.step(ConnInput::Foreground);
    test.open_failed(SyncError::Transport);
    assert_eq!(test.connection.state(), waiting(1, true));

    test.step(ConnInput::Background);
    test.step(ConnInput::Foreground);
    test.open_failed(SyncError::Transport);
    assert_eq!(test.connection.state(), waiting(1, true));
}

#[test]
fn test_a_stopped_connection_hears_nothing_and_starts_again_from_its_position() {
    let mut test = Test::live();
    let stream = test.epoch;
    assert_eq!(test.step(ConnInput::Stop), [ConnEffect::Close, IDLE]);
    for input in [ConnInput::Stop, ConnInput::Foreground, ConnInput::RetryNow, ConnInput::Reopen] {
        assert_eq!(test.step(input), []);
    }
    test.assert_is_deaf_to(stream);
    assert_eq!(test.step(ConnInput::Start { background: false }), [CONNECTING, open(Some("p0"))]);
    test.assert_is_deaf_to(stream);
}

/// What was closed may still have said something before it heard of it.
#[test]
fn test_what_a_closed_stream_still_says_does_nothing() {
    // The background and back, the language, the server's healthy end.
    let mut test = Test::live();
    let first = test.epoch;
    test.step(ConnInput::Background);
    test.assert_is_deaf_to(first);
    test.step(ConnInput::Foreground);
    let second = test.epoch;
    test.assert_is_deaf_to(first);
    test.step(ConnInput::Reopen);
    let third = test.epoch;
    test.assert_is_deaf_to(second);
    test.frame(ready("p1", false));
    test.now += Duration::from_secs(1800);
    assert_eq!(test.ended(), [sleep(Duration::ZERO)]);
    test.assert_is_deaf_to(third);
    assert_eq!(test.wait_elapsed(), [open(Some("p1"))]);
    test.assert_is_deaf_to(third);

    // A refused position, and the backend without sync.
    let fourth = test.epoch;
    assert_eq!(test.open_failed(SyncError::InvalidPosition), [open(None)]);
    test.assert_is_deaf_to(fourth);
    let fifth = test.epoch;
    assert_eq!(test.open_failed(SyncError::Unavailable), [IDLE]);
    test.assert_is_deaf_to(fifth);
}

#[test]
fn test_a_failed_stream_fails_once_and_a_cancelled_wait_never_ends() {
    let mut test = Test::live();
    let stream = test.epoch;
    test.broke(SyncError::Transport);
    let wait = test.epoch;
    test.assert_is_deaf_to(stream);
    test.step(ConnInput::Foreground);
    test.assert_is_deaf_to(wait);
    // Not the next wait's end either.
    test.open_failed(SyncError::Server { status: 500 });
    test.assert_is_deaf_to(wait);
    assert_eq!(test.wait_elapsed(), [CONNECTING, open(Some("p0"))]);
    assert_ne!(test.epoch, wait);
}

#[test]
fn test_a_refused_position_is_dropped_once() {
    let mut test = Test::live();
    assert_eq!(test.open_failed(SyncError::InvalidPosition), [open(None)]);
    // Without one it is a refusal, or it would open for ever.
    assert_eq!(
        test.open_failed(SyncError::InvalidPosition),
        [ConnEffect::State(ConnectionState::Refused), sleep(refusal_backoff(1))]
    );
}

#[test]
fn test_a_stream_s_life_counts_from_its_first_ready() {
    let mut test = Test::live();
    test.now += Duration::from_secs(4);
    test.frame(ready("p1", false));
    test.now += Duration::from_secs(1);
    assert_eq!(test.ended(), [sleep(Duration::ZERO)]);
    assert_eq!(test.wait_elapsed(), [open(Some("p1"))]);
}

// ---------------------------------------------------------------------------
// 1.0.4 defects 19 and 21
// ---------------------------------------------------------------------------

/// What failed to read while the stream was down is read again in the feed
/// too, not only in the Agents tab (W4 § 8.1).
#[test]
fn test_a_resumed_stream_reads_the_stale_screens_of_both_stores() {
    let mut test = Test::started();
    assert_eq!(
        test.frame(ready("p0", false)),
        [LIVE, ConnEffect::FeedRereadStaleShown, ConnEffect::AgentsRereadStaleShown]
    );
    // A fresh one marks everything instead.
    let mut test = Test::started();
    assert_eq!(
        test.frame(ready("p0", true)),
        [LIVE, ConnEffect::FeedStale, ConnEffect::AgentsStale]
    );
}

/// The server's end waits a random part before the next stream, so that a
/// deploy doesn't bring everybody back in the same second (W4 § 8.4). The
/// screens say nothing of it, and nothing cuts it short.
#[test]
fn test_the_server_s_end_waits_the_random_part_and_says_nothing() {
    let jitter = Duration::from_millis(1500);
    let mut test = Test::started_with_jitter(jitter);
    test.frame(ready("p0", true));
    test.now += Duration::from_secs(1800);

    assert_eq!(test.ended(), [sleep(jitter)]);
    assert_eq!(test.connection.state(), ConnectionState::Live);
    assert_eq!(test.connection.state().status(false), None);
    let wait = test.epoch;
    assert_eq!(
        test.step(ConnInput::Foreground),
        [ConnEffect::FeedRereadStaleShown, ConnEffect::AgentsRereadStaleShown]
    );
    assert_eq!(test.step(ConnInput::RetryNow), []);
    assert_eq!(test.step(ConnInput::Reopen), []);
    assert_eq!(test.epoch, wait, "the wait runs on");
    // It opens quietly: no state is set.
    assert_eq!(test.wait_elapsed(), [open(Some("p0"))]);
    assert_eq!(test.connection.state(), ConnectionState::Live);
    // In the background the wait is dropped.
    test.now += Duration::from_secs(1800);
    test.ended();
    assert_eq!(test.step(ConnInput::Background), [ConnEffect::Close, IDLE]);
}

/// A failure waits its backoff and the random part; what isn't a wait (a
/// refused position, the network back, the foreground) still opens at once.
#[test]
fn test_every_wait_before_a_reconnect_adds_the_random_part() {
    let jitter = Duration::from_millis(700);
    let mut test = Test::started_with_jitter(jitter);
    assert_eq!(
        test.open_failed(SyncError::Transport),
        [ConnEffect::State(waiting(1, true)), sleep(backoff(1) + jitter)]
    );
    assert_eq!(test.step(ConnInput::RetryNow), [ConnEffect::Close, CONNECTING, open(None)]);
    let retry_after = Some(Duration::from_secs(9));
    assert_eq!(
        test.open_failed(SyncError::RateLimited { retry_after }),
        [ConnEffect::State(waiting(2, false)), sleep(Duration::from_secs(9) + jitter)]
    );
    test.wait_elapsed();
    assert_eq!(
        test.open_failed(SyncError::Unauthorized),
        [ConnEffect::State(ConnectionState::Refused), sleep(refusal_backoff(3) + jitter)]
    );

    let mut test = Test::started_with_jitter(jitter);
    test.frame(ready("p0", true));
    assert_eq!(test.open_failed(SyncError::InvalidPosition), [open(None)]);
    assert_eq!(
        test.step(ConnInput::Fault),
        [ConnEffect::Close, ConnEffect::State(waiting(1, false)), sleep(backoff(1) + jitter)]
    );
    assert_eq!(
        test.step(ConnInput::Foreground),
        [
            ConnEffect::FeedRereadStaleShown,
            ConnEffect::AgentsRereadStaleShown,
            ConnEffect::Close,
            CONNECTING,
            open(None),
        ]
    );
}

/// The random part is never more than two seconds, and by default it is
/// random.
#[test]
fn test_the_random_part_is_at_most_two_seconds_and_random() {
    let mut test = Test::started_with_jitter(Duration::from_secs(10));
    test.frame(ready("p0", true));
    test.now += Duration::from_secs(1800);
    assert_eq!(test.ended(), [sleep(MAX_RECONNECT_JITTER)]);

    let mut waits = std::collections::BTreeSet::new();
    for _ in 0..200 {
        let mut test =
            Test { connection: Connection::new(), now: Instant::now(), epoch: Epoch::default() };
        test.step(ConnInput::Start { background: false });
        let effects = test.open_failed(SyncError::Transport);
        let Some(ConnEffect::Sleep { duration, .. }) = effects.last() else {
            panic!("{effects:?}");
        };
        let random = *duration - backoff(1);
        assert!(random <= MAX_RECONNECT_JITTER, "{random:?}");
        waits.insert(random);
    }
    assert!(waits.len() > 100, "{} different waits of 200", waits.len());
}

#[test]
fn test_the_return_of_the_network_ends_a_wait_for_it_and_keeps_the_count() {
    let mut test = Test::started();
    assert_eq!(test.step(ConnInput::RetryNow), []);
    for attempt in 1..4 {
        test.open_failed(SyncError::Transport);
        assert_eq!(test.connection.state(), waiting(attempt, true));
        let wait = test.epoch;
        assert_eq!(test.step(ConnInput::RetryNow), [ConnEffect::Close, CONNECTING, open(None)]);
        test.assert_is_deaf_to(wait);
        assert_eq!(test.step(ConnInput::RetryNow), []);
    }
    assert_eq!(
        test.open_failed(SyncError::Transport),
        [ConnEffect::State(waiting(4, true)), sleep(Duration::from_secs(8))]
    );
}

#[test]
fn test_the_return_of_the_network_leaves_every_other_wait() {
    let retry_after = Some(Duration::from_secs(30));
    for error in [
        SyncError::RateLimited { retry_after },
        SyncError::RateLimited { retry_after: None },
        SyncError::TemporarilyUnavailable { retry_after },
        SyncError::Server { status: 500 },
        SyncError::BadResponse,
        SyncError::Unauthorized,
        SyncError::UntrustedServer,
        SyncError::Unavailable,
    ] {
        let mut test = Test::started();
        test.open_failed(error.clone());
        let state = test.connection.state();
        assert_eq!(test.step(ConnInput::RetryNow), [], "{error}");
        assert_eq!(test.connection.state(), state);
    }
    // A quiet attempt after a refusal isn't a wait for the network either.
    let mut test = Test::started();
    test.open_failed(SyncError::Unauthorized);
    test.wait_elapsed();
    assert_eq!(test.step(ConnInput::RetryNow), []);
}

#[test]
fn test_a_new_language_reopens_the_stream_without_saying_so() {
    let mut test = Test::live();
    assert_eq!(test.step(ConnInput::Reopen), [ConnEffect::Close, open(Some("p0"))]);
    assert_eq!(test.connection.state(), ConnectionState::Live);
    // The new stream's life counts from its own `ready`.
    test.now += Duration::from_secs(60);
    test.ended();
    assert_eq!(test.connection.state(), waiting(1, false));
    assert_eq!(test.step(ConnInput::Reopen), []);
}

#[test]
fn test_the_server_s_longer_wait_wins_and_the_shorter_does_not() {
    let retry_after = |seconds| Some(Duration::from_secs(seconds));
    for (seconds, expected) in [(0, 1), (30, 30), (1800, 1800), (1801, 1800), (u64::MAX, 1800)] {
        for error in [
            SyncError::RateLimited { retry_after: retry_after(seconds) },
            SyncError::TemporarilyUnavailable { retry_after: retry_after(seconds) },
        ] {
            let effects = Test::started().open_failed(error);
            assert!(effects.contains(&sleep(Duration::from_secs(expected))), "{effects:?}");
        }
    }
    assert_eq!(MAX_RETRY_AFTER, Duration::from_secs(1800));
}

/// From the same position it would come again and again.
#[test]
fn test_an_event_too_long_is_a_gap() {
    let mut test = Test::live();
    let line = vec![b'x'; MAX_EVENT_BYTES + 1];
    let error = SseParser::new().push(&line, &mut Vec::new()).unwrap_err();
    assert_eq!(
        test.broke(error.into()),
        [ConnEffect::State(waiting(1, false)), sleep(Duration::from_secs(1))]
    );
    assert_eq!(test.connection.position(), None);
    assert_eq!(test.wait_elapsed(), [CONNECTING, open(None)]);
}

fn any_error() -> impl Strategy<Value = SyncError> {
    prop::sample::select(vec![
        SyncError::Unavailable,
        SyncError::Unauthorized,
        SyncError::InvalidPosition,
        SyncError::RateLimited { retry_after: Some(Duration::from_secs(90)) },
        SyncError::TemporarilyUnavailable { retry_after: None },
        SyncError::Server { status: 500 },
        SyncError::Transport,
        SyncError::UntrustedServer,
        SyncError::EventTooLong,
        SyncError::BadResponse,
    ])
}

/// Something that happens; what a stream or a wait says is said by the one
/// the index picks of all there were, or by the last one.
fn any_happening() -> impl Strategy<Value = Happening> {
    let said = prop_oneof![
        (0..9u8, any::<bool>())
            .prop_map(|(position, fresh)| Said::Frame(ready(&position.to_string(), fresh))),
        (0..9u8).prop_map(|position| Said::Frame(SyncFrame::Changes {
            position: position.to_string(),
            changes: vec![SyncChange::Feed(FeedChange::Blocks)],
        })),
        Just(Said::Frame(SyncFrame::Limited { position: "9".to_owned() })),
        Just(Said::Ended),
        any_error().prop_map(Said::Broke),
        any_error().prop_map(Said::OpenFailed),
        Just(Said::WaitElapsed),
    ];
    prop_oneof![
        1 => prop_oneof![
            any::<bool>().prop_map(|background| ConnInput::Start { background }),
            Just(ConnInput::Stop),
            Just(ConnInput::Background),
            Just(ConnInput::Foreground),
            Just(ConnInput::RetryNow),
            Just(ConnInput::Reopen),
        ]
        .prop_map(Happening::Outside),
        2 => (said, prop::option::of(any::<Index>()))
            .prop_map(|(said, by)| Happening::Said(said, by)),
    ]
}

#[derive(Clone, Debug)]
enum Said {
    Frame(SyncFrame),
    Ended,
    Broke(SyncError),
    OpenFailed(SyncError),
    WaitElapsed,
}

#[derive(Clone, Debug)]
enum Happening {
    Outside(ConnInput),
    Said(Said, Option<Index>),
}

proptest! {
    /// Whatever happens in whatever order, and whatever closed streams and
    /// cancelled waits still say: one stream or one wait at a time, none
    /// outside the foreground, only the one that runs is heard, the state
    /// follows what runs, and the last state told is the state.
    #[test]
    fn test_one_stream_or_wait_at_a_time(happenings in vec((any_happening(), 0u64..10), 0..80)) {
        // At random, as in the app.
        let mut connection = Connection::new();
        let mut now = Instant::now();
        // The stream or the wait that runs, and all there were.
        let mut running: Option<Epoch> = None;
        let mut epochs = vec![Epoch::default()];
        let (mut is_started, mut is_active) = (false, false);
        let mut told = ConnectionState::Idle;

        for (happening, seconds) in happenings {
            now += Duration::from_secs(seconds);
            let mut said_by = None;
            let input = match happening {
                Happening::Outside(input) => input,
                Happening::Said(said, by) => {
                    let last = epochs.len() - 1;
                    let epoch = epochs[by.map_or(last, |by| by.index(epochs.len()))];
                    said_by = Some(epoch);
                    match said {
                        Said::Frame(frame) => ConnInput::Frame { epoch, frame },
                        Said::Ended => ConnInput::Ended { epoch },
                        Said::Broke(error) => ConnInput::Broke { epoch, error },
                        Said::OpenFailed(error) => ConnInput::OpenFailed { epoch, error },
                        Said::WaitElapsed => ConnInput::WaitElapsed { epoch },
                    }
                }
            };
            match &input {
                ConnInput::Start { background } if !is_started => {
                    is_started = true;
                    is_active = !background;
                }
                ConnInput::Stop => is_started = false,
                ConnInput::Background => is_active = false,
                ConnInput::Foreground => is_active = true,
                _ => {}
            }
            let is_server_end = matches!(input, ConnInput::Ended { .. });
            let ends = matches!(
                input,
                ConnInput::Ended { .. }
                    | ConnInput::Broke { .. }
                    | ConnInput::OpenFailed { .. }
                    | ConnInput::WaitElapsed { .. }
            );

            let position = connection.position().map(str::to_owned);
            let effects = connection.step(input, now);
            if said_by.is_some() && said_by != running {
                prop_assert_eq!(&effects, &[]);
                prop_assert_eq!(connection.position(), position.as_deref());
            } else if said_by.is_some() && ends && !effects.is_empty() {
                running = None;
            }
            for effect in effects {
                match effect {
                    ConnEffect::Open { epoch, since } => {
                        prop_assert_eq!(since.as_deref(), connection.position());
                        prop_assert_eq!(running.replace(epoch), None);
                        prop_assert!(!epochs.contains(&epoch));
                        epochs.push(epoch);
                    }
                    ConnEffect::Sleep { epoch, duration } => {
                        // The server's end waits only the random part, and
                        // stays live; a failure waits its backoff too.
                        if connection.state() == ConnectionState::Live {
                            // Only the server's end of the running stream.
                            prop_assert!(is_server_end);
                            prop_assert!(duration <= MAX_RECONNECT_JITTER);
                        } else {
                            prop_assert!(duration >= Duration::from_secs(1));
                        }
                        prop_assert!(duration <= Duration::from_secs(1800) + MAX_RECONNECT_JITTER);
                        prop_assert_eq!(running.replace(epoch), None);
                        prop_assert!(!epochs.contains(&epoch));
                        epochs.push(epoch);
                    }
                    ConnEffect::Close => prop_assert!(running.take().is_some()),
                    ConnEffect::State(state) => told = state,
                    _ => {}
                }
            }
            let state = connection.state();
            prop_assert_eq!(told, state);
            // Nothing runs when idle, and something does otherwise.
            prop_assert_eq!(running.is_none(), state == ConnectionState::Idle);
            if !(is_started && is_active) {
                prop_assert_eq!(state, ConnectionState::Idle);
            }
        }
    }
}

/// No session (signed out, its client gone): nothing is asked for, and the
/// connection stops instead of trying again. The next foreground looks again.
#[test]
fn test_no_session_stops_the_connection_without_a_wait() {
    let mut test = Test::started();

    assert_eq!(test.open_failed(SyncError::NoSession), vec![IDLE]);
    assert_eq!(test.connection.state(), ConnectionState::Idle);
    let effects = test.step(ConnInput::Foreground);
    assert!(effects.iter().any(|effect| matches!(effect, ConnEffect::Open { .. })), "{effects:?}");
}

/// A stream whose session ends closes for good, not after a wait.
#[test]
fn test_a_stream_whose_session_ends_stops_without_a_wait() {
    let mut test = Test::live();

    assert_eq!(test.broke(SyncError::NoSession), vec![IDLE]);
    assert_eq!(test.wait_elapsed(), vec![], "no wait was set");
}

/// A step that failed (the driver caught a panic in it): what ran is dropped,
/// and the connection waits as after a failure, then tries again.
#[test]
fn test_a_fault_waits_as_after_a_failure_and_tries_again() {
    let mut test = Test::live();

    let effects = test.step(ConnInput::Fault);

    assert_eq!(
        effects,
        vec![
            ConnEffect::Close,
            ConnEffect::State(ConnectionState::Waiting { attempt: 1, offline: false }),
            ConnEffect::Sleep { epoch: Epoch::default(), duration: Duration::from_secs(1) },
        ]
    );
    let again = test.wait_elapsed();
    assert!(again.iter().any(|effect| matches!(effect, ConnEffect::Open { .. })), "{again:?}");
}

/// In the background a fault leaves the connection off.
#[test]
fn test_a_fault_in_the_background_opens_nothing() {
    let mut test = Test::live();
    test.step(ConnInput::Background);

    assert_eq!(test.step(ConnInput::Fault), vec![]);
}

/// A fault while refused keeps the refusal's quiet wait, not a minute's.
#[test]
fn test_a_fault_while_refused_keeps_the_refusals_wait() {
    let mut test = Test::started();
    test.open_failed(SyncError::Unauthorized);
    // The quiet attempt after the refusal's wait: still refused.
    test.wait_elapsed();

    let effects = test.step(ConnInput::Fault);

    assert_eq!(
        effects,
        vec![
            ConnEffect::Close,
            ConnEffect::State(ConnectionState::Refused),
            ConnEffect::Sleep { epoch: Epoch::default(), duration: refusal_backoff(2) },
        ]
    );
}
