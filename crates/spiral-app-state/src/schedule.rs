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

//! When a post's relations are read again: the plan, not the reading.
//!
//! The app reads; this says when. Every input is an event with the time of a
//! monotonic clock in seconds, and every answer is one [`ReadAction`]: read
//! now, ask again at a time, or nothing. The rules (operator 2026-12-07, as
//! Android had them, plus the person's request):
//!
//! * a refresh is up to [`MAX_READS_PER_REFRESH`] reads; while numbers are
//!   missing or the reader wants reading, the next read comes
//!   [`GAP_READ_DELAY_S`] later, but only while the known count grows;
//! * a post still partial when a refresh ends waits a cool-down before the next
//!   one: [`FIRST_COOL_DOWN_S`], doubling up to [`MAX_COOL_DOWN_S`], back to
//!   the first once a refresh ends complete; a live event's request waits the
//!   same cool-down;
//! * a failed read waits [`FIRST_FAILED_RETRY_S`], doubling up to
//!   [`MAX_FAILED_RETRY_S`], before the next refresh; until a read has
//!   succeeded, it is read again by itself when that wait is over, while the
//!   card is shown, and the verdict is [`ReadVerdict::Failed`];
//! * after a success a failed read keeps the last verdict and isn't read again
//!   by itself: the next request reads (the feed's, a live event's or the
//!   person's), a feed's or a live event's after the failure's wait;
//! * requests are coalesced: one refresh running, at most one waiting;
//! * reads are for a post someone sees: when it is hidden, the feed's waiting
//!   request is dropped and a refresh makes no more reads (a read already
//!   running finishes, and what it brings counts); the feed's requests and live
//!   events ask for nothing while it is hidden; shown again, it starts afresh
//!   under these rules;
//! * the person's request (the post opened full screen, a write refused because
//!   the post isn't ready, Retry) reads at once, still one read at a time, and
//!   starts the cool-downs again from the first; between two reads of a refresh
//!   it makes the refresh's next read happen now.
//!
//! How fresh a post read in full stays is the feed's to say: a post shown
//! with nothing missing isn't read again until the feed asks
//! ([`ReadEvent::Requested`], e.g. when it comes back into view a minute
//! after its last read), a live event leaves a hole, or the person asks.

/// The most reads one refresh makes.
pub const MAX_READS_PER_REFRESH: u32 = 5;
/// The wait between two reads of one refresh, in seconds.
pub const GAP_READ_DELAY_S: f64 = 1.0;
/// The first wait after a refresh that ended partial, in seconds.
pub const FIRST_COOL_DOWN_S: f64 = 30.0;
/// The longest wait after a refresh that ended partial, in seconds.
pub const MAX_COOL_DOWN_S: f64 = 600.0;
/// The first wait after a failed read, in seconds.
pub const FIRST_FAILED_RETRY_S: f64 = 2.0;
/// The longest wait after a failed read, in seconds.
pub const MAX_FAILED_RETRY_S: f64 = 60.0;

/// What happened.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ReadEvent {
    /// Someone sees the post: its card in the timeline, the full-screen
    /// viewer, or a post the person is writing to (its composer). The apps
    /// tell `Shown` for the viewer and the composer too, even when the card
    /// has scrolled away, so a write refused as not ready (the person asks)
    /// never meets a stopped schedule. `wants_more`: numbers are missing, or
    /// the reader wants reading.
    Shown {
        /// Numbers are missing, or the reader wants reading.
        wants_more: bool,
    },
    /// Nobody sees the post any more: no card, no viewer and no composer
    /// shows it. The feed's waiting request is dropped and a refresh makes no
    /// more reads; a read in flight finishes and is told as usual.
    Hidden,
    /// The feed asks for a refresh (the post came back into view, the app
    /// came back to the front): coalesced, after any cool-down. Nothing while
    /// the post is hidden.
    Requested,
    /// Live events of the post were absorbed.
    Live {
        /// Numbers are missing, or the reader wants reading.
        wants_more: bool,
    },
    /// The person asked: the post opened full screen, a write was refused
    /// because the post isn't ready, or Retry.
    PersonAsked,
    /// The read this asked for succeeded, and what it brought is absorbed.
    ReadSucceeded {
        /// Numbers are still missing, or the reader wants reading.
        wants_more: bool,
        /// How many actions the reader knows now.
        known_count: usize,
    },
    /// The read this asked for failed.
    ReadFailed,
    /// The time this asked to be asked again at has come.
    Due,
}

/// What the app does now. Each answer replaces the one before: the app keeps
/// at most one timer.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ReadAction {
    /// Read the relations once, now, and tell [`ReadEvent::ReadSucceeded`] or
    /// [`ReadEvent::ReadFailed`]. No timer.
    ReadNow,
    /// At this time (seconds of the same clock) tell [`ReadEvent::Due`].
    WakeAt(f64),
    /// No timer. A read in flight goes on, and its end is told as usual.
    Idle,
}

/// What a card may say of the reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadVerdict {
    /// No read has ended yet.
    NotRead,
    /// Every read so far failed.
    Failed,
    /// A read succeeded: show the reader's snapshot. A later failure doesn't
    /// change it, and isn't read again until something asks.
    Read,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Asker {
    Feed,
    Person,
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Refresh {
    /// Reads that succeeded in this refresh.
    reads: u32,
    /// The known count after the last of them.
    last_known: Option<usize>,
    /// The next read's time; `None` while one is in flight.
    next_read_at: Option<f64>,
}

/// One post's reads, planned. A value: [`ReadSchedule::next`] answers a new
/// one with the action, and holds no clock and starts nothing.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ReadSchedule {
    /// The latest time told: a clock that went back is read as this.
    now: f64,
    refresh: Option<Refresh>,
    pending: Option<Asker>,
    /// No refresh starts before this, but the person's.
    cool_until: Option<f64>,
    next_cool_down: f64,
    next_failed_retry: f64,
    /// The last read failed: before any success, read again, while shown,
    /// when the wait is over.
    last_failed: bool,
    shown: bool,
    verdict: ReadVerdict,
}

impl Default for ReadSchedule {
    fn default() -> Self {
        Self::new()
    }
}

impl ReadSchedule {
    /// A post not read yet, that no card shows.
    #[must_use]
    pub fn new() -> Self {
        Self {
            now: 0.0,
            refresh: None,
            pending: None,
            cool_until: None,
            next_cool_down: FIRST_COOL_DOWN_S,
            next_failed_retry: FIRST_FAILED_RETRY_S,
            last_failed: false,
            shown: false,
            verdict: ReadVerdict::NotRead,
        }
    }

    /// What the reads have said so far.
    #[must_use]
    pub fn verdict(&self) -> ReadVerdict {
        self.verdict
    }

    /// The schedule after `event` at `now` seconds of a monotonic clock, and
    /// what the app does. A time that went back, is negative or isn't a
    /// number is read as the latest time told.
    #[must_use]
    pub fn next(&self, now: f64, event: ReadEvent) -> (Self, ReadAction) {
        let mut next = *self;
        if now.is_finite() && now > next.now {
            next.now = now;
        }
        next.take(event);
        let action = next.settle();
        (next, action)
    }

    fn take(&mut self, event: ReadEvent) {
        match event {
            ReadEvent::Shown { wants_more } => {
                self.shown = true;
                if self.verdict != ReadVerdict::Read || wants_more {
                    self.request(Asker::Feed);
                }
            }
            ReadEvent::Hidden => self.hide(),
            ReadEvent::Requested => {
                if self.shown {
                    self.request(Asker::Feed);
                }
            }
            ReadEvent::Live { wants_more } => {
                if self.shown && (self.verdict != ReadVerdict::Read || wants_more) {
                    self.request(Asker::Feed);
                }
            }
            ReadEvent::PersonAsked => {
                self.cool_afresh();
                self.request(Asker::Person);
            }
            ReadEvent::ReadSucceeded { wants_more, known_count } => {
                self.read_succeeded(wants_more, known_count);
            }
            ReadEvent::ReadFailed => self.read_failed(),
            ReadEvent::Due => {}
        }
    }

    /// Nobody sees the post: no more reads for the feed.
    fn hide(&mut self) {
        self.shown = false;
        if self.pending == Some(Asker::Feed) {
            self.pending = None;
        }
        if self.refresh.is_some_and(|refresh| refresh.next_read_at.is_some()) {
            // Between two reads of a refresh: it ends here, with no cool-down,
            // so the post shown again reads under the usual rules.
            self.refresh = None;
        }
    }

    fn request(&mut self, asker: Asker) {
        if let Some(refresh) = &mut self.refresh
            && asker == Asker::Person
            && refresh.next_read_at.is_some()
        {
            // Between two reads of a refresh: its next read is now.
            refresh.next_read_at = Some(self.now);
            return;
        }
        self.pending = self.pending.max(Some(asker));
    }

    fn read_succeeded(&mut self, wants_more: bool, known_count: usize) {
        let Some(refresh) = &mut self.refresh else { return };
        if refresh.next_read_at.is_some() {
            // No read is in flight: not an answer to this schedule.
            return;
        }
        self.verdict = ReadVerdict::Read;
        self.last_failed = false;
        self.next_failed_retry = FIRST_FAILED_RETRY_S;
        refresh.reads += 1;
        if !self.shown {
            // Nobody sees the post: what came counts, and the refresh ends
            // here, with no cool-down for a post still partial.
            self.refresh = None;
            if !wants_more {
                self.cool_until = None;
                self.next_cool_down = FIRST_COOL_DOWN_S;
            }
            return;
        }
        let grew = refresh.last_known.is_none_or(|last| known_count > last);
        if wants_more && grew && refresh.reads < MAX_READS_PER_REFRESH {
            refresh.last_known = Some(known_count);
            let at = if self.pending == Some(Asker::Person) {
                self.pending = None;
                self.now
            } else {
                self.now + GAP_READ_DELAY_S
            };
            refresh.next_read_at = Some(at);
            return;
        }
        self.refresh = None;
        if wants_more {
            self.cool_until = Some(self.now + self.next_cool_down);
            self.next_cool_down = (self.next_cool_down * 2.0).min(MAX_COOL_DOWN_S);
        } else {
            self.cool_until = None;
            self.next_cool_down = FIRST_COOL_DOWN_S;
        }
    }

    fn read_failed(&mut self) {
        let Some(refresh) = &self.refresh else { return };
        if refresh.next_read_at.is_some() {
            return;
        }
        self.refresh = None;
        if self.verdict == ReadVerdict::NotRead {
            self.verdict = ReadVerdict::Failed;
        }
        self.last_failed = true;
        self.cool_until = Some(self.now + self.next_failed_retry);
        self.next_failed_retry = (self.next_failed_retry * 2.0).min(MAX_FAILED_RETRY_S);
    }

    /// The person asked: no wait, and the next ones from the first again.
    fn cool_afresh(&mut self) {
        self.cool_until = None;
        self.next_cool_down = FIRST_COOL_DOWN_S;
        self.next_failed_retry = FIRST_FAILED_RETRY_S;
    }

    fn settle(&mut self) -> ReadAction {
        if let Some(refresh) = &mut self.refresh {
            return match refresh.next_read_at {
                Some(at) if at <= self.now => {
                    refresh.next_read_at = None;
                    ReadAction::ReadNow
                }
                Some(at) => ReadAction::WakeAt(at),
                None => ReadAction::Idle,
            };
        }
        if self.pending == Some(Asker::Person) {
            self.cool_afresh();
        }
        if self.cool_until.is_some_and(|until| until <= self.now) {
            self.cool_until = None;
        }
        let retries = self.shown && self.last_failed && self.verdict != ReadVerdict::Read;
        if self.pending.is_none() && !retries {
            return ReadAction::Idle;
        }
        if let Some(until) = self.cool_until {
            return ReadAction::WakeAt(until);
        }
        self.pending = None;
        self.refresh = Some(Refresh { reads: 0, last_known: None, next_read_at: None });
        ReadAction::ReadNow
    }
}
