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

//! Whether the reader asked: the touches a post's host saw on the post's own
//! view.
//!
//! A post is somebody else's code running as the reader. A ping pushes people
//! in the reader's name and an expand takes the reader's screen, so neither
//! may rest on the post's own say-so: the host records the touches it sees,
//! and both ask here. Without a recent touch a write still goes, and its ping
//! reaches only whoever it answers ([`crate::PostReader::write_summary`]).
//!
//! Times are seconds of a monotonic clock, the one the host stamps touches
//! with. A time that is not a finite number at or above zero is no time, and
//! a clock that went back fails closed: a touch the clock says has not
//! happened yet is not recent.

use crate::bucket::TokenBucket;

/// How long a touch counts for, in seconds: long enough for a tap and the
/// pings it sets off, short enough that a post cannot act on a touch the
/// reader has forgotten.
pub const TOUCH_WINDOW_S: f64 = 5.0;

/// How far past [`TOUCH_WINDOW_S`] a touch still counts: the difference of
/// two clock readings is rounded, and a touch exactly on the edge (8.05 s
/// after 3.05 s) must not be lost for the last bit of it.
const WINDOW_TOLERANCE_S: f64 = 1e-9;

/// The reader's touches on one post as the host saw them, and the post's
/// haptics. One per post instance, so a pooled view's last touch never counts
/// for the next post.
#[derive(Clone, Debug, PartialEq)]
pub struct Touches {
    last_touch: Option<f64>,
    expand_floor: Option<f64>,
    haptics: TokenBucket,
}

impl Default for Touches {
    fn default() -> Self {
        Self::new()
    }
}

impl Touches {
    /// No touch yet, and a full haptics bucket.
    #[must_use]
    pub fn new() -> Self {
        Self { last_touch: None, expand_floor: None, haptics: TokenBucket::post_haptics() }
    }

    /// The reader touched the post at `at_s`. Ignored at a time that is no
    /// time.
    pub fn record(&mut self, at_s: f64) {
        if is_time(at_s) {
            self.last_touch = Some(at_s);
        }
    }

    /// The touch turned out to scroll the list, not the post.
    pub fn revoke(&mut self) {
        self.last_touch = None;
    }

    /// The viewer closed at `at_s`: nothing touched at or before then opens
    /// the screen again. At a time that is no time, every touch so far is
    /// closed.
    pub fn viewer_closed(&mut self, at_s: f64) {
        let closed_at = if is_time(at_s) { Some(at_s) } else { self.last_touch };
        if let Some(closed_at) = closed_at {
            self.raise_floor(closed_at);
        }
    }

    /// Whether the reader touched the post in the [`TOUCH_WINDOW_S`] up to
    /// and including `at_s`. A touch later than `at_s` (a clock that went
    /// back) is not recent.
    #[must_use]
    pub fn is_recent(&self, at_s: f64) -> bool {
        let Some(touch) = self.last_touch else {
            return false;
        };
        if !is_time(at_s) {
            return false;
        }
        let elapsed = at_s - touch;
        (0.0..=TOUCH_WINDOW_S + WINDOW_TOLERANCE_S).contains(&elapsed)
    }

    /// Take the screen once for a recent touch newer than the last expand
    /// and the viewer's close; the next expand needs a new touch.
    pub fn consume_for_expand(&mut self, at_s: f64) -> bool {
        let Some(touch) = self.last_touch else {
            return false;
        };
        let newer = self.expand_floor.is_none_or(|floor| touch > floor);
        if !newer || !self.is_recent(at_s) {
            return false;
        }
        self.raise_floor(at_s);
        true
    }

    /// A buzz at `at_s`, within the crate's haptics bucket
    /// ([`TokenBucket::post_haptics`]). Feel, not data: no touch needed.
    pub fn allows_haptic(&mut self, at_s: f64) -> bool {
        self.haptics.take(at_s)
    }

    /// The floor only rises: a clock that went back opens nothing again.
    fn raise_floor(&mut self, at_s: f64) {
        self.expand_floor = Some(self.expand_floor.map_or(at_s, |floor| floor.max(at_s)));
    }
}

/// A clock reading: finite and at or above zero.
fn is_time(at_s: f64) -> bool {
    at_s.is_finite() && at_s >= 0.0
}
