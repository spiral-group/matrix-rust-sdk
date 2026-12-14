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

//! How fast a post may write, or buzz.

/// How far below a whole token a bucket still counts as holding one: the
/// refill is a sum of floating-point quotients, and a token due exactly on a
/// refill boundary (0.3 s after 0.2 s, one per 0.1 s) must not be refused for
/// the last bit of it.
const WHOLE_TOKEN_TOLERANCE: f64 = 1e-9;

/// So many at once, then one per interval.
///
/// Ten and 300 ms for shared writes, which is the app SDK's own coalescing
/// window ([`TokenBucket::post_writes`]); ten and 100 ms for haptics
/// ([`TokenBucket::post_haptics`]).
#[derive(Clone, Debug, PartialEq)]
pub struct TokenBucket {
    capacity: f64,
    refill_seconds: f64,
    tokens: f64,
    updated_at: Option<f64>,
}

impl TokenBucket {
    /// A full bucket of `capacity` that gains one token every
    /// `refill_seconds`. `None` unless that is a positive, finite time.
    #[must_use]
    pub fn new(capacity: u32, refill_seconds: f64) -> Option<Self> {
        if !refill_seconds.is_finite() || refill_seconds <= 0.0 {
            return None;
        }
        Some(Self::full(capacity, refill_seconds))
    }

    /// A post's shared writes: ten at once, then one per 300 ms.
    #[must_use]
    pub fn post_writes() -> Self {
        Self::full(10, 0.3)
    }

    /// A post's haptics: ten at once, then one per 100 ms.
    #[must_use]
    pub fn post_haptics() -> Self {
        Self::full(10, 0.1)
    }

    /// `refill_seconds` is a positive, finite time.
    fn full(capacity: u32, refill_seconds: f64) -> Self {
        let capacity = f64::from(capacity);
        Self { capacity, refill_seconds, tokens: capacity, updated_at: None }
    }

    /// Take a token if there is one, at `now` seconds of a monotonic clock.
    /// There is none at a time that is negative or not finite, and a clock
    /// that went back earns nothing for coming forward again. A token is due
    /// exactly on its refill boundary.
    pub fn take(&mut self, now: f64) -> bool {
        if !now.is_finite() || now < 0.0 {
            return false;
        }
        let updated_at = self.updated_at.map_or(now, |updated_at| updated_at.max(now));
        if let Some(before) = self.updated_at {
            self.tokens =
                (self.tokens + (updated_at - before) / self.refill_seconds).min(self.capacity);
        }
        self.updated_at = Some(updated_at);
        if self.tokens < 1.0 - WHOLE_TOKEN_TOLERANCE {
            return false;
        }
        self.tokens = (self.tokens - 1.0).max(0.0);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::TokenBucket;

    #[test]
    fn the_presets_are_the_vectors_numbers() {
        assert_eq!(TokenBucket::post_writes(), TokenBucket::new(10, 0.3).unwrap());
        assert_eq!(TokenBucket::post_haptics(), TokenBucket::new(10, 0.1).unwrap());
    }
}
