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

//! How long a MatrixRTC call membership counts, whatever its sender wrote.
//!
//! A membership's lifetime is its sender's word: `created_ts` (or the event's
//! `origin_server_ts` when there is none) plus `expires`. A member who writes
//! an `expires` of years, or a `created_ts` years ahead, puts a call in the
//! room for that long, and a ring there reads as a call still on. Ruma's own
//! reading also keeps a membership for good when its end can't be computed.
//!
//! So a membership starts no later than the server received it: its
//! `created_ts` is anchored on the event's `origin_server_ts`
//! ([`anchor_on_server_time`]), never on this device's clock, so a sender
//! whose clock runs fast is in the call all the same. And it counts for at
//! most [`MAX_CALL_MEMBERSHIP_LIFETIME`] from its start: the lifetime the
//! apps write, and refresh well before it ends. A membership with no start
//! doesn't count. Every reading of who is in a call goes through
//! [`live_call_memberships`]: the room's call state and the MatrixRTC
//! session's members.
//!
//! A known limit: a client that keeps `created_ts` fixed and grows `expires`
//! to stay in a call (Element's JavaScript SDK does) drops out after four
//! hours. Spiral's apps and agents re-anchor `created_ts` on every refresh,
//! and calls don't interoperate with Element's clients.

use std::time::Duration;

use ruma::{
    MilliSecondsSinceUnixEpoch, UInt,
    events::call::member::{CallMemberEventContent, MembershipData},
};

/// The longest a call membership counts from its start: four hours, the
/// lifetime the apps write.
pub const MAX_CALL_MEMBERSHIP_LIFETIME: Duration = Duration::from_secs(4 * 60 * 60);

/// Anchors every membership of `content` on the server: a missing
/// `created_ts` becomes `origin_server_ts`, and one later than it becomes
/// `origin_server_ts` too, so a start can never be the sender's future.
///
/// Readers that keep only the content (the room's stored state) call this
/// before they keep it; the time it needs is lost afterwards.
pub fn anchor_on_server_time(
    content: &mut CallMemberEventContent,
    origin_server_ts: MilliSecondsSinceUnixEpoch,
) {
    content.set_created_ts_if_none(origin_server_ts);
    if let CallMemberEventContent::SessionContent(membership) = content {
        clamp(&mut membership.created_ts, origin_server_ts);
    } else if matches!(content, CallMemberEventContent::LegacyContent(_)) {
        // The legacy list can't be changed in place: build it again.
        let memberships = content
            .memberships()
            .into_iter()
            .filter_map(|membership| match membership {
                MembershipData::Legacy(data) => Some(data.clone()),
                _ => None,
            })
            .map(|mut data| {
                clamp(&mut data.created_ts, origin_server_ts);
                data
            })
            .collect();
        *content = CallMemberEventContent::new_legacy(memberships);
    }
}

fn clamp(created_ts: &mut Option<MilliSecondsSinceUnixEpoch>, latest: MilliSecondsSinceUnixEpoch) {
    if created_ts.is_some_and(|created_ts| created_ts > latest) {
        *created_ts = Some(latest);
    }
}

/// The memberships of `content` that count at `now`, in its order.
///
/// A membership starts at its `created_ts`, but no later than
/// `origin_server_ts` when that is given; without a `created_ts`, at
/// `origin_server_ts`; with neither, it doesn't count. Content that was not
/// [anchored](anchor_on_server_time) and comes without `origin_server_ts`
/// starts at the sender's `created_ts`: the readers in this SDK never pass
/// such content, but a room's state stored before this rule (by a 1.0.4 app)
/// holds `created_ts` as its sender wrote it, so content planted then counts
/// from that start until its state key is written again.
pub fn live_call_memberships(
    content: &CallMemberEventContent,
    origin_server_ts: Option<MilliSecondsSinceUnixEpoch>,
    now: MilliSecondsSinceUnixEpoch,
) -> Vec<MembershipData<'_>> {
    content
        .memberships()
        .into_iter()
        .filter(|membership| call_membership_counts(membership, origin_server_ts, now))
        .collect()
}

/// Whether `membership` counts at `now`: it has a start, and
/// [`MAX_CALL_MEMBERSHIP_LIFETIME`] or its own `expires`, whichever is
/// shorter, has not passed since.
pub fn call_membership_counts(
    membership: &MembershipData<'_>,
    origin_server_ts: Option<MilliSecondsSinceUnixEpoch>,
    now: MilliSecondsSinceUnixEpoch,
) -> bool {
    let start = match (membership.created_ts(), origin_server_ts) {
        (Some(created_ts), Some(origin_server_ts)) => Some(created_ts.min(origin_server_ts)),
        (start @ Some(_), None) | (None, start @ Some(_)) => start,
        (None, None) => None,
    };
    let Some(start) = start else { return false };
    let lifetime = match membership {
        MembershipData::Legacy(data) => data.expires,
        MembershipData::Session(data) => data.expires,
        // A shape a later ruma adds (the enum is non-exhaustive). Every shape
        // today carries a parsed `expires`: content without one, or with one
        // that isn't a whole number of milliseconds up to 2^53 - 1, doesn't
        // parse as a membership at all and reads as a leave.
        _ => MAX_CALL_MEMBERSHIP_LIFETIME,
    }
    .min(MAX_CALL_MEMBERSHIP_LIFETIME);
    millis(now) <= millis(start).saturating_add(duration_millis(lifetime))
}

fn millis(ts: MilliSecondsSinceUnixEpoch) -> u64 {
    UInt::into(ts.get())
}

fn duration_millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use ruma::{
        MilliSecondsSinceUnixEpoch, UInt,
        events::call::member::{
            ActiveFocus, ActiveLivekitFocus, Application, CallApplicationContent,
            CallMemberEventContent, CallScope,
        },
        owned_device_id,
    };
    use serde_json::json;

    use super::{anchor_on_server_time, live_call_memberships};

    const MINUTE: u64 = 60_000;
    const HOUR: u64 = 60 * MINUTE;
    const YEAR: u64 = 365 * 24 * HOUR;
    /// A fixed "now", so no test depends on the machine's clock.
    const NOW: u64 = 1_800_000_000_000;

    fn ts(millis: u64) -> MilliSecondsSinceUnixEpoch {
        MilliSecondsSinceUnixEpoch(UInt::new(millis).unwrap())
    }

    /// One device's membership, `created_ts` as given, lasting `expires`.
    fn membership(created_ts: Option<u64>, expires: Duration) -> CallMemberEventContent {
        CallMemberEventContent::new(
            Application::Call(CallApplicationContent::new(String::new(), CallScope::Room)),
            owned_device_id!("DEVICE"),
            ActiveFocus::Livekit(ActiveLivekitFocus::new()),
            Vec::new(),
            created_ts.map(ts),
            Some(expires),
        )
    }

    fn counts(content: &CallMemberEventContent, origin_server_ts: Option<u64>, now: u64) -> bool {
        !live_call_memberships(content, origin_server_ts.map(ts), ts(now)).is_empty()
    }

    /// `content` as the room's store keeps it, anchored on `origin_server_ts`.
    fn stored(
        mut content: CallMemberEventContent,
        origin_server_ts: u64,
    ) -> CallMemberEventContent {
        anchor_on_server_time(&mut content, ts(origin_server_ts));
        content
    }

    #[test]
    fn a_membership_claiming_years_is_over_after_four_hours() {
        let years = membership(Some(NOW - 4 * HOUR - 1), Duration::from_millis(10 * YEAR));
        assert!(!counts(&years, None, NOW));
    }

    #[test]
    fn a_membership_claiming_years_counts_for_its_first_four_hours() {
        let years = membership(Some(NOW - 4 * HOUR), Duration::from_millis(10 * YEAR));
        assert!(counts(&years, None, NOW));
    }

    #[test]
    fn a_membership_within_four_hours_counts() {
        let fresh = membership(Some(NOW - 3 * HOUR), Duration::from_millis(4 * HOUR));
        assert!(counts(&fresh, Some(NOW - 3 * HOUR), NOW));
    }

    #[test]
    fn a_shorter_lifetime_than_the_cap_is_kept() {
        let short = membership(Some(NOW - 2 * HOUR), Duration::from_millis(HOUR));
        assert!(!counts(&short, None, NOW));
    }

    #[test]
    fn an_end_past_what_a_timestamp_holds_is_capped() {
        // Ruma computes no end for this one and keeps it for good.
        let endless = membership(Some(NOW - 5 * HOUR), Duration::from_millis(u64::MAX / 2));
        assert!(!counts(&endless, None, NOW));
    }

    /// A caller whose phone runs seven minutes fast stamps its refreshes
    /// seven minutes ahead: it is in the call from the moment the server
    /// took the event.
    #[test]
    fn a_start_ahead_of_the_server_counts_from_the_server() {
        let fast = membership(Some(NOW + 7 * MINUTE), Duration::from_millis(4 * HOUR));
        assert!(counts(&fast, Some(NOW), NOW));
        assert!(counts(&stored(fast.clone(), NOW), None, NOW));
        assert!(
            !counts(&stored(fast, NOW), None, NOW + 4 * HOUR + 1),
            "four hours from the server"
        );
    }

    #[test]
    fn a_start_years_ahead_ends_four_hours_after_the_server_took_it() {
        let ahead = membership(Some(NOW + 10 * YEAR), Duration::from_millis(4 * HOUR));
        assert!(counts(&ahead, Some(NOW - HOUR), NOW));
        assert!(!counts(&ahead, Some(NOW - 5 * HOUR), NOW));
        assert!(!counts(&stored(ahead, NOW - 5 * HOUR), None, NOW));
    }

    /// A sender whose clock runs slow stamps a start in the past and drops
    /// out early, as with upstream's reading: three hours slow, it is out an
    /// hour after each refresh, which comes every two hours.
    #[test]
    fn a_slow_sender_clock_drops_out_between_refreshes() {
        let refreshed = |minutes_ago: u64| {
            let server_time = NOW - minutes_ago * MINUTE;
            stored(
                membership(Some(server_time - 3 * HOUR), Duration::from_millis(4 * HOUR)),
                server_time,
            )
        };
        assert!(counts(&refreshed(60), None, NOW));
        assert!(!counts(&refreshed(61), None, NOW));
    }

    #[test]
    fn the_server_time_stands_in_for_a_missing_created_ts() {
        let unstamped = membership(None, Duration::from_millis(10 * YEAR));
        assert!(counts(&unstamped, Some(NOW - HOUR), NOW));
        assert!(!counts(&unstamped, Some(NOW - 5 * HOUR), NOW));
        assert!(counts(&stored(unstamped, NOW - HOUR), None, NOW));
    }

    #[test]
    fn a_membership_without_a_start_does_not_count() {
        let unstamped = membership(None, Duration::from_millis(4 * HOUR));
        assert!(!counts(&unstamped, None, NOW));
    }

    #[test]
    fn a_legacy_membership_is_anchored_and_capped_too() {
        let legacy = |created_ts: u64| -> CallMemberEventContent {
            serde_json::from_value(json!({
                "memberships": [{
                    "application": "m.call",
                    "call_id": "",
                    "scope": "m.room",
                    "device_id": "DEVICE",
                    "expires": 10 * YEAR,
                    "created_ts": created_ts,
                    "foci_active": [],
                    "membershipID": "x",
                }],
            }))
            .unwrap()
        };
        assert_eq!(legacy(NOW).memberships().len(), 1, "the legacy shape parsed");
        assert!(!counts(&legacy(NOW - 5 * HOUR), None, NOW));
        assert!(!counts(&stored(legacy(NOW + 10 * YEAR), NOW - 5 * HOUR), None, NOW));
        assert!(counts(&stored(legacy(NOW + 10 * YEAR), NOW - HOUR), None, NOW));
    }

    /// An `expires` or `created_ts` that is missing (`expires` only), a
    /// string, a fraction, negative or past 2^53 - 1 makes the content no
    /// membership: it parses as a leave, and nobody is in a call.
    #[test]
    fn malformed_times_are_no_call() {
        let session = |field: &str, value: serde_json::Value| {
            let mut content = json!({
                "application": "m.call",
                "call_id": "",
                "scope": "m.room",
                "device_id": "DEVICE",
                "expires": 4 * HOUR,
                "created_ts": NOW - HOUR,
                "focus_active": { "type": "livekit", "focus_selection": "oldest_membership" },
                "foci_preferred": [],
            });
            if value.is_null() {
                content.as_object_mut().unwrap().remove(field);
            } else {
                content[field] = value;
            }
            serde_json::from_value::<CallMemberEventContent>(content).unwrap()
        };
        let well_formed = session("expires", json!(4 * HOUR));
        assert!(counts(&well_formed, Some(NOW - HOUR), NOW), "the base case counts");

        let too_big = json!(9_007_199_254_740_992_u64);
        for (field, value) in [
            ("expires", serde_json::Value::Null),
            ("expires", json!("14400000")),
            ("expires", json!(14_400_000.5)),
            ("expires", json!(-1)),
            ("expires", too_big.clone()),
            ("created_ts", json!("1799996400000")),
            ("created_ts", json!(1_799_996_400_000.5)),
            ("created_ts", json!(-1)),
            ("created_ts", too_big),
        ] {
            let content = session(field, value.clone());
            assert!(
                matches!(content, CallMemberEventContent::Empty(_)),
                "{field} = {value}: {content:?}"
            );
            assert!(!counts(&content, Some(NOW - HOUR), NOW), "{field} = {value}");
            assert!(!counts(&stored(content, NOW - HOUR), None, NOW), "{field} = {value}");
        }
    }

    #[test]
    fn a_leave_does_not_count() {
        let leave = CallMemberEventContent::new_empty(None);
        assert!(!counts(&leave, Some(NOW), NOW));
        assert!(!counts(&stored(leave, NOW), None, NOW));
    }
}
