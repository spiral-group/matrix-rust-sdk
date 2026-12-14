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

use std::time::Duration;

use crate::sse::SseTooLong;

/// Why the sync stream could not be opened, or broke off.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SyncError {
    /// No sync route on this backend (the router's `404`).
    #[error("no sync on this backend")]
    Unavailable,
    /// A `401` that a newer token did not mend.
    #[error("unauthorized")]
    Unauthorized,
    /// `400`: not a position this server gave out; start without one.
    #[error("not a position of this server")]
    InvalidPosition,
    /// `429`: the read window or the limit of streams.
    #[error("rate limited")]
    RateLimited {
        /// The server's `Retry-After`, when it sent one.
        retry_after: Option<Duration>,
    },
    /// `503`.
    #[error("temporarily unavailable")]
    TemporarilyUnavailable {
        /// The server's `Retry-After`, when it sent one.
        retry_after: Option<Duration>,
    },
    /// Any other answer.
    #[error("the server answered {status}")]
    Server {
        /// The answer's HTTP status.
        status: u16,
    },
    /// There is no network: not reached, not found, lost or timed out.
    #[error("no network")]
    Transport,
    /// TLS refused a certificate, the server's or ours: the network is there.
    #[error("a certificate was refused")]
    UntrustedServer,
    /// The stream sent an event too long to be read. From the same position it
    /// would come again, so the next stream starts without one.
    #[error("an event is too long")]
    EventTooLong,
    /// The exchange failed otherwise (the handshake, an answer that did not
    /// decode): the network is there.
    #[error("the answer could not be read")]
    BadResponse,
    /// There is no session to sync for: it signed out, or holds no token.
    /// Nothing is asked for, and nothing is tried again until the next
    /// foreground.
    #[error("no session")]
    NoSession,
}

/// The longest wait a server may ask for, as long as a refusal's. A longer one
/// would close the stream until the return to the foreground.
pub const MAX_RETRY_AFTER: Duration = Duration::from_secs(30 * 60);

/// The problem type of the router's own `404`.
const ROUTE_NOT_FOUND: &str = "/errors/not-found";

impl SyncError {
    /// What an answer other than a stream means. `problem_type` is the `type`
    /// of its problem JSON, `retry_after` its header.
    pub fn from_status(
        status: u16,
        problem_type: Option<&str>,
        retry_after: Option<Duration>,
    ) -> Self {
        match status {
            400 => Self::InvalidPosition,
            401 => Self::Unauthorized,
            404 if problem_type == Some(ROUTE_NOT_FOUND) => Self::Unavailable,
            429 => Self::RateLimited { retry_after },
            503 => Self::TemporarilyUnavailable { retry_after },
            status => Self::Server { status },
        }
    }

    /// Whether waiting does not mend it soon: a `401`, a `403`, a proxy's
    /// `404`, another `4xx`, a certificate.
    pub fn is_refusal(&self) -> bool {
        match self {
            Self::Unauthorized | Self::InvalidPosition | Self::UntrustedServer => true,
            Self::Server { status } => (400..500).contains(status) && *status != 408,
            Self::Unavailable
            | Self::RateLimited { .. }
            | Self::TemporarilyUnavailable { .. }
            | Self::Transport
            | Self::EventTooLong
            | Self::BadResponse
            | Self::NoSession => false,
        }
    }

    /// The wait the server asked for, if it did: up to [`MAX_RETRY_AFTER`].
    pub fn retry_after(&self) -> Option<Duration> {
        let (Self::RateLimited { retry_after } | Self::TemporarilyUnavailable { retry_after }) =
            self
        else {
            return None;
        };
        retry_after.map(|retry_after| retry_after.min(MAX_RETRY_AFTER))
    }
}

impl From<SseTooLong> for SyncError {
    fn from(_: SseTooLong) -> Self {
        Self::EventTooLong
    }
}

/// A `Retry-After` header's value. Only whole seconds count; a date does not.
pub fn parse_retry_after(value: &str) -> Option<Duration> {
    let value = value.trim();
    if !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    value.parse().ok().map(Duration::from_secs)
}

/// The app's own name for why a read or a write failed. The machines keep it
/// and give it back; only [`FailureCode::NOT_FOUND`] and
/// [`FailureCode::FORBIDDEN`] mean something to them.
///
/// It is a name, never a message: no text, id or token of a person is in it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FailureCode(String);

impl FailureCode {
    /// The name of the failure the machines themselves report: it is not there.
    pub const NOT_FOUND: &'static str = "not_found";
    /// The name of an answer that refuses the person (a `403`): it is not
    /// theirs to see, and waiting does not change that.
    pub const FORBIDDEN: &'static str = "forbidden";
    /// The name of the failure of what was sent and whose answer will not come:
    /// it may have been made, and a retry sends the same key.
    pub const ABANDONED: &'static str = "abandoned";
    /// The name of the failure of a post whose key another text was made with.
    pub const IDEMPOTENCY_KEY_REUSED: &'static str = "idempotency_key_reused";

    /// A failure by its name.
    pub fn new(name: impl Into<String>) -> Self {
        Self(name.into())
    }

    /// The name.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// A `403` or a `404`: the same read gives the same answer, so it is not
    /// tried again on a timer.
    pub fn is_final(&self) -> bool {
        matches!(self.as_str(), Self::NOT_FOUND | Self::FORBIDDEN)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::parse_retry_after;

    #[test]
    fn test_retry_after_counts_whole_seconds_only() {
        assert_eq!(parse_retry_after("30"), Some(Duration::from_secs(30)));
        assert_eq!(parse_retry_after(" 0 "), Some(Duration::ZERO));
        for value in
            ["", "-1", "+1", "1.5", "Wed, 21 Oct 2026 07:28:00 GMT", "99999999999999999999"]
        {
            assert_eq!(parse_retry_after(value), None, "{value}");
        }
    }
}
