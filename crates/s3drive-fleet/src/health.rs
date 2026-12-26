//! What a failed member call says about the member's health.
//!
//! One classifier for every caller that talks to a member — the piece writer, the
//! piece reader, recovery — so a 5xx counts the same wherever it came from and a `404`
//! never takes a healthy member down. The rules are the ones the whole-object
//! federation already used:
//!
//! * an unreachable member (`Unavailable`) is a transport fault;
//! * a retryable provider error is a throttle when the code says slow down and a
//!   server fault otherwise;
//! * everything else is an answer from a member that is up: `NotFound`,
//!   `PreconditionFailed`, checksum mismatches, bad requests and cancellations move
//!   nothing. `InsufficientCapacity` is also not a trend — it marks the member `full`
//!   through [`MemberStore::set_health`](crate::MemberStore::set_health) directly.

use s3drive_pool::ErrorKind;
use s3drive_storage::StorageError;

/// Which failures say something about the member rather than about the request.
///
/// Mirrors [`s3drive_pool::ErrorKind`] without making callers import the pool's health
/// vocabulary just to report what a call did. [`FailureKind::counts_as_fault`] is the
/// gate the tracker honours: `NotFound` is an object fact, not a member problem.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FailureKind {
    /// Connection refused, DNS failure, reset connection, member unreachable.
    Transport,
    /// The call did not answer inside its deadline.
    Timeout,
    /// The provider asked us to slow down (`SlowDown`, `429`).
    Throttled,
    /// The provider answered 5xx.
    Server,
    /// Credentials or policy refused the call.
    AccessDenied,
    /// The request itself was wrong (4xx that is not a condition failure).
    Client,
    /// The object is not there. Not a member fault: the member answered.
    NotFound,
}

impl FailureKind {
    /// Whether this outcome says something about the member's health.
    ///
    /// `NotFound` is deliberately excluded: a member that answers "no such object" is
    /// working, and counting it would take a healthy member offline because somebody
    /// asked for a missing key.
    #[must_use]
    pub fn counts_as_fault(self) -> bool {
        !matches!(self, FailureKind::NotFound)
    }

    /// Classify a [`StorageError`] as a member fault, or `None` when the error is an
    /// answer rather than a fault.
    ///
    /// This is the move at the top of the module: `Unavailable` is transport, a
    /// retryable provider error is throttling or server, and every other variant is
    /// silent about the member's health.
    #[must_use]
    pub fn from_storage(error: &StorageError) -> Option<Self> {
        match error {
            StorageError::Unavailable { .. } => Some(FailureKind::Transport),
            StorageError::Provider { code, .. } if error.is_retryable() => match code.as_deref() {
                Some(code) if is_throttle(code) => Some(FailureKind::Throttled),
                _ => Some(FailureKind::Server),
            },
            _ => None,
        }
    }

    /// The pool's spelling of this failure class, for feeding [`s3drive_pool::HealthOutcome`].
    #[must_use]
    pub fn to_error_kind(self) -> ErrorKind {
        match self {
            FailureKind::Transport => ErrorKind::Transport,
            FailureKind::Timeout => ErrorKind::Timeout,
            FailureKind::Throttled => ErrorKind::Throttled,
            FailureKind::Server => ErrorKind::Server,
            FailureKind::AccessDenied => ErrorKind::AccessDenied,
            FailureKind::Client => ErrorKind::Client,
            FailureKind::NotFound => ErrorKind::NotFound,
        }
    }

    /// The label used in status output.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        self.to_error_kind().as_str()
    }
}

impl From<FailureKind> for ErrorKind {
    fn from(kind: FailureKind) -> Self {
        kind.to_error_kind()
    }
}

/// Codes that mean "the member asked us to slow down", as opposed to "the member broke".
fn is_throttle(code: &str) -> bool {
    matches!(
        code,
        "SlowDown" | "RequestThrottled" | "Throttling" | "ThrottlingException" | "429"
    )
}
