//! The ways one member of a fleet can lie, and how each lie surfaces as a
//! [`StorageError`].
//!
//! Two shapes are supported on purpose:
//!
//! * **standing** knobs on [`LiveFaults`] -- `member.set_offline(true)` makes
//!   every later call fail until it is turned off, which is what "this
//!   provider is down right now" means;
//! * **scheduled** one-shots on a [`Timeline`](super::Timeline) -- `at_call(3,
//!   Fault::Vanish)` fires on the third call and never again, which is what
//!   "the object disappeared between two reads" means.
//!
//! Both end up in the same error vocabulary, so a federation test can assert
//! "unavailable, never not-found" without caring which knob produced it.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use s3drive_storage::StorageError;

/// Provider code a throttled endpoint answers with.
pub const CODE_RATE_LIMITED: &str = "429";

/// Provider code a failed request gets when the write already landed upstream.
pub const CODE_TIMEOUT: &str = "RequestTimeout";

/// Provider code for a body over the member's object ceiling.
pub const CODE_TOO_LARGE: &str = "EntityTooLarge";

/// Provider code for an operation the member does not implement.
pub const CODE_NOT_IMPLEMENTED: &str = "NotImplemented";

/// Provider code for a part number past the member's limit.
pub const CODE_TOO_MANY_PARTS: &str = "TooManyParts";

/// One reproducible misbehaviour. Every variant is cheap to copy so a timeline
/// entry can hold it and a test can compare against it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    /// Every call fails `StorageError::Unavailable`, never `NotFound`.
    Offline,
    /// A `429`-shaped refusal that names the retry-after the provider asked
    /// for, so a caller that honours it can be observed doing so.
    RateLimited { retry_after_secs: u32 },
    /// A `500`/`503`-shaped server error carrying the provider code.
    ServerError { code: &'static str },
    /// `get_range` answers with the right length but wrong bytes: the
    /// corruption the caller's checksum is supposed to catch.
    CorruptRange,
    /// `get_range` answers a body one byte shorter than the range it promised:
    /// the truncated `206`.
    ShortRange,
    /// The object is gone by the next read: the call answers `NotFound` and the
    /// member no longer holds the bytes.
    Vanish,
    /// The write applies upstream and the response is lost: the caller sees a
    /// timeout while the object exists under a fresh etag.
    PutLandsThenLosesResponse,
    /// `complete_multipart` is rejected with a `409` conditional conflict.
    CompleteConflicts,
    /// `complete_multipart` is rejected with a `412` precondition failure.
    CompletePreconditionFails,
    /// `list_page` always says "truncated" and hands back the same
    /// continuation token, forever: the listing that never ends.
    RepeatListToken,
    /// `delete` succeeds but the next `heads` `head` calls still see the
    /// object, then it is gone. The eventual-consistency window.
    StaleHeadAfterDelete { heads: u32 },
    /// Metadata answers as if the member's clock were off by `millis`. Schedule
    /// it on the `head`/`list_page` call you want skewed; the standing knob is
    /// [`LiveFaults::clock_skew_ms`].
    ClockSkew { millis: i64 },
    /// `head` answers a size the bytes do not have: `size + delta`. Schedule it
    /// on one call, or set [`LiveFaults::head_size_delta`] to lie always.
    LyingHead { delta: i64 },
}

impl Fault {
    /// Whether this fault is answered before the method does any work, and so
    /// is consumed by [`super::FakeMember`] itself rather than by the method.
    #[must_use]
    pub fn is_gate(self) -> bool {
        matches!(
            self,
            Self::Offline | Self::RateLimited { .. } | Self::ServerError { .. }
        )
    }

    /// A short name for a failure message, so a test that trips on an
    /// unexpected log entry can say which knob was set.
    #[must_use]
    pub fn label(self) -> &'static str {
        match self {
            Self::Offline => "offline",
            Self::RateLimited { .. } => "rate limited",
            Self::ServerError { .. } => "server error",
            Self::CorruptRange => "corrupt range",
            Self::ShortRange => "short range",
            Self::Vanish => "vanish",
            Self::PutLandsThenLosesResponse => "lost put response",
            Self::CompleteConflicts => "complete conflict",
            Self::CompletePreconditionFails => "complete precondition",
            Self::RepeatListToken => "repeating list token",
            Self::StaleHeadAfterDelete { .. } => "stale head after delete",
            Self::ClockSkew { .. } => "clock skew",
            Self::LyingHead { .. } => "lying head",
        }
    }
}

/// Standing misbehaviour of one member: what it does to *every* call until the
/// test turns it off. Scheduled one-shots live on the timeline instead.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LiveFaults {
    /// Answer every call as if the endpoint were unreachable.
    pub offline: bool,
    /// Answer every call with a `429` naming this retry-after.
    pub rate_limit: Option<u32>,
    /// Answer every call with this provider error code.
    pub server_error: Option<&'static str>,
    /// Serve the right length of wrong bytes from every range read.
    pub corrupt_reads: bool,
    /// Serve every range read one byte short.
    pub short_reads: bool,
    /// Apply every put, then throw the response away.
    pub lose_put_response: bool,
    /// Reject every `complete_multipart` with a `409`.
    pub complete_conflicts: bool,
    /// Hand the same continuation token back forever.
    pub repeat_list_token: bool,
    /// Leave the object visible to this many `head`s after a delete.
    pub stale_head_after_delete: Option<u32>,
    /// Report every object's size as `size + delta` on `head`. A provider that
    /// answers a size its bytes do not have is the lie that makes a size check
    /// useless, so a test can ask whether anything above this member trusted it.
    pub head_size_delta: i64,
    /// Shift every metadata answer's `last_modified` by this many
    /// milliseconds; negative is "the member's clock is behind".
    pub clock_skew_ms: i64,
}

/// The member did not answer. Deliberately not `NotFound`: an outage must never
/// tell the filesystem that a file is gone. Also not retryable in place, which
/// is the storage contract for an unreachable member -- the caller takes the
/// work to another member or another copy instead of repeating the call.
#[must_use]
pub fn unavailable(member_id: &str, what: &str) -> StorageError {
    StorageError::Unavailable {
        member: member_id.to_owned(),
        reason: format!("{what} did not answer"),
    }
}

/// The endpoint throttled the call and said when to come back.
#[must_use]
pub fn rate_limited(member_id: &str, what: &str, retry_after_secs: u32) -> StorageError {
    StorageError::Provider {
        code: Some(CODE_RATE_LIMITED.to_owned()),
        message: format!(
            "member {member_id} is rate limited on {what}: retry after {retry_after_secs}s"
        ),
    }
}

/// The endpoint failed on its own side.
#[must_use]
pub fn server_error(member_id: &str, what: &str, code: &'static str) -> StorageError {
    StorageError::Provider {
        code: Some(code.to_owned()),
        message: format!("member {member_id} failed {what} with {code}"),
    }
}

/// The write landed but the answer never came back.
#[must_use]
pub fn lost_response(member_id: &str, what: &str) -> StorageError {
    StorageError::Provider {
        code: Some(CODE_TIMEOUT.to_owned()),
        message: format!("member {member_id}: {what} landed but the response was lost"),
    }
}

/// The object is over the member's ceiling. Nothing was written.
#[must_use]
pub fn too_large(member_id: &str, limit: u64, got: u64) -> StorageError {
    StorageError::Provider {
        code: Some(CODE_TOO_LARGE.to_owned()),
        message: format!("member {member_id} refuses {got} bytes: its ceiling is {limit}"),
    }
}

/// The write does not fit the member's configured capacity: `needed` bytes asked
/// for, `free` bytes of room left in its ledger. Nothing was written, and this
/// is not transient -- the bytes have to go elsewhere or be split.
#[must_use]
pub fn insufficient_capacity(member_id: &str, needed: u64, free: u64) -> StorageError {
    StorageError::InsufficientCapacity {
        member: member_id.to_owned(),
        needed,
        free,
    }
}

/// The member does not implement the operation at all.
#[must_use]
pub fn not_implemented(member_id: &str, what: &str) -> StorageError {
    StorageError::Provider {
        code: Some(CODE_NOT_IMPLEMENTED.to_owned()),
        message: format!("member {member_id} does not implement {what}"),
    }
}

/// A part number past what the member accepts.
#[must_use]
pub fn too_many_parts(member_id: &str, limit: u32, got: u32) -> StorageError {
    StorageError::Provider {
        code: Some(CODE_TOO_MANY_PARTS.to_owned()),
        message: format!("member {member_id} accepts {limit} parts, part {got} is past that"),
    }
}

/// The short, stable label recorded in a call log for an error, so a log line
/// is comparable across runs.
#[must_use]
pub fn error_code(error: &StorageError) -> String {
    match error {
        StorageError::Cancelled => "Cancelled".to_owned(),
        StorageError::NotFound { .. } => "NotFound".to_owned(),
        StorageError::PreconditionFailed => "PreconditionFailed".to_owned(),
        StorageError::ConditionalConflict => "ConditionalConflict".to_owned(),
        StorageError::ChecksumMismatch { .. } => "ChecksumMismatch".to_owned(),
        StorageError::InvalidRequest(_) => "InvalidRequest".to_owned(),
        StorageError::NoSuchUpload(_) => "NoSuchUpload".to_owned(),
        StorageError::InsufficientCapacity { .. } => "InsufficientCapacity".to_owned(),
        StorageError::Unavailable { .. } => "Unavailable".to_owned(),
        StorageError::Provider { code, .. } => {
            code.clone().unwrap_or_else(|| "Provider".to_owned())
        }
    }
}
