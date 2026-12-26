//! Small utilities that more than one crate actually needs.
//!
//! Everything here is intentionally boring: parsing human byte sizes for the
//! config file, the one centralized retry policy, and the workspace's single
//! timestamp vocabulary (read and write RFC 3339 without a date crate). No
//! background threads, no timers of our own -- retry sleeps sit on the tokio
//! timer driver and wake up only when a retry is really due.

pub mod encoding;
pub mod retry;
pub mod safe_fs;
pub mod size;
pub mod time;

pub use encoding::{base64_decode, base64_encode};
pub use retry::{RetryError, RetryPolicy, RetryPolicyError, retry};
pub use size::{ParseBandwidthError, ParseSizeError, parse_bandwidth, parse_byte_size};
pub use time::{TimestampError, format_rfc3339_secs, parse_rfc3339, parse_rfc3339_strict, utc_day};
