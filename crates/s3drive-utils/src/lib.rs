//! Small utilities that more than one crate actually needs.
//!
//! Everything here is intentionally boring: parsing human byte sizes for the
//! config file and the one centralized retry policy. No background threads,
//! no timers of our own -- retry sleeps sit on the tokio timer driver and
//! wake up only when a retry is really due.

pub mod encoding;
pub mod retry;
pub mod size;

pub use encoding::{base64_decode, base64_encode};
pub use retry::{RetryError, RetryPolicy, RetryPolicyError, retry};
pub use size::{ParseSizeError, parse_byte_size};
