//! The rows the pool catalog stores and the vocabulary they are written in.
//!
//! Two halves, one responsibility: [`rows`] holds one row struct per table with a
//! `from_row` beside the fields it must not drift from, [`vocabulary`] holds the
//! strings the catalog refuses and the enums the schema's `TEXT` columns are
//! spelled in. Both are re-exported here, so a caller never has to know which half
//! something lives in.
//!
//! Member ids, provider names, health, lifecycle and failure domains stay
//! `String`s deliberately: their vocabulary belongs to `s3drive-pool`, and a pool
//! crate that learns a new health value must not need a catalog migration. What the
//! catalog itself owns the spelling of is an enum, because every write path and
//! every reader in this crate has to agree on it.
//!
//! Timestamps are `u64` milliseconds since the unix epoch, always supplied by the
//! caller (`now_ms`). Nothing in here reads a clock.

mod rows;
mod vocabulary;

pub use rows::*;
pub use vocabulary::*;

// the escaping helper is crate-internal: an error built anywhere in this crate
// shows a caller-supplied value the same way
pub(crate) use vocabulary::shown;
