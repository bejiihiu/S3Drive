//! One struct per chunk table, each with a `from_row` beside the fields it must
//! not drift from.
//!
//! `from_row` returns this crate's error rather than `rusqlite::Error`: a row
//! holding a value this build cannot interpret is a
//! [`FederationError::CorruptRow`](crate::federation::FederationError::CorruptRow)
//! naming the table and the id, which is what a `doctor` pass prints instead of
//! "sqlite error: invalid column value".
//!
//! Split by the statement modules that will own the tables: `chunk` (content and
//! pieces), `file` (files, generations, refs), `journal` (piece intents and file
//! commits), `upload` (seam multipart) and `snapshot` (pins and GC candidates).
//! `common` holds the shared integer/enum/escaping helpers.
//!
//! Timestamps are `u64` milliseconds since the unix epoch, always supplied by the
//! caller (`now_ms`). Nothing here reads a clock.

mod chunk;
mod common;
mod file;
mod journal;
mod snapshot;
mod state;
mod upload;

pub use chunk::*;
pub use file::*;
pub use journal::*;
pub use snapshot::*;
pub use state::*;
pub use upload::*;
