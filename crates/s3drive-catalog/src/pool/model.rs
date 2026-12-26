//! Rows and vocabulary of the chunk catalog (schema v3): one `from_row` per
//! chunk table, the enums every `CHECK` column is spelled in, and the closed
//! `ChunkId`/`FileRef` ids.
//!
//! Two halves, one responsibility: `rows` holds the row structs with their
//! mappers, `vocabulary` holds the strings the catalog refuses and the enum
//! spellings. Both are re-exported here, so a caller never has to know which half
//! something lives in.
//!
//! The structs are row *mappers* and nothing else: `from_row` takes a
//! `&rusqlite::Row`, so the same mapping serves a statement on a `&Connection`
//! and one on a `&Transaction` opened through the existing [`super::PoolCatalog`]
//! doors.

mod rows;
mod vocabulary;

pub use rows::*;
pub use vocabulary::*;
