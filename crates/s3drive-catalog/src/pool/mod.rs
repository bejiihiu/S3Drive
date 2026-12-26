//! The chunk catalog: the whole pool catalog of schema v3 and the statements
//! over every table.
//!
//! `db` owns the connection, the pragmas and `pool_state`; `schema` holds the
//! only DDL this build writes; `model` holds the row types and vocabulary of
//! every table; `files`, `chunks`, `journal`, `ledger`, `uploads`, `snapshots`,
//! `gc`, `reach`, `registry`, `counters` and `txns` land the statements on top
//! and take a `&Connection`/`&Transaction` from the catalog doors in `db`.
//! `control` is the one keyed-hash recipe (`MacKey` + `chain_mac`) the chunk
//! control plane signs its chains with.
//!
//! There is deliberately no second SQLite file or second open path: one
//! connection owns the pool's single-writer discipline, and both [`PoolCatalog`]
//! and [`PoolMeta`] are defined in this module tree.

pub mod chunks;
pub mod control;
pub mod counters;
pub mod db;
pub mod error;
pub mod files;
pub mod gc;
pub mod journal;
pub mod ledger;
pub mod model;
pub mod reach;
pub mod registry;
pub mod schema;
mod snapshot_pin;
pub mod snapshots;
pub mod txns;
pub mod uploads;

pub use chunks::{
    ChunksError, NewChunk, NewPiece, PieceStateMark, PieceSwap, chunk_get, chunk_insert,
    chunk_mark_ready, member_piece_bytes, piece_delete_confirmed, piece_mark_state,
    piece_swap_member, piece_upsert, pieces_of_chunk,
};
pub use db::{PoolCatalog, PoolMeta};
pub use error::{CatalogError, Result};
pub use files::{
    CommitOutcome, FileListPage, FileListQuery, FileTombstone, FilesError, GenerationCommit,
    LIST_PAGE_MAX_KEYS, NewChunkRef, TombstoneOutcome, commit_generation, file_get, file_revision,
    generation_get, list_live_files, reachable_chunks, refs_of_generation, tombstone_file,
};
pub use model::*;
pub use registry::{HealthChange, MemberWork, ReloadSync, SyncReport};
pub use schema::{FORMAT_VERSION, SCHEMA_VERSION};
pub use txns::{NewTxnStart, TxnComplete, TxnTableError};
