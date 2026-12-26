//! The chunk catalog module tree: the chunk half of the pool catalog (schema v3),
//! built next to the whole-object one during the build waves.
//!
//! `model` holds the row types and the vocabulary of every chunk table
//! (`chunk_files`, `chunk_generations`, `chunk_refs`, `chunks`, `chunk_pieces`,
//! `piece_journal`, `chunk_transactions`, `chunk_uploads`, the snapshot and GC
//! tables). The statement modules (`files`, `chunks`, `pieces`, `journal`,
//! `ledger`, `uploads`, `snapshots`, `gc`) land on top of it in the following
//! tasks and take a `&Connection`/`&Transaction` from the catalog doors.
//!
//! There is deliberately no second SQLite file or second open path: the chunk
//! statements ride the existing [`PoolCatalog::read`], [`PoolCatalog::write`] and
//! [`PoolCatalog::write_immediate`] doors, so one connection owns the pool's
//! single-writer discipline. Both types are re-exported here so chunk code has
//! one import path while the cutover moves the definition out of `federation`.

pub mod chunks;
pub mod files;
pub mod model;

pub use crate::federation::db::{PoolCatalog, PoolMeta};
pub use crate::federation::error::{FederationError, Result};
pub use chunks::{
    ChunksError, NewChunk, NewPiece, PieceStateMark, PieceSwap, chunk_get, chunk_insert,
    chunk_mark_ready, member_piece_bytes, piece_delete_confirmed, piece_mark_state,
    piece_swap_member, piece_upsert, pieces_of_chunk,
};
pub use files::{
    CommitOutcome, FileListPage, FileListQuery, FileTombstone, FilesError, GenerationCommit,
    LIST_PAGE_MAX_KEYS, NewChunkRef, TombstoneOutcome, commit_generation, file_get, file_revision,
    generation_get, list_live_files, reachable_chunks, refs_of_generation, tombstone_file,
};
pub use model::*;
