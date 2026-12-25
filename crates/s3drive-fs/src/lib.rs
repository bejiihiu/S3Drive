//! The file engine: windows file semantics over the namespace index, a block
//! cache and one object store.
//!
//! this is the layer the WinFsp adapter drives. it owns three things the
//! layers below it deliberately do not:
//!
//! - **open state** ([`FileHandle`]): a cursor, an access mode, and the
//!   per-entry staging that all handles on the same file share;
//! - **the commit path** (`commit` and `multipart` modules): staged bytes -> one
//!   conditional put for a small file, a resumable multipart upload otherwise ->
//!   one sqlite transaction that lands the journal and the entry together;
//! - **recovery** ([`FileEngine::recover`]): whatever a crash left open in
//!   the journal gets finished, resumed or rolled back -- never guessed. on a
//!   mount, `s3drive_consistency::RecoveryManager` is the entry point and this
//!   scan is the offline one; the two settle an operation the bucket already
//!   accepted identically (release the staging copy, close the journal, leave
//!   the entry's revision alone).
//!
//! ## durability model
//!
//! one sentence: **staging is the only copy of dirty bytes, and the cache
//! only ever serves committed content.**
//!
//! - a write goes to staging, is `sync_data`'d, and only then recorded in the
//!   staging registry. the reverse order would let a crash leave a "dirty"
//!   range full of holes, which recovery would faithfully upload.
//! - a read of a clean block comes from the cache under the entry's committed
//!   revision; a read of a dirty block comes from staging, which holds the
//!   block's *complete* content (its committed bytes were pulled in before
//!   the partial overwrite happened). there is no "half-mine" block.
//! - a commit journals `pending -> staged -> uploading`, uploads, and only
//!   then runs `commit_file` -- journal `uploading -> committed` plus the
//!   entry's new size/revision in one transaction. a conflict before that
//!   point keeps staging and leaves the journal open.
//! - staging is the *writer's* copy of the file, and three things follow from
//!   that. only a handle that may write adopts a staging file left behind by
//!   an earlier run; only a handle that may write -- or one that opened while
//!   a writer of this engine still holds the entry -- reads staged bytes;
//!   and only the close of the last writer publishes them. a read-only handle
//!   reads the committed revision at the committed size, its `flush` has
//!   nothing to do, and its `close` commits nothing and cannot be handed the
//!   commit's conflict. a read is never a write, and bytes a crashed run
//!   never confirmed cannot be published by somebody who merely looked at the
//!   file: they wait for a writer or for recovery.
//! - nothing in the cache is invalidated on commit because nothing in the
//!   cache was ever written: the new revision is a new key, and the old key
//!   names bytes that are still what they say they are.
//! - a staging file that lost bytes from outside (a cleaner, a bad sector) is
//!   refused, never repaired: its real length is compared with the registry's
//!   and a short file is [`FsError::StagingCorrupt`]. stretching it back to
//!   the recorded size would upload the gap as zeros, and a silent rollback
//!   would erase the only local copy while hiding that anything went wrong.
//!   recovery therefore reports the operation as failed and leaves it open;
//!   the row is still dirty, so the eviction and orphan sweeps leave the file
//!   alone and the damage is still there for a person to look at.
//!
//! so the worst-case crash loses writes nobody was told were durable, and
//! never corrupts a committed object or serves stale bytes as current.
//!
//! ## capability gate
//!
//! reads are unconditional and guarded by comparing the revision the store
//! reports with the one the block key was minted for (`fetcher`). writes are
//! a different matter: an unconfirmed `If-Match` that a provider ignores is
//! exactly the silent overwrite the condition exists to prevent, so a commit
//! (or a delete) that needs a condition fails with
//! [`FsError::ConditionalWritesUnavailable`] unless the provider confirmed
//! conditional writes or the caller explicitly opted into unconditional
//! commits in [`EngineConfig`].
//!
//! the shape of the upload is a capability too. a commit that does not fit
//! one put needs the multipart lifecycle, so an endpoint that never confirmed
//! one is refused with [`FsError::MultipartUnavailable`] before an upload is
//! started -- not after the whole file went out.
//!
//! ## lock ordering
//!
//! `entries` -> `OpenEntry::state` -> `index`, never the other way around.
//! the index mutex is a leaf: nothing held inside it takes another lock. that
//! is what lets an entry lock stay held across a network fetch (which needs
//! the index to resolve an object key) without inventing a deadlock.
//!
//! ## what is deliberately not here
//!
//! renames and moves (the bucket side is a multi-object copy with no atomic
//! story) and listings that merge the index with a bucket listing. see
//! `engine` module docs; the engine exposes what the adapter can serve
//! honestly today.

#![warn(missing_docs)]

mod catalog;
mod commit;
mod conflict;
mod delete;
pub mod engine;
pub mod error;
pub mod fetcher;
pub mod handle;
mod io;
pub mod metadata;
mod multipart;
mod observe;
pub mod recovery;
mod rename;
mod revalidate;
mod single;
mod staging;

pub use conflict::ConflictSide;
pub use delete::DeleteOutcome;
pub use engine::{
    DEFAULT_PART_SIZE, DEFAULT_PUT_THRESHOLD, DEFAULT_REVALIDATE_TTL, EngineConfig, FileEngine,
    MIN_PART_SIZE, SetTimes,
};
pub use error::{ConflictCopies, FsError, Result};
pub use fetcher::{StoreBlockFetcher, block_fetcher};
pub use handle::{Access, FileHandle};
pub use metadata::{MetadataStore, SharedIndex, shared_index};
pub use recovery::{RecoveryFailure, RecoveryReport};
pub use s3drive_catalog::CatalogEntry;
