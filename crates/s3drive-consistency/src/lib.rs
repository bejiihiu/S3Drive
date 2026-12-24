//! Crash recovery, revision-conflict resolution and orphan collection.
//!
//! S3Drive writes can die in three places: the process is killed mid-upload,
//! the network drops right before the commit, or windows shuts down with
//! bytes still staged and nothing remote. This crate is the layer that walks
//! that wreckage on the next start and leaves the journal, the staging
//! registry and the bucket agreeing with each other again.
//!
//! ## the three subsystems
//!
//! - [`RecoveryManager`] — one pass over the metadata journal. every
//!   operation that is not `cleaned` is unfinished business: staged bytes
//!   get resumed or discarded by policy, an interrupted multipart upload
//!   gets aborted once it is past its grace, a `committed` operation that
//!   never reached cleanup gets closed and its staging bytes released.
//! - [`ConflictResolver`] — decides what happens after the bucket rejects a
//!   conditional write with 412 or 409: keep local, keep remote, or park it
//!   for the user. Whichever branch wins, the local revision is copied into
//!   the conflict area *first*, so no decision can be the moment bytes
//!   disappear.
//! - [`OrphanCollector`] — finds staging files nothing references any more
//!   and multipart uploads no live journal operation owns, reports them, and
//!   only deletes/aborts when asked to execute.
//!
//! ## invariants this layer exists to keep
//!
//! - a staging file that is dirty (bytes still owed to the bucket) or pinned
//!   (an upload or recovery is using it) is never deleted by a sweep. the
//!   collector re-reads the row immediately before removal, because the
//!   report it printed may be minutes old.
//! - the local revision is on disk in the conflict area before any conflict
//!   resolution is reported as decided.
//! - every journal operation a pass touches ends in a state the next pass
//!   will not resurrect: `cleaned`, or an operation handed back to the
//!   caller as [`RecoveryAction::ResumeUpload`].
//!
//! ## no timers, no threads
//!
//! every entry point here is an explicit call. there is no background
//! sweeper, no interval, no wakeup — a process that is idle (or a machine
//! that is off) spends nothing on this crate. the caller decides when a
//! recovery pass, a conflict decision or a collection run happens, and can
//! cancel it through the usual [`tokio_util::sync::CancellationToken`].

#![warn(missing_docs)]

pub mod conflict;
pub mod error;
mod observe;
pub mod orphan;
mod time;

pub mod recovery;

pub use conflict::{
    Conflict, ConflictOutcome, ConflictPolicy, ConflictRecord, ConflictResolver, Resolution,
    RevisionRecord,
};
pub use error::{ConsistencyError, Result};
pub use orphan::{Orphan, OrphanCollector, OrphanReport};
pub use recovery::{RecoveryAction, RecoveryManager, RecoveryPolicy, RecoveryReport, StagedPolicy};
