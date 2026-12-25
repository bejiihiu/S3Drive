//! Snapshots: writing the catalog out in a streamed, bounded-memory document, and
//! restoring an empty catalog from one.
//!
//! A snapshot carries the epoch, the watermark (`seq`), the format version, the
//! members, the live objects with their locations (tombstones pruned) and the tail
//! of the journal. Restoring refuses a document from another epoch, and refuses a
//! snapshot whose `seq` is contradicted by control-area records that came after it
//! — a restore that guesses is worse than one that says what disagrees.
//!
//! Rows are written in batches: a catalog with a million objects is restored on a
//! machine that does not have a million objects' worth of RAM to spare.
//!
//! The rows are in [`crate::federation::model`]. Empty on purpose: the schema and
//! the row types are settled, snapshots are not written yet.
