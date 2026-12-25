//! The control area in one member's bucket: the off-machine copy of the journal
//! and the snapshots, used for recovery after the machine is gone.
//!
//! Records are written *after* the local commit and are best-effort by design, with
//! the count of records behind reported to the caller — the same honesty the
//! namespace mirror already has ("the freshest it can be is every change that
//! landed"). Every call takes a `CancellationToken` and an `Arc<dyn ObjectStore>`;
//! nothing here opens a connection or spawns a thread.
//!
//! This file owns `write_record`, `latest_snapshot`, `records_since` and
//! `compact_before`. The control prefix is pinned to the pool's control member and
//! never follows placement policy — two mounts of one pool must not disagree about
//! where the journal lives.
//!
//! Empty on purpose: the schema and the row types are settled, the control area is
//! not written yet.
