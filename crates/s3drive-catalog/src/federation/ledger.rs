//! The capacity ledger: what each member holds, and the bytes promised to writes
//! that have not landed yet.
//!
//! This file owns `reserve` (checks room against the current numbers inside the
//! same transaction and refuses with those numbers), `release`,
//! `member_capacities`, and the expiry sweep for reservations whose writer died.
//! `capacity.indexed_used` is derived from the location rows and maintained by
//! every write path that inserts or deletes one — this file is the arithmetic, not
//! the only writer.
//!
//! A reservation is the pool's own promise, never a provider's: no S3 endpoint
//! reserves anything for us, so a write that reaches a full bucket is rejected
//! after the bytes were sent. `reported_used` is the provider's figure (daily,
//! physically inclusive of versions and unfinished uploads) and never replaces the
//! admission budget.
//!
//! The rows are in [`crate::federation::model`] (`CapacityRow`, `ReservationRow`).
//! Empty on purpose: the schema and the row types are settled, the ledger is not
//! written yet.
