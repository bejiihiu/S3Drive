//! Object rows and location rows: what a pool object is, and where its bytes are.
//!
//! This file owns the statements that change those rows: `object_get`,
//! `locations_of`, `commit_put` (atomic — object version bump, location upsert and
//! reservation release in one transaction), `commit_delete`, `swap_location`, and
//! the pool conditions (`CreateNew` / `MatchEtag("\"pN\"")` / `Unconditional`)
//! checked against `objects.version`. A condition that does not hold rolls the
//! whole transaction back: no location row, no version bump, nothing to clean up
//! afterwards.
//!
//! Two rules that come from the schema and are not negotiable here: a member holds
//! at most one copy of an object (`PRIMARY KEY (object_key, member_id)`), and
//! every insert or delete of a location row adjusts `capacity.indexed_used` in the
//! same transaction — the ledger is derived, never authored.
//!
//! The rows themselves are in [`crate::federation::model`]. Empty on purpose: the
//! schema and the row types are settled, these write paths are not written yet.
