//! The pool's global object catalog: identity, locations, the intent journal and
//! the capacity ledger of one storage pool.
//!
//! A pool is several S3-compatible buckets seen as one volume, so the map from a
//! pool object to the physical copies of its bytes cannot live in a mount's
//! index: it is shared by every mount of that pool and it has to outlive them. It
//! gets its own SQLite file — `<data dir>/pools/<pool>/catalog.db`, WAL,
//! `PRAGMA user_version` migrations — owned by `PoolCatalog`. Deliberately not
//! the mount's `index.db`: merging two migration histories into one file is how
//! schemas rot.
//!
//! ## The revision is the pool's, not a member's
//!
//! The layer above the store sends a revision back as a write condition and
//! compares etags byte for byte, so a member's etag must never reach it: a move
//! between members would then look like somebody else changed the file. The pool
//! renders its own revision instead — `"p<version>"`, including the quotes —
//! from `objects.version`, and keeps the member's etag in the location row. A move
//! does not change the revision; a member-side change cannot forge a conflict.
//!
//! ## Where the code goes
//!
//! Each file owns one responsibility, and adding to this catalog means opening the
//! one that already owns the idea:
//!
//! | file | owns |
//! |---|---|
//! | [`schema`] | the DDL of every table and index, `SCHEMA_VERSION`, `FORMAT_VERSION` |
//! | [`db`] | `PoolCatalog`, `PoolMeta`: opening, pragmas, migrations, `pool_state`, the membership epoch |
//! | [`model`] | one row struct per table, the enums the schema spells, key/member validation |
//! | [`error`] | `FederationError`: schema refusals and value refusals |
//! | `objects` | object and location rows: `object_get`, `locations_of`, `commit_put`, `commit_delete`, `swap_location`, the pool conditions |
//! | `journal` | the intent journal: `NewIntent`, `begin_intent`, `finish_intent`, `open_intents`, the legal transitions |
//! | `ledger` | the capacity numbers and reservations: `reserve`, `release`, `member_capacities`, the expiry sweep |
//! | `multipart` | the upload map and the `fed1:<member>:<raw>` codec |
//! | `snapshot` | snapshot write and restore |
//! | `control` | the control area over `Arc<dyn ObjectStore>`: records, snapshot lookup, compaction |
//! | [`counters`] | the day's traffic per member: the only writer of `counters_daily`'s traffic columns |
//! | [`registry`] | the `members` table: `sync_members` from the pool document, `members`, `member` |
//!
//! Row structs are row *mappers* and nothing else: `from_row` takes a
//! `&rusqlite::Row`, so the same mapping serves a statement on a `&Connection` and
//! one on a `&Transaction`. The store crate (T14) will grow a
//! `PoolCatalog::with_write<F>(&mut self, f: F)` that hands a `&mut Transaction` to
//! a closure; that is deliberate and not implemented here, and no helper in this
//! tree needs to know about it.
//!
//! The `objects`/`journal`/`ledger`/`multipart`/`snapshot`/`control` modules are
//! empty on purpose and compile that way: an empty module with a doc comment is a
//! boundary, not a stub. The rows they will read and write are already in
//! [`model`], so the schema and the types do not move under them.
//!
//! ## What this is not
//!
//! - no timers and no threads: every entry point is an explicit call, and the
//!   caller supplies `now_ms` rather than the catalog reading a clock;
//! - no placement, no rebalancing, no analytics: those are other crates, and this
//!   one only stores what they decide;
//! - no network: the catalog is local and authoritative. The control-area mirrors
//!   and the recovery records are the one place bytes leave the machine, and that
//!   is [`control`]'s job.

pub mod control;
pub mod counters;
pub mod db;
pub mod error;
pub mod journal;
pub mod ledger;
pub mod model;
pub mod multipart;
pub mod objects;
pub mod registry;
pub mod schema;
pub mod snapshot;

pub use db::{PoolCatalog, PoolMeta};
pub use error::{FederationError, Result};
pub use model::*;
pub use registry::{HealthChange, SyncReport};
