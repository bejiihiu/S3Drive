//! The pool catalog schema: every table, index and the versions that gate them.
//!
//! One step per schema version, in order; the runner in `db` walks `MIGRATIONS`
//! from whatever `PRAGMA user_version` says up to [`SCHEMA_VERSION`], one
//! transaction per step. v1 is the whole schema; v2 is additive — two columns the
//! analytics rollup had nowhere to put — and every v1 file has to stay openable.
//!
//! A step is a shipped contract once a release carried it: v1's DDL is never edited,
//! only appended to, because a catalog on disk has already run it exactly as it was
//! written.
//!
//! The pragmas a *connection* needs (WAL, `synchronous`, `foreign_keys`,
//! `busy_timeout`) are applied in `db`, not here: `journal_mode` and
//! `synchronous` are per-connection settings, and a migration step should never
//! quietly change how the caller's connection flushes.
//!
//! Four invariants the schema is shaped around, and that the tests pin:
//!
//! 1. `locations` holds at most one row per `(key, member)` — a copy is never
//!    doubled on one member, so a "copies present" count cannot be inflated by
//!    a bug.
//! 2. `journal.dst_physical` is written at intent time, so recovery never has to
//!    recompute a physical key from a key that may have been overwritten since.
//! 3. `capacity.indexed_used` is derived, never authored: every write path that
//!    inserts or deletes a `locations` row adjusts it in the same transaction.
//! 4. `journal` is append-only except for `state`/`attempts`/`touched_at_ms`;
//!    `committed` and `abandoned` are terminal and the recovery scan reads only
//!    the rest.

/// Highest schema version this build understands (`PRAGMA user_version`).
pub const SCHEMA_VERSION: u32 = 2;

/// Format stamp stored in `pool_state.format_version`.
///
/// Deliberately separate from [`SCHEMA_VERSION`]: sqlite can be migrated in
/// place, a snapshot document cannot, so a snapshot from a newer format is
/// refused even when the schema number still matches.
pub const FORMAT_VERSION: u32 = 1;

// v1: the pool's authoritative state. One file per pool, shared by every mount
// of that pool, so it lives beside the mounts rather than inside one. File
// contents never land here — keys, sizes, checksums and the journal only.
pub(crate) const MIGRATION_V1: &str = "
CREATE TABLE pool_state (                    -- exactly one row
  id             INTEGER PRIMARY KEY CHECK (id = 1),
  name           TEXT    NOT NULL,
  epoch          TEXT    NOT NULL,           -- uuid4, new when the catalog is created;
                                             -- a snapshot with another epoch is refused
  seq            INTEGER NOT NULL,           -- last committed journal seq = snapshot watermark
  format_version INTEGER NOT NULL,
  membership_epoch INTEGER NOT NULL DEFAULT 1,
                                             -- monotone counter, NOT the uuid above: bumped when the
                                             -- member set or the placement policy changes. a placement
                                             -- decision carries it, so a member detached after the
                                             -- decision cannot receive the object
  created_at_ms  INTEGER NOT NULL,
  updated_at_ms  INTEGER NOT NULL
);

CREATE TABLE members (
  id            TEXT PRIMARY KEY,            -- MemberId
  provider      TEXT NOT NULL,               -- s3|r2|b2|minio|custom
  endpoint      TEXT NOT NULL,
  region        TEXT NOT NULL,
  bucket        TEXT NOT NULL,
  prefix        TEXT NOT NULL,               -- \"\" allowed, never starts with '/'
  mode          TEXT NOT NULL,               -- managed|attach|import
  weight        INTEGER NOT NULL DEFAULT 1,
  capacity_limit INTEGER,                    -- NULL = no configured limit
  failure_domain TEXT NOT NULL,              -- \"provider:aws\" | \"bucket:...\" | \"named:x\"
  health        TEXT NOT NULL,               -- healthy|degraded|offline|readonly|full
  lifecycle     TEXT NOT NULL,               -- attached|draining|migrating|verifying|detached
  health_at_ms  INTEGER,
  added_at_ms   INTEGER NOT NULL,
  detached_at_ms INTEGER,
  UNIQUE (endpoint, bucket, prefix)
);

CREATE TABLE objects (
  key             TEXT PRIMARY KEY,          -- the federation key (what the fs layer uses)
  size            INTEGER NOT NULL,
  version         INTEGER NOT NULL,          -- pool revision; \"p<version>\" is the etag
  checksum        TEXT,                      -- \"sha256:<base64>\" when known, else NULL
  content_type    TEXT,
  created_at_ms   INTEGER NOT NULL,
  modified_at_ms  INTEGER NOT NULL,
  state           TEXT NOT NULL,             -- live|deleted
  deleted_at_ms   INTEGER,
  copies_expected INTEGER NOT NULL,
  origin          TEXT NOT NULL,             -- created|imported|attached
  CHECK (state IN ('live','deleted')),
  CHECK (version >= 1)
);
CREATE INDEX objects_recent_del  ON objects(deleted_at_ms) WHERE state = 'deleted';

CREATE TABLE locations (
  object_key    TEXT NOT NULL REFERENCES objects(key) ON DELETE CASCADE,
  member_id     TEXT NOT NULL REFERENCES members(id),
  physical_key  TEXT NOT NULL,               -- what the member really stores
  key_digest    TEXT,                        -- blake3 of the derivation (member prefix, pool
                                             -- namespace, entry id). at read/write time the key is
                                             -- DERIVED from those parts and this digest must match
                                             -- it: a mismatch is a typed refusal, never a redirect
                                             -- to another bucket. NULL for imported keys that
                                             -- predate the derivation
  endpoint_fingerprint TEXT,                 -- sha256 of the member endpoint as it was when this
                                             -- copy was written: a member whose endpoint changed
                                             -- identity cannot serve this row
  member_etag   TEXT,                        -- the member's own etag at last verification
  member_size   INTEGER,
  role          TEXT NOT NULL,               -- primary|replica
  state         TEXT NOT NULL,               -- present|missing|unverified|stale
  verified_at_ms INTEGER,
  written_at_ms  INTEGER NOT NULL,
  PRIMARY KEY (object_key, member_id)        -- one copy per member, by construction
);
CREATE INDEX locations_member   ON locations(member_id, state);
CREATE INDEX locations_physical ON locations(member_id, physical_key);

CREATE TABLE journal (
  seq              INTEGER PRIMARY KEY AUTOINCREMENT,
  op               TEXT    NOT NULL,          -- place|move|delete|replicate|import|detach
  object_key       TEXT    NOT NULL,
  src_member       TEXT,
  dst_member       TEXT,
  src_physical     TEXT,
  dst_physical     TEXT,                     -- written at intent time: recovery asks by key
  expected_version INTEGER,
  bytes            INTEGER,
  checksum         TEXT,
  state            TEXT    NOT NULL,          -- pending|applied|committed|failed|abandoned
  attempts         INTEGER NOT NULL DEFAULT 0,
  created_at_ms    INTEGER NOT NULL,
  touched_at_ms    INTEGER NOT NULL,
  detail           TEXT                       -- json: rule, strategy, candidates, error text
);
CREATE INDEX journal_open   ON journal(state, created_at_ms);
CREATE INDEX journal_object ON journal(object_key, seq);

CREATE TABLE capacity (
  member_id        TEXT PRIMARY KEY REFERENCES members(id),
  reported_used    INTEGER,
  reported_at_ms   INTEGER,
  reported_source  TEXT NOT NULL DEFAULT 'none',   -- none|cloudwatch|r2-graphql|b2-usage|minio-admin
  indexed_used     INTEGER NOT NULL DEFAULT 0,     -- Σ size of live locations here
  reserve_floor    INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE reservations (
  id            TEXT PRIMARY KEY,            -- uuid4
  member_id     TEXT NOT NULL REFERENCES members(id),
  object_key    TEXT NOT NULL,
  seq           INTEGER,                     -- owning journal row, NULL before it exists
  bytes         INTEGER NOT NULL,
  created_at_ms INTEGER NOT NULL,
  touched_at_ms INTEGER NOT NULL
);
CREATE INDEX reservations_member ON reservations(member_id);
CREATE INDEX reservations_key    ON reservations(object_key);

CREATE TABLE multipart (
  upload_key       TEXT PRIMARY KEY,         -- \"fed1:<member>:<raw>\" as the seam sees it
  object_key       TEXT NOT NULL,
  member_id        TEXT NOT NULL REFERENCES members(id),
  physical_key     TEXT NOT NULL,
  layout_part_size   INTEGER,
  layout_object_size INTEGER,
  bytes_reserved   INTEGER NOT NULL DEFAULT 0,
  expected_version INTEGER,
  started_at_ms    INTEGER NOT NULL,
  touched_at_ms    INTEGER NOT NULL
);

CREATE TABLE placement_counters (
  member_id      TEXT PRIMARY KEY REFERENCES members(id),
  objects        INTEGER NOT NULL DEFAULT 0,
  last_placed_ms INTEGER
);

CREATE TABLE counters_daily (               -- written by the store, read by analytics
  day         TEXT NOT NULL,                -- \"2026-12-25\" (UTC)
  member_id   TEXT NOT NULL,
  puts        INTEGER NOT NULL DEFAULT 0,
  gets        INTEGER NOT NULL DEFAULT 0,
  deletes     INTEGER NOT NULL DEFAULT 0,
  bytes_written INTEGER NOT NULL DEFAULT 0,
  bytes_read    INTEGER NOT NULL DEFAULT 0,
  physical_sampled INTEGER NOT NULL DEFAULT 0,   -- Σ locations.member_size at rollup time
  PRIMARY KEY (day, member_id)
);
";

pub(crate) const MIGRATIONS: &[&str] = &[MIGRATION_V1, MIGRATION_V2];

// v2: what a rollup sampled, next to when it sampled. v1 gave `counters_daily` the
// physical sample and the store's traffic, and nowhere to put the day's own logical
// bytes and object count — so history could never say what a past day held, only
// what it moved. Additive on purpose: a v1 row migrates with zeros, which is exactly
// "nobody rolled this day up yet", and nothing in v1's DDL moves.
pub(crate) const MIGRATION_V2: &str = "
ALTER TABLE counters_daily ADD COLUMN logical_bytes INTEGER NOT NULL DEFAULT 0;
ALTER TABLE counters_daily ADD COLUMN objects INTEGER NOT NULL DEFAULT 0;
";

// The runner walks `MIGRATIONS` by version, so the table must hold exactly one
// step per version. Bumping `SCHEMA_VERSION` without appending its step is a
// build error here instead of an out-of-bounds index the first time a catalog
// is opened.
const _: () = assert!(
    MIGRATIONS.len() == SCHEMA_VERSION as usize,
    "MIGRATIONS must hold exactly SCHEMA_VERSION steps"
);

/// The SQL for one version step. Compile-time checked table length makes a gap
/// unreachable, but the lookup stays typed instead of indexing a slice at open.
pub(crate) fn migration_step(version: i64) -> super::error::Result<&'static str> {
    usize::try_from(version)
        .ok()
        .and_then(|index| MIGRATIONS.get(index).copied())
        .ok_or(super::error::FederationError::MissingMigration {
            version,
            steps: MIGRATIONS.len(),
            supported: SCHEMA_VERSION,
        })
}
