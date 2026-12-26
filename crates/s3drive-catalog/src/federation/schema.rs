//! The pool catalog schema: every table, index and the versions that gate them.
//!
//! One step per schema version, in order; the runner in `db` walks `MIGRATIONS`
//! from whatever `PRAGMA user_version` says up to [`SCHEMA_VERSION`], one
//! transaction per step. v1 is the whole schema; v2 is additive — two columns the
//! analytics rollup had nowhere to put — and every v1 file has to stay openable.
//! v3 is additive too while the chunk engine is being built: it adds the chunk
//! tables next to the whole-object ones, so the old federation suite stays green
//! until the cutover swaps the schema to the chunk-only set.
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
pub const SCHEMA_VERSION: u32 = 3;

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

pub(crate) const MIGRATIONS: &[&str] = &[MIGRATION_V1, MIGRATION_V2, MIGRATION_V3];

// v2: what a rollup sampled, next to when it sampled. v1 gave `counters_daily` the
// physical sample and the store's traffic, and nowhere to put the day's own logical
// bytes and object count — so history could never say what a past day held, only
// what it moved. Additive on purpose: a v1 row migrates with zeros, which is exactly
// "nobody rolled this day up yet", and nothing in v1's DDL moves.
pub(crate) const MIGRATION_V2: &str = "
ALTER TABLE counters_daily ADD COLUMN logical_bytes INTEGER NOT NULL DEFAULT 0;
ALTER TABLE counters_daily ADD COLUMN objects INTEGER NOT NULL DEFAULT 0;
";

// v3: the chunk model, additive next to the whole-object tables for the build
// waves. T38 replaces v1+v2+v3 with the chunk-only set, so the old tables stay
// in their v2 shapes here; the three that the chunk state reads next to the old
// code (`reservations`, `placement_counters`, `counters_daily`) only get the
// columns the chunk half needs, appended with defaults. Old rows keep reading
// and writing their v2 columns: chunk reservations leave `object_key` empty and
// put the chunk id in `chunk_id`, placement counts pieces in `pieces`, and a
// daily rollup counts files in `files`. T38 drops the v2 columns.
pub(crate) const MIGRATION_V3: &str = "
CREATE TABLE chunks (                             -- unique chunk content, immutable once ready
  id            TEXT PRIMARY KEY,                 -- ChunkId hex (64 lowercase hex)
  size          INTEGER NOT NULL CHECK (size > 0 AND size <= 67108864),
  checksum      TEXT NOT NULL,                    -- content checksum SHA256:<base64> (s3drive-core::Checksum)
  encoding      TEXT NOT NULL CHECK (encoding IN ('raw','ec-4-2')),
  copies        INTEGER NOT NULL DEFAULT 1 CHECK (copies IN (1,2)),
  block_size    INTEGER NOT NULL CHECK (block_size = 1048576),
  block_digests BLOB NOT NULL,                    -- concat of 32-byte sha256 digests, ceil(size/block_size)
  ready         INTEGER NOT NULL DEFAULT 0 CHECK (ready IN (0,1)),  -- 1 only after VERIFY
  created_at_ms INTEGER NOT NULL,
  CHECK (encoding = 'raw' OR copies = 1),
  CHECK (length(block_digests) = ((size + block_size - 1) / block_size) * 32)
);

CREATE TABLE chunk_pieces (                       -- replaces the old locations table
  chunk_id       TEXT NOT NULL REFERENCES chunks(id) ON DELETE CASCADE,
  piece_index    INTEGER NOT NULL DEFAULT 0,
  role           TEXT NOT NULL CHECK (role IN ('primary','replica','shard')),
  member_id      TEXT NOT NULL REFERENCES members(id),
  physical_key   TEXT NOT NULL,
  key_digest     TEXT NOT NULL,                   -- blake3 of the derivation (member prefix, pool, chunk id, shard)
  endpoint_fingerprint TEXT NOT NULL,
  checksum       TEXT NOT NULL,                   -- SHA256:<base64> of the stored piece bytes (== content checksum for raw)
  member_etag    TEXT,
  member_size    INTEGER,
  state          TEXT NOT NULL CHECK (state IN ('present','unverified','missing','stale')),
  verified_at_ms INTEGER,
  written_at_ms  INTEGER NOT NULL,
  PRIMARY KEY (chunk_id, piece_index, member_id),
  CHECK (piece_index BETWEEN 0 AND 5),
  CHECK (role = 'shard' OR piece_index = 0)       -- raw pieces are whole (index 0); EC uses 0..=5
);
CREATE INDEX chunk_pieces_member ON chunk_pieces(member_id, state);
CREATE INDEX chunk_pieces_physical ON chunk_pieces(member_id, physical_key);
-- invariant 1: one row per shard index, one primary per chunk; mirror-2's
-- primary + replica (different roles) and EC's six shard indices stay legal
CREATE UNIQUE INDEX chunk_pieces_primary_unique ON chunk_pieces(chunk_id)
  WHERE role = 'primary';
CREATE UNIQUE INDEX chunk_pieces_shard_unique ON chunk_pieces(chunk_id, piece_index)
  WHERE role = 'shard';

CREATE TABLE chunk_files (                        -- logical files that are chunked (all pool files)
  file_key        TEXT PRIMARY KEY,               -- ObjectStore key the fs layer uses (s3drive/data/<entry>) or foreign/<member>/<key>
  file_ref        TEXT NOT NULL UNIQUE,           -- blake3(file_key) 64-hex; path-safe control-plane name
  generation      INTEGER NOT NULL DEFAULT 0 CHECK (generation >= 0),
  size            INTEGER NOT NULL DEFAULT 0 CHECK (size >= 0),
  chunk_size      INTEGER NOT NULL CHECK (chunk_size > 0),
  manifest_sha256 TEXT,
  head_etag       TEXT,
  state           TEXT NOT NULL DEFAULT 'live' CHECK (state IN ('live','deleted')),
  created_at_ms   INTEGER NOT NULL,
  modified_at_ms  INTEGER NOT NULL,
  deleted_at_ms   INTEGER,
  CHECK ((generation = 0 AND manifest_sha256 IS NULL)
      OR (generation > 0 AND state = 'deleted')
      OR (generation > 0 AND manifest_sha256 IS NOT NULL))
);
CREATE INDEX chunk_files_state ON chunk_files(state, file_key);

CREATE TABLE chunk_generations (
  file_key          TEXT NOT NULL REFERENCES chunk_files(file_key) ON DELETE CASCADE,
  generation        INTEGER NOT NULL CHECK (generation >= 1),
  manifest_key      TEXT NOT NULL,
  manifest_sha256   TEXT NOT NULL,
  size              INTEGER NOT NULL CHECK (size >= 0),
  chunk_size        INTEGER NOT NULL CHECK (chunk_size > 0),
  chunk_count       INTEGER NOT NULL CHECK (chunk_count >= 0),
  parent_generation INTEGER,
  created_at_ms     INTEGER NOT NULL,
  PRIMARY KEY (file_key, generation)
);

CREATE TABLE chunk_refs (                         -- derived index of manifest references (GC + reads)
  file_key           TEXT NOT NULL REFERENCES chunk_files(file_key) ON DELETE CASCADE,
  generation         INTEGER NOT NULL,
  chunk_index        INTEGER NOT NULL CHECK (chunk_index >= 0),
  chunk_id           TEXT NOT NULL REFERENCES chunks(id),
  size               INTEGER NOT NULL CHECK (size > 0),
  checksum           TEXT NOT NULL,
  encoding           TEXT NOT NULL,
  blocks_digest      TEXT NOT NULL,               -- sha256 hex anchor of the chunk's block digest list
  PRIMARY KEY (file_key, generation, chunk_index),
  FOREIGN KEY (file_key, generation) REFERENCES chunk_generations(file_key, generation) ON DELETE CASCADE
);
CREATE INDEX chunk_refs_chunk ON chunk_refs(chunk_id);

CREATE TABLE piece_journal (                      -- replaces the old whole-object journal
  seq              INTEGER PRIMARY KEY AUTOINCREMENT,
  op               TEXT NOT NULL CHECK (op IN ('write_piece','move_piece','delete_piece','repair_piece')),
  chunk_id         TEXT NOT NULL,
  piece_index      INTEGER NOT NULL DEFAULT 0 CHECK (piece_index BETWEEN 0 AND 5),
  src_member       TEXT, src_physical TEXT, src_etag TEXT,
  dst_member       TEXT, dst_physical TEXT,
  bytes            INTEGER NOT NULL CHECK (bytes > 0),
  checksum         TEXT NOT NULL,                 -- expected SHA256:<base64> of the piece bytes
  state            TEXT NOT NULL CHECK (state IN ('pending','applied','committed','failed','abandoned')),
  attempts         INTEGER NOT NULL DEFAULT 0,
  created_at_ms    INTEGER NOT NULL,
  touched_at_ms    INTEGER NOT NULL,
  detail           TEXT
);
CREATE INDEX piece_journal_open ON piece_journal(state, touched_at_ms);
CREATE INDEX piece_journal_chunk ON piece_journal(chunk_id, seq);

CREATE TABLE chunk_transactions (
  id                 TEXT PRIMARY KEY,           -- uuid v7
  kind               TEXT NOT NULL CHECK (kind IN ('put','multipart','delete','copy')),
  file_key           TEXT NOT NULL,
  file_ref           TEXT NOT NULL,
  upload_id          TEXT,
  base_generation    INTEGER NOT NULL CHECK (base_generation >= 0),
  new_generation     INTEGER NOT NULL CHECK (new_generation = base_generation + 1),
  state              TEXT NOT NULL CHECK (state IN ('prepare','generate','upload','verify','commit','complete','aborted')),
  chunk_size         INTEGER NOT NULL,
  size               INTEGER NOT NULL,
  manifest_key       TEXT,
  manifest_sha256    TEXT,
  control_etag       TEXT,
  detail             TEXT,
  created_at_ms      INTEGER NOT NULL,
  touched_at_ms      INTEGER NOT NULL
);
CREATE INDEX chunk_txn_open ON chunk_transactions(state, touched_at_ms);
CREATE INDEX chunk_txn_file ON chunk_transactions(file_key, created_at_ms);
CREATE UNIQUE INDEX chunk_txn_one_active ON chunk_transactions(file_key, new_generation)
  WHERE state NOT IN ('complete','aborted');

CREATE TABLE chunk_txn_chunks (
  txn_id      TEXT NOT NULL REFERENCES chunk_transactions(id) ON DELETE CASCADE,
  chunk_index INTEGER NOT NULL CHECK (chunk_index >= 0),
  chunk_id    TEXT NOT NULL,
  size        INTEGER NOT NULL CHECK (size > 0),
  checksum    TEXT NOT NULL,
  encoding    TEXT NOT NULL,
  copies      INTEGER NOT NULL CHECK (copies IN (1,2)),
  state       TEXT NOT NULL CHECK (state IN ('planned','uploaded','verified','reused')),
  PRIMARY KEY (txn_id, chunk_index)
);
CREATE INDEX chunk_txn_chunks_chunk ON chunk_txn_chunks(chunk_id);

CREATE TABLE chunk_uploads (                      -- seam multipart; upload_id = \"chk1:<uuid>\"
  upload_id       TEXT PRIMARY KEY,
  file_key        TEXT NOT NULL,
  file_ref        TEXT NOT NULL,
  base_generation INTEGER NOT NULL CHECK (base_generation >= 0),
  new_generation  INTEGER NOT NULL CHECK (new_generation = base_generation + 1),
  base_etag       TEXT,
  chunk_size      INTEGER NOT NULL CHECK (chunk_size > 0),
  protection      TEXT NOT NULL CHECK (protection IN ('single','mirror-2','ec-4-2')),
  state           TEXT NOT NULL CHECK (state IN ('open','completed','aborted')),
  bytes_received  INTEGER NOT NULL DEFAULT 0 CHECK (bytes_received >= 0),
  chunks_finalized INTEGER NOT NULL DEFAULT 0 CHECK (chunks_finalized >= 0),
  spool_dir       TEXT,
  created_at_ms   INTEGER NOT NULL,
  touched_at_ms   INTEGER NOT NULL
);
CREATE INDEX chunk_uploads_open ON chunk_uploads(state, touched_at_ms);
CREATE INDEX chunk_uploads_key ON chunk_uploads(file_key);

CREATE TABLE chunk_upload_parts (
  upload_id    TEXT NOT NULL REFERENCES chunk_uploads(upload_id) ON DELETE CASCADE,
  part_number  INTEGER NOT NULL CHECK (part_number BETWEEN 1 AND 10000),
  etag         TEXT NOT NULL,
  size         INTEGER NOT NULL CHECK (size > 0),
  checksum     TEXT NOT NULL,
  received_at_ms INTEGER NOT NULL,
  PRIMARY KEY (upload_id, part_number)
);

CREATE TABLE chunk_upload_chunks (
  upload_id   TEXT NOT NULL REFERENCES chunk_uploads(upload_id) ON DELETE CASCADE,
  chunk_index INTEGER NOT NULL CHECK (chunk_index >= 0),
  chunk_id    TEXT NOT NULL,
  size        INTEGER NOT NULL CHECK (size > 0),
  checksum    TEXT NOT NULL,
  encoding    TEXT NOT NULL,
  copies      INTEGER NOT NULL CHECK (copies IN (1,2)),
  PRIMARY KEY (upload_id, chunk_index)
);

CREATE TABLE chunk_snapshots (
  id            TEXT PRIMARY KEY,
  name          TEXT UNIQUE,
  state         TEXT NOT NULL DEFAULT 'active' CHECK (state IN ('active','deleting')),
  record_key    TEXT NOT NULL,
  created_at_ms INTEGER NOT NULL
);

CREATE TABLE chunk_snapshot_refs (
  snapshot_id    TEXT NOT NULL REFERENCES chunk_snapshots(id) ON DELETE CASCADE,
  file_key       TEXT NOT NULL,
  generation     INTEGER NOT NULL CHECK (generation >= 1),
  manifest_sha256 TEXT NOT NULL,
  PRIMARY KEY (snapshot_id, file_key),
  FOREIGN KEY (file_key, generation) REFERENCES chunk_generations(file_key, generation)
);

CREATE TABLE chunk_gc_candidates (
  chunk_id       TEXT PRIMARY KEY REFERENCES chunks(id) ON DELETE CASCADE,
  marked_at_ms   INTEGER NOT NULL,
  last_check_ms  INTEGER,
  attempts       INTEGER NOT NULL DEFAULT 0,
  bytes_estimate INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX chunk_gc_due ON chunk_gc_candidates(marked_at_ms);

-- The reused v2 tables gain the chunk columns additively; the old object-side
-- columns (`reservations.object_key`, `placement_counters.objects`,
-- `counters_daily.objects`) stay until the cutover drops them.
ALTER TABLE reservations ADD COLUMN chunk_id TEXT NOT NULL DEFAULT '';
ALTER TABLE reservations ADD COLUMN piece_index INTEGER NOT NULL DEFAULT 0;
CREATE INDEX reservations_chunk ON reservations(chunk_id);
ALTER TABLE placement_counters ADD COLUMN pieces INTEGER NOT NULL DEFAULT 0;
ALTER TABLE counters_daily ADD COLUMN files INTEGER NOT NULL DEFAULT 0;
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
