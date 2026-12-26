//! The chunk pool catalog schema v3: the only catalog schema, every table,
//! index, CHECK and foreign key in one place.
//!
//! A fresh catalog runs [`MIGRATION_V3`] once and stamps `PRAGMA user_version = 3`.
//! There is no migration walk any more: a v1/v2 file is a whole-object catalog
//! and the open refuses it with
//! [`NeedsChunkMigration`](super::error::CatalogError::NeedsChunkMigration),
//! leaving the conversion to `s3drive pool migrate`. The v2 DDL survives only as
//! a frozen fixture in the legacy reader's tests.
//!
//! The pragmas a *connection* needs (WAL, `synchronous`, `foreign_keys`,
//! `busy_timeout`) are applied in `db`, not here.
//!
//! Invariants the schema is shaped around:
//!
//! 1. `chunk_pieces` PK `(chunk_id, piece_index, member_id)`; the partial unique
//!    indexes keep one primary row and one row per shard index per chunk, so
//!    mirror-2 (primary + replica) and EC (six shard indices) stay legal.
//! 2. `capacity.indexed_used` equals the sum of the `chunk_pieces` rows on the
//!    member; every piece insert/delete/swap adjusts it in the same transaction.
//! 3. `chunk_refs` reference committed generations and existing chunks;
//!    `commit_generation` writes the generation, the refs, the file head and the
//!    seq bump in one `IMMEDIATE` transaction.
//! 4. `chunk_transactions` has at most one non-terminal row per
//!    `(file_key, new_generation)` (`chunk_txn_one_active`).
//! 5. `piece_journal` is append-only except `state`/`attempts`/`touched_at_ms`/
//!    `detail`; terminal states never move.
//! 6. `chunks.ready = 1` only after VERIFY; dedup reuse requires `ready = 1`.
//! 7. `chunk_snapshot_refs` reference committed generations; snapshots keep
//!    chunks from GC.
//! 8. No row outside `chunk_pieces`/`chunk_files`/`chunk_generations`/
//!    `chunk_refs` names a member; the old `objects`/`locations` concept does not
//!    exist.

/// Highest schema version this build understands (`PRAGMA user_version`).
pub const SCHEMA_VERSION: u32 = 3;

/// Format stamp stored in `pool_state.format_version`: chunk catalog format 3.
///
/// Deliberately separate from [`SCHEMA_VERSION`]: sqlite could be rebuilt in
/// place, a catalog snapshot cannot, so a snapshot from a newer format is
/// refused even when the schema number still matches.
pub const FORMAT_VERSION: u32 = 3;

/// The whole chunk catalog DDL: the only tables a v3 file holds.
pub(crate) const MIGRATION_V3: &str = "
CREATE TABLE pool_state (                         -- exactly one row
  id                 INTEGER PRIMARY KEY CHECK (id = 1),
  name               TEXT    NOT NULL,
  epoch              TEXT    NOT NULL,
  seq                INTEGER NOT NULL,
  format_version     INTEGER NOT NULL,
  membership_epoch   INTEGER NOT NULL DEFAULT 1,
  created_at_ms      INTEGER NOT NULL,
  updated_at_ms      INTEGER NOT NULL
);

CREATE TABLE members (
  id            TEXT PRIMARY KEY,
  provider      TEXT NOT NULL,
  endpoint      TEXT NOT NULL,
  region        TEXT NOT NULL,
  bucket        TEXT NOT NULL,
  prefix        TEXT NOT NULL,
  mode          TEXT NOT NULL CHECK (mode IN ('managed','import')),
  weight        INTEGER NOT NULL DEFAULT 1,
  capacity_limit INTEGER,
  failure_domain TEXT NOT NULL,
  health        TEXT NOT NULL,
  lifecycle     TEXT NOT NULL,
  health_at_ms  INTEGER,
  added_at_ms   INTEGER NOT NULL,
  detached_at_ms INTEGER,
  UNIQUE (endpoint, bucket, prefix)
);

CREATE TABLE chunks (
  id            TEXT PRIMARY KEY,
  size          INTEGER NOT NULL CHECK (size > 0 AND size <= 67108864),
  checksum      TEXT NOT NULL,
  encoding      TEXT NOT NULL CHECK (encoding IN ('raw','ec-4-2')),
  copies        INTEGER NOT NULL DEFAULT 1 CHECK (copies IN (1,2)),
  block_size    INTEGER NOT NULL CHECK (block_size = 1048576),
  block_digests BLOB NOT NULL,
  ready         INTEGER NOT NULL DEFAULT 0 CHECK (ready IN (0,1)),
  created_at_ms INTEGER NOT NULL,
  CHECK (encoding = 'raw' OR copies = 1),
  CHECK (length(block_digests) = ((size + block_size - 1) / block_size) * 32)
);

CREATE TABLE chunk_pieces (
  chunk_id       TEXT NOT NULL REFERENCES chunks(id) ON DELETE CASCADE,
  piece_index    INTEGER NOT NULL DEFAULT 0,
  role           TEXT NOT NULL CHECK (role IN ('primary','replica','shard')),
  member_id      TEXT NOT NULL REFERENCES members(id),
  physical_key   TEXT NOT NULL,
  key_digest     TEXT NOT NULL,
  endpoint_fingerprint TEXT NOT NULL,
  checksum       TEXT NOT NULL,
  member_etag    TEXT,
  member_size    INTEGER,
  state          TEXT NOT NULL CHECK (state IN ('present','unverified','missing','stale')),
  verified_at_ms INTEGER,
  written_at_ms  INTEGER NOT NULL,
  PRIMARY KEY (chunk_id, piece_index, member_id),
  CHECK (piece_index BETWEEN 0 AND 5),
  CHECK (role = 'shard' OR piece_index = 0)
);
CREATE INDEX chunk_pieces_member ON chunk_pieces(member_id, state);
CREATE INDEX chunk_pieces_physical ON chunk_pieces(member_id, physical_key);
-- invariant 1: one primary per chunk, one row per shard index; mirror-2's
-- primary + replica (different roles) and EC's six shard indices stay legal
CREATE UNIQUE INDEX chunk_pieces_primary_unique ON chunk_pieces(chunk_id)
  WHERE role = 'primary';
CREATE UNIQUE INDEX chunk_pieces_shard_unique ON chunk_pieces(chunk_id, piece_index)
  WHERE role = 'shard';

CREATE TABLE chunk_files (
  file_key        TEXT PRIMARY KEY,
  file_ref        TEXT NOT NULL UNIQUE,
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

CREATE TABLE chunk_refs (
  file_key           TEXT NOT NULL REFERENCES chunk_files(file_key) ON DELETE CASCADE,
  generation         INTEGER NOT NULL,
  chunk_index        INTEGER NOT NULL CHECK (chunk_index >= 0),
  chunk_id           TEXT NOT NULL REFERENCES chunks(id),
  size               INTEGER NOT NULL CHECK (size > 0),
  checksum           TEXT NOT NULL,
  encoding           TEXT NOT NULL,
  blocks_digest      TEXT NOT NULL,
  PRIMARY KEY (file_key, generation, chunk_index),
  FOREIGN KEY (file_key, generation) REFERENCES chunk_generations(file_key, generation) ON DELETE CASCADE
);
CREATE INDEX chunk_refs_chunk ON chunk_refs(chunk_id);

CREATE TABLE piece_journal (
  seq              INTEGER PRIMARY KEY AUTOINCREMENT,
  op               TEXT NOT NULL CHECK (op IN ('write_piece','move_piece','delete_piece','repair_piece')),
  chunk_id         TEXT NOT NULL,
  piece_index      INTEGER NOT NULL DEFAULT 0 CHECK (piece_index BETWEEN 0 AND 5),
  src_member       TEXT, src_physical TEXT, src_etag TEXT,
  dst_member       TEXT, dst_physical TEXT,
  bytes            INTEGER NOT NULL CHECK (bytes > 0),
  checksum         TEXT NOT NULL,
  state            TEXT NOT NULL CHECK (state IN ('pending','applied','committed','failed','abandoned')),
  attempts         INTEGER NOT NULL DEFAULT 0,
  created_at_ms    INTEGER NOT NULL,
  touched_at_ms    INTEGER NOT NULL,
  detail           TEXT
);
CREATE INDEX piece_journal_open ON piece_journal(state, touched_at_ms);
CREATE INDEX piece_journal_chunk ON piece_journal(chunk_id, seq);

CREATE TABLE capacity (
  member_id        TEXT PRIMARY KEY REFERENCES members(id),
  reported_used    INTEGER,
  reported_at_ms   INTEGER,
  reported_source  TEXT NOT NULL DEFAULT 'none',
  indexed_used     INTEGER NOT NULL DEFAULT 0,
  reserve_floor    INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE reservations (
  id            TEXT PRIMARY KEY,
  member_id     TEXT NOT NULL REFERENCES members(id),
  chunk_id      TEXT NOT NULL,
  piece_index   INTEGER NOT NULL DEFAULT 0,
  seq           INTEGER,
  bytes         INTEGER NOT NULL CHECK (bytes > 0),
  created_at_ms INTEGER NOT NULL,
  touched_at_ms INTEGER NOT NULL
);
CREATE INDEX reservations_member ON reservations(member_id);
CREATE INDEX reservations_chunk ON reservations(chunk_id);

CREATE TABLE chunk_transactions (
  id                 TEXT PRIMARY KEY,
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

CREATE TABLE chunk_uploads (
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

CREATE TABLE placement_counters (
  member_id      TEXT PRIMARY KEY REFERENCES members(id),
  pieces         INTEGER NOT NULL DEFAULT 0,
  last_placed_ms INTEGER
);

CREATE TABLE counters_daily (
  day          TEXT NOT NULL,
  member_id    TEXT NOT NULL,
  puts         INTEGER NOT NULL DEFAULT 0,
  gets         INTEGER NOT NULL DEFAULT 0,
  deletes      INTEGER NOT NULL DEFAULT 0,
  bytes_written INTEGER NOT NULL DEFAULT 0,
  bytes_read    INTEGER NOT NULL DEFAULT 0,
  logical_bytes INTEGER NOT NULL DEFAULT 0,
  files         INTEGER NOT NULL DEFAULT 0,
  physical_sampled INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (day, member_id)
);
";
