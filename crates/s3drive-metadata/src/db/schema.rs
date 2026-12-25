//! The SQL schema: every table, index and column this crate understands.
//!
//! one step per version, in order; the migration runner walks [`MIGRATIONS`]
//! from whatever `PRAGMA user_version` says up to [`SCHEMA_VERSION`], so a
//! step that is inserted in the middle moves every later version with it.

/// Highest schema version this build understands.
pub const SCHEMA_VERSION: i64 = 4;

// v1: the whole schema. entries mirrors the namespace crate's EntryRecord
// field for field (plus the case-fold key the unique index needs), journal
// is the crash-recovery source of truth, staging tracks pin/dirty state so
// eviction can never eat un-uploaded bytes. file *contents* never land
// here — no blobs, metadata only.
pub(crate) const MIGRATION_V1: &str = "
CREATE TABLE entries (
    id          TEXT PRIMARY KEY,
    parent_id   TEXT REFERENCES entries(id) ON DELETE RESTRICT,
    name        TEXT NOT NULL,
    name_fold   TEXT NOT NULL,
    kind        TEXT NOT NULL CHECK (kind IN ('file', 'directory')),
    size        INTEGER NOT NULL CHECK (size >= 0),
    created_at  INTEGER NOT NULL,
    accessed_at INTEGER NOT NULL,
    modified_at INTEGER NOT NULL,
    etag        TEXT,
    version_id  TEXT,
    object_key  TEXT NOT NULL,
    state       TEXT NOT NULL CHECK (state IN ('active', 'delete-pending'))
);
CREATE INDEX idx_entries_parent_name_fold ON entries(parent_id, name_fold);
CREATE UNIQUE INDEX idx_entries_surrogate
    ON entries(parent_id, name_fold) WHERE parent_id IS NOT NULL;
CREATE INDEX idx_entries_state ON entries(state);
CREATE INDEX idx_entries_parent ON entries(parent_id);

CREATE TABLE journal_operations (
    id            TEXT PRIMARY KEY,
    entry_id      TEXT NOT NULL REFERENCES entries(id) ON DELETE CASCADE,
    object_key    TEXT NOT NULL,
    op_type       TEXT NOT NULL CHECK (op_type IN ('put', 'delete')),
    base_etag     TEXT,
    base_version_id TEXT,
    local_etag    TEXT,
    local_version_id TEXT,
    staging_path  TEXT,
    state         TEXT NOT NULL CHECK (state IN ('pending', 'staged', 'uploading', 'committed', 'cleaned')),
    retry_count   INTEGER NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
    created_at    INTEGER NOT NULL,
    updated_at    INTEGER NOT NULL
);
CREATE INDEX idx_journal_state ON journal_operations(state);
CREATE INDEX idx_journal_entry ON journal_operations(entry_id);
CREATE INDEX idx_journal_state_updated ON journal_operations(state, updated_at);

CREATE TABLE staging_files (
    path         TEXT PRIMARY KEY,
    entry_id     TEXT REFERENCES entries(id) ON DELETE SET NULL,
    size         INTEGER NOT NULL CHECK (size >= 0),
    dirty        INTEGER NOT NULL DEFAULT 1 CHECK (dirty IN (0, 1)),
    dirty_ranges TEXT NOT NULL DEFAULT '[]',
    pinned       INTEGER NOT NULL DEFAULT 0 CHECK (pinned IN (0, 1)),
    updated_at   INTEGER NOT NULL
);
CREATE INDEX idx_staging_dirty ON staging_files(dirty);
CREATE INDEX idx_staging_pinned ON staging_files(pinned);
CREATE INDEX idx_staging_entry ON staging_files(entry_id);

CREATE TABLE meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
";

// v2: journal lookups by age (recovery scans) got their own index. small,
// boring, and exactly the kind of step the runner exists to prove works.
pub(crate) const MIGRATION_V2: &str = "
CREATE INDEX idx_journal_created ON journal_operations(created_at);
";

// v3: a multipart upload becomes resumable state, not just a momentary call
// sequence. the journal remembers which provider upload an operation is
// writing into, how the file was cut, and which parts the provider already
// accepted -- so the next attempt uploads the missing parts instead of the
// whole object. all four columns are nullable/defaulted, which is what makes
// a v2 database open as a v3 one with nothing to backfill: rows written by an
// older build simply have no multipart state.
pub(crate) const MIGRATION_V3: &str = "
ALTER TABLE journal_operations ADD COLUMN upload_id TEXT;
ALTER TABLE journal_operations ADD COLUMN parts_done TEXT NOT NULL DEFAULT '[]';
ALTER TABLE journal_operations ADD COLUMN object_size INTEGER;
ALTER TABLE journal_operations ADD COLUMN part_size INTEGER;
";

// v4: the accepted parts of a multipart upload get their own table. v3 kept
// them as a JSON array on the operation row, so recording part N rewrote the
// whole list: quadratic writes, and a ~1 MB blob to update by part 10k. One
// row per part is the same data at O(1) per part, read back with one SELECT.
// `parts_done` stays as an empty legacy column -- the backfill below empties it
// so nothing can read a stale list against the new one.
pub(crate) const MIGRATION_V4: &str = "
CREATE TABLE journal_parts (
    op_id       TEXT NOT NULL REFERENCES journal_operations(id) ON DELETE CASCADE,
    part_number INTEGER NOT NULL CHECK (part_number >= 1),
    etag        TEXT NOT NULL,
    size        INTEGER NOT NULL CHECK (size >= 0),
    checksum    TEXT,
    PRIMARY KEY (op_id, part_number)
);
INSERT OR REPLACE INTO journal_parts(op_id, part_number, etag, size, checksum)
SELECT j.id,
       json_extract(p.value, '$.part_number'),
       json_extract(p.value, '$.etag'),
       json_extract(p.value, '$.size'),
       json_extract(p.value, '$.checksum')
FROM journal_operations AS j,
     json_each(CASE WHEN json_valid(j.parts_done) THEN j.parts_done ELSE '[]' END) AS p
WHERE json_extract(p.value, '$.part_number') IS NOT NULL
  AND json_extract(p.value, '$.etag') IS NOT NULL
  AND json_extract(p.value, '$.size') IS NOT NULL;
UPDATE journal_operations SET parts_done = '[]';
";

pub(crate) const MIGRATIONS: &[&str] = &[MIGRATION_V1, MIGRATION_V2, MIGRATION_V3, MIGRATION_V4];

// The runner walks `MIGRATIONS` by version, so the table has to hold exactly
// one step per version. Bumping `SCHEMA_VERSION` without appending its step is
// a build error here rather than an out-of-bounds index the first time some
// database is opened.
const _: () = assert!(
    MIGRATIONS.len() as i64 == SCHEMA_VERSION,
    "MIGRATIONS must hold exactly SCHEMA_VERSION steps"
);
