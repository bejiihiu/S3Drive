//! Keyset listing over the live files: the statement behind the store's
//! `list_page`.
//!
//! The cursor is the last item key of the previous page — an entry's key or a
//! common prefix — so pages never overlap and never skip a key. Grouping happens
//! before the cursor filter: a prefix group is emitted once and the next page
//! starts after the prefix, not after the first file inside it.

use rusqlite::Connection;

use crate::federation::model::shown;
use crate::federation::{FederationError, Result as CatalogResult};
use crate::pool::model::{FileRow, MAX_KEY_BYTES, validate_key};

/// Largest number of items one [`list_live_files`] page may return.
pub const LIST_PAGE_MAX_KEYS: usize = 1000;

/// One page request over the live files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileListQuery<'a> {
    /// Only keys starting with this prefix; empty lists the whole pool.
    pub prefix: &'a str,
    /// When set, keys carrying this string after the prefix collapse into a
    /// common prefix (S3's `delimiter`, usually `"/"`).
    pub delimiter: Option<&'a str>,
    /// Exclusive keyset cursor: the `next_after` of the previous page.
    pub after_key: Option<&'a str>,
    /// How many entries plus common prefixes this page may return, `1..=1000`.
    pub max_keys: usize,
}

/// One page of live files, in key order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileListPage {
    /// Rows whose key is not collapsed into a common prefix.
    pub entries: Vec<FileRow>,
    /// Collapsed prefixes, in the same key order as the entries.
    pub common_prefixes: Vec<String>,
    /// Are there more items after this page?
    pub is_truncated: bool,
    /// Cursor for the next page: the last item key this page returned, when the
    /// page was truncated.
    pub next_after: Option<String>,
}

/// List live files by key, keyset-paged and optionally grouped by delimiter.
///
/// `chunk_files.state = 'live'` only: tombstones never show up in a listing. A
/// key equal to a common prefix is listed once, as an entry.
///
/// # Errors
///
/// [`FederationError::InvalidKey`] for a prefix, cursor, delimiter or `max_keys`
/// this catalog cannot hold, sqlite failures, or [`FederationError::CorruptRow`]
/// for a row this build cannot interpret.
pub fn list_live_files(
    conn: &Connection,
    query: &FileListQuery<'_>,
) -> CatalogResult<FileListPage> {
    if query.max_keys == 0 || query.max_keys > LIST_PAGE_MAX_KEYS {
        return Err(FederationError::InvalidKey {
            field: "max_keys",
            value: query.max_keys.to_string(),
            reason: "it must be between 1 and 1000",
        });
    }
    if query.prefix.len() > MAX_KEY_BYTES || query.prefix.chars().any(char::is_control) {
        return Err(FederationError::InvalidKey {
            field: "list prefix",
            value: shown(query.prefix),
            reason: "it is longer than 1024 bytes or carries a control character",
        });
    }
    let delimiter = match query.delimiter {
        Some("") | None => None,
        Some(value) => {
            if value.len() > MAX_KEY_BYTES || value.chars().any(char::is_control) {
                return Err(FederationError::InvalidKey {
                    field: "delimiter",
                    value: shown(value),
                    reason: "it is longer than 1024 bytes or carries a control character",
                });
            }
            Some(value)
        }
    };
    if let Some(after) = query.after_key {
        // a page cursor may be a common prefix, which ends with the delimiter
        // ("/"), so accept one trailing slash beyond the key shape
        let cursor = after.strip_suffix('/').unwrap_or(after);
        validate_key("list cursor", cursor)?;
    }
    let prefix_len =
        i64::try_from(query.prefix.chars().count()).map_err(|_| FederationError::InvalidKey {
            field: "list prefix",
            value: shown(query.prefix),
            reason: "it is longer than 1024 bytes",
        })?;
    // a one-character delimiter adds no characters past its first; a longer one
    // adds the rest so the group key ends with the whole delimiter
    let deliver_extra = delimiter
        .map(|value| i64::try_from(value.chars().count().saturating_sub(1)).unwrap_or(0))
        .unwrap_or(0);
    let limit = i64::try_from(query.max_keys + 1).map_err(|_| FederationError::InvalidKey {
        field: "max_keys",
        value: query.max_keys.to_string(),
        reason: "it must be between 1 and 1000",
    })?;

    let mut statement = conn.prepare(
        "SELECT f.file_key, f.file_ref, f.generation, f.size, f.chunk_size, f.manifest_sha256,
                f.head_etag, f.state, f.created_at_ms, f.modified_at_ms, f.deleted_at_ms,
                g.group_key AS list_group_key
           FROM (
               SELECT group_key, MIN(file_key) AS first_key
                 FROM (
                     SELECT file_key,
                            CASE
                              WHEN :delim IS NULL THEN file_key
                              WHEN instr(substr(file_key, :plen + 1), :delim) > 0
                                THEN substr(file_key, 1,
                                            :plen + instr(substr(file_key, :plen + 1), :delim)
                                            + :extra)
                              ELSE file_key
                            END AS group_key
                       FROM chunk_files
                      WHERE state = 'live'
                        AND file_key >= :prefix
                        AND substr(file_key, 1, :plen) = :prefix
                 ) k
                WHERE (:after IS NULL OR k.group_key > :after)
                GROUP BY group_key
                ORDER BY group_key ASC
                LIMIT :limit
           ) g
           JOIN chunk_files f ON f.file_key = g.first_key
          ORDER BY g.group_key ASC",
    )?;
    let mut rows = statement.query(rusqlite::named_params! {
        ":delim": delimiter,
        ":plen": prefix_len,
        ":extra": deliver_extra,
        ":prefix": query.prefix,
        ":after": query.after_key,
        ":limit": limit,
    })?;

    let mut entries = Vec::new();
    let mut common_prefixes = Vec::new();
    let mut last_group: Option<String> = None;
    let mut extra_item = false;
    while let Some(row) = rows.next()? {
        let group_key: String = row.get("list_group_key")?;
        if entries.len() + common_prefixes.len() >= query.max_keys {
            extra_item = true;
            break;
        }
        let file_key: String = row.get("file_key")?;
        if group_key == file_key {
            entries.push(FileRow::from_row(row)?);
        } else {
            common_prefixes.push(group_key.clone());
        }
        last_group = Some(group_key);
    }
    let is_truncated = extra_item;
    Ok(FileListPage {
        entries,
        common_prefixes,
        is_truncated,
        next_after: if is_truncated { last_group } else { None },
    })
}
