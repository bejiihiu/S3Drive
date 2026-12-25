//! Listing and copying: a page of the pool's namespace, and a copy across the seam.
//!
//! ## A page comes from the catalog, never from the members
//!
//! A federated `list_page` reads the **catalog**, not the members. Walking member
//! buckets cannot work here and must not be attempted:
//!
//! - a member's bucket holds keys this pool did not write (another pool's prefix, a
//!   previous attach, somebody else's files), and a listing that merged them would
//!   invent objects the catalog cannot route to;
//! - the same key can be on several members (a replica), so a merge would return
//!   duplicates;
//! - a per-member continuation token cannot be combined into one page without asking
//!   every member for every page, which is a fan-out per keystroke.
//!
//! So a page is one indexed range scan of `objects` — already ordered by key, already
//! marked live or tombstoned — and the pool's own listing is a local operation that asks
//! no member anything. That also makes `namespace rebuild` cheap.
//!
//! ## The keyset cursor is the last key, and it never restarts the walk
//!
//! The token is [`TOKEN_PREFIX`] followed by the last key the previous page consumed; the
//! next page returns keys strictly greater than it. Three consequences, all tested:
//!
//! - **a key inserted between two pages** is not returned twice and does not make a later
//!   page skip anything: the cursor is a key, not an offset, so no page shifts under an
//!   insert;
//! - **a token from somewhere else is refused**, never read as "start over". A cursor that
//!   silently means "beginning" is an endless listing, which is the one bug a caller
//!   cannot see from the pages alone;
//! - **two listings of an unchanged catalog are identical**, because nothing in the walk
//!   depends on time, on a member, or on hash order.
//!
//! ## Delimiters collapse, and the count is honest
//!
//! With a `delimiter`, every key whose remainder past `prefix` contains it collapses into
//! one common prefix — the shape a directory listing expects, so a first-level listing
//! returns `photos/`, not a thousand files. Entries and common prefixes share the
//! `max_keys` budget, exactly as `ListObjectsV2` counts them. A page stops only *between*
//! groups: the remaining keys of a group already reported are consumed for free, and a
//! cursor sitting inside a group tells the next page that the group was already reported,
//! so a common prefix never appears on two pages.
//!
//! ## Copy crosses the member seam
//!
//! `copy` may have its source and its destination on different members. It reads the
//! source through the read path (first copy that answers, integrity checked) and writes
//! the destination through the same path a `put` takes: admission, placement, the catalog
//! intent, the reservation, the member write, the commit. A server-side copy is used
//! **only** when the destination member already holds a copy of the source: `CopyObject`
//! is a fact about one bucket, and there is no server-side copy between two providers.
//! Both conditions are answered by the catalog before a byte moves, so a `CreateNew` copy
//! onto a live destination is refused without touching anything.
//!
//! [`write::put`](crate::write::put) is the write path, and `copy` uses it: a copy is a read
//! of the source through the read path and a write of the destination through the write path,
//! so there is one sequence in this crate and not two. There is no server-side copy here —
//! `CopyObject` is a fact about one bucket and a pool has several — so the bytes travel
//! through the process, which is a different price rather than a different result.

use std::time::{Duration, SystemTime};

use rusqlite::{Connection, params};
use s3drive_catalog::federation::objects;
use s3drive_catalog::federation::{FederationError, ObjectRow};
use s3drive_core::{ByteRange, Checksum, ObjectKey, ObjectMetadata, WriteCondition};
use s3drive_pool::path_is_under;
use s3drive_storage::{
    CopyOutcome, CopyRequest, GetRangeRequest, ListPageOutcome, ListRequest, PutRequest,
    StorageError, ensure_not_cancelled,
};
use tokio_util::sync::CancellationToken;

use crate::router::Route;
use crate::{FederatedStore, read, revision, router, write};

/// What every continuation token this store issues starts with.
///
/// A prefix rather than a bare key, so a cursor minted by a member, by a provider or by an
/// older build is refused by name instead of being read as a position.
pub const TOKEN_PREFIX: &str = "fed1:";

// ---------------------------------------------------------------------------
// listing
// ---------------------------------------------------------------------------

/// One page of the pool's namespace, from the catalog.
///
/// # Errors
///
/// [`StorageError::InvalidRequest`] for a request the seam refuses (`max_keys` outside
/// `1..=1000`, a relative prefix rule broken) and for a continuation token this pool did
/// not issue or does not know; [`StorageError::Provider`] with the code `catalog` when the
/// catalog cannot answer, and nothing else — no member is ever asked for a page.
pub async fn list_page(
    store: &FederatedStore,
    request: ListRequest,
    cancel: CancellationToken,
) -> Result<ListPageOutcome, StorageError> {
    ensure_not_cancelled(&cancel)?;
    request.validate()?;

    let scan = Scan {
        prefix: request.prefix,
        delimiter: request.delimiter,
        max_keys: request.max_keys as usize,
        after: decode_token(request.continuation_token.as_deref())?,
        reserved_prefix: store.pool().reserved_prefix.clone(),
    };

    // one query, one page: the catalog read and the walk are the same blocking task, and
    // the inner result carries what only the walk itself can refuse with
    let answered = store
        .catalog()
        .read(move |catalog| catalog.read(|conn| Ok(scan_page(conn, &scan))))
        .await;

    let page = match answered {
        Ok(Ok(page)) => page,
        Ok(Err(ScanRefusal::ForeignToken(token))) => {
            return Err(StorageError::InvalidRequest(format!(
                "the continuation token {token:?} names no key of this pool; a listing is \
                 resumed or refused, never restarted"
            )));
        }
        Ok(Err(ScanRefusal::Catalog(error))) => return Err(catalog_failed(&error)),
        Err(error) => return Err(catalog_failed(&error)),
    };

    let is_truncated = page.next.is_some();
    Ok(ListPageOutcome {
        entries: page.entries,
        common_prefixes: page.common_prefixes,
        next_continuation_token: page.next,
        is_truncated,
    })
}

/// Everything one page depends on, moved into the blocking task.
struct Scan {
    prefix: String,
    delimiter: Option<String>,
    max_keys: usize,
    after: Option<String>,
    reserved_prefix: String,
}

/// A page as the walk computes it: `next` is `None` on the last page.
struct Page {
    entries: Vec<ObjectMetadata>,
    common_prefixes: Vec<String>,
    next: Option<String>,
}

/// The two things the walk can refuse with, kept apart so the caller can tell "your token
/// is not mine" from "the catalog broke".
enum ScanRefusal {
    ForeignToken(String),
    Catalog(FederationError),
}

impl From<FederationError> for ScanRefusal {
    fn from(error: FederationError) -> Self {
        Self::Catalog(error)
    }
}

impl From<rusqlite::Error> for ScanRefusal {
    fn from(error: rusqlite::Error) -> Self {
        Self::Catalog(FederationError::from(error))
    }
}

/// Live rows in `ObjectRow::from_row`'s column order, so the row mapper stays the one
/// place the column list is spelled.
const LIVE_ROWS: &str = "SELECT key, size, version, checksum, content_type, created_at_ms,
        modified_at_ms, state, deleted_at_ms, copies_expected, origin
   FROM objects
  WHERE state = 'live' AND key > ?1
  ORDER BY key";

/// The same query with the bound included, for a page that starts *at* its prefix.
const LIVE_ROWS_FROM: &str = "SELECT key, size, version, checksum, content_type, created_at_ms,
        modified_at_ms, state, deleted_at_ms, copies_expected, origin
   FROM objects
  WHERE state = 'live' AND key >= ?1
  ORDER BY key";

/// Walk one page of live rows, from the cursor forward within the budget.
///
/// The prefix is a *range*, walked until it ends rather than filtered with `LIKE`: the keys
/// come back sorted, so the first key that is not under the prefix is the end of the page,
/// and no pattern decides anything.
fn scan_page(conn: &Connection, scan: &Scan) -> Result<Page, ScanRefusal> {
    if let Some(after) = &scan.after
        && objects::object_get(conn, after)?.is_none()
    {
        // a well-formed cursor naming a key this pool never held: refusing it is the
        // whole point of the token being ours. Accepting it as "start over" would make an
        // endless loop look like a long listing
        return Err(ScanRefusal::ForeignToken(after.clone()));
    }

    // a cursor inside a collapsed group means that group was already reported
    let mut last_prefix = scan.after.as_deref().and_then(|key| collapse(scan, key));
    let (bound, inclusive) = lower_bound(scan);

    let mut statement = conn.prepare(if inclusive { LIVE_ROWS_FROM } else { LIVE_ROWS })?;
    let mut rows = statement.query(params![bound])?;

    let mut entries = Vec::new();
    let mut common_prefixes: Vec<String> = Vec::new();
    let mut emitted = 0_usize;
    let mut consumed: Option<String> = None;
    let mut truncated = false;

    while let Some(row) = rows.next()? {
        let object = ObjectRow::from_row(row)?;
        let key = object.key.clone();
        if !key.starts_with(scan.prefix.as_str()) {
            // sorted: the first key past the prefix ends the walk
            break;
        }
        if path_is_under(&key, &scan.reserved_prefix) {
            // a control key is not a user object, whatever a row says
            consumed = Some(key);
            continue;
        }
        if let Some(prefix) = collapse(scan, &key) {
            if last_prefix.as_deref() == Some(prefix.as_str()) {
                // another key of a group this page already reported: it costs nothing and
                // must not be reported twice
                consumed = Some(key);
                continue;
            }
            if emitted == scan.max_keys {
                truncated = true;
                break;
            }
            common_prefixes.push(prefix.clone());
            last_prefix = Some(prefix);
            emitted += 1;
            consumed = Some(key);
            continue;
        }
        if emitted == scan.max_keys {
            truncated = true;
            break;
        }
        match entry_of(&object) {
            Ok(entry) => {
                entries.push(entry);
                emitted += 1;
            }
            Err(error) => tracing::warn!(
                key = %key,
                error = %error,
                "a catalog key this build cannot address is not listed"
            ),
        }
        consumed = Some(key);
    }

    let next = match consumed {
        Some(key) if truncated => Some(encode_token(&key)),
        _ => None,
    };
    Ok(Page {
        entries,
        common_prefixes,
        next,
    })
}

/// Where the scan starts, and whether the bound itself is part of the page.
///
/// A cursor past the prefix wins; otherwise the prefix itself is the lower bound, which is
/// what keeps a listing of `photos/` out of the rows of `photos2/`.
fn lower_bound(scan: &Scan) -> (String, bool) {
    match &scan.after {
        Some(after) if after.as_str() >= scan.prefix.as_str() => (after.clone(), false),
        _ if scan.prefix.is_empty() => (scan.after.clone().unwrap_or_default(), false),
        _ => (scan.prefix.clone(), true),
    }
}

/// The common prefix `key` collapses into under the delimiter, when it has one.
fn collapse(scan: &Scan, key: &str) -> Option<String> {
    let delimiter = scan.delimiter.as_deref()?;
    let rest = key.strip_prefix(scan.prefix.as_str())?;
    let position = rest.find(delimiter)?;
    let mut collapsed = String::with_capacity(scan.prefix.len() + position + delimiter.len());
    collapsed.push_str(&scan.prefix);
    collapsed.push_str(&rest[..position + delimiter.len()]);
    Some(collapsed)
}

/// One live row as the layer above sees a file: the pool's size, revision, digest and time.
///
/// A catalog row whose key this build cannot address (an empty segment, a backslash, a
/// drive letter — `ObjectKey` is narrower than the catalog's own key rule) is not an entry
/// the filesystem could open, so it is skipped for the page rather than failing it: one
/// unusable row must not take a whole directory listing down.
fn entry_of(object: &ObjectRow) -> Result<ObjectMetadata, s3drive_core::CoreError> {
    let key = ObjectKey::new(object.key.clone())?;
    let mut metadata = ObjectMetadata::new(key, object.size, revision::revision_of(object.version));
    metadata.checksum = core_checksum(object.checksum.as_ref());
    metadata.last_modified = system_time(object.modified_at_ms);
    Ok(metadata)
}

/// The catalog's checksum in the provider type, when the algorithm is one this build knows.
/// An unknown tag is `None`: a checksum nobody can compute is not a checksum.
fn core_checksum(stored: Option<&s3drive_catalog::federation::Checksum>) -> Option<Checksum> {
    let stored = stored?;
    let algorithm = s3drive_core::algorithm_of_tag(&stored.algorithm)?;
    Checksum::new(algorithm, stored.value.clone()).ok()
}

/// The catalog's time, when a host clock can represent it.
fn system_time(ms: u64) -> Option<SystemTime> {
    SystemTime::UNIX_EPOCH.checked_add(Duration::from_millis(ms))
}

/// The cursor one page hands to the next: the envelope plus the last key it consumed.
fn encode_token(key: &str) -> String {
    let mut token = String::with_capacity(TOKEN_PREFIX.len() + key.len());
    token.push_str(TOKEN_PREFIX);
    token.push_str(key);
    token
}

/// Read a cursor back, refusing anything this store did not mint.
fn decode_token(raw: Option<&str>) -> Result<Option<String>, StorageError> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    match raw.strip_prefix(TOKEN_PREFIX) {
        Some(key) if !key.is_empty() => Ok(Some(key.to_owned())),
        _ => Err(StorageError::InvalidRequest(format!(
            "the continuation token {raw:?} was not issued by this store"
        ))),
    }
}

// ---------------------------------------------------------------------------
// copy
// ---------------------------------------------------------------------------

/// Copy one pool object to another key: read the source, write the destination.
///
/// Two halves, and neither is a second implementation of a write. The source is read
/// through the read path — the first copy that answers, the whole object, verified against
/// the catalog's digest — and the destination goes through [`write::put`], so a copy gets
/// exactly the treatment a write gets: admission, placement (for a new key), the intent,
/// the reservation, the member write, the catalog commit, and the replication policy. A
/// copy of a live key is an overwrite, so it lands on the destination's own primary and
/// placement is not asked (§5.6); a copy to a new key is placed like any other write.
///
/// Three things are refused from the catalog before a byte moves: a control key on either
/// side, a source the catalog does not hold, and a destination condition that cannot hold
/// (`CreateNew` over a live key, a revision the destination is not at). The commit would
/// refuse the condition too; asking first turns a member write that had to be undone into
/// one query and no request.
///
/// There is no server-side copy here, on purpose: `CopyObject` is a fact about one bucket,
/// and this store has no single bucket. The seam's request carries no member, so "copy
/// inside the destination's bucket" would be a second write path — the very sequence this
/// module stopped carrying. Bytes travel through the process instead, which is a different
/// price for the same result; a large object belongs on the multipart path anyway.
///
/// # Errors
///
/// [`StorageError::NotFound`] when the catalog does not know the source — no placement
/// decision is taken and no member is asked; [`StorageError::PreconditionFailed`] when
/// either condition names a revision the catalog does not hold, or when a `CreateNew` would
/// replace a live destination (nothing is written in either case);
/// [`StorageError::InvalidRequest`] for a control key, a provider etag in a condition, or a
/// catalog row this build cannot spell; [`StorageError::InsufficientCapacity`] when the
/// chosen member has no room; [`StorageError::Unavailable`] when no copy of the source can be
/// read; [`StorageError::Provider`] with the code `catalog` when the pool's own bookkeeping
/// refuses.
pub async fn copy(
    store: &FederatedStore,
    request: CopyRequest,
    cancel: CancellationToken,
) -> Result<CopyOutcome, StorageError> {
    ensure_not_cancelled(&cancel)?;
    for key in [&request.source, &request.destination] {
        if store.pool().is_reserved(key.as_str()) {
            return Err(StorageError::InvalidRequest(format!(
                "{} is a control key: the pool's locks and records are not namespace objects \
                 and are not copied through it",
                key.as_str()
            )));
        }
    }

    // the source has to be a live object the catalog knows; a key it does not know is
    // absent without a placement decision, exactly as a read would answer
    let source = match route_or_storage(store, &request.source).await? {
        Route::Object(object) => object.object,
        _ => {
            return Err(StorageError::NotFound {
                key: request.source.clone(),
            });
        }
    };
    // the source condition is a pool condition: its grammar and the version it names are
    // answered before a byte moves
    revision::read_condition(&request.source_condition, source.version, None)?;

    // the destination's row decides its condition, and decides it early enough that a
    // refusal costs one query instead of a member write that has to be walked back
    let existing = destination_row(store, &request.destination).await?;
    check_destination(&request.condition, existing.as_ref())?;

    let bytes = read::get_range(
        store,
        GetRangeRequest {
            key: request.source.clone(),
            range: ByteRange::open_ended(0),
            condition: request.source_condition,
            // the read path fills the whole-object digest itself; a copy does not
            // second-guess which slice a checksum describes
            expected_checksum: None,
        },
        cancel.clone(),
    )
    .await?;
    let served = bytes.data.len() as u64;
    if served != source.size {
        // the catalog's size is the pool's own claim; a copy that recorded it while fewer
        // bytes landed would hand the next reader a file with a hole at the end
        return Err(StorageError::provider(
            Some("federation".to_owned()),
            format!(
                "the source copy of {} served {served} bytes and the catalog records {}",
                request.source.as_str(),
                source.size
            ),
        ));
    }

    let written = write::put(
        store,
        PutRequest {
            key: request.destination.clone(),
            data: bytes.data,
            condition: request.condition,
            // the member is not asked to verify a digest it may not support: the bytes were
            // just checked here, and the commit records the digest it computed
            checksum: None,
            content_type: source.content_type,
        },
        cancel,
    )
    .await?;

    Ok(CopyOutcome {
        key: request.destination,
        revision: written.revision,
    })
}

/// One key's row, tombstone included.
///
/// A tombstone comes back (with no copies worth listing) on purpose: the caller has to be
/// able to tell "never existed" from "deleted", and a deleted key's destination condition
/// is answered differently from a missing one.
async fn destination_row(
    store: &FederatedStore,
    key: &ObjectKey,
) -> Result<Option<ObjectRow>, StorageError> {
    let lookup = key.as_str().to_owned();
    store
        .catalog()
        .read(move |catalog| catalog.read(|conn| objects::object_get(conn, &lookup)))
        .await
        .map_err(|error| catalog_failed(&error))
}

/// Answer the destination's condition from the catalog, before anything is written.
///
/// This is the check `commit_put` makes inside its transaction, asked early so that a
/// `CreateNew` copy onto a live destination costs one query and no bytes. The commit stays
/// the authority: a destination that changes in between is still refused there.
fn check_destination(
    condition: &WriteCondition,
    existing: Option<&ObjectRow>,
) -> Result<(), StorageError> {
    match existing.filter(|row| !row.is_deleted()) {
        Some(row) => {
            if condition.is_create_new() {
                return Err(StorageError::PreconditionFailed);
            }
            revision::write_condition(condition, row.version, None).map(|_| ())
        }
        None => match condition {
            WriteCondition::Unconditional | WriteCondition::CreateNew => Ok(()),
            // nothing live to match, so a condition naming a revision cannot hold
            _ => Err(StorageError::PreconditionFailed),
        },
    }
}

// ---------------------------------------------------------------------------
// shared pieces
// ---------------------------------------------------------------------------

async fn route_or_storage(store: &FederatedStore, key: &ObjectKey) -> Result<Route, StorageError> {
    router::route(store, key)
        .await
        .map_err(|error| catalog_failed(&error))
}

/// A catalog failure is not a member's fault and not the caller's: it is reported in the
/// provider class with the code saying where it came from, which also keeps it out of the
/// retry ladder (only provider codes that mean "come back" are retryable).
fn catalog_failed(error: &(impl std::fmt::Display + ?Sized)) -> StorageError {
    StorageError::provider(Some("catalog".to_owned()), error.to_string())
}
