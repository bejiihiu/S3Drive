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
//! [`write`](crate::write) owns that same sequence for `put`. This module does not call
//! it: `write::put` is a contract, not a body yet, so the sequence is written out here and
//! `copy` is its second caller. When `write::put` lands, the middle of [`copy`] should
//! become a call to it — the intent, the reservation and the commit are the same steps.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use rusqlite::{Connection, params};
use s3drive_capacity::{AdmissionRequest, CapacityError, PoolLimits, admit, free_of, member_total};
use s3drive_catalog::federation::journal::{self, IntentDetail, IntentOutcome, NewIntent};
use s3drive_catalog::federation::ledger::{
    LedgerError, MemberLimit, NewReservation, ReservationId,
};
use s3drive_catalog::federation::objects::{self, CommittedLocation, CommittedPut};
use s3drive_catalog::federation::{
    FederationError, JournalOp, LocationRole, LocationRow, LocationState, ObjectOrigin, ObjectRow,
    PoolCatalog,
};
use s3drive_core::{ByteRange, Checksum, ObjectKey, ObjectMetadata, WriteCondition};
use s3drive_pool::{
    MemberId, PlacementCandidate, PlacementReason, PlacementRequest, WriteShape,
    member_max_object_bytes, path_is_under,
};
use s3drive_storage::{
    CopyOutcome, CopyRequest, GetRangeRequest, ListPageOutcome, ListRequest, PutRequest,
    StorageError, ensure_not_cancelled,
};
use tokio_util::sync::CancellationToken;

use crate::router::Route;
use crate::{CapacityView, CatalogHandle, FederatedStore, StoreError, read, revision, router};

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

/// Copy one pool object to another key, across the member seam.
///
/// The source is read through the read path — the first copy that answers, with the
/// whole-object digest checked — and the destination is written the way a `put` writes:
/// admission, placement, intent, reservation, member write, catalog commit. When the
/// destination member already holds a copy of the source, the bytes move server-side inside
/// that one bucket; there is no server-side copy from one member to another, and this never
/// pretends otherwise.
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
/// read or the pool has no store for the member; [`StorageError::Provider`] with the code
/// `catalog`/`placement`/`capacity` when the pool's own bookkeeping refuses.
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
    let source_object = match route_or_storage(store, &request.source).await? {
        Route::Object(object) => object,
        _ => {
            return Err(StorageError::NotFound {
                key: request.source.clone(),
            });
        }
    };
    // the source condition is a pool condition: its grammar and the version it names are
    // answered before a byte moves
    revision::read_condition(
        &request.source_condition,
        source_object.object.version,
        None,
    )?;

    // the destination: its row decides both the condition and where the bytes land
    let (existing, replacements) = destination_of(store, &request.destination).await?;
    check_destination(&request.condition, existing.as_ref())?;

    let now = now_ms();
    let plan = plan(
        store,
        &request,
        &source_object.object,
        existing.as_ref(),
        &replacements,
        now,
    )
    .await?;

    // 1. the intent, before the bytes move: a crash between the member's answer and the
    //    commit then leaves a row recovery can settle, not bytes nobody can route to
    let mut intent = NewIntent::new(JournalOp::Place, request.destination.as_str())
        .destination(plan.member.as_str())
        .destination_physical(plan.physical.clone())
        .sized(plan.size)
        .with_detail(IntentDetail {
            copies: Some(plan.copies),
            ..IntentDetail::default()
        });
    if let Some(row) = existing.as_ref().filter(|row| !row.is_deleted()) {
        intent = intent.expecting(row.version);
    }
    if let Some(checksum) = source_object.object.checksum.clone() {
        intent = intent.with_checksum(checksum);
    }
    let journal_key = request.destination.as_str().to_owned();
    let seq = store
        .catalog()
        .write(move |tx| {
            journal::begin_intent(tx, intent, now)
                .map_err(|error| journal_failed(&journal_key, error))
        })
        .await
        .map_err(|error| catalog_failed(&error))?;

    // 2. the reservation, so a copy in flight is not invisible to the next admission
    let reservation = match reserve(store, &plan, seq, now).await {
        Ok(id) => id,
        Err(error) => {
            abandon(store, seq, now).await;
            return Err(error);
        }
    };

    // 3. the member write: server-side inside one bucket, or a read and a put across two
    let written = match plan.server_side.as_ref() {
        Some(from) => {
            server_side_copy(
                store,
                &plan,
                from,
                &request,
                &source_object.object,
                cancel.clone(),
            )
            .await
        }
        None => {
            read_and_put(
                store,
                &plan,
                &request,
                &source_object.object,
                cancel.clone(),
            )
            .await
        }
    };
    let member_etag = match written {
        Ok(etag) => etag,
        Err(error) => {
            release(store, &reservation).await;
            abandon(store, seq, now).await;
            return Err(error);
        }
    };

    // 4. the commit: the object row, the copy, the ledger and the reservation in one
    //    transaction, so a failure here leaves the catalog exactly as it was
    let mut put = CommittedPut::new(
        request.destination.as_str(),
        plan.size,
        ObjectOrigin::Created,
        now,
    );
    put.checksum = source_object.object.checksum.clone();
    put.content_type = source_object.object.content_type.clone();
    put.copies_expected = plan.copies;
    put.condition = request.condition.clone();
    put.release_reservations = vec![reservation];
    let mut location = CommittedLocation::new(
        plan.member.as_str(),
        plan.physical.clone(),
        LocationRole::Primary,
    );
    location.member_etag = member_etag;
    location.member_size = Some(plan.size);
    // what a write records: the member said the bytes are there, nobody has looked since
    location.state = LocationState::Unverified;
    put.locations.push(location);

    let journal_key = request.destination.as_str().to_owned();
    let committed = store
        .catalog()
        .write(move |tx| {
            let outcome = objects::commit_put(tx, put)?;
            journal::finish_intent(tx, seq, IntentOutcome::Applied, now)
                .map_err(|error| journal_failed(&journal_key, error))?;
            journal::finish_intent(tx, seq, IntentOutcome::Committed, now)
                .map_err(|error| journal_failed(&journal_key, error))?;
            Ok(outcome)
        })
        .await;

    match committed {
        Ok(outcome) => Ok(CopyOutcome {
            key: request.destination.clone(),
            revision: revision::revision_of(outcome.version),
        }),
        Err(error) => {
            abandon(store, seq, now).await;
            Err(match error {
                // the destination moved between the preflight and the commit: the condition
                // is what refused, and nothing was written
                StoreError::Object(error) if error.is_conflict() => {
                    StorageError::PreconditionFailed
                }
                other => catalog_failed(&other),
            })
        }
    }
}

/// What a copy decided before a byte moved.
struct Plan {
    /// where the destination lands.
    member: MemberId,
    /// the key the destination member stores. It is the federation key: the member adapter
    /// applies its own bucket prefix, and this build has no key-derivation function yet. The
    /// intent records it verbatim, which is all recovery asks for.
    physical: String,
    /// the source object's logical size.
    size: u64,
    /// what the replication policy asked for at this write.
    copies: u8,
    /// the destination's pool version when something live is being replaced; `0` for a
    /// fresh key or a tombstone.
    version: u64,
    /// the etag the member recorded for the destination copy being replaced.
    member_etag: Option<String>,
    /// the source copy sitting on the destination member, when there is one.
    server_side: Option<LocationRow>,
}

/// Decide where the destination lands, and answer admission for it.
///
/// Placement comes first and admission second on purpose: admission's target is the member
/// placement chose, and asking it without a target would name the first member with room,
/// which is placement's job done worse. Both answers are the ones `put` will ask for, so a
/// copy never lands where a write could not.
async fn plan(
    store: &FederatedStore,
    request: &CopyRequest,
    source: &ObjectRow,
    existing: Option<&ObjectRow>,
    replacements: &[LocationRow],
    now: u64,
) -> Result<Plan, StorageError> {
    let replacing = existing.filter(|row| !row.is_deleted());
    let member = destination_member(store, request, source, replacing, replacements, now).await?;
    let known = member_store(store, &member)?;
    let version = replacing.map_or(0, |row| row.version);
    let member_etag = replacements
        .iter()
        .find(|copy| copy.member_id == member.as_str())
        .and_then(|copy| copy.member_etag.clone());
    // a server-side copy needs a source copy on the very member that takes the destination,
    // and an adapter that says it can copy at all
    let server_side = if known.capabilities().copy {
        source_copy_on(store, &request.source, &member).await?
    } else {
        None
    };
    Ok(Plan {
        member,
        physical: request.destination.as_str().to_owned(),
        size: source.size,
        copies: store
            .pool()
            .resolve_replication(store.path_of(&request.destination).as_deref())
            .copies,
        version,
        member_etag,
        server_side,
    })
}

/// Which member takes the destination.
///
/// A live destination is an overwrite, and an overwrite is not a placement decision (§5.6):
/// the bytes go back to the current primary, because moving a live key on every rewrite
/// would invalidate the revision every open handle holds. A tombstone, a key nobody ever
/// wrote and an object whose copies are all gone are all placed fresh.
async fn destination_member(
    store: &FederatedStore,
    request: &CopyRequest,
    source: &ObjectRow,
    replacing: Option<&ObjectRow>,
    replacements: &[LocationRow],
    now: u64,
) -> Result<MemberId, StorageError> {
    if replacing.is_some()
        && let Some(primary) = primary_of(replacements)
    {
        let member = member_id(&primary.member_id)?;
        admit_destination(store, &member, source.size, now)?;
        return Ok(member);
    }

    let (view, limits) = capacity_view(store, now)?;
    let candidates = candidates(store, &view, &limits);
    let path = store.path_of(&request.destination);
    let resolved = store.pool().resolve_replication(path.as_deref());
    let placement = PlacementRequest {
        key: &request.destination,
        size: source.size,
        path: path.as_deref(),
        strategy: store.pool().placement.default_strategy,
        copies: resolved.copies,
        domain: resolved.failure_domain,
        require_condition: !matches!(request.condition, WriteCondition::Unconditional),
        exclude: Vec::new(),
        reason: PlacementReason::NewObject,
    };
    let decision = store
        .placement()
        .choose(&placement, &candidates)
        .map_err(|error| pool_failed("placement", &error))?;
    admit_destination(store, &decision.member, source.size, now)?;
    Ok(decision.member)
}

/// Ask the pool whether the chosen member can take these bytes right now.
fn admit_destination(
    store: &FederatedStore,
    member: &MemberId,
    bytes: u64,
    now: u64,
) -> Result<(), StorageError> {
    let (view, limits) = capacity_view(store, now)?;
    admit(&AdmissionRequest {
        limits: &limits,
        members: &view.members,
        target: Some(member),
        bytes,
    })
    .map(|_admitted| ())
    .map_err(capacity_failed)
}

/// The pool's capacity view and the limits its arithmetic needs.
fn capacity_view(
    store: &FederatedStore,
    now: u64,
) -> Result<(CapacityView, PoolLimits), StorageError> {
    let limits = store.capacity().limits();
    let view = store.capacity().view(now).map_err(capacity_failed)?;
    Ok((view, limits))
}

/// Every member placement may consider, as the chooser sees it: facts, not handles.
///
/// A member the pool describes but this store has no adapter for is left out rather than
/// offered: placement would choose a bucket nobody can write to.
fn candidates(
    store: &FederatedStore,
    view: &CapacityView,
    limits: &PoolLimits,
) -> Vec<PlacementCandidate> {
    view.members
        .iter()
        .filter_map(|member| {
            let known = store.member(&member.capacity.id)?;
            let spec = known.spec();
            Some(PlacementCandidate {
                id: member.capacity.id.clone(),
                health: member.health,
                lifecycle: member.lifecycle,
                free: free_of(&member.capacity, limits),
                total: member_total(&member.capacity, limits),
                weight: spec.weight,
                // no latency sample is passed: the EMA lives in the placement engine, and a
                // copy that invented one would rank members by a number nobody measured
                latency_ema_micros: None,
                cost_micros_per_gib_month: spec
                    .cost
                    .has_figures()
                    .then_some(spec.cost.storage_per_gib_month_micros),
                max_object_bytes: member_max_object_bytes(spec, WriteShape::default()),
                // the operator's statement and the probe both have to agree before a large
                // destination is placed here
                multipart: spec.supports_multipart && known.capabilities().multipart,
                conditional_writes: spec.conditional_writes,
                current_copies: 0,
            })
        })
        .collect()
}

/// The member a live destination is written back to: its primary copy, or any copy when the
/// catalog has lost track of the roles.
fn primary_of(replacements: &[LocationRow]) -> Option<&LocationRow> {
    replacements
        .iter()
        .find(|copy| copy.role == LocationRole::Primary)
        .or_else(|| replacements.first())
}

/// The copy of `source` that happens to sit on `member`, when there is one.
async fn source_copy_on(
    store: &FederatedStore,
    source: &ObjectKey,
    member: &MemberId,
) -> Result<Option<LocationRow>, StorageError> {
    let (_, copies) = destination_of(store, source).await?;
    Ok(copies
        .into_iter()
        .find(|copy| copy.member_id == member.as_str()))
}

/// One key's row and copies, tombstones included.
///
/// A tombstone comes back with no copies on purpose: the caller has to be able to tell
/// "never existed" from "deleted", and a deleted key's copies are gone with it.
async fn destination_of(
    store: &FederatedStore,
    key: &ObjectKey,
) -> Result<(Option<ObjectRow>, Vec<LocationRow>), StorageError> {
    let lookup = key.as_str().to_owned();
    store
        .catalog()
        .read(move |catalog| {
            catalog.read(|conn| {
                let Some(object) = objects::object_get(conn, &lookup)? else {
                    return Ok((None, Vec::new()));
                };
                if object.is_deleted() {
                    return Ok((Some(object), Vec::new()));
                }
                let copies = objects::locations_of(conn, &lookup)?;
                Ok((Some(object), copies))
            })
        })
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

/// Copy the bytes inside one bucket, under the conditions translated for that member.
async fn server_side_copy(
    store: &FederatedStore,
    plan: &Plan,
    from: &LocationRow,
    request: &CopyRequest,
    source: &ObjectRow,
    cancel: CancellationToken,
) -> Result<Option<String>, StorageError> {
    let member = member_store(store, &plan.member)?;
    let source_condition = revision::read_condition(
        &request.source_condition,
        source.version,
        from.member_etag.as_deref(),
    )?;
    let condition = revision::write_condition(
        &request.condition,
        plan.version,
        plan.member_etag.as_deref(),
    )?;
    let outcome = member
        .object_store()
        .copy(
            CopyRequest {
                source: physical_key(&from.physical_key)?,
                destination: physical_key(&plan.physical)?,
                source_condition,
                condition,
            },
            cancel,
        )
        .await?;
    Ok(etag_of(outcome.revision.etag.as_ref()))
}

/// Read the source through the read path and put it on the destination member.
async fn read_and_put(
    store: &FederatedStore,
    plan: &Plan,
    request: &CopyRequest,
    source: &ObjectRow,
    cancel: CancellationToken,
) -> Result<Option<String>, StorageError> {
    let bytes = read::get_range(
        store,
        GetRangeRequest {
            key: request.source.clone(),
            range: ByteRange::open_ended(0),
            condition: request.source_condition.clone(),
            // the read path fills the whole-object digest itself; a copy does not
            // second-guess which slice a checksum describes
            expected_checksum: None,
        },
        cancel.clone(),
    )
    .await?;
    let served = bytes.data.len() as u64;
    if served != plan.size {
        // the catalog's size is the pool's own claim; a copy that records it while fewer
        // bytes landed would hand the next reader a file with a hole at the end
        return Err(StorageError::provider(
            Some("federation".to_owned()),
            format!(
                "the source copy of {} served {served} bytes and the catalog records {}",
                request.source.as_str(),
                plan.size
            ),
        ));
    }
    let member = member_store(store, &plan.member)?;
    let condition = revision::write_condition(
        &request.condition,
        plan.version,
        plan.member_etag.as_deref(),
    )?;
    let outcome = member
        .object_store()
        .put(
            PutRequest {
                key: physical_key(&plan.physical)?,
                data: bytes.data,
                condition,
                // the member is not asked to verify a digest it may not support: the bytes
                // were just checked here and the commit records the digest
                checksum: None,
                content_type: source.content_type.clone(),
            },
            cancel,
        )
        .await?;
    Ok(etag_of(outcome.revision.etag.as_ref()))
}

/// The member's own spelling of the etag it gave the new copy.
fn etag_of(etag: Option<&s3drive_core::Etag>) -> Option<String> {
    etag.map(|etag| etag.as_str().to_owned())
}

/// The ceiling knobs the reservation wants, for the member the bytes are going to.
async fn member_limit(
    store: &FederatedStore,
    member: &MemberId,
    now: u64,
) -> Result<MemberLimit, StorageError> {
    let (view, limits) = capacity_view(store, now)?;
    let row = view
        .member(member)
        .ok_or_else(|| StorageError::Unavailable {
            member: member.as_str().to_owned(),
            reason: "the capacity ledger has no row for this member".to_owned(),
        })?;
    Ok(MemberLimit {
        total: member_total(&row.capacity, &limits),
        reserve: limits.reserve,
    })
}

/// Take one claim on the member, in the ledger's own `IMMEDIATE` transaction.
///
/// A reservation cannot share the write door (`&mut Transaction`): it is the ledger's own
/// unit of work, and it is why the bytes a copy has in flight are visible to the very next
/// admission decision.
async fn reserve(
    store: &FederatedStore,
    plan: &Plan,
    owner: u64,
    now: u64,
) -> Result<String, StorageError> {
    let member = plan.member.as_str().to_owned();
    let limit = member_limit(store, &plan.member, now).await?;
    let key = plan.physical.clone();
    let bytes = plan.size;
    let taken = with_pool(store.catalog(), move |catalog| {
        catalog.reserve(
            NewReservation {
                member_id: &member,
                object_key: &key,
                bytes,
                owner: Some(owner),
            },
            limit,
            now,
        )
    })
    .await?;
    match taken {
        Ok(id) => Ok(id.as_str().to_owned()),
        Err(LedgerError::NoRoom { member, need, free }) => {
            Err(StorageError::InsufficientCapacity {
                member,
                needed: need,
                free,
            })
        }
        Err(other) => Err(pool_failed("capacity", &other)),
    }
}

/// Give a claim back when the write it guarded did not happen.
async fn release(store: &FederatedStore, reservation: &str) {
    let raw = reservation.to_owned();
    let released = with_pool(store.catalog(), move |catalog| {
        ReservationId::parse(raw).and_then(|id| catalog.release(&id))
    })
    .await;
    if let Ok(Err(error)) = released {
        tracing::warn!(
            reservation,
            error = %error,
            "could not release a copy's reservation; the expiry sweep will"
        );
    }
}

/// Mark a copy's intent abandoned, so recovery settles what this call started.
async fn abandon(store: &FederatedStore, seq: u64, now: u64) {
    let marked = store
        .catalog()
        .write(move |tx| {
            journal::finish_intent(tx, seq, IntentOutcome::Abandoned, now)
                .map_err(|error| journal_failed("(the copy this call abandoned)", error))
        })
        .await;
    if let Err(error) = marked {
        tracing::warn!(
            seq,
            error = %error,
            "could not abandon a failed copy's intent; the recovery pass will find it open"
        );
    }
}

/// A journal refusal is the pool's own state disagreeing with this call — the row is not
/// in the state this sequence expects — and it is reported in the catalog class with the
/// key named, because nothing else in the store's error vocabulary describes "the journal
/// is not where my bookkeeping thought it was".
fn journal_failed(key: &str, error: journal::JournalError) -> StoreError {
    match error {
        journal::JournalError::Catalog(inner) => StoreError::Catalog(inner),
        other => StoreError::Catalog(FederationError::CorruptRow {
            table: "journal",
            id: key.to_owned(),
            reason: other.to_string(),
        }),
    }
}

/// Run one call against the catalog's own connection, on the blocking pool.
///
/// The two doors in [`CatalogHandle`] hand out a `&Connection` and a `&mut Transaction`; a
/// reservation needs the connection *mutably* because it opens its own `IMMEDIATE`
/// transaction. The threading rule is the same one: the lock is taken and released inside
/// the blocking closure and never travels across an `.await`.
async fn with_pool<R, F>(handle: &CatalogHandle, f: F) -> Result<R, StorageError>
where
    F: FnOnce(&mut PoolCatalog) -> R + Send + 'static,
    R: Send + 'static,
{
    let inner = Arc::clone(&handle.inner);
    tokio::task::spawn_blocking(move || {
        let mut catalog = crate::lock(&inner);
        f(&mut catalog)
    })
    .await
    .map_err(|error| catalog_failed(&StoreError::CatalogTask(error.to_string())))
}

// ---------------------------------------------------------------------------
// shared pieces
// ---------------------------------------------------------------------------

async fn route_or_storage(store: &FederatedStore, key: &ObjectKey) -> Result<Route, StorageError> {
    router::route(store, key)
        .await
        .map_err(|error| catalog_failed(&error))
}

fn member_store<'a>(
    store: &'a FederatedStore,
    member: &MemberId,
) -> Result<&'a Arc<crate::MemberStore>, StorageError> {
    store
        .member(member)
        .ok_or_else(|| StorageError::Unavailable {
            member: member.as_str().to_owned(),
            reason: "the pool has no store for this member".to_owned(),
        })
}

fn member_id(raw: &str) -> Result<MemberId, StorageError> {
    MemberId::new(raw.to_owned()).map_err(|error| {
        StorageError::InvalidRequest(format!(
            "the catalog records a member id this pool cannot spell: {error}"
        ))
    })
}

fn physical_key(raw: &str) -> Result<ObjectKey, StorageError> {
    ObjectKey::new(raw.to_owned()).map_err(|error| {
        StorageError::InvalidRequest(format!(
            "the catalog records a physical key this build cannot use: {error}"
        ))
    })
}

/// A catalog failure is not a member's fault and not the caller's: it is reported in the
/// provider class with the code saying where it came from, which also keeps it out of the
/// retry ladder (only provider codes that mean "come back" are retryable).
fn catalog_failed(error: &(impl std::fmt::Display + ?Sized)) -> StorageError {
    StorageError::provider(Some("catalog".to_owned()), error.to_string())
}

fn pool_failed(origin: &str, error: &(impl std::fmt::Display + ?Sized)) -> StorageError {
    StorageError::provider(Some(origin.to_owned()), error.to_string())
}

fn capacity_failed(error: CapacityError) -> StorageError {
    match error {
        CapacityError::NoRoom { member, need, free } => StorageError::InsufficientCapacity {
            member: member.as_str().to_owned(),
            needed: need,
            free,
        },
        CapacityError::MemberOffline(member) => StorageError::Unavailable {
            member: member.as_str().to_owned(),
            reason: "the member is offline".to_owned(),
        },
        other => pool_failed("capacity", &other),
    }
}

/// Read a clock once, for the one call that needs one.
///
/// The seam gives a store no way to be handed `now_ms` — `ObjectStore::copy` has a request
/// and a token — and the store holds no clock on purpose. Nothing else in this module needs
/// the time, so the read lives here and the value only ever stamps the intent, the
/// reservation and the commit.
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or_default()
}
