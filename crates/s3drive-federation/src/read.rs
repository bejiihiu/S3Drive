//! Reading one object: which copy, in which order, and how we know it is the right
//! one.
//!
//! A read does not pick a member; it asks the catalog what the copies are, ranks them
//! with [`s3drive_replication::read_order`] and walks that list. The order is a
//! statement about trust — an offline member is tried last however important its copy,
//! a verified copy before an unverified one, the primary before a replica — and the
//! store adds two rules of its own on top of the walk:
//!
//! ## A member that is not provably reachable cannot tell us the object is gone
//!
//! `404` from a member means "I do not have these bytes", and from an endpoint whose
//! DNS broke, whose region moved, or that is simply not answering, it means nothing
//! at all. Turning that into [`StorageError::NotFound`] would tell the filesystem a
//! file disappeared, and the filesystem would create a new one on top of it. So a
//! `404` is only "the object is gone" when the member it came from is provably
//! reachable (health says it serves reads and it is not detached); otherwise the
//! aggregate answer is [`StorageError::Unavailable`], which the layer above treats as
//! fail-open. When every reachable copy says `404` and no copy was unreachable, the
//! object really is gone and the answer is `NotFound`.
//!
//! ## Integrity is verified where it can be, and never claimed where it cannot
//!
//! `objects.checksum` is the whole object's digest. A whole-object read can therefore
//! be checked against it: the store fills
//! [`s3drive_storage::GetRangeRequest::expected_checksum`] so a member (or an adapter)
//! that serves the wrong bytes fails inside the call, and it hashes the returned bytes
//! itself as well — a hostile member is exactly the case where the adapter's own
//! verification is the thing being tested. A ranged read is a slice, and a
//! whole-object digest says nothing about a slice, so the field is left empty there:
//! pretending otherwise would fail every block read of a large file. What protects a
//! ranged read is the pool revision (the layer above compares it), the block's own
//! length against the object size, and — the part that actually matters — the state of
//! the copy it came from, below.
//!
//! The answer's length is checked against the range that was asked for: the seam's
//! contract is "fewer bytes only at EOF" (an open-ended range, or a range that reaches
//! past the object's last byte), and a body that stops short of that is a truncated
//! answer, not content. A short body is refused and the next copy is tried.
//!
//! ## A copy the catalog cannot vouch for is not read from
//!
//! A location row is the catalog's statement about bytes: `member_etag` is the member's
//! own version stamp for the copy, and the state says how much that statement is worth.
//!
//! - `present` — verified against the member;
//! - `unverified` — written by the pool under that etag and never read back. The write
//!   path vouches for it: this is the copy *this* revision put there;
//! - `stale` — the catalog knows the copy is **not** this revision's bytes: a rewrite
//!   that failed left the previous revision in place, or a verify pass saw the member
//!   move on. Nothing above this call can tell (a slice carries no digest), so the copy
//!   is not asked at all — not for a whole read and not for a range;
//! - `missing` — the member said the bytes are gone.
//!
//! The rule is one line: **bytes are only served from a copy the catalog can vouch
//! for**. A `stale` copy is skipped like an offline member, and when no copy is left the
//! answer is [`StorageError::Unavailable`] — a typed refusal, never bytes from a copy
//! whose contents the catalog cannot name. Serving them would be the worst kind of lie:
//! the caller gets a `p<version>` it asked for with the previous version's content under
//! it, and nothing in this process can tell.
//!
//! A copy that fails a check is marked in an in-memory set for this call and the next
//! copy is tried. Nothing is written to the catalog: a read must not put a write into
//! a cache miss, and "this copy is missing" is `pool verify`'s finding to record, not
//! a read's.
//!
//! ## Head
//!
//! `head` answers from the catalog — the pool's own size, time, content type and
//! checksum under the pool revision — and probes the copies in the same order, so an
//! object whose copies are all unreachable says `Unavailable` rather than handing out
//! a size nobody can read. The condition is checked against the catalog first, so a
//! stale revision costs no round trip.

use std::collections::BTreeSet;
use std::time::{Duration, Instant, SystemTime};

use s3drive_catalog::federation::{
    Checksum as StoredChecksum, DigestShape, LocationRole, LocationRow, LocationState, ObjectRow,
};
use s3drive_core::{ByteRange, Checksum, ChecksumAlgorithm, ObjectKey, ObjectMetadata};
use s3drive_pool::MemberId;
use s3drive_replication::read_order;
use s3drive_storage::{
    GetRangeOutcome, GetRangeRequest, HeadRequest, StorageError, ensure_not_cancelled,
};
use tokio_util::sync::CancellationToken;

use crate::health::observe_call;
use crate::{
    FederatedStore, StoreError, revision, router,
    router::{ControlRoute, ObjectRoute, Route},
};

/// Read one range of one object.
///
/// Walks the copies in [`s3drive_replication::read_order`]'s order and answers with the
/// pool revision, whatever member served the bytes.
///
/// # Errors
///
/// [`StorageError::NotFound`] only when the object is unknown to the catalog, or when
/// every copy it holds was provably reachable and answered "no such object";
/// [`StorageError::Unavailable`] naming every copy that was tried otherwise (a member
/// that is not provably reachable answering `404` included, a copy the catalog marks
/// `stale`, and an answer that carries fewer bytes than the range owes, all of them);
/// [`StorageError::PreconditionFailed`] / [`StorageError::InvalidRequest`] from the read
/// condition, before any member is asked.
pub async fn get_range(
    store: &FederatedStore,
    request: GetRangeRequest,
    cancel: CancellationToken,
) -> Result<GetRangeOutcome, StorageError> {
    ensure_not_cancelled(&cancel)?;
    let route = route_or_storage(store, &request.key).await?;

    match route {
        Route::Unknown => Err(StorageError::NotFound { key: request.key }),
        Route::Control(control) => control_range(store, &control, request, cancel).await,
        Route::Object(object) => object_range(store, &object, request, cancel).await,
    }
}

/// Metadata of one object, under the pool revision.
///
/// The numbers are the catalog's — the pool's own size, time, content type and checksum
/// — and the copies are probed in the same order a read would use, so an object nobody
/// can reach says `Unavailable` instead of handing out a size that cannot be read.
///
/// # Errors
///
/// as [`get_range`].
pub async fn head(
    store: &FederatedStore,
    request: HeadRequest,
    cancel: CancellationToken,
) -> Result<ObjectMetadata, StorageError> {
    ensure_not_cancelled(&cancel)?;
    let route = route_or_storage(store, &request.key).await?;

    match route {
        Route::Unknown => Err(StorageError::NotFound { key: request.key }),
        Route::Control(control) => {
            let member = member_or_unavailable(store, &control.member)?;
            let key = physical_key(&control.physical_key)?;
            let started = Instant::now();
            let answer = member
                .object_store()
                .head(
                    HeadRequest {
                        key,
                        condition: request.condition,
                    },
                    cancel,
                )
                .await;
            observe_call(
                store,
                &control.member,
                started.elapsed(),
                &answer,
                crate::write::now_ms(),
            )
            .await;
            answer
        }
        Route::Object(object) => object_head(store, &object, request, cancel).await,
    }
}

/// A control key lives on one member and never moves, so its revision and its conditions
/// pass through untouched: the provider's etag is the stable one here, and refusing it
/// would break the exclusive lock's release.
async fn control_range(
    store: &FederatedStore,
    control: &ControlRoute,
    request: GetRangeRequest,
    cancel: CancellationToken,
) -> Result<GetRangeOutcome, StorageError> {
    let member = member_or_unavailable(store, &control.member)?;
    let key = physical_key(&control.physical_key)?;
    let started = Instant::now();
    let answer = member
        .object_store()
        .get_range(GetRangeRequest { key, ..request }, cancel)
        .await;
    observe_call(
        store,
        &control.member,
        started.elapsed(),
        &answer,
        crate::write::now_ms(),
    )
    .await;
    answer
}

async fn object_range(
    store: &FederatedStore,
    route: &ObjectRoute,
    request: GetRangeRequest,
    cancel: CancellationToken,
) -> Result<GetRangeOutcome, StorageError> {
    let copies = readable_copies(store, &route.copies);
    let order = order_copies(store, &copies)?;
    let expected = expected_checksum(&route.object, request.range)?;
    let wanted = expected_length(request.range, route.object.size);
    let now = crate::write::now_ms();
    let mut attempts: Vec<Attempt> = Vec::new();
    let mut tried: BTreeSet<MemberId> = BTreeSet::new();

    for member_id in order {
        if !tried.insert(member_id.clone()) {
            continue;
        }
        let Some(member) = store.member(&member_id) else {
            continue;
        };
        let Some(location) = copies
            .iter()
            .find(|row| row.member_id == member_id.as_str())
        else {
            continue;
        };
        let peer = member.object_store();
        let Ok(key) = physical_key(&location.physical_key) else {
            attempts.push(Attempt::corrupt_key(&member_id));
            continue;
        };
        let condition = revision::read_condition(
            &request.condition,
            route.object.version,
            location.member_etag.as_deref(),
        )?;

        let started = Instant::now();
        let answer = peer
            .get_range(
                GetRangeRequest {
                    key,
                    range: request.range,
                    condition,
                    expected_checksum: expected.clone(),
                },
                cancel.clone(),
            )
            .await;
        // a member that answered is up; only a member fault moves its health, and that
        // write is the transition, not the read (see `observe_call`)
        observe_call(store, &member_id, started.elapsed(), &answer, now).await;

        match answer {
            Ok(outcome) => {
                if let Some(expected) = &expected
                    && let Some(actual) = mismatch(expected, &outcome.data)
                {
                    tracing::warn!(
                        key = %route.object.key,
                        member = %member_id,
                        %actual,
                        "a copy served bytes the catalog's checksum does not describe; \
                         trying the next one"
                    );
                    attempts.push(Attempt::wrong_bytes(&member_id, actual));
                    continue;
                }
                if let Some((got, wanted)) = truncated(&outcome.data, wanted) {
                    // the status line promised the range and the body stopped short of
                    // what the object's own size says it holds: a truncated answer is
                    // not content, and the next copy may have the whole of it
                    tracing::warn!(
                        key = %route.object.key,
                        member = %member_id,
                        got,
                        wanted,
                        "a copy answered fewer bytes than the range asked for; \
                         trying the next one"
                    );
                    attempts.push(Attempt::truncated(&member_id, got, wanted));
                    continue;
                }
                let bytes = outcome.data.len() as u64;
                store.note_read(&member_id, bytes, now);
                return Ok(GetRangeOutcome {
                    data: outcome.data,
                    revision: revision::revision_of(route.object.version),
                    total_size: Some(route.object.size),
                    checksum: expected,
                });
            }
            // the caller is going away; trying another copy would be work nobody wants
            Err(StorageError::Cancelled) => return Err(StorageError::Cancelled),
            Err(error) => {
                tracing::warn!(
                    key = %route.object.key,
                    member = %member_id,
                    error = %error,
                    "a copy did not answer; trying the next one"
                );
                attempts.push(Attempt::of(&member_id, member.serves_reads(), &error));
            }
        }
    }

    Err(unreadable(&request.key, attempts))
}

async fn object_head(
    store: &FederatedStore,
    route: &ObjectRoute,
    request: HeadRequest,
    cancel: CancellationToken,
) -> Result<ObjectMetadata, StorageError> {
    // the condition is answered by the catalog before a member is touched: a stale
    // revision costs no round trip
    revision::read_condition(&request.condition, route.object.version, None)?;

    let copies = readable_copies(store, &route.copies);
    let order = order_copies(store, &copies)?;
    let now = crate::write::now_ms();
    let mut attempts: Vec<Attempt> = Vec::new();
    let mut tried: BTreeSet<MemberId> = BTreeSet::new();

    for member_id in order {
        if !tried.insert(member_id.clone()) {
            continue;
        }
        let Some(member) = store.member(&member_id) else {
            continue;
        };
        let Some(location) = copies
            .iter()
            .find(|row| row.member_id == member_id.as_str())
        else {
            continue;
        };
        let peer = member.object_store();
        let Ok(key) = physical_key(&location.physical_key) else {
            attempts.push(Attempt::corrupt_key(&member_id));
            continue;
        };
        let condition = revision::read_condition(
            &request.condition,
            route.object.version,
            location.member_etag.as_deref(),
        )?;

        let started = Instant::now();
        let answer = peer
            .head(HeadRequest { key, condition }, cancel.clone())
            .await;
        observe_call(store, &member_id, started.elapsed(), &answer, now).await;
        match answer {
            // the member answer proves reachability, not the numbers: the catalog owns
            // those, and a member-side change must not leak into them
            Ok(_) => return Ok(metadata_of(&route.object, &request.key)),
            Err(StorageError::Cancelled) => return Err(StorageError::Cancelled),
            Err(error) => {
                attempts.push(Attempt::of(&member_id, member.serves_reads(), &error));
            }
        }
    }

    Err(unreadable(&request.key, attempts))
}

/// The metadata the pool reports: its own numbers under its own revision.
fn metadata_of(object: &ObjectRow, key: &ObjectKey) -> ObjectMetadata {
    let mut metadata = ObjectMetadata::new(
        key.clone(),
        object.size,
        revision::revision_of(object.version),
    );
    metadata.checksum = core_checksum(object.checksum.as_ref());
    metadata.last_modified = system_time(object.modified_at_ms);
    metadata
}

/// The catalog's checksum in the provider type, when the algorithm is one this build
/// knows. An unknown tag is `None`: a checksum nobody can compute is not a checksum.
fn core_checksum(stored: Option<&StoredChecksum>) -> Option<Checksum> {
    stored?.to_core().ok()
}

/// The catalog's time, when a host clock can represent it.
fn system_time(ms: u64) -> Option<SystemTime> {
    SystemTime::UNIX_EPOCH.checked_add(Duration::from_millis(ms))
}

/// The checksum a whole-object read can be verified against, or nothing.
///
/// `objects.checksum` is the digest of the whole object, so it describes a slice of it
/// only by accident: a ranged read leaves the field empty rather than failing every
/// block of a large file. Only algorithms this build can hash itself are filled in — an
/// adapter refuses anything else before the request, so filling one would turn a read
/// into an error.
///
/// A whole-object digest in any spelling but its algorithm's wire form is a *refusal*,
/// not a `None`: the pool cannot compare what it does not read, and serving the bytes
/// anyway would turn an integrity check into decoration.
fn expected_checksum(
    object: &ObjectRow,
    range: ByteRange,
) -> Result<Option<Checksum>, StorageError> {
    let Some(stored) = object.checksum.as_ref() else {
        return Ok(None);
    };
    if !covers_whole_object(object.size, range) {
        return Ok(None);
    }
    match stored.to_core() {
        // an algorithm this build cannot hash itself: unverifiable here, and the
        // adapter would refuse the request outright if it were filled in
        Ok(_) => Ok(comparable_checksum(Some(stored))),
        Err(DigestShape::UnknownAlgorithm(_)) => Ok(None),
        Err(shape) => Err(StorageError::InvalidRequest(format!(
            "the catalog's digest for {:?} cannot be checked against the bytes: {shape}",
            object.key
        ))),
    }
}

/// The digest this build can compare bytes against, or nothing.
///
/// One rule for both callers that check content — a whole-object read and a
/// [`crate::import::verify`] pass in `VerifyDepth::Bytes` — so a pass cannot claim to
/// have compared an algorithm the read path would have refused.
pub(crate) fn comparable_checksum(stored: Option<&StoredChecksum>) -> Option<Checksum> {
    let checksum = stored?.to_core().ok()?;
    matches!(
        checksum.clone().algorithm(),
        ChecksumAlgorithm::Sha256 | ChecksumAlgorithm::Sha512
    )
    .then_some(checksum)
}

/// Does this range ask for the whole object? An open-ended range from zero does; a
/// closed one does when it reaches at least the object's last byte.
fn covers_whole_object(size: u64, range: ByteRange) -> bool {
    range.start() == 0 && range.len().is_none_or(|len| len >= size)
}

/// The bytes' own digest, when it is not the one the catalog recorded.
///
/// Returns the `algorithm:hex` of what actually arrived, so the attempt can say what
/// went wrong — hex only in that sentence, because a human compares a failure better
/// than a stored value. `None` means either "it matches" or "this build cannot compute
/// that algorithm" — and the second case cannot reach here, because
/// [`expected_checksum`] and [`comparable_checksum`] only fill what they can verify.
pub(crate) fn mismatch(expected: &Checksum, data: &[u8]) -> Option<String> {
    use sha2::Digest as _;

    let algorithm = expected.clone().algorithm();
    let digest = match algorithm {
        ChecksumAlgorithm::Sha256 => sha2::Sha256::digest(data).to_vec(),
        ChecksumAlgorithm::Sha512 => sha2::Sha512::digest(data).to_vec(),
        _ => return None,
    };
    // the comparison is wire against wire: same algorithm, same spelling, so an equal
    // digest is equal and a different one is different
    let actual = Checksum::from_digest(algorithm, &digest).ok()?;
    if &actual == expected {
        return None;
    }
    let shown = actual.hex().unwrap_or_else(|| actual.value().to_owned());
    Some(format!("{algorithm}:{shown}"))
}

/// The copies this store can actually ask: a row for a member the pool no longer holds
/// cannot be read, and dropping it here is what keeps `read_order` total.
///
/// A copy the catalog cannot vouch for goes too — see the module docs. A `stale` row is
/// the catalog saying "those bytes are not this revision's", and serving them would hand
/// the caller the previous version's content under the revision it named. A `missing` row
/// is dropped by `read_order` itself, but filtering it here as well is what makes the two
/// states one rule: what is left is exactly the copies a read may use.
fn readable_copies(store: &FederatedStore, rows: &[LocationRow]) -> Vec<LocationRow> {
    rows.iter()
        .filter(|row| row.state != LocationState::Stale)
        .filter(|row| {
            MemberId::new(row.member_id.clone()).is_ok_and(|member| store.member(&member).is_some())
        })
        .cloned()
        .collect()
}

/// How many bytes an answer to this range has to carry, given the object's own size.
///
/// The seam's contract is "fewer bytes only at EOF": a closed range that reaches past the
/// object's last byte, and an open-ended range, are both clipped by the size, and every
/// other range owes exactly its length. This is the number a member's answer is measured
/// against — not the range's length, which would refuse the legal short answer at EOF.
fn expected_length(range: ByteRange, size: u64) -> u64 {
    let start = range.start().min(size);
    let available = size - start;
    range.len().map_or(available, |len| len.min(available))
}

/// The `(got, wanted)` pair when an answer is shorter than the range owed, `None` when the
/// length is what the object's size says it should be.
///
/// A body *longer* than the range is refused on the same grounds: the member was asked for
/// a slice and answered more, which means its answer is not about the bytes it was asked
/// for.
fn truncated(data: &[u8], wanted: u64) -> Option<(u64, u64)> {
    let got = data.len() as u64;
    (got != wanted).then_some((got, wanted))
}

/// The order to try them in, as the replication crate ranks copies.
///
/// No latency is passed: the EMA lives in the placement engine, and a read that invented
/// one would rank copies by a number nobody measured.
fn order_copies(
    store: &FederatedStore,
    copies: &[LocationRow],
) -> Result<Vec<MemberId>, StorageError> {
    let order = read_order(copies, &store.health_map(), &|_: &MemberId| None).map_err(|error| {
        StorageError::InvalidRequest(format!(
            "the catalog holds a copy this store cannot rank: {error}"
        ))
    })?;
    Ok(order
        .into_iter()
        .map(|(member, _role): (MemberId, LocationRole)| member)
        .collect())
}

/// The member a control key lives on, or the honest refusal.
fn member_or_unavailable<'a>(
    store: &'a FederatedStore,
    member: &MemberId,
) -> Result<&'a std::sync::Arc<crate::MemberStore>, StorageError> {
    store
        .member(member)
        .ok_or_else(|| StorageError::Unavailable {
            member: member.as_str().to_owned(),
            reason: "the pool has no store for this member".to_owned(),
        })
}

fn physical_key(raw: &str) -> Result<ObjectKey, StorageError> {
    ObjectKey::new(raw).map_err(|error| {
        StorageError::InvalidRequest(format!(
            "the catalog records a physical key this build cannot use: {error}"
        ))
    })
}

/// A catalog failure is not a member's fault and not the caller's: it is reported in the
/// provider class with the code saying where it came from, which also keeps it out of
/// the retry ladder (only provider codes that mean "come back" are retryable).
async fn route_or_storage(store: &FederatedStore, key: &ObjectKey) -> Result<Route, StorageError> {
    router::route(store, key)
        .await
        .map_err(|error: StoreError| StorageError::Provider {
            code: Some("catalog".to_owned()),
            message: error.to_string(),
        })
}

/// One copy a read tried, and what it answered.
struct Attempt {
    member: MemberId,
    reason: String,
    /// the member said "no such object" *and* is provably reachable
    gone: bool,
}

impl Attempt {
    fn of(member: &MemberId, reachable: bool, error: &StorageError) -> Self {
        let gone = reachable && matches!(error, StorageError::NotFound { .. });
        Self {
            member: member.clone(),
            reason: error.to_string(),
            gone,
        }
    }

    fn wrong_bytes(member: &MemberId, actual: String) -> Self {
        Self {
            member: member.clone(),
            reason: format!("the bytes are not the catalog's (got {actual})"),
            gone: false,
        }
    }

    fn truncated(member: &MemberId, got: u64, wanted: u64) -> Self {
        Self {
            member: member.clone(),
            reason: format!("the answer carries {got} of the {wanted} bytes the range owes"),
            gone: false,
        }
    }

    fn corrupt_key(member: &MemberId) -> Self {
        Self {
            member: member.clone(),
            reason: "the catalog records a physical key this build cannot use".to_owned(),
            gone: false,
        }
    }
}

/// What a read says when every copy it tried failed.
///
/// `NotFound` only when every attempt was a reachable member answering "no such object":
/// then the object really is gone. Anything else — an unreachable member, wrong bytes, a
/// corrupt row — is `Unavailable`, because "absent" is a claim about the bytes and we did
/// not get to see them. The message names every copy that was tried, so the reader of a
/// log knows where to look.
fn unreadable(key: &ObjectKey, attempts: Vec<Attempt>) -> StorageError {
    if attempts.is_empty() {
        return StorageError::Unavailable {
            member: "(no copy)".to_owned(),
            reason: format!(
                "the catalog holds no copy of {} on a member this store can read",
                key.as_str()
            ),
        };
    }
    if attempts.iter().all(|attempt| attempt.gone) {
        return StorageError::NotFound { key: key.clone() };
    }
    StorageError::Unavailable {
        member: attempts
            .iter()
            .map(|attempt| attempt.member.as_str())
            .collect::<Vec<_>>()
            .join(", "),
        reason: attempts
            .iter()
            .map(|attempt| format!("{}: {}", attempt.member.as_str(), attempt.reason))
            .collect::<Vec<_>>()
            .join("; "),
    }
}
