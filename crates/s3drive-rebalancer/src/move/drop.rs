//! One drop, end to end: delete a redundant copy at its member and take its row
//! out of the catalog.
//!
//! A drop is what a rebalance does instead of a move when a copy is in the way and
//! the pool does not need it: no byte is read, written or verified, so it is cheaper
//! than carrying the object to another member. The one promise it has to keep is the
//! opposite of a move's: **the copies left behind still keep what the object
//! promised.**
//!
//! ## The order, and why it is this order
//!
//! 1. **The intent goes down first** (`op = delete`, with the member, the physical
//!    key, the object version and the checksum), before the member is asked to
//!    delete. A crash between the member's answer and the catalog transaction leaves
//!    a row recovery can settle by asking the member what it still holds.
//! 2. **Re-check the promise right before the delete**: the plan preferred drops
//!    over moves and took its copy counts from a scan that is already a moment old,
//!    so a second writer that moved or dropped a copy in between could leave this
//!    drop one copy short. An object that would drop below `copies_expected`
//!    verified copies, or below the failure domains the policy keeps, is refused by
//!    name; the intent is abandoned and not a byte is touched.
//! 3. **Delete the copy under its recorded etag** (`If-Match`). A copy somebody
//!    rewrote behind the catalog's back fails the condition instead of being taken
//!    out under the old copy's name.
//! 4. **One `IMMEDIATE` catalog transaction**: the location row goes with
//!    `commit_deleted_copy`, the ledger gives its bytes back in the same transaction,
//!    and the intent moves `applied → committed`.
//!
//! ## What failure leaves behind
//!
//! A reachable member that refused the delete keeps its bytes and its location row;
//! the intent is abandoned, because asking the same member again would get the same
//! answer. A member nobody could reach never answered, so the row stays open for the
//! recovery pass — which asks the member when it is reachable again and commits the
//! row drop if the copy is really gone, or abandons the intent if it is still there.
//! A repeated request whose copy row is already gone looks and writes nothing.

use std::collections::BTreeSet;
use std::sync::{Arc, PoisonError};
use std::time::Instant;

use s3drive_catalog::federation::journal::{self, IntentOutcome, NewIntent};
use s3drive_catalog::federation::objects;
use s3drive_catalog::federation::{
    FederationError, JournalOp, LocationRow, LocationState, ObjectRow, PoolCatalog,
};
use s3drive_core::{Etag, ObjectKey, ReadCondition, WriteCondition};
use s3drive_pool::Pool;
use s3drive_storage::{DeleteRequest, ObjectStore, StorageError};
use tokio_util::sync::CancellationToken;

use super::super::plan::DropRequest;
use super::super::throttle::{Throttle, ThrottleError};
use super::MoveCtx;
use super::bytes::now_ms;

/// What one executed drop did, in the counters a report needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropOutcome {
    /// the object the copy belonged to.
    pub key: String,
    /// the member the copy was dropped from.
    pub member: String,
    /// the journal row this run used; `0` when there was nothing to do.
    pub seq: u64,
    /// bytes freed by this run: the copy's size when it is gone, `0` when the
    /// copy row was already gone and nothing had to be deleted.
    pub bytes_freed: u64,
    /// member calls this run made: the delete, and nothing else.
    pub requests: u64,
    /// did this run delete the copy and remove its row?
    pub removed: bool,
}

impl DropOutcome {
    fn nothing_to_do(request: &DropRequest) -> Self {
        Self {
            key: request.key.clone(),
            member: request.member.as_str().to_owned(),
            seq: 0,
            bytes_freed: 0,
            requests: 0,
            removed: false,
        }
    }
}

/// Everything a drop can refuse, and why.
#[derive(Debug, thiserror::Error)]
pub enum DropError {
    /// The request names a member this context has no store for.
    #[error("the pool has no store for member {member}")]
    UnknownMember {
        /// the member id the request named.
        member: String,
    },
    /// The object's revision moved between planning and executing the drop.
    #[error("the pool moved {key:?} to revision {found} since the plan saw {expected}")]
    VersionMoved {
        /// the object.
        key: String,
        /// the revision the plan expected.
        expected: u64,
        /// the revision the catalog holds.
        found: u64,
    },
    /// The catalog's copy row is not the copy the plan named any more.
    #[error("{key:?}: the copy on {member} is no longer the one the plan named: {reason}")]
    CopyChanged {
        /// the object.
        key: String,
        /// the member holding the copy.
        member: String,
        /// what differed, in one clause.
        reason: String,
    },
    /// The member has not confirmed conditional deletes, so the copy cannot be
    /// deleted under its recorded etag.
    #[error(
        "{member} has not confirmed conditional deletes, so a copy cannot be deleted under \
         its recorded etag"
    )]
    NotGuarded {
        /// the member that would have to honour the condition.
        member: String,
    },
    /// Dropping the copy would leave fewer verified copies than the object promised.
    #[error(
        "dropping {key:?} from {member} would leave {remaining_verified} verified copy(ies) \
         of the {expected} the object promised; the copy is kept"
    )]
    WouldBreakCopies {
        /// the object.
        key: String,
        /// the member the copy would have left.
        member: String,
        /// verified copies that would remain on other members.
        remaining_verified: u8,
        /// verified copies the object promised.
        expected: u8,
    },
    /// Dropping the copy would leave fewer distinct failure domains than the policy
    /// keeps.
    #[error(
        "dropping {key:?} from {member} would empty failure domain {domain}: {remaining} \
         domain(s) would remain where the policy keeps {expected}; the copy is kept"
    )]
    WouldEmptyDomain {
        /// the object.
        key: String,
        /// the member the copy would have left.
        member: String,
        /// the domain that would lose its last copy.
        domain: String,
        /// distinct domains that would remain.
        remaining: u8,
        /// distinct domains the policy keeps.
        expected: u8,
    },
    /// A key this build cannot address: a pool key or a member's physical key.
    #[error("a key this build cannot use: {reason}")]
    InvalidKey {
        /// what was wrong with it.
        reason: String,
    },
    /// The caller cancelled.
    #[error("the drop was cancelled")]
    Cancelled,
    /// The throttle refused: a spent op budget, an unfillable window, or a
    /// cancellation that raced the permit.
    #[error(transparent)]
    Throttle(#[from] ThrottleError),
    /// The catalog refused.
    #[error(transparent)]
    Catalog(#[from] FederationError),
    /// The journal refused a write.
    #[error(transparent)]
    Journal(#[from] journal::JournalError),
    /// The catalog's object and location rows refused.
    #[error(transparent)]
    Objects(#[from] objects::ObjectError),
    /// A member refused or did not answer.
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// sqlite refused a statement the commit ran directly.
    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),
    /// The catalog's blocking task did not finish.
    #[error("the catalog task did not finish: {0}")]
    Task(String),
}

impl DropError {
    /// Did the caller ask to stop, rather than the world saying no?
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        match self {
            Self::Cancelled => true,
            Self::Throttle(error) => matches!(error, ThrottleError::Cancelled),
            _ => false,
        }
    }
}

/// What the catalog says about the object right now.
struct Snapshot {
    object: ObjectRow,
    locations: Vec<LocationRow>,
}

/// Execute one planned drop: journal the intent, re-check the promise, delete the
/// copy under its recorded etag, then settle the row and the ledger in one
/// `IMMEDIATE` transaction.
///
/// A repeated request for a copy that is already gone returns
/// [`DropOutcome::removed`] `false` and costs no member call. An object that would
/// break its copy count or its failure-domain promise is refused with
/// [`DropError::WouldBreakCopies`] or [`DropError::WouldEmptyDomain`], its intent
/// abandoned, and nothing deleted.
///
/// # Errors
///
/// [`DropError`]: a member that refused, did not answer or could not be reached
/// (the intent stays open for recovery when the member did not answer), a promise
/// that would break, a revision that moved, a cancelled token, or a catalog refusal.
pub async fn execute_drop(
    ctx: &MoveCtx,
    request: &DropRequest,
    throttle: &Throttle,
    cancel: &CancellationToken,
) -> Result<DropOutcome, DropError> {
    if cancel.is_cancelled() {
        return Err(DropError::Cancelled);
    }
    // one drop is one operation against the run's budget, before anything is spent
    throttle.take_op()?;

    let member = ctx
        .member(request.member.as_str())
        .cloned()
        .ok_or_else(|| DropError::UnknownMember {
            member: request.member.as_str().to_owned(),
        })?;
    let physical = parse_key(&request.physical)?;
    let condition = delete_condition(request, member.as_ref())?;

    let Some(snapshot) = load_snapshot(ctx, &request.key).await? else {
        return Ok(DropOutcome::nothing_to_do(request));
    };
    check_object(request, &snapshot)?;
    if !snapshot
        .locations
        .iter()
        .any(|location| location.member_id == request.member.as_str())
    {
        return Ok(DropOutcome::nothing_to_do(request));
    }
    check_plan(request, &snapshot)?;

    // the intent goes down before the member is asked, so a crash in between leaves
    // a row recovery can settle from what the member holds
    let mut intent = NewIntent::new(JournalOp::Delete, request.key.clone())
        .source(request.member.as_str())
        .source_physical(request.physical.as_str())
        .expecting(request.expected_version)
        .sized(request.bytes);
    if let Some(checksum) = snapshot.object.checksum.clone() {
        intent = intent.with_checksum(checksum);
    }
    let seq = begin_intent(ctx, intent).await?;

    // the promise check again, from a fresh read, right before a byte goes: the plan
    // was a moment ago and another writer may have changed the rows since
    let fresh = match load_snapshot(ctx, &request.key).await {
        Ok(fresh) => fresh,
        Err(error) => {
            abandon_intent(ctx, seq).await;
            return Err(error);
        }
    };
    let Some(fresh) = fresh else {
        abandon_intent(ctx, seq).await;
        return Ok(DropOutcome::nothing_to_do(request));
    };
    let settled = check_object(request, &fresh)
        .and_then(|()| check_plan(request, &fresh))
        .and_then(|()| check_promise(ctx, request, &fresh));
    if let Err(error) = settled {
        abandon_intent(ctx, seq).await;
        return Err(error);
    }
    if !fresh
        .locations
        .iter()
        .any(|location| location.member_id == request.member.as_str())
    {
        abandon_intent(ctx, seq).await;
        return Ok(DropOutcome::nothing_to_do(request));
    }

    let delete = DeleteRequest {
        key: physical,
        condition,
    };
    let started = Instant::now();
    let answer = member.delete(delete, cancel.clone()).await;
    ctx.observe(&request.member, started, &answer).await;
    match answer {
        Ok(()) | Err(StorageError::NotFound { .. }) => {
            commit_deleted(ctx, &request.key, request.member.as_str(), seq).await?;
            Ok(DropOutcome {
                key: request.key.clone(),
                member: request.member.as_str().to_owned(),
                seq,
                bytes_freed: request.bytes,
                requests: 1,
                removed: true,
            })
        }
        // the caller's token is not an answer from the member: leave the row for
        // recovery, which asks the member when it can
        Err(StorageError::Cancelled) => Err(DropError::Cancelled),
        // unreachable is not an answer either: the intent stays open and recovery
        // settles it from what the member holds when it can be reached again
        Err(error @ StorageError::Unavailable { .. }) => Err(DropError::Storage(error)),
        // the member answered and refused: the bytes stay where they are, so the row
        // stays too. Asking the same member again would get the same answer, so the
        // intent is closed instead of waiting for a pass that cannot help.
        Err(error) => {
            abandon_intent(ctx, seq).await;
            Err(DropError::Storage(error))
        }
    }
}

// ---------------------------------------------------------------------------
// preflight: no catalog write, no bytes
// ---------------------------------------------------------------------------

async fn catalog_call<T, E, F>(ctx: &MoveCtx, f: F) -> Result<T, DropError>
where
    T: Send + 'static,
    E: Into<DropError> + From<rusqlite::Error> + Send + 'static,
    F: FnOnce(&mut PoolCatalog) -> Result<T, E> + Send + 'static,
{
    let catalog = Arc::clone(&ctx.catalog);
    tokio::task::spawn_blocking(move || {
        let mut guard = catalog.lock().unwrap_or_else(PoisonError::into_inner);
        f(&mut guard)
    })
    .await
    .map_err(|error| DropError::Task(error.to_string()))?
    .map_err(Into::into)
}

async fn load_snapshot(ctx: &MoveCtx, key: &str) -> Result<Option<Snapshot>, DropError> {
    let key = key.to_owned();
    let snapshot = catalog_call(ctx, move |catalog| {
        catalog.read(|conn| {
            let Some(object) = objects::object_get(conn, &key)? else {
                return Ok(None);
            };
            if object.is_deleted() {
                return Ok(None);
            }
            let locations = objects::locations_of(conn, &key)?;
            Ok(Some(Snapshot { object, locations }))
        })
    })
    .await?;
    Ok(snapshot)
}

/// The object is still the one the plan saw.
fn check_object(request: &DropRequest, snapshot: &Snapshot) -> Result<(), DropError> {
    if snapshot.object.version != request.expected_version {
        return Err(DropError::VersionMoved {
            key: request.key.clone(),
            expected: request.expected_version,
            found: snapshot.object.version,
        });
    }
    Ok(())
}

/// The copy row on the member is still the copy the plan named.
fn check_plan(request: &DropRequest, snapshot: &Snapshot) -> Result<(), DropError> {
    let Some(copy) = snapshot
        .locations
        .iter()
        .find(|location| location.member_id == request.member.as_str())
    else {
        return Ok(());
    };
    if copy.physical_key != request.physical {
        return Err(DropError::CopyChanged {
            key: request.key.clone(),
            member: request.member.as_str().to_owned(),
            reason: format!(
                "the catalog records it at {:?}, the plan named {:?}",
                copy.physical_key, request.physical
            ),
        });
    }
    if copy.member_etag != request.etag {
        return Err(DropError::CopyChanged {
            key: request.key.clone(),
            member: request.member.as_str().to_owned(),
            reason: format!(
                "the catalog records etag {:?}, the plan named {:?}",
                copy.member_etag, request.etag
            ),
        });
    }
    Ok(())
}

/// The delete is guarded by the etag the plan recorded; a member that cannot
/// honour a condition refuses the drop before a byte is touched.
fn delete_condition(
    request: &DropRequest,
    member: &dyn ObjectStore,
) -> Result<ReadCondition, DropError> {
    let Some(raw) = &request.etag else {
        return Ok(ReadCondition::unconditional());
    };
    let etag = Etag::new(raw.clone()).map_err(|error| DropError::InvalidKey {
        reason: format!("the copy's etag {raw:?} is not usable: {error}"),
    })?;
    if !member
        .capabilities()
        .supports_condition(&WriteCondition::MatchEtag(etag.clone()))
    {
        return Err(DropError::NotGuarded {
            member: request.member.as_str().to_owned(),
        });
    }
    Ok(ReadCondition::new(Some(etag), None))
}

/// Would this drop leave the object below what it promised?
///
/// Two promises, checked the same way the plan and the repair path read them: the
/// other members must still hold `copies_expected` verified copies, and when the
/// pool's replication policy keeps copies apart the remaining copies must still
/// cover the distinct failure domains the policy asks for.
fn check_promise(
    ctx: &MoveCtx,
    request: &DropRequest,
    snapshot: &Snapshot,
) -> Result<(), DropError> {
    let others: Vec<&LocationRow> = snapshot
        .locations
        .iter()
        .filter(|location| location.member_id != request.member.as_str())
        .collect();
    let expected_copies = snapshot.object.copies_expected.max(1);
    let verified = others
        .iter()
        .filter(|location| {
            location.state == LocationState::Present && location.verified_at_ms.is_some()
        })
        .count();
    let remaining_verified = u8::try_from(verified).unwrap_or(u8::MAX);
    if remaining_verified < expected_copies {
        return Err(DropError::WouldBreakCopies {
            key: request.key.clone(),
            member: request.member.as_str().to_owned(),
            remaining_verified,
            expected: expected_copies,
        });
    }

    let Some(pool) = ctx.pool() else {
        return Ok(());
    };
    let expected_domains = pool
        .resolve_protection(None)
        .piece_count()
        .max(snapshot.object.copies_expected);
    if expected_domains <= 1 {
        return Ok(());
    }
    let scope = s3drive_pool::DomainScope::Provider;
    let Some(dropped_domain) = domain_of(pool, scope, request.member.as_str()) else {
        return Ok(());
    };
    let remaining: BTreeSet<String> = others
        .iter()
        .filter(|location| location.state != LocationState::Missing)
        .filter_map(|location| domain_of(pool, scope, &location.member_id))
        .collect();
    let covered = u8::try_from(remaining.len()).unwrap_or(u8::MAX);
    if !remaining.contains(&dropped_domain) && covered < expected_domains {
        return Err(DropError::WouldEmptyDomain {
            key: request.key.clone(),
            member: request.member.as_str().to_owned(),
            domain: dropped_domain,
            remaining: covered,
            expected: expected_domains,
        });
    }
    Ok(())
}

/// The failure domain a member sits in under the pool's scope, when it has one.
fn domain_of(pool: &Pool, scope: s3drive_pool::DomainScope, member: &str) -> Option<String> {
    let id = s3drive_pool::MemberId::new(member.to_owned()).ok()?;
    let spec = pool.member(&id)?;
    scope.distinct_key(spec)
}

// ---------------------------------------------------------------------------
// the journal and the one transaction
// ---------------------------------------------------------------------------

async fn begin_intent(ctx: &MoveCtx, intent: NewIntent) -> Result<u64, DropError> {
    let now = now_ms();
    catalog_call(ctx, move |catalog| {
        catalog.write(|tx| journal::begin_intent(tx, intent, now))
    })
    .await
}

/// `pending -> abandoned`, for a drop that did not happen. A refusal to close it is
/// loud: the row then stays open for recovery, which is the honest outcome.
async fn abandon_intent(ctx: &MoveCtx, seq: u64) {
    let now = now_ms();
    let answer = catalog_call(ctx, move |catalog| {
        catalog.write(|tx| journal::finish_intent(tx, seq, IntentOutcome::Abandoned, now))
    })
    .await;
    if let Err(error) = answer {
        tracing::warn!(seq, %error, "an abandoned drop intent could not be closed");
    }
}

/// One `IMMEDIATE` transaction: the copy row goes, the ledger gives its bytes back
/// in the same statement, and the intent runs `applied -> committed`.
///
/// The lock is taken before the rows are read so a second writer cannot commit
/// between the delete confirmation and the row it is about to drop.
async fn commit_deleted(ctx: &MoveCtx, key: &str, member: &str, seq: u64) -> Result<(), DropError> {
    let now = now_ms();
    let key = key.to_owned();
    let member = member.to_owned();
    catalog_call(ctx, move |catalog| {
        catalog.write_immediate(|tx| -> Result<(), DropError> {
            objects::commit_deleted_copy(tx, &key, &member)?;
            journal::finish_intent(tx, seq, IntentOutcome::Applied, now)?;
            journal::finish_intent(tx, seq, IntentOutcome::Committed, now)?;
            Ok(())
        })
    })
    .await
}

fn parse_key(raw: &str) -> Result<ObjectKey, DropError> {
    ObjectKey::new(raw.to_owned()).map_err(|error| DropError::InvalidKey {
        reason: format!("{raw:?}: {error}"),
    })
}
