//! Where a new multipart upload's bytes will land, and what revision it started over.
//!
//! Placement is one decision, made once, for a key the pool does not hold. A key it does
//! hold is not a placement question at all: an overwrite goes back to the member that
//! already has the object, under the key it already has, because moving a live
//! object is the rebalancer's decision and never a write's.

use s3drive_pool::{
    MemberId, PlacementCandidate, PlacementError, PlacementReason, PlacementRequest, RuleRef,
};

use super::{capacity_error, corrupt_member, object_row, storage_from_store};
use crate::router::{self, Route};
use crate::{FederatedStore, StoreState};
use s3drive_catalog::federation::LocationRole;
use s3drive_core::ObjectKey;
use s3drive_storage::StorageError;

/// Where the bytes of a new upload will go, and what revision the object is at.
pub(super) struct Target {
    /// The member the upload lives on.
    pub(super) member: MemberId,
    /// The member's store from the snapshot the decision was taken under.
    pub(super) member_store: std::sync::Arc<crate::MemberStore>,
    /// The key that member stores the object at.
    pub(super) physical_key: String,
    /// The revision the upload expects to produce over, when the object has one.
    pub(super) expected_version: Option<u64>,
}

/// Decide the member and the physical key for a new upload.
///
/// `now` is the instant `create_multipart` read once and passes down; nothing here asks the
/// host what time it is. Every decision is taken against `state`, one snapshot of the
/// swappable pool.
///
/// # Errors
///
/// [`StorageError::InvalidRequest`] for a control key or a live object with no copy;
/// [`StorageError::Provider`] with the code `placement` when no member can take the
/// object, or `catalog`/`capacity` when the numbers behind the decision cannot be read.
pub(super) async fn place(
    store: &FederatedStore,
    state: &StoreState,
    key: &ObjectKey,
    now: u64,
) -> Result<Target, StorageError> {
    match router::route(store, key)
        .await
        .map_err(storage_from_store)?
    {
        Route::Object(object) => {
            let primary = object
                .copies
                .iter()
                .find(|copy| copy.role == LocationRole::Primary)
                .or_else(|| object.copies.first())
                .ok_or_else(|| {
                    StorageError::InvalidRequest(format!(
                        "{} is a live object with no recorded copy, so there is nothing to \
                         overwrite",
                        key.as_str()
                    ))
                })?;
            let member = MemberId::new(primary.member_id.clone())
                .map_err(|error| corrupt_member(&primary.member_id, error))?;
            let member_store = state
                .member(&member)
                .ok_or_else(|| StorageError::Unavailable {
                    member: member.as_str().to_owned(),
                    reason: "the pool has no store for this member".to_owned(),
                })?;
            Ok(Target {
                member,
                member_store,
                physical_key: primary.physical_key.clone(),
                expected_version: Some(object.object.version),
            })
        }
        Route::Control(control) => Err(StorageError::InvalidRequest(format!(
            "{} is a control key of member {}; it never takes a multipart upload",
            key.as_str(),
            control.member.as_str()
        ))),
        Route::Unknown => {
            let pool = &state.pool;
            let candidates = candidates(store, state, now)?;
            let path = store.path_of(key);
            let rule = path
                .as_deref()
                .map(|path| pool.resolve_rule(path))
                .unwrap_or(RuleRef::Default);
            let replication = pool.resolve_replication(path.as_deref());
            let policy = &pool.placement;
            let strategy = policy
                .rule(rule)
                .map_or(policy.default_strategy, |rule| rule.strategy);
            let request = PlacementRequest {
                key,
                // "not known yet" in the pool crate's own words: a file still being written
                // has no size, and a request that invented one would be filtered against a
                // number nobody measured
                size: 0,
                path: path.as_deref(),
                strategy,
                copies: replication.copies,
                domain: replication.failure_domain,
                require_condition: true,
                exclude: Vec::new(),
                reason: PlacementReason::NewObject,
            };
            let decision = state.placement.choose(&request, &candidates).map_err(
                |error: PlacementError| StorageError::Provider {
                    code: Some("placement".to_owned()),
                    message: error.to_string(),
                },
            )?;
            let member_store =
                state
                    .member(&decision.member)
                    .ok_or_else(|| StorageError::Unavailable {
                        member: decision.member.as_str().to_owned(),
                        reason: "the pool has no store for this member".to_owned(),
                    })?;
            // a tombstone keeps the version it was deleted at and a create after it has to
            // move forward, so the expectation is the row's number, not "nothing"
            let expected_version = object_row(store, key).await?.map(|row| row.version);
            Ok(Target {
                member: decision.member,
                member_store,
                physical_key: key.as_str().to_owned(),
                expected_version,
            })
        }
    }
}

/// Every member the pool holds, as the placement chooser wants them.
///
/// The list is [`crate::candidates::of`]'s — the same builder the whole-object put uses —
/// over the store's capacity source, so the two write paths cannot disagree about a
/// member's free space, its price or its object ceiling.
fn candidates(
    store: &FederatedStore,
    state: &StoreState,
    now: u64,
) -> Result<Vec<PlacementCandidate>, StorageError> {
    let limits = store.capacity().limits();
    let view = store
        .capacity()
        .view(now)
        .map_err(|error| capacity_error(&error))?;
    Ok(crate::candidates::of(&state.pool, &view, &limits))
}
