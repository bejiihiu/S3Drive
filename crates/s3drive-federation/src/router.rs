//! Which member holds a key, and which physical key it is there.
//!
//! The seam speaks in one dimension — a key — and nothing else
//! ([`s3drive_storage::ObjectStore`]). So the store answers "where do these bytes
//! live?" from inside itself, and the pool catalog is the answer: `object_get` gives
//! the object row (version, size, checksum, state) and `locations_of` gives every
//! copy with its member, physical key, role and recorded etag.
//!
//! Three rules, in the order they apply:
//!
//! 1. **A reserved key never follows policy.** Anything under the pool's reserved
//!    prefix (`.s3drive/`) — the exclusive lock, the catalog's control records, the
//!    journal — resolves to the pinned control member, whatever the catalog says and
//!    whatever placement would have chosen. Two mounts of one pool must not be able
//!    to pick two different members for one lock object; that is as close to a
//!    catastrophe as this subsystem gets, because two writers in one managed
//!    namespace each believe they hold the lock.
//! 2. **A key the catalog does not know is `NotFound`, and no member is asked.** A
//!    federated bucket cannot be walked to discover keys (the namespace is the
//!    catalog), so asking a member would be both slow and a lie: the member would
//!    answer about its own unrelated namespace.
//! 3. **A tombstone is not an object.** The catalog keeps deleted rows on purpose so
//!    "never existed" and "deleted" stay tellable apart, and the read path treats
//!    both as absent.

use s3drive_catalog::federation::{LocationRow, ObjectRow, objects};
use s3drive_core::ObjectKey;
use s3drive_pool::MemberId;

use crate::{FederatedStore, StoreError};

/// A key that lives on the pinned control member and nowhere else.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlRoute {
    /// The member the pool pinned for control objects.
    pub member: MemberId,
    /// The key inside that member. Control keys are not rewritten: the pool's
    /// reserved prefix is already part of the key.
    pub physical_key: String,
}

/// A live pool object: its row and every copy of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectRoute {
    /// `objects` as the catalog holds it: version, size, checksum, state.
    pub object: ObjectRow,
    /// Every copy, primary first then by member id (the catalog's own order).
    pub copies: Vec<LocationRow>,
}

/// Where a key resolves to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Route {
    /// A control key: one member, no catalog row, no policy.
    Control(ControlRoute),
    /// A pool object the catalog knows and holds live.
    Object(ObjectRoute),
    /// Nothing lives at this key — never written, or deleted.
    Unknown,
}

/// Resolve one key.
///
/// A reserved key short-circuits before the catalog is opened: it must resolve to the
/// control member even if some row claims otherwise, and it must not cost a query on a
/// path (the exclusive lock) that runs before a mount can do anything.
///
/// # Errors
///
/// [`StoreError`] when the catalog cannot answer. A key it answers "no" for is
/// [`Route::Unknown`], not an error.
pub async fn route(store: &FederatedStore, key: &ObjectKey) -> Result<Route, StoreError> {
    if store.pool().is_reserved(key.as_str()) {
        return Ok(Route::Control(ControlRoute {
            member: store.control_member().clone(),
            physical_key: key.as_str().to_owned(),
        }));
    }

    let lookup = key.as_str().to_owned();
    let (object, copies) = store
        .catalog()
        .read(move |catalog| {
            catalog.read(|conn| {
                let Some(object) = objects::object_get(conn, &lookup)? else {
                    return Ok((None, Vec::new()));
                };
                if object.is_deleted() {
                    // a tombstone has no copies left to list; the answer is "absent"
                    return Ok((Some(object), Vec::new()));
                }
                let copies = objects::locations_of(conn, &lookup)?;
                Ok((Some(object), copies))
            })
        })
        .await?;

    match object {
        Some(object) if !object.is_deleted() => Ok(Route::Object(ObjectRoute { object, copies })),
        _ => Ok(Route::Unknown),
    }
}
