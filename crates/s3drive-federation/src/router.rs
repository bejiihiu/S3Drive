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
