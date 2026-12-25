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
//! ranged read is the pool revision (the layer above compares it) and the block's own
//! length against the object size.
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
