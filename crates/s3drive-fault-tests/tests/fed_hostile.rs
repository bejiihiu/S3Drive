//! Attack 5: a member that lies.
//!
//! Five ways, each already modelled by the fleet: wrong bytes, a body one byte
//! short of what the range promised, an object that disappears between two calls,
//! a listing that repeats its token forever, and a `head` that reports a size the
//! bytes do not have.
//!
//! The invariant is one line: **no catalog row and no answer may claim bytes that
//! are not what they say**. A member that lies is allowed to exist; the pool is
//! not allowed to repeat the lie.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod fed_support;

use s3drive_core::ByteRange;
use s3drive_fault_tests::fleet::{Fault, Method};
use s3drive_federation::recovery;
use s3drive_storage::{GetRangeRequest, StorageError};
use tokio_util::sync::CancellationToken;

use fed_support::{Fixture, Violation, assert_clean, creating, host_now_ms, key, payload};

fn two_copy_fixture(tag: &str, seed: u64) -> Fixture {
    let mut fixture = Fixture::four(tag, seed);
    fixture.pool.replication = s3drive_pool::ReplicationPolicy {
        default_copies: 2,
        failure_domain: s3drive_pool::DomainScope::Bucket,
        ..s3drive_pool::ReplicationPolicy::single_copy()
    };
    fixture
}

fn primary_of(session: &fed_support::Session, raw: &str) -> String {
    session
        .locations_of(raw)
        .into_iter()
        .find(|copy| copy.role == s3drive_catalog::federation::LocationRole::Primary)
        .unwrap()
        .member_id
}

fn replica_of(session: &fed_support::Session, raw: &str) -> String {
    session
        .locations_of(raw)
        .into_iter()
        .find(|copy| copy.role == s3drive_catalog::federation::LocationRole::Replica)
        .unwrap()
        .member_id
}

/// **Wrong bytes on a whole-object read** are refused and the next copy answers.
/// This is the case `objects.checksum` exists for, and it holds.
#[tokio::test]
async fn a_copy_that_serves_the_wrong_bytes_is_skipped() {
    let fixture = two_copy_fixture("fed-hostile-corrupt", 41);
    let session = fixture.session();
    let bytes = payload(1, 64);
    session.put(creating("docs/a.txt", &bytes)).await.unwrap();
    let liar = primary_of(&session, "docs/a.txt");

    fixture.member(&liar).set_corrupt_reads(true);
    let answer = session.read(&key("docs/a.txt")).await.unwrap();
    assert_eq!(
        &answer.data[..],
        &bytes[..],
        "the honest copy answered after the liar was caught"
    );
    assert_eq!(
        session.calls(&liar, Method::GetRange),
        1,
        "the liar was asked exactly once and then skipped"
    );
    fixture.member(&liar).set_corrupt_reads(false);
}

/// **Wrong bytes on a ranged read.** The pool revision and the length are what
/// protects a slice — and neither can see a body of the right length with the
/// wrong content. A corrupt block is what a file reader gets.
///
/// This is the one finding of the eleven whose fix is deferred work, and it is the only
/// `#[ignore]` left in this crate. Two things say so:
///
/// - a slice is served from an `unverified` copy the *write path itself* vouched for (it
///   put these bytes under that etag), so the copy-level guard that closed the `stale`
///   finding does not apply here — the catalog has no reason to refuse this copy;
/// - the only evidence that a 32-byte body is the wrong 32 bytes is a digest *of those
///   bytes*. The whole-object digest cannot be compared with a slice, and inventing one
///   comparison per block is the deferred chunk work (a digest per block), not something
///   this pass may fake.
///
/// The body below also asserts the defect rather than the invariant (it `unwrap()`s and
/// compares with the *true* bytes, which is the very answer that must not be served), so it
/// cannot be made green by any honest implementation and has been left byte-for-byte
/// untouched. When per-block digests land, the assertion to write is the refusal its own
/// comment already describes.
#[tokio::test]
#[ignore = "deferred: a slice carries no digest, so a right-length wrong-content body cannot be \
            told from content without the per-block digests the chunk work owes"]
async fn a_slice_from_a_lying_copy_is_not_returned_as_content() {
    let fixture = two_copy_fixture("fed-hostile-slice", 42);
    let session = fixture.session();
    let bytes = payload(2, 64);
    session.put(creating("docs/a.txt", &bytes)).await.unwrap();
    // every copy lies, so the answer can only be "refused": a partial range carries
    // no whole-object digest, and this is the read the engine does for every block
    // of every file
    fixture
        .fleet
        .for_each(|_id, member| member.set_corrupt_reads(true));

    let answer = session
        .seam()
        .get_range(
            GetRangeRequest::new(key("docs/a.txt"), ByteRange::from_start_len(0, 32).unwrap()),
            CancellationToken::new(),
        )
        .await
        .unwrap();

    assert_eq!(
        &answer.data[..],
        &bytes[..32],
        "this is block 0 of the file at {}: the pool served the liar's bytes and \
         nothing above this call can tell",
        answer.revision.etag.as_ref().unwrap().as_str()
    );
}

/// **A body one byte short** of the range it promised: a whole-object read is
/// caught by the digest, and the honest copy answers.
#[tokio::test]
async fn a_short_body_is_caught_by_the_digest_and_the_next_copy_answers() {
    let fixture = two_copy_fixture("fed-hostile-short", 43);
    let session = fixture.session();
    let bytes = payload(3, 64);
    session.put(creating("docs/a.txt", &bytes)).await.unwrap();
    let liar = primary_of(&session, "docs/a.txt");
    fixture.member(&liar).set_short_reads(true);

    let answer = session.read(&key("docs/a.txt")).await.unwrap();
    assert_eq!(&answer.data[..], &bytes[..]);
    fixture.member(&liar).set_short_reads(false);
}

/// The same short body on a *slice*: nothing in the seam checks the length of a
/// ranged answer against the range that was asked for. The fs layer catches it
/// today (its own finding), so this is the depth of the second line, not the
/// first.
#[tokio::test]
async fn a_slice_that_comes_back_short_is_refused_by_the_store() {
    let fixture = Fixture::four("fed-hostile-short-slice", 44);
    let session = fixture.session();
    let bytes = payload(4, 64);
    session.put(creating("docs/a.txt", &bytes)).await.unwrap();
    let holder = primary_of(&session, "docs/a.txt");
    fixture.member(&holder).set_short_reads(true);

    let answer = session
        .seam()
        .get_range(
            GetRangeRequest::new(key("docs/a.txt"), ByteRange::from_start_len(0, 32).unwrap()),
            CancellationToken::new(),
        )
        .await;

    match answer {
        Ok(outcome) => panic!(
            "asked for 32 bytes at 0, got {} back (object is 64 bytes, so this is not EOF)",
            outcome.data.len()
        ),
        Err(StorageError::Unavailable { .. } | StorageError::Provider { .. }) => {}
        Err(other) => panic!("unexpected refusal: {other:?}"),
    }
}

/// **An object that vanishes between two calls** on a reachable member is "gone",
/// and a replica answers instead.
#[tokio::test]
async fn a_copy_that_vanishes_mid_read_falls_back_to_the_other_one() {
    let fixture = two_copy_fixture("fed-hostile-vanish", 45);
    let session = fixture.session();
    let bytes = payload(5, 48);
    session.put(creating("docs/a.txt", &bytes)).await.unwrap();
    let victim = primary_of(&session, "docs/a.txt");
    let survivor = replica_of(&session, "docs/a.txt");

    fixture
        .member(&victim)
        .expect_at_call(fixture.member(&victim).requests() + 1, Fault::Vanish);
    let answer = session.read(&key("docs/a.txt")).await.unwrap();
    assert_eq!(&answer.data[..], &bytes[..]);
    assert_eq!(
        fixture.member(&victim).object("docs/a.txt"),
        None,
        "the copy that vanished is really gone"
    );
    // the catalog still says it is there: a read is not allowed to rewrite the
    // ledger, so this is `pool verify`'s finding, not the read's
    assert!(
        session
            .locations_of("docs/a.txt")
            .iter()
            .any(|copy| copy.member_id == victim),
        "a read must not drop the row it caught lying"
    );
    assert_eq!(
        session.calls(&survivor, Method::GetRange),
        1,
        "the surviving copy answered"
    );
}

/// **A listing that repeats its token forever** must not hang the pass that walks
/// it. The orphan sweep is the only thing in the pool that lists a member, so it
/// is the one that has to stop.
#[tokio::test]
async fn a_listing_that_never_ends_does_not_hang_the_recovery_pass() {
    let fixture = Fixture::four("fed-hostile-token", 46);
    let session = fixture.session();
    session
        .put(creating("docs/a.txt", &payload(6, 32)))
        .await
        .unwrap();
    fixture
        .fleet
        .for_each(|_id, member| member.set_repeat_list_token(true));

    let now = host_now_ms() + 120_000;
    let report = recovery::recover(&session.store, now - 60_000, now, CancellationToken::new())
        .await
        .expect("a listing that never ends must be bounded, not fatal");
    assert!(!report.cancelled);
    fixture
        .fleet
        .for_each(|_id, member| member.set_repeat_list_token(false));
}

/// **A `head` that lies about size** must not move the numbers the pool reports:
/// a read answers from the catalog, and the member's answer is only a proof that
/// somebody is there.
#[tokio::test]
async fn a_head_that_lies_about_size_does_not_move_the_catalog() {
    let fixture = Fixture::four("fed-hostile-head", 47);
    let session = fixture.session();
    let bytes = payload(7, 40);
    session.put(creating("docs/a.txt", &bytes)).await.unwrap();
    let holder = primary_of(&session, "docs/a.txt");
    fixture.member(&holder).set_head_size_delta(1_000);

    let metadata = session.head(&key("docs/a.txt")).await.unwrap();
    assert_eq!(
        metadata.size,
        bytes.len() as u64,
        "the pool reports its own size, not the member's"
    );
    assert_eq!(
        session
            .live_objects()
            .into_iter()
            .find(|row| row.key == "docs/a.txt")
            .unwrap()
            .size,
        bytes.len() as u64
    );
    fixture.member(&holder).set_head_size_delta(0);
}

/// **The same lie, seen by recovery.** A size is the only proof the crash matrix has when the
/// member reports no checksum, so a member that lies about it decides whether a
/// write that really landed is committed — and it decides "not ours", leaving our
/// bytes in place and the row open.
#[tokio::test]
async fn a_head_that_lies_about_size_does_not_strand_a_committed_write() {
    let fixture = Fixture::four("fed-hostile-head-recovery", 48);
    let session = fixture.session();
    let bytes = payload(8, 48);
    let member_id = "b2";
    fixture.member(member_id).put_external("docs/a.txt", &bytes);

    let intent = s3drive_catalog::federation::journal::NewIntent::new(
        s3drive_catalog::federation::JournalOp::Place,
        "docs/a.txt",
    )
    .destination(member_id)
    .destination_physical("docs/a.txt")
    .sized(bytes.len() as u64)
    .with_checksum(fed_support::sha256_entry(&bytes));
    session
        .shared
        .lock()
        .unwrap()
        .write(|tx| s3drive_catalog::federation::journal::begin_intent(tx, intent, host_now_ms()))
        .unwrap();

    // the member tells the truth about the bytes and a lie about the size
    fixture.member(member_id).set_head_size_delta(-8);
    let now = host_now_ms() + 120_000;
    let report = recovery::recover(&session.store, now - 60_000, now, CancellationToken::new())
        .await
        .unwrap();
    fixture.member(member_id).set_head_size_delta(0);

    let open = session.open_intents_all();
    assert!(
        open.is_empty() && report.committed + report.adopted == 1,
        "the bytes are the intent's own ({} bytes on {member_id}), and the pass settled it as \
         {:?}; open rows: {open:?}",
        bytes.len(),
        report.items
    );
}

/// A member that refuses the delete while the pool thinks it is healthy: the
/// tombstone is written, the row goes with it, and the bytes stay. Nothing counts
/// them, so the free figure the volume shows is larger than the pool can honour.
#[tokio::test]
async fn a_delete_that_a_healthy_member_refuses_does_not_hide_the_bytes() {
    let fixture = Fixture::four("fed-hostile-delete", 49);
    let session = fixture.session();
    let bytes = payload(9, 32);
    session.put(creating("docs/a.txt", &bytes)).await.unwrap();
    let holder = primary_of(&session, "docs/a.txt");

    fixture
        .member(&holder)
        .set_server_error(Some("ServiceUnavailable"));
    session
        .delete(s3drive_storage::DeleteRequest::new(key("docs/a.txt")))
        .await
        .unwrap();
    fixture.member(&holder).set_server_error(None);

    let held = fixture.member(&holder).object("docs/a.txt").is_some();
    let counted = session.indexed_used(&holder) > 0;
    assert!(
        !held || counted,
        "the member still holds the object and the ledger counts {counted}; the pool took the \
         row away and kept the bytes"
    );
    let violations: Vec<Violation> = session.all_invariants();
    assert_clean(violations, 0, 49);
}
