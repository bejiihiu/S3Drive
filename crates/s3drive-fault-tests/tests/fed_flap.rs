//! Attack 2: a member leaves the pool in the middle of a sequence and comes
//! back.
//!
//! What must hold: a member that is down takes no new bytes, a read of an object
//! whose preferred copy is down still answers from the copy that is up, and a
//! member's return does not turn one object into two.
//!
//! The two facts a test has to move together are `ObjectStore`-level (`the
//! endpoint does not answer`) and pool-level (`this member's health is offline`,
//! which is what placement and the read order read). [`Fixture::set_down`] moves
//! both, because in the product they are moved by a probe and by a failure
//! report.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod fed_support;

use s3drive_catalog::federation::LocationRole;
use s3drive_fault_tests::fleet::Method;
use s3drive_federation::recovery;
use s3drive_storage::{GetRangeRequest, StorageError};
use tokio_util::sync::CancellationToken;

use fed_support::{Fixture, Violation, assert_clean, creating, key, payload};

/// A fixture whose policy asks for two copies on two different members.
fn two_copy_fixture(tag: &str, seed: u64) -> Fixture {
    let mut fixture = Fixture::new(tag, seed, fed_support::four_profiles());
    fixture.pool.replication = s3drive_pool::ReplicationPolicy {
        default_copies: 2,
        failure_domain: s3drive_pool::DomainScope::Bucket,
        ..s3drive_pool::ReplicationPolicy::single_copy()
    };
    fixture
}

/// The primary member of one key, as the catalog records it.
fn primary_of(session: &fed_support::Session, raw: &str) -> String {
    session
        .locations_of(raw)
        .into_iter()
        .find(|copy| copy.role == LocationRole::Primary)
        .unwrap_or_else(|| panic!("{raw} has no primary copy"))
        .member_id
}

/// The replica member of one key.
fn replica_of(session: &fed_support::Session, raw: &str) -> String {
    session
        .locations_of(raw)
        .into_iter()
        .find(|copy| copy.role == LocationRole::Replica)
        .unwrap_or_else(|| panic!("{raw} has no replica"))
        .member_id
}

/// A member that is down takes no new bytes: placement never offers it, and no
/// member call is ever made for the keys written while it is away.
#[tokio::test]
async fn a_write_is_not_placed_on_a_member_that_is_down() {
    let fixture = two_copy_fixture("fed-flap-writes", 21);
    let session = fixture.session();
    session
        .put(creating("before/x.txt", &payload(1, 32)))
        .await
        .unwrap();

    let down = "minio";
    fixture.set_down(&session, down, true);

    let mut keys = Vec::new();
    for index in 0..8u64 {
        let raw = format!("while-down/{index}.txt");
        session
            .put(creating(&raw, &payload(index, 24)))
            .await
            .unwrap_or_else(|error| panic!("put {raw} with {down} down failed with {error:?}"));
        keys.push(raw);
    }

    for raw in &keys {
        for copy in session.locations_of(raw) {
            assert_ne!(
                copy.member_id, down,
                "{raw} was placed on {down} while it was down"
            );
        }
    }
    let writes = fixture
        .member(down)
        .calls()
        .iter()
        .filter(|call| call.method.writes_object_bytes())
        .count();
    assert_eq!(writes, 0, "{down} was asked to write while it was down");

    let violations: Vec<Violation> = session.all_invariants();
    assert_clean(violations, 0, 21);
}

/// A read whose preferred copy is down answers from the copy that is up, and
/// the down member is not even asked.
#[tokio::test]
async fn a_read_falls_back_to_the_copy_that_answers() {
    let fixture = two_copy_fixture("fed-flap-reads", 22);
    let session = fixture.session();
    let bytes = payload(7, 48);
    session.put(creating("docs/a.txt", &bytes)).await.unwrap();

    let primary = primary_of(&session, "docs/a.txt");
    let replica = replica_of(&session, "docs/a.txt");
    let before = session.calls(&primary, Method::GetRange);
    fixture.set_down(&session, &primary, true);

    let answer = session
        .read(&key("docs/a.txt"))
        .await
        .unwrap_or_else(|error| panic!("a read with {primary} down failed with {error:?}"));
    assert_eq!(&answer.data[..], &bytes[..], "the replica served the bytes");
    assert_eq!(
        session.calls(&primary, Method::GetRange),
        before,
        "the read path must not call a member its own health says is down"
    );
    assert_eq!(
        session
            .member(&replica)
            .calls()
            .iter()
            .filter(|call| call.method == Method::GetRange)
            .count(),
        1,
        "the replica answered"
    );

    // and a slice of it, which carries no whole-object digest
    let slice = session
        .seam()
        .get_range(
            GetRangeRequest::new(
                key("docs/a.txt"),
                s3drive_core::ByteRange::from_start_len(4, 8).unwrap(),
            ),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(&slice.data[..], &bytes[4..12]);
}

/// A member that comes back does not double the copies it holds: the object
/// still has two rows on two members, the ledger still counts two copies, and
/// nothing on the returned member was written behind the catalog's back.
#[tokio::test]
async fn a_member_that_comes_back_does_not_double_its_copies() {
    let fixture = two_copy_fixture("fed-flap-back", 23);
    let session = fixture.session();
    let bytes = payload(9, 40);
    session.put(creating("docs/a.txt", &bytes)).await.unwrap();

    let replica = replica_of(&session, "docs/a.txt");
    fixture.set_down(&session, &replica, true);
    // an overwrite while the replica is away: the object stays readable, and the
    // replica's copy is the one thing the catalog can no longer speak for
    let degraded = session
        .put(fed_support::overwriting("docs/a.txt", &payload(10, 40)))
        .await
        .unwrap();
    assert_eq!(degraded.size, 40);

    fixture.set_down(&session, &replica, false);

    let copies = session.locations_of("docs/a.txt");
    assert_eq!(
        copies.len(),
        2,
        "two copies before the flap, two after: {copies:?}"
    );
    let members: std::collections::BTreeSet<&str> =
        copies.iter().map(|copy| copy.member_id.as_str()).collect();
    assert_eq!(members.len(), 2, "two copies on two members: {copies:?}");

    let violations: Vec<Violation> = session.all_invariants();
    assert_clean(violations, 0, 23);

    // the whole object reads back as the newest bytes, from either copy
    let answer = session.read(&key("docs/a.txt")).await.unwrap();
    assert_eq!(&answer.data[..], &payload(10, 40)[..]);
}

// ---------------------------------------------------------------------------
// what a copy that could not be rewritten is still allowed to claim
// ---------------------------------------------------------------------------

/// **Invariant.** After an overwrite that could not reach one of the object's
/// copies, that copy must not still be presented as a copy of the new revision.
///
/// The write path's own module docs promise exactly this: "the copy the catalog
/// can no longer vouch for is marked `stale` so no read is served from it"
/// (`crates/s3drive-federation/src/write.rs`, the ack-rules section). Nothing in
/// the tree ever writes `LocationState::Stale`.
#[tokio::test]
#[ignore = "bug: a copy a degraded overwrite could not rewrite stays 'unverified' and keeps \
            serving the previous bytes under the new revision"]
async fn a_copy_a_failed_rewrite_could_not_reach_is_not_offered_to_readers() {
    let fixture = two_copy_fixture("fed-flap-stale", 24);
    let session = fixture.session();
    let first = payload(11, 64);
    session.put(creating("docs/a.txt", &first)).await.unwrap();
    let replica = replica_of(&session, "docs/a.txt");
    let before = session.locations_of("docs/a.txt");
    let replica_before = before
        .iter()
        .find(|copy| copy.member_id == replica)
        .unwrap()
        .clone();

    fixture.set_down(&session, &replica, true);
    let second = payload(12, 64); // same size, so a length check cannot save us
    let report = session
        .put(fed_support::overwriting("docs/a.txt", &second))
        .await
        .unwrap();
    assert!(report.checksum.is_some());
    fixture.set_down(&session, &replica, false);

    let after = session.locations_of("docs/a.txt");
    let replica_after = after.iter().find(|copy| copy.member_id == replica).unwrap();
    assert_eq!(
        replica_after.state,
        s3drive_catalog::federation::LocationState::Stale,
        "the copy {replica} could not be rewritten (etag {:?} -> {:?}), so it is not a \
         copy of the object at its new revision any more",
        replica_before.member_etag,
        replica_after.member_etag
    );
}

/// **Invariant.** A read must never hand back bytes that are not the object's
/// content under the revision it reports — in particular not the previous
/// version's bytes left on a copy a degraded overwrite failed to rewrite.
///
/// The whole-object read is protected by `objects.checksum`. A *ranged* read is
/// not: `expected_checksum` is left empty for a slice on purpose, so the only
/// thing standing between the cache and the old bytes is the copy's own state.
#[tokio::test]
#[ignore = "bug: after a degraded overwrite, a ranged read from the copy it could not \
            rewrite serves the previous version's bytes under the new pool revision"]
async fn a_ranged_read_never_serves_the_bytes_a_failed_rewrite_left_behind() {
    let fixture = two_copy_fixture("fed-flap-range", 25);
    let session = fixture.session();
    let first = payload(13, 64);
    session.put(creating("docs/a.txt", &first)).await.unwrap();
    let primary = primary_of(&session, "docs/a.txt");
    let replica = replica_of(&session, "docs/a.txt");

    // the replica is away for the rewrite, so it keeps the old bytes
    fixture.set_down(&session, &replica, true);
    let second = payload(14, 64);
    session
        .put(fed_support::overwriting("docs/a.txt", &second))
        .await
        .unwrap();
    fixture.set_down(&session, &replica, false);

    // now the primary goes away, which is the whole point of having a replica
    fixture.set_down(&session, &primary, true);

    let outcome = session
        .seam()
        .get_range(
            GetRangeRequest::new(
                key("docs/a.txt"),
                s3drive_core::ByteRange::from_start_len(0, 64).unwrap(),
            ),
            CancellationToken::new(),
        )
        .await;

    match outcome {
        Ok(answer) => panic!(
            "read served {} bytes as revision {}: the previous version's content is back, and \
             nothing above this call can tell (first 8 bytes {:?}, current {:?})",
            answer.data.len(),
            answer.revision.etag.as_ref().unwrap().as_str(),
            &answer.data[..8.min(answer.data.len())],
            &second[..8]
        ),
        Err(StorageError::Unavailable { .. }) => {
            // the honest answer: the only reachable copy is not this revision
        }
        Err(other) => panic!("unexpected refusal: {other:?}"),
    }
}

/// **A degraded rewrite leaves an intent behind, and no pass ever closes it.**
///
/// The member is healthy and answers an error, which is the case that reaches the
/// journal (an offline member is filtered out by admission before anything is
/// written down). The bytes at the destination are the *previous* revision's, which
/// is exactly why recovery refuses to commit the row, but it refuses to abandon it
/// too, so the row stays open for every later pass. A readonly mount refuses a pool
/// while the catalog holds open journal rows, so one member hiccup during a rewrite
/// is enough to keep the pool out of read-only use until somebody edits the catalog
/// by hand.
#[tokio::test]
#[ignore = "bug: a write that failed against a member still holding the previous bytes leaves a \
            journal row recovery never settles, and a readonly mount refuses such a pool"]
async fn a_degraded_rewrite_leaves_no_open_intent() {
    let fixture = two_copy_fixture("fed-flap-intent", 26);
    let session = fixture.session();
    session
        .put(creating("docs/a.txt", &payload(15, 32)))
        .await
        .unwrap();
    let replica = replica_of(&session, "docs/a.txt");
    fixture
        .member(&replica)
        .set_server_error(Some("ServiceUnavailable"));
    session
        .put(fed_support::overwriting("docs/a.txt", &payload(16, 32)))
        .await
        .unwrap();
    fixture.member(&replica).set_server_error(None);

    let open_before = session.open_intents_all();
    assert!(
        !open_before.is_empty(),
        "the degraded replica write left no row at all, so there is nothing for this test to \
         settle"
    );
    let now = fed_support::host_now_ms() + 120_000;
    let report = recovery::recover(&session.store, now - 60_000, now, CancellationToken::new())
        .await
        .unwrap();
    let open_after = session.open_intents_all();
    assert!(
        open_after.is_empty(),
        "a pass over a reachable member must settle {} open row(s), it left {open_after:?} \
         (report: {report:?})",
        open_before.len()
    );
}

/// **Invariant.** A recovery pass may commit bytes it did not write only when it
/// can prove they are the object's content — a size is not a proof.
///
/// §3.5's rule is: "found, checksum unknown → if op is place/replicate and size
/// matches, **and `member_etag` is absent in the catalog**: roll forward, mark
/// unverified". The catalog *does* hold a member etag for this copy — the one the
/// previous revision left there — and that is precisely the fact that says "these
/// bytes are not this write".
///
/// Measured: `settle_write` reads only `journal.bytes` and the member's `head`,
/// and the fake fleet (like most providers) reports no checksum, so a copy still
/// holding the previous version's bytes is committed as a copy of the new one.
#[tokio::test]
#[ignore = "bug: recovery adopts the previous version's bytes as a copy of the current \
            revision when the member reports no checksum"]
async fn recovery_does_not_adopt_the_previous_revisions_bytes() {
    let fixture = two_copy_fixture("fed-flap-adopt", 28);
    let session = fixture.session();
    let first = payload(19, 48);
    session.put(creating("docs/a.txt", &first)).await.unwrap();
    let replica = replica_of(&session, "docs/a.txt");

    // healthy, answering an error: the only shape that reaches the journal
    fixture
        .member(&replica)
        .set_server_error(Some("ServiceUnavailable"));
    let second = payload(20, 48); // same size: the size check proves nothing
    session
        .put(fed_support::overwriting("docs/a.txt", &second))
        .await
        .unwrap();
    fixture.member(&replica).set_server_error(None);

    let now = fed_support::host_now_ms() + 120_000;
    recovery::recover(&session.store, now - 60_000, now, CancellationToken::new())
        .await
        .unwrap();

    let held = fixture.member(&replica).object("docs/a.txt");
    let copy = session
        .locations_of("docs/a.txt")
        .into_iter()
        .find(|copy| copy.member_id == replica);
    let blessed = copy.as_ref().is_some_and(|copy| {
        !matches!(
            copy.state,
            s3drive_catalog::federation::LocationState::Stale
                | s3drive_catalog::federation::LocationState::Missing
        )
    });
    assert!(
        !blessed || held.as_deref() == Some(&second[..]),
        "the pass records {replica} as a copy of revision 2 while the member still holds the \
         previous version's bytes (row state {:?}, etag {:?}, bytes match v1: {})",
        copy.as_ref().map(|copy| copy.state),
        copy.as_ref().and_then(|copy| copy.member_etag.clone()),
        held.as_deref() == Some(&first[..])
    );
}

/// A create-new put over a live key is refused by the member's own condition,
/// costing exactly one conditional request and changing nothing.
#[tokio::test]
async fn a_refused_create_costs_one_conditional_put() {
    let fixture = two_copy_fixture("fed-flap-refuse", 27);
    let session = fixture.session();
    session
        .put(creating("docs/a.txt", &payload(17, 16)))
        .await
        .unwrap();
    let replica = replica_of(&session, "docs/a.txt");
    fixture.set_down(&session, &replica, true);
    let before = fixture.fleet.total_requests();
    let error = session
        .put(creating("docs/a.txt", &payload(18, 16)))
        .await
        .unwrap_err();
    assert!(
        matches!(error, StorageError::PreconditionFailed),
        "{error:?}"
    );
    assert_eq!(
        fixture.fleet.total_requests() - before,
        1,
        "one guarded put reaches the primary and is refused there; a write path that had to ask \
         every copy first would cost more, and the count is what makes that visible"
    );
    let row = session
        .live_objects()
        .into_iter()
        .find(|row| row.key == "docs/a.txt")
        .unwrap();
    assert_eq!(row.version, 1, "the refusal did not move the revision");
    assert_eq!(
        fixture.member(&replica).object("docs/a.txt").as_deref(),
        Some(&payload(17, 16)[..]),
        "the copy that was down still holds the original bytes"
    );
    assert_eq!(session.reservations(), 0, "the refused put left no claim");
}
