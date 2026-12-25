//! Attacks 6 and 7: two writers on one catalog file, and a provider that says it
//! holds more than we indexed.
//!
//! §11 promises one writer per pool, and the pool takes an exclusive lock to keep
//! that promise — but a CLI beside a mount is a second process on the same SQLite
//! file, and a promise is not a mechanism. What must hold either way:
//!
//! - two claims cannot both be granted the same bytes (`reservations` is checked
//!   inside the transaction that inserts, so the room cannot move underneath);
//! - a version that moved between the read and the commit is a typed refusal, not
//!   a lost update;
//! - the ledger's free figure uses the *larger* of our count and the provider's,
//!   so a bucket the provider says is full cannot be handed out again.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod fed_support;

use s3drive_catalog::federation::ledger::NewReservation;
use s3drive_storage::StorageError;

use fed_support::{
    Fixture, Violation, assert_clean, creating, host_now_ms, key, member_limit, payload,
};

// ---------------------------------------------------------------------------
// two writers, one file
// ---------------------------------------------------------------------------

/// **Two connections, one ledger: what one writer was promised is not offered to
/// the second.** The room is read and the claim inserted in one `IMMEDIATE`
/// transaction, so the number a writer checks cannot move underneath it; across two
/// connections the only thing that can be observed from outside is that the second
/// claim sees the first as taken room.
#[tokio::test]
async fn two_writers_cannot_both_claim_the_last_room() {
    let fixture = Fixture::four("fed-writers-claims", 51);
    let session = fixture.session();
    let rival = fixture.rival();

    let target = "b2";
    let total = 160u64;
    // what the store's own write path does: check the numbers, then take the claim
    session
        .shared
        .lock()
        .unwrap()
        .reserve(
            NewReservation {
                member_id: target,
                object_key: "docs/a.txt",
                bytes: 100,
                owner: None,
            },
            member_limit(total),
            host_now_ms(),
        )
        .unwrap();

    // 60 bytes left of a 160-byte member: the second process's claim of 64 would
    // leave it short, so it is refused with the numbers it had
    let mut rival = rival;
    let second = rival.reserve(
        NewReservation {
            member_id: target,
            object_key: "docs/b.txt",
            bytes: 64,
            owner: None,
        },
        member_limit(total),
        host_now_ms(),
    );
    match second {
        Err(s3drive_catalog::federation::ledger::LedgerError::NoRoom { member, need, free }) => {
            assert_eq!(member, target);
            assert_eq!(need, 64);
            assert_eq!(free, 60, "the refusal says how much is left");
        }
        Ok(_) => panic!(
            "the second writer was granted 64 bytes of a member that has 60 left after the first \
             writer's claim; two claims on the same room is the oversubscription the ledger exists \
             to stop"
        ),
        Err(other) => panic!("unexpected refusal: {other:?}"),
    }
}

/// **A claim seen from the second connection is a claim**: it shows up in the
/// reservations of both, so the room is one number and not two.
#[tokio::test]
async fn a_claim_is_visible_to_the_other_connection() {
    let fixture = Fixture::four("fed-writers-visible", 52);
    let session = fixture.session();
    let rival = fixture.rival();

    session
        .shared
        .lock()
        .unwrap()
        .reserve(
            NewReservation {
                member_id: "r2",
                object_key: "docs/a.txt",
                bytes: 1_000,
                owner: None,
            },
            member_limit(64 * 1024),
            host_now_ms(),
        )
        .unwrap();
    let seen = rival
        .member_capacities()
        .unwrap()
        .into_iter()
        .find(|row| row.member_id == "r2")
        .unwrap();
    assert_eq!(
        seen.reserved_bytes, 1_000,
        "a claim one connection made is room the other cannot use"
    );
    let derived = rival.reconcile().unwrap();
    assert!(
        derived.is_clean(),
        "a claim that has not landed yet is not drift: {derived:?}"
    );
}

/// **The write path against a second writer's commit.** The store reads the
/// catalog, decides, and only then commits under `IMMEDIATE`; a rival that commits
/// in between must turn into a refusal.
#[tokio::test]
async fn a_store_write_racing_another_connection_is_refused_not_lost() {
    let fixture = Fixture::four("fed-writers-race", 53);
    let session = fixture.session();
    let bytes = payload(1, 40);
    session.put(creating("docs/a.txt", &bytes)).await.unwrap();

    // the rival moves the revision forward, the way a CLI's write does
    {
        use s3drive_catalog::federation::objects::{CommittedLocation, CommittedPut};
        let rival = std::sync::Arc::new(std::sync::Mutex::new(fixture.rival()));
        let rival_bytes = payload(2, 40);
        let holder = session.locations_of("docs/a.txt")[0].member_id.clone();
        let etag = fixture
            .member(&holder)
            .put_external("docs/a.txt", &rival_bytes);
        let mut put = CommittedPut::new(
            "docs/a.txt",
            40,
            s3drive_catalog::federation::ObjectOrigin::Created,
            host_now_ms(),
        );
        put.checksum = Some(fed_support::sha256_entry(&rival_bytes));
        put.copies_expected = 1;
        let mut location = CommittedLocation::new(
            &holder,
            "docs/a.txt",
            s3drive_catalog::federation::LocationRole::Primary,
        );
        location.member_etag = Some(etag);
        location.member_size = Some(40);
        location.state = s3drive_catalog::federation::LocationState::Unverified;
        put.locations.push(location);
        rival
            .lock()
            .unwrap()
            .write(|tx| s3drive_catalog::federation::objects::commit_put(tx, put))
            .unwrap();
    }

    // a conditional write that names the revision the store last saw
    let mut request = fed_support::overwriting("docs/a.txt", &payload(3, 40));
    request.condition =
        s3drive_core::WriteCondition::MatchEtag(s3drive_core::Etag::new("\"p1\"").unwrap());
    let answer = session.put(request).await;
    assert!(
        matches!(
            answer,
            Err(StorageError::PreconditionFailed) | Err(StorageError::ConditionalConflict)
        ),
        "a write that expected p1 landed on p2: {answer:?}"
    );
    assert_eq!(
        session
            .live_objects()
            .into_iter()
            .find(|row| row.key == "docs/a.txt")
            .unwrap()
            .version,
        2,
        "the rival's revision is the one that stands"
    );
    let violations: Vec<Violation> = session.cheap_invariants();
    assert_clean(violations, 0, 53);
}

/// **Two unpromised writes to the same new key**: one object, one copy, one
/// revision — and the loser is told, not silently folded in.
#[tokio::test]
async fn two_writers_on_one_new_key_leave_one_object() {
    let fixture = Fixture::four("fed-writers-newkey", 54);
    let session = fixture.session();
    let winner = payload(4, 32);
    let loser = payload(5, 32);

    session
        .put(creating("docs/new.txt", &winner))
        .await
        .unwrap();
    let second = session.put(creating("docs/new.txt", &loser)).await;
    assert!(
        matches!(second, Err(StorageError::PreconditionFailed)),
        "create-new over a live key is refused: {second:?}"
    );
    assert_eq!(session.locations_of("docs/new.txt").len(), 1);
    assert_eq!(
        &session.read(&key("docs/new.txt")).await.unwrap().data[..],
        &winner[..]
    );
}

// ---------------------------------------------------------------------------
// the provider's figure is larger than ours
// ---------------------------------------------------------------------------

/// **A provider that reports more usage than we indexed is the number `Free` is
/// computed from** (§4.1: `used = max(indexed, reported)`), so the room our ledger
/// would otherwise hand out a second time is already gone.
#[tokio::test]
async fn a_reported_usage_above_our_index_leaves_no_room_to_hand_out() {
    let fixture = Fixture::four("fed-cap-lie", 55);
    let session = fixture.session();
    let bytes = payload(6, 1_024);
    session.put(creating("docs/a.txt", &bytes)).await.unwrap();
    let holder = session.locations_of("docs/a.txt")[0].member_id.clone();
    let indexed = session.indexed_used(&holder);
    assert_eq!(indexed, 1_024, "our own count");

    // the provider says the bucket holds far more than we put there: versions,
    // delete markers, somebody else's objects
    let reported = 64 * 1024u64;
    session
        .shared
        .lock()
        .unwrap()
        .read(|conn| {
            conn.execute(
                "INSERT INTO capacity(member_id, indexed_used, reported_used, reported_at_ms,
                     reported_source)
                 VALUES (?1, 0, ?2, ?3, 'minio-admin')
                 ON CONFLICT(member_id) DO UPDATE SET reported_used = excluded.reported_used, \
                     reported_at_ms = excluded.reported_at_ms, \
                     reported_source = excluded.reported_source",
                rusqlite::params![holder, reported as i64, host_now_ms() as i64],
            )
            .map(|_| ())
            .map_err(Into::into)
        })
        .unwrap();

    // the ledger's own answer is the larger number
    let rows = session.shared.lock().unwrap().member_capacities().unwrap();
    let row = rows.iter().find(|row| row.member_id == holder).unwrap();
    assert_eq!(row.indexed_used, 1_024, "our count is unchanged");
    assert_eq!(
        row.reported_used,
        Some(reported),
        "the provider's figure is kept"
    );

    // and the room a claim may take is computed from the larger one: a member with
    // stated room for 66 KiB must not grant a claim that the reported figure has
    // already eaten
    let total = 66 * 1024;
    let mut rival = fixture.rival();
    let granted = rival.reserve(
        NewReservation {
            member_id: &holder,
            object_key: "docs/big.txt",
            bytes: 4 * 1024,
            owner: None,
        },
        member_limit(total),
        host_now_ms(),
    );
    match granted {
        Err(s3drive_catalog::federation::ledger::LedgerError::NoRoom { free, .. }) => {
            assert!(
                free < 4 * 1024,
                "the free figure must use max(indexed, reported): {free}"
            );
        }
        Ok(_) => panic!(
            "the ledger granted 4 KiB on a member the provider says already holds {reported} of \
             {total} bytes: the reported figure was not used, so the room is handed out twice"
        ),
        Err(other) => panic!("unexpected refusal: {other:?}"),
    }
}

/// **A pool with no room refuses before a member is asked**: the admission answer
/// is the pool's own arithmetic, and a refusal costs no round trip, no claim and no
/// row.
#[tokio::test]
async fn a_pool_with_no_room_refuses_before_any_member_call() {
    let profiles = vec![
        s3drive_fault_tests::fleet::MemberProfile::new("aws")
            .domain("aws-production")
            .capacity_bytes(64)
            .conditional_writes(true)
            .multipart(true),
    ];
    let mut fixture = Fixture::new("fed-cap-norooom", 56, profiles);
    for spec in &mut fixture.specs {
        spec.capacity_limit = Some(64);
    }
    fixture.pool = fed_support::pool(&fixture.specs);
    let session = fixture.session();

    // fill the only member exactly
    session
        .put(creating("full/a.txt", &payload(1, 64)))
        .await
        .unwrap();
    let before = fixture.fleet.total_requests();

    let refused = session.put(creating("full/b.txt", &payload(2, 1))).await;
    assert!(
        matches!(
            refused,
            Err(StorageError::InsufficientCapacity { .. })
                | Err(StorageError::Unavailable { .. })
                | Err(StorageError::Provider { .. })
        ),
        "a full pool must refuse with its own numbers: {refused:?}"
    );
    assert_eq!(
        fixture.fleet.total_requests(),
        before,
        "the refusal is the ledger's, so no member is asked"
    );
    assert_eq!(session.reservations(), 0, "a refusal leaves no claim");
    assert_eq!(session.live_objects().len(), 1, "and no second object row");
    let violations: Vec<Violation> = session.all_invariants();
    assert_clean(violations, 0, 56);
}

/// **A member the provider reports as holding what we indexed has no room left**,
/// even though our own count says there is: `Free` is computed from the larger of
/// the two, and the claim is refused with the number it actually had.
#[tokio::test]
async fn a_reported_full_member_refuses_the_claim() {
    let profiles = vec![
        s3drive_fault_tests::fleet::MemberProfile::new("aws")
            .domain("aws-production")
            .capacity_bytes(0) // the member never refuses on its own
            .conditional_writes(true)
            .multipart(true),
    ];
    let fixture = Fixture::new("fed-cap-reported", 57, profiles);
    let session = fixture.session();
    session
        .put(creating("docs/a.txt", &payload(3, 512)))
        .await
        .unwrap();

    // the provider says the bucket holds all of the 4 KiB it was allowed
    session
        .shared
        .lock()
        .unwrap()
        .read(|conn| {
            conn.execute(
                "INSERT INTO capacity(member_id, indexed_used, reported_used, reported_at_ms,
                     reported_source)
                 VALUES ('aws', 0, 4096, ?1, 'minio-admin')
                 ON CONFLICT(member_id) DO UPDATE SET reported_used = excluded.reported_used",
                rusqlite::params![host_now_ms() as i64],
            )
            .map(|_| ())
            .map_err(Into::into)
        })
        .unwrap();

    let mut rival = fixture.rival();
    let granted = rival.reserve(
        NewReservation {
            member_id: "aws",
            object_key: "docs/b.txt",
            bytes: 1,
            owner: None,
        },
        member_limit(4 * 1024),
        host_now_ms(),
    );
    assert!(
        matches!(
            granted,
            Err(s3drive_catalog::federation::ledger::LedgerError::NoRoom { free: 0, .. })
        ),
        "the provider says the 4 KiB are used, so the ledger has nothing to grant: {granted:?}"
    );
}
