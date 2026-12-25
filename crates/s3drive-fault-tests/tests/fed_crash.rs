//! Attacks 3 and 4: what a process death leaves in a federated write, a move and
//! a multipart complete, and whether one recovery pass ends every one of them in
//! "committed" or "in nothing", never half.
//!
//! The window is produced two ways, and the difference matters:
//!
//! - **the member lies** — `PutLandsThenLosesResponse` stores the bytes and throws
//!   the answer away, which is the network half of the window (the process did not
//!   die, but the store never learned what it must record);
//! - **the state a kill leaves** — an intent still `pending` with the bytes at the
//!   destination, a multipart row still open with the object already completed on
//!   the member. A hard kill does not get to run the error path, so the catalog
//!   holds these shapes and recovery is the only thing that can settle them.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod fed_support;

use std::sync::Arc;

use s3drive_catalog::federation::{
    JournalOp, LocationRole, LocationState, ObjectOrigin, journal::NewIntent, multipart,
    objects::{self, CommittedLocation, CommittedPut},
};
use s3drive_core::{CompletedPart, WriteCondition};
use s3drive_federation::recovery;
use s3drive_storage::{CompleteMultipartRequest, ObjectStore, StorageError};
use tokio_util::sync::CancellationToken;

use fed_support::{Fixture, Violation, assert_clean, creating, host_now_ms, key, payload};

/// A member is `stale` to recovery once the pass's cutoff is past its stamp.
fn stale_frame() -> (u64, u64) {
    let now = host_now_ms() + 120_000;
    (now - 60_000, now)
}

async fn recover(session: &fed_support::Session) -> recovery::RecoveryReport {
    let (stale_before, now) = stale_frame();
    recovery::recover(&session.store, stale_before, now, CancellationToken::new())
        .await
        .unwrap()
}

/// Which member took the bytes of a one-copy object.
fn holder(session: &fed_support::Session, raw: &str) -> String {
    session
        .locations_of(raw)
        .into_iter()
        .next()
        .map(|copy| copy.member_id)
        .unwrap_or_else(|| panic!("nobody holds {raw}"))
}

// ---------------------------------------------------------------------------
// a put whose bytes landed and whose answer did not
// ---------------------------------------------------------------------------

/// **Invariant.** A write whose bytes reached the member is either committed by
/// the recovery pass or removed from the member — and either way the bytes the
/// pool left behind are counted by the ledger.
///
/// §3.5 says exactly this: "after the member write, before the catalog commit →
/// roll forward". The shape a lost answer leaves is not that: the write path
/// treats the answer as a failure, releases the claim and marks the intent
/// `failed`, and recovery refuses to commit a failed attempt ("recovery does not
/// commit a failed attempt"). The bytes stay on the member with no row, so
/// `indexed_used` — what `Free` is computed from — no longer knows they exist.
#[tokio::test]
#[ignore = "bug: a put whose bytes landed but whose answer was lost is recorded as a failure; the \
            bytes stay on the member unnamed and the ledger forgets them"]
async fn a_put_that_landed_but_lost_its_answer_is_not_a_failed_write() {
    let fixture = Fixture::four("fed-crash-lost", 31);
    let session = fixture.session();
    fixture.fleet.for_each(|_id, member| member.set_lose_put_response(true));

    let bytes = payload(1, 64);
    let answer = session.put(creating("docs/a.txt", &bytes)).await;
    fixture
        .fleet
        .for_each(|_id, member| member.set_lose_put_response(false));

    // where did the bytes go, if anywhere?
    let landed: Vec<(String, usize)> = fixture
        .fleet
        .member_ids()
        .into_iter()
        .filter_map(|id| {
            let member = fixture.member(&id);
            member
                .object("docs/a.txt")
                .map(|held| (id, held.len()))
        })
        .collect();
    let held_bytes: u64 = landed.iter().map(|(_, len)| *len as u64).sum();

    let report = recover(&session).await;
    let counted: u64 = fixture
        .fleet
        .member_ids()
        .iter()
        .map(|id| session.indexed_used(id))
        .sum();

    assert!(
        answer.is_ok() || (held_bytes == 0 && counted == 0),
        "the write answered {answer:?}; {} byte(s) are on {landed:?}, the ledger counts \
         {counted}. A caller told the write failed must not be billed for bytes nobody can \
         read — and a caller not told must be able to read them. Recovery said: {:?}",
        held_bytes,
        report.items
    );
}

/// A write that never reached a member is rolled back by the pass: the claim is
/// released, the row is terminal and the key was never created.
#[tokio::test]
async fn a_write_that_never_reached_the_member_is_abandoned_by_recovery() {
    let fixture = Fixture::four("fed-crash-failed", 32);
    let session = fixture.session();
    fixture
        .fleet
        .for_each(|_id, member| member.set_server_error(Some("ServiceUnavailable")));

    let answer = session.put(creating("docs/a.txt", &payload(2, 32))).await;
    assert!(answer.is_err(), "the write had to fail: {answer:?}");
    fixture
        .fleet
        .for_each(|_id, member| member.set_server_error(None));

    let open = session.open_intents_all();
    assert_eq!(open.len(), 1, "one write, one intent: {open:?}");
    let report = recover(&session).await;
    let left = session.open_intents_all();
    assert!(
        left.is_empty(),
        "a pass over a reachable member must settle the row a failed write left; it left {left:?} \
         (report: {:?})",
        report.items
    );
    assert_eq!(session.reservations(), 0, "no claim survived");
    assert_eq!(session.live_objects().len(), 0);
}

/// **Invariant.** A journal row is either terminal or it names work somebody can
/// still do. A `failed` intent whose bytes *are* at the destination is neither:
/// recovery refuses to commit it ("recovery does not commit a failed attempt",
/// rightly — the bytes may be a different version) and refuses to abandon it, so
/// the row stays open for every later pass, forever.
///
/// That is not cosmetic. The mount path refuses a readonly mount while the
/// catalog holds open journal rows, and every pass re-reads the same row: one
/// transient member error during a rewrite is enough to lock the pool out of
/// read-only use until somebody edits the catalog by hand.
#[tokio::test]
#[ignore = "bug: a failed intent whose destination holds bytes is never settled — recovery will \
            not commit it and will not abandon it, so the row stays open forever"]
async fn a_failed_intent_whose_bytes_are_there_is_settled_one_way_or_the_other() {
    let fixture = Fixture::four("fed-crash-stuck", 38);
    let session = fixture.session();
    let bytes = payload(9, 40);
    fixture.member("b2").put_external("docs/a.txt", &bytes);

    // the shape a failed replica write leaves: bytes at the destination, the row
    // marked failed, the claim already given back
    let intent = NewIntent::new(JournalOp::Replicate, "docs/a.txt")
        .source("aws")
        .destination("b2")
        .destination_physical("docs/a.txt")
        .sized(bytes.len() as u64)
        .with_checksum(fed_support::sha256_entry(&bytes));
    let seq = session
        .shared
        .lock()
        .unwrap()
        .write(|tx| s3drive_catalog::federation::journal::begin_intent(tx, intent, host_now_ms()))
        .unwrap();
    session
        .shared
        .lock()
        .unwrap()
        .write(|tx| {
            s3drive_catalog::federation::journal::finish_intent(
                tx,
                seq,
                s3drive_catalog::federation::journal::IntentOutcome::Failed,
                host_now_ms(),
            )
        })
        .unwrap();

    let report = recover(&session).await;
    let left = session.open_intents_all();
    assert!(
        left.is_empty(),
        "the pass left {} row(s) open: {left:?} (report: {:?}). The bytes are still on b2 and \
         nothing names them: {:?}",
        left.len(),
        report.items,
        report.orphan_keys
    );
}

// ---------------------------------------------------------------------------
// the state a hard kill leaves: an open intent with the bytes already there
// ---------------------------------------------------------------------------

/// **The §3.5 row "after the member write, before the catalog commit".**
///
/// Hand-built, because a kill cannot run the error path: the intent is `pending`
/// and the member holds the bytes the intent names. One pass must roll forward —
/// that is the whole reason the intent is written before a byte leaves.
#[tokio::test]
async fn bytes_that_landed_before_a_kill_are_committed_by_recovery() {
    let fixture = Fixture::four("fed-crash-forward", 33);
    let session = fixture.session();
    let bytes = payload(3, 48);
    let member_id = "r2";

    // what a killed process leaves: the bytes on the member, the intent open
    fixture
        .member(member_id)
        .put_external("docs/a.txt", &bytes);
    let checksum = fed_support::sha256_entry(&bytes);
    let intent = NewIntent::new(JournalOp::Place, "docs/a.txt")
        .destination(member_id)
        .destination_physical("docs/a.txt")
        .sized(bytes.len() as u64)
        .with_checksum(checksum);
    session
        .shared
        .lock()
        .unwrap()
        .write(|tx| {
            s3drive_catalog::federation::journal::begin_intent(tx, intent, host_now_ms())
        })
        .unwrap();

    let report = recover(&session).await;
    assert_eq!(report.intents_seen, 1, "the pass saw the row: {report:?}");
    assert!(
        report.committed + report.adopted == 1,
        "a row whose bytes are at the destination is rolled forward: {report:?}"
    );

    let read = session.read(&key("docs/a.txt")).await.unwrap();
    assert_eq!(&read.data[..], &bytes[..]);
    let violations: Vec<Violation> = session.all_invariants();
    assert_clean(violations, 0, 33);

    // idempotent: a second pass finds nothing
    let again = recover(&session).await;
    assert_eq!(again.intents_seen, 0, "the settled row is terminal: {again:?}");
}

/// **The §3.5 row "after intent, before the member write"**: nothing landed, so
/// the pass releases the claim and leaves the key uncreated.
#[tokio::test]
async fn an_intent_whose_bytes_never_left_is_abandoned_and_its_claim_released() {
    let fixture = Fixture::four("fed-crash-abandon", 34);
    let session = fixture.session();
    let intent = NewIntent::new(JournalOp::Place, "docs/none.txt")
        .destination("b2")
        .destination_physical("docs/none.txt")
        .sized(16)
        .with_checksum(fed_support::sha256_entry(b"0123456789abcdef"));
    let seq = session
        .shared
        .lock()
        .unwrap()
        .write(|tx| {
            s3drive_catalog::federation::journal::begin_intent(tx, intent, host_now_ms())
        })
        .unwrap();
    let claim = session
        .shared
        .lock()
        .unwrap()
        .reserve(
            s3drive_catalog::federation::ledger::NewReservation {
                member_id: "b2",
                object_key: "docs/none.txt",
                bytes: 16,
                owner: Some(seq),
            },
            fed_support::member_limit(16),
            host_now_ms(),
        )
        .unwrap();
    assert_eq!(session.reservations(), 1);

    let report = recover(&session).await;
    assert_eq!(report.abandoned, 1, "{report:?}");
    assert_eq!(session.reservations(), 0, "the claim came back");
    assert_eq!(session.live_objects().len(), 0);
    assert_eq!(session.member("b2").object_count(), 0);
    let _ = claim;
    let violations = session.all_invariants();
    assert_clean(violations, 0, 34);
}

// ---------------------------------------------------------------------------
// a multipart complete that landed and did not commit
// ---------------------------------------------------------------------------

/// **Invariant.** A multipart upload whose `complete` reached the member but not
/// the catalog is either committed or its bytes are gone — never left as an
/// object nobody can name.
///
/// The federated multipart path keeps no journal row (its claim is the
/// `multipart` row, by design), so §3.5 has nothing to roll forward: the bytes
/// exist on the member, the catalog has no object, and the only trace is an
/// upload row for an upload the member has already forgotten.
#[tokio::test]
#[ignore = "bug: a multipart complete that landed and did not commit is neither rolled forward \
            nor rolled back: recovery ends the upload row and the object stays an orphan"]
async fn a_completed_upload_that_never_reached_the_catalog_is_not_lost() {
    let fixture = Fixture::four("fed-crash-mp", 35);
    let session = fixture.session();
    let bytes = payload(4, 64);
    let object = key("media/big.bin");

    // the store's own upload: row, member upload, parts, claims
    let upload = session.create_multipart(&object).await.unwrap();
    let mut parts = Vec::new();
    for number in 1..=2u32 {
        let part = &bytes[((number - 1) * 32) as usize..(number * 32) as usize];
        let outcome = session
            .upload_part(&object, &upload.upload_id, number, part)
            .await
            .unwrap();
        parts.push(CompletedPart::new(
            s3drive_core::PartNumber::new(number).unwrap(),
            outcome.etag,
        ));
    }
    let target = session
        .upload_row("media/big.bin")
        .unwrap()
        .member_id;

    // the kill: the member completes, and the store never writes the object row
    let (raw_member, raw_upload) =
        s3drive_catalog::federation::multipart::decode_upload_id(upload.upload_id.as_str())
            .unwrap();
    let mut request = CompleteMultipartRequest::new(
        key("media/big.bin"),
        s3drive_core::UploadId::new(raw_upload).unwrap(),
        parts,
    );
    request.condition = WriteCondition::CreateNew;
    fixture
        .member(&raw_member)
        .complete_multipart(request, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(target, raw_member);

    let report = recover(&session).await;

    let wants = fixture.member(&target).object("media/big.bin");
    let named = session
        .live_objects()
        .iter()
        .any(|row| row.key == "media/big.bin");
    assert!(
        wants.is_none() || named,
        "the member holds {} byte(s) under media/big.bin and the catalog does not name them. \
         A completion nobody recorded is either finished or its bytes are gone — the pass ended \
         the upload row instead: {report:?}",
        wants.as_ref().map(|held| held.len()).unwrap_or(0),
    );
}

// ---------------------------------------------------------------------------
// a move killed between its own five points
// ---------------------------------------------------------------------------

/// A move that a kill stopped after the destination took the bytes: the
/// federation's recovery pass is the one that settles it, and afterwards the pool
/// holds one copy, one revision and no open work.
#[tokio::test]
async fn a_move_killed_after_its_write_is_settled_by_one_pass() {
    let fixture = Fixture::four("fed-crash-move", 36);
    let session = fixture.session();
    let bytes = payload(5, 96);
    session.put(creating("docs/a.txt", &bytes)).await.unwrap();
    let source = holder(&session, "docs/a.txt");
    let destination = fixture
        .fleet
        .member_ids()
        .into_iter()
        .find(|id| id != &source)
        .unwrap();
    let etag = fixture.member(&source).object_etag("docs/a.txt").unwrap();

    // kill the move right after the destination accepted the bytes
    let kill = fed_support::Kill::new(
        Arc::clone(&session.stores[&destination]),
        fed_support::Stop::LandThenDie,
    );
    let mut rebuilt = s3drive_rebalancer::MoveCtx::new(
        Arc::clone(&session.shared),
        s3drive_rebalancer::MoveOptions {
            verify: s3drive_rebalancer::VerifyMode::Reread,
            ..s3drive_rebalancer::MoveOptions::default()
        },
    );
    for (id, store) in &session.stores {
        let store: Arc<dyn ObjectStore> = if id == &destination {
            Arc::clone(&kill) as Arc<dyn ObjectStore>
        } else {
            Arc::clone(store)
        };
        rebuilt = rebuilt.with_member(id.clone(), store);
    }
    let request = s3drive_rebalancer::MoveRequest {
        key: "docs/a.txt".to_owned(),
        from: s3drive_pool::MemberId::new(&source).unwrap(),
        to: s3drive_pool::MemberId::new(&destination).unwrap(),
        bytes: bytes.len() as u64,
        expected_version: 1,
        checksum: None,
        src_physical: "docs/a.txt".to_owned(),
        src_etag: Some(etag),
        crosses_domain: true,
    };
    let throttle = s3drive_rebalancer::Throttle::new(
        s3drive_rebalancer::ThrottleConfig::default(),
    )
    .unwrap();
    let token = kill.token();
    let outcome = s3drive_rebalancer::execute_move(
        &rebuilt,
        &request,
        s3drive_rebalancer::MoveKind::Move,
        &throttle,
        &token,
    )
    .await;
    assert!(
        outcome.is_err(),
        "the move was supposed to die after its write, it returned {outcome:?}"
    );

    // the pass the product runs before a drive letter exists
    let report = recover(&session).await;
    assert!(
        session.open_intents_all().is_empty(),
        "the move's row is open after a pass: {:?}",
        report.items
    );
    let copies = session.locations_of("docs/a.txt");
    assert_eq!(copies.len(), 1, "one copy after the pass: {copies:?}");
    assert_eq!(
        session
            .live_objects()
            .iter()
            .find(|row| row.key == "docs/a.txt")
            .unwrap()
            .version,
        1,
        "a move does not change the revision"
    );
    let read = session.read(&key("docs/a.txt")).await.unwrap();
    assert_eq!(&read.data[..], &bytes[..]);

    // a move leaves the bytes it stopped deleting, and that is allowed — as long
    // as somebody is told. The pass is the only thing looking at that bucket.
    let left = fixture.member(&source).object("docs/a.txt").is_some();
    assert!(
        !left || report.orphans > 0,
        "the source member still holds the object and the pass reported no orphan: {report:?}"
    );
    if left {
        assert!(
            report
                .orphan_keys
                .iter()
                .any(|orphan| orphan.member == source && orphan.physical_key == "docs/a.txt"),
            "an orphan has to be named by member and key, not just counted: {:?}",
            report.orphan_keys
        );
    }
    let violations: Vec<Violation> = session.cheap_invariants();
    assert_clean(violations, 0, 36);
}

/// Two writers, one catalog file: the loser of a version race must be told
/// `VersionMoved`, not handed the winner's commit.
///
/// Here the race is produced inside the write: an overwrite whose condition names
/// the revision the store read runs while a second connection to the same file
/// commits the next revision of the physical object. `IMMEDIATE` on the commit
/// door is what turns that into a typed refusal instead of a lost update.
#[tokio::test]
async fn a_version_race_surfaces_as_a_refusal_not_a_lost_update() {
    let fixture = Fixture::four("fed-crash-race", 37);
    let session = fixture.session();
    session
        .put(creating("docs/a.txt", &payload(6, 32)))
        .await
        .unwrap();
    let holder = holder(&session, "docs/a.txt");

    // the rival is another process: its own connection, its own write to the
    // member, its own commit
    let rival_bytes = payload(7, 32);
    let rival = Arc::new(std::sync::Mutex::new(fixture.rival()));
    let rival_etag = fixture.member(&holder).put_external("docs/a.txt", &rival_bytes);
    {
        let mut put = CommittedPut::new("docs/a.txt", 32, ObjectOrigin::Created, host_now_ms());
        put.checksum = Some(fed_support::sha256_entry(&rival_bytes));
        put.copies_expected = 1;
        put.condition = WriteCondition::Unconditional;
        let mut location = CommittedLocation::new(&holder, "docs/a.txt", LocationRole::Primary);
        location.member_etag = Some(rival_etag);
        location.member_size = Some(32);
        location.state = LocationState::Unverified;
        put.locations.push(location);
        rival
            .lock()
            .unwrap()
            .write(|tx| objects::commit_put(tx, put))
            .unwrap();
    }

    // the store still believes the object is at v1: a write that names p1 must not
    // become a write over p2
    let mut request = fed_support::overwriting("docs/a.txt", &payload(8, 32));
    request.condition = WriteCondition::MatchEtag(s3drive_core::Etag::new("\"p1\"").unwrap());
    let answer = session.put(request).await;
    let version = session
        .live_objects()
        .into_iter()
        .find(|row| row.key == "docs/a.txt")
        .unwrap()
        .version;
    assert!(
        matches!(answer, Err(StorageError::PreconditionFailed))
            || matches!(answer, Err(StorageError::ConditionalConflict)),
        "a write that expected p1 must not overwrite p2: {answer:?} with the object at {version}"
    );
    assert_eq!(version, 2, "the rival's revision survived");
    assert_eq!(
        fixture.member(&holder).object("docs/a.txt").as_deref(),
        Some(&rival_bytes[..]),
        "the loser wrote nothing over the winner's bytes"
    );
    let violations: Vec<Violation> = session.cheap_invariants();
    assert_clean(violations, 0, 37);
}
