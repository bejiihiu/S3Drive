//! The `members` table written from the pool document, and the rules a detach obeys.
//!
//! Nothing in this file inserts a member row by hand. That is the point: the table sat
//! empty forever because only a fixture knew how to fill it, and a foreign key on
//! `locations.member_id` made a fresh catalog refuse its first copy. If a test needs a
//! member, it declares one and calls [`PoolCatalog::sync_members`], exactly like the
//! store does when it opens.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use s3drive_catalog::federation::objects::{CommittedLocation, CommittedPut, commit_put};
use s3drive_catalog::federation::{
    FederationError, HealthChange, LocationRole, ObjectOrigin, PoolCatalog, PoolMeta, SyncReport,
};
use s3drive_pool::{
    Endpoint, HostPolicy, MemberHealth, MemberId, MemberLifecycle, MemberSet, MemberSpec,
    ProviderKind,
};

fn catalog() -> PoolCatalog {
    PoolCatalog::open_in_memory(PoolMeta::new("test-pool"), 1_000).unwrap()
}

/// A member the way a document spells one: its own endpoint, bucket and prefix, so two
/// of them never describe the same place.
fn spec(id: &str) -> MemberSpec {
    let endpoint = Endpoint::parse_strict(&format!("https://{id}.example.com")).unwrap();
    let mut builder = MemberSpec::builder(
        MemberId::new(id).unwrap(),
        ProviderKind::S3,
        endpoint,
        HostPolicy::strict(),
        "eu-west-1",
        format!("bucket-{id}"),
    );
    builder.spec_mut().prefix = format!("data/{id}/");
    builder.build().unwrap()
}

fn set(ids: &[&str]) -> MemberSet {
    MemberSet::new(ids.iter().map(|id| spec(id))).unwrap()
}

fn one(spec: MemberSpec) -> MemberSet {
    MemberSet::new([spec]).unwrap()
}

/// A completed put: one object, one copy on `member`.
// a big Err variant is the library's shape, not this fixture's business, and boxing it
// here would only hide what the product path really returns
#[allow(clippy::result_large_err)]
fn copy_onto(catalog: &mut PoolCatalog, member: &str, key: &str) {
    let mut put = CommittedPut::new(key, 8, ObjectOrigin::Created, 3_000);
    put.copies_expected = 1;
    put.locations.push(CommittedLocation::new(
        member,
        format!("data/{member}/{key}"),
        LocationRole::Primary,
    ));
    catalog.write(|tx| commit_put(tx, put)).unwrap();
}

#[test]
fn the_first_sync_registers_the_pool() {
    let mut catalog = catalog();
    let report = catalog.sync_members(&set(&["r2", "aws"]), 2_000).unwrap();
    assert_eq!(
        report,
        SyncReport {
            inserted: 2,
            updated: 0,
            detached: 0,
            unchanged: 0
        }
    );
    assert!(report.changed());

    let rows = catalog.members().unwrap();
    let ids: Vec<&str> = rows.iter().map(|row| row.id.as_str()).collect();
    assert_eq!(ids, ["aws", "r2"], "id order, not document order");

    let aws = catalog.member("aws").unwrap().unwrap();
    assert_eq!(aws.provider, "s3");
    assert_eq!(aws.endpoint, "https://aws.example.com");
    assert_eq!(aws.region, "eu-west-1");
    assert_eq!(aws.bucket, "bucket-aws");
    assert_eq!(aws.prefix, "data/aws/");
    assert_eq!(aws.mode, "managed");
    assert_eq!(aws.weight, 1);
    assert_eq!(aws.capacity_limit, None);
    assert_eq!(aws.failure_domain, "provider:aws");
    // the pool's own default for a member nobody probed: healthy, attached, unmeasured
    assert_eq!(aws.health, "healthy");
    assert_eq!(aws.lifecycle, "attached");
    assert_eq!(aws.health_at_ms, None);
    assert_eq!(aws.added_at_ms, 2_000);
    assert_eq!(aws.detached_at_ms, None);

    assert_eq!(catalog.member("nope").unwrap(), None);
}

#[test]
fn a_second_sync_with_the_same_place_changes_nothing() {
    let mut catalog = catalog();
    catalog.sync_members(&set(&["aws", "r2"]), 2_000).unwrap();
    let before = catalog.members().unwrap();

    // a later instant on purpose: an idempotent sync must not restamp anything
    let report = catalog.sync_members(&set(&["aws", "r2"]), 9_000).unwrap();
    assert_eq!(
        report,
        SyncReport {
            inserted: 0,
            updated: 0,
            detached: 0,
            unchanged: 2
        }
    );
    assert!(!report.changed());
    assert_eq!(catalog.members().unwrap(), before);
}

#[test]
fn the_document_changing_a_member_updates_the_row() {
    let mut catalog = catalog();
    catalog.sync_members(&set(&["aws"]), 2_000).unwrap();

    let mut changed = spec("aws");
    changed.weight = 7;
    changed.capacity_limit = Some(1_000);
    changed.region = "us-east-1".into();
    let report = catalog.sync_members(&one(changed), 3_000).unwrap();
    assert_eq!(
        report,
        SyncReport {
            inserted: 0,
            updated: 1,
            detached: 0,
            unchanged: 0
        }
    );

    let row = catalog.member("aws").unwrap().unwrap();
    assert_eq!(row.weight, 7);
    assert_eq!(row.capacity_limit, Some(1_000));
    assert_eq!(row.region, "us-east-1");
    assert_eq!(row.added_at_ms, 2_000, "the joining day is not an edit");
}

#[test]
fn a_member_the_pool_dropped_is_detached_not_deleted() {
    let mut catalog = catalog();
    catalog.sync_members(&set(&["aws", "r2"]), 2_000).unwrap();

    let report = catalog.sync_members(&set(&["aws"]), 5_000).unwrap();
    assert_eq!(
        report,
        SyncReport {
            inserted: 0,
            updated: 0,
            detached: 1,
            unchanged: 1
        }
    );

    let r2 = catalog.member("r2").unwrap().unwrap();
    assert_eq!(r2.lifecycle, "detached");
    assert_eq!(r2.detached_at_ms, Some(5_000));
    assert_eq!(r2.added_at_ms, 2_000, "it joined once and that stays true");
    assert_eq!(
        catalog.member("aws").unwrap().unwrap().lifecycle,
        "attached",
        "a member that is still declared is not touched"
    );

    let again = catalog.sync_members(&set(&["aws"]), 6_000).unwrap();
    assert_eq!(again.detached, 0);
    assert_eq!(again.unchanged, 1);
    assert_eq!(
        catalog.member("r2").unwrap().unwrap().detached_at_ms,
        Some(5_000),
        "a detach is not restamped by the next sync"
    );
}

#[test]
fn a_member_that_still_holds_a_copy_is_refused() {
    let mut catalog = catalog();
    catalog.sync_members(&set(&["aws", "r2"]), 2_000).unwrap();
    copy_onto(&mut catalog, "r2", "photos/a.jpg");
    let before = catalog.members().unwrap();

    let error = catalog.sync_members(&set(&["aws"]), 6_000).unwrap_err();
    assert!(
        matches!(
            error,
            FederationError::MemberStillHoldsData {
                ref member,
                locations: 1
            } if member == "r2"
        ),
        "{error}"
    );
    assert!(error.to_string().contains("drain it before detaching"));
    // refused whole: the member that was declared is not half-synced either
    assert_eq!(catalog.members().unwrap(), before);
    assert_eq!(catalog.member("r2").unwrap().unwrap().lifecycle, "attached");
}

#[test]
fn health_belongs_to_the_runtime() {
    let mut catalog = catalog();
    catalog.sync_members(&set(&["aws"]), 2_000).unwrap();

    // a probe measured the member and wrote it down; a later document cannot overrule it
    catalog
        .write::<(), FederationError>(|tx| {
            tx.execute(
                "UPDATE members SET health = 'offline', health_at_ms = 2500 WHERE id = 'aws'",
                [],
            )?;
            Ok(())
        })
        .unwrap();

    let mut changed = spec("aws");
    changed.region = "us-east-1".into();
    catalog.sync_members(&one(changed), 3_000).unwrap();

    let row = catalog.member("aws").unwrap().unwrap();
    assert_eq!(row.health, "offline");
    assert_eq!(row.health_at_ms, Some(2_500));
    assert_eq!(
        row.region, "us-east-1",
        "the rest of the row follows the pool"
    );
}

#[test]
fn two_members_cannot_hold_one_place() {
    let mut catalog = catalog();
    catalog.sync_members(&set(&["aws"]), 2_000).unwrap();

    // the same endpoint, bucket and prefix under another id: exactly what the schema's
    // UNIQUE refuses, and what a renamed member looks like before the old one drains
    let mut intruder = MemberSpec::builder(
        MemberId::new("r2").unwrap(),
        ProviderKind::S3,
        Endpoint::parse_strict("https://aws.example.com").unwrap(),
        HostPolicy::strict(),
        "eu-west-1",
        "bucket-aws",
    );
    intruder.spec_mut().prefix = "data/aws/".into();
    let error = catalog
        .sync_members(&one(intruder.build().unwrap()), 3_000)
        .unwrap_err();

    assert!(
        matches!(
            error,
            FederationError::MemberLocationTaken {
                ref member,
                ref holder,
                ..
            } if member == "r2" && holder == "aws"
        ),
        "{error}"
    );
    assert_eq!(catalog.members().unwrap().len(), 1, "nothing was written");
}

#[test]
fn a_member_that_comes_back_is_attached_again() {
    let mut catalog = catalog();
    catalog.sync_members(&set(&["aws", "r2"]), 2_000).unwrap();
    catalog.sync_members(&set(&["aws"]), 5_000).unwrap();

    let report = catalog.sync_members(&set(&["aws", "r2"]), 7_000).unwrap();
    assert_eq!(
        report,
        SyncReport {
            inserted: 0,
            updated: 1,
            detached: 0,
            unchanged: 1
        }
    );

    let r2 = catalog.member("r2").unwrap().unwrap();
    assert_eq!(r2.lifecycle, "attached");
    assert_eq!(r2.detached_at_ms, None);
    assert_eq!(r2.added_at_ms, 2_000, "it never left the catalog");
}

#[test]
fn the_reader_refuses_an_id_the_pool_could_not_hold() {
    let catalog = catalog();
    let error = catalog.member("AWS").unwrap_err();
    assert!(
        matches!(error, FederationError::InvalidMemberId { .. }),
        "{error}"
    );
}

#[test]
fn the_detach_lifecycle_spelling_is_the_pools() {
    // the column stores whatever the pool crate spells; if that ever changes, this fails
    // here instead of in a status line
    assert_eq!(MemberLifecycle::Detached.as_str(), "detached");
}

#[test]
fn set_health_writes_the_transition_once_and_is_idempotent() {
    let mut catalog = catalog();
    catalog.sync_members(&set(&["aws"]), 2_000).unwrap();

    // a write path that was refused for space says so, and learns what the row said
    let first = catalog
        .set_health("aws", MemberHealth::Offline, 5_000)
        .unwrap();
    assert_eq!(
        first,
        HealthChange {
            previous: MemberHealth::Healthy,
            current: MemberHealth::Offline,
            changed: true,
        }
    );
    let row = catalog.member("aws").unwrap().unwrap();
    assert_eq!(row.health, "offline");
    assert_eq!(row.health_at_ms, Some(5_000));

    // the same state again is a no-op: it does not churn the row or restamp the clock
    let again = catalog
        .set_health("aws", MemberHealth::Offline, 9_000)
        .unwrap();
    assert_eq!(
        again,
        HealthChange {
            previous: MemberHealth::Offline,
            current: MemberHealth::Offline,
            changed: false,
        }
    );
    assert_eq!(
        catalog.member("aws").unwrap().unwrap().health_at_ms,
        Some(5_000),
        "an unchanged health is not a write"
    );

    // a probe that answers brings it back, and reports where it came from
    let back = catalog
        .set_health("aws", MemberHealth::Healthy, 12_000)
        .unwrap();
    assert_eq!(
        back,
        HealthChange {
            previous: MemberHealth::Offline,
            current: MemberHealth::Healthy,
            changed: true,
        }
    );
    assert_eq!(catalog.member("aws").unwrap().unwrap().health, "healthy");
}

#[test]
fn set_health_refuses_a_member_the_catalog_never_registered() {
    let mut catalog = catalog();
    catalog.sync_members(&set(&["aws"]), 2_000).unwrap();

    let error = catalog
        .set_health("r2", MemberHealth::Offline, 5_000)
        .unwrap_err();
    assert!(
        matches!(error, FederationError::UnknownMember { ref member } if member == "r2"),
        "{error}"
    );
    assert_eq!(catalog.members().unwrap().len(), 1, "nothing was written");
}

#[test]
fn a_reload_sync_bumps_the_epoch_in_the_same_transaction() {
    let mut catalog = catalog();
    assert_eq!(catalog.pool_state().unwrap().membership_epoch, 1);

    let first = catalog
        .sync_members_bumping(&set(&["aws", "r2"]), 2_000, true)
        .unwrap();
    assert_eq!(first.epoch, 2);
    assert_eq!(first.report.inserted, 2);
    assert_eq!(catalog.pool_state().unwrap().membership_epoch, 2);

    // the same set without a bump leaves the counter alone
    let idle = catalog
        .sync_members_bumping(&set(&["aws", "r2"]), 3_000, false)
        .unwrap();
    assert_eq!(idle.epoch, 2);
    assert!(!idle.report.changed());

    // adding a third member is one change, so one bump
    let third = catalog
        .sync_members_bumping(&set(&["aws", "r2", "b2"]), 4_000, true)
        .unwrap();
    assert_eq!(third.report.inserted, 1);
    assert_eq!(third.epoch, 3);
    assert_eq!(catalog.pool_state().unwrap().membership_epoch, 3);
}

#[test]
fn a_reload_detach_refuses_a_member_with_work_in_flight_and_writes_nothing() {
    use s3drive_catalog::federation::JournalOp;
    use s3drive_catalog::federation::journal::{self, NewIntent};

    let mut catalog = catalog();
    catalog.sync_members(&set(&["aws", "r2"]), 2_000).unwrap();
    catalog
        .write(|tx| {
            journal::begin_intent(
                tx,
                NewIntent::new(JournalOp::Place, "objects/one")
                    .sized(10)
                    .destination("r2")
                    .destination_physical("objects/one"),
                3_000,
            )
        })
        .unwrap();
    let work = catalog.member_work("r2").unwrap();
    assert_eq!(work.open_journal, 1);
    assert!(work.any());

    let error = catalog
        .sync_members_bumping(&set(&["aws"]), 4_000, true)
        .unwrap_err();
    assert!(
        matches!(error, FederationError::MemberStillBusy { ref member, .. } if member == "r2"),
        "{error}"
    );
    assert_eq!(
        catalog.pool_state().unwrap().membership_epoch,
        1,
        "the refused reload did not bump the epoch"
    );
    assert_eq!(
        catalog.member("r2").unwrap().unwrap().lifecycle,
        "attached",
        "the refused reload did not detach the member"
    );

    // the old door (no strict work check) still detaches a member with no locations
    let report = catalog.sync_members(&set(&["aws"]), 5_000).unwrap();
    assert_eq!(report.detached, 1);
    assert_eq!(catalog.member("r2").unwrap().unwrap().lifecycle, "detached");
}
