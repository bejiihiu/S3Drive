//! Live reload: member set swap, epoch rules, refusals that change nothing, and the
//! TTL check that rides a caller's `now_ms` instead of a timer.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use s3drive_fleet::{Fleet, FleetDocument, MemberHealth, PoolReloader, ReloadError, ReloadReport};
use s3drive_pool::{MemberId, MemberSet, MemberSpec, MetadataPolicy, Pool, PoolId};
use s3drive_storage::{Capabilities, ObjectStore};

mod support;

fn id(raw: &str) -> MemberId {
    support::id(raw)
}

fn pool(control: &str, members: Vec<MemberSpec>) -> Pool {
    let set = match MemberSet::new(members) {
        Ok(set) => set,
        Err(error) => panic!("test member set is invalid: {error}"),
    };
    let pool_id = match PoolId::new("production") {
        Ok(id) => id,
        Err(error) => panic!("test pool id is invalid: {error}"),
    };
    match Pool::new(pool_id, set, MetadataPolicy::new(id(control))) {
        Ok(pool) => pool,
        Err(error) => panic!("test pool is invalid: {error}"),
    }
}

fn build_fleet(pool: Pool, stores: impl Fn(&str) -> Capabilities) -> Fleet {
    let control = pool.metadata.control_member.clone();
    let builder = Fleet::builder(pool.clone(), control);
    let builder = pool.members.iter().fold(builder, |builder, spec| {
        builder.member(spec.clone(), support::store(stores(spec.id.as_str())))
    });
    match builder.build() {
        Ok(fleet) => fleet,
        Err(error) => panic!("the test fleet must build: {error}"),
    }
}

fn document(pool: &Pool, stores: impl Fn(&str) -> Capabilities) -> FleetDocument {
    let members = pool
        .members
        .iter()
        .map(|spec| (spec.clone(), support::store(stores(spec.id.as_str()))))
        .collect();
    FleetDocument::new(pool.clone(), members)
}

fn apply(fleet: &Fleet, document: &FleetDocument) -> ReloadReport {
    match fleet.apply_reload(document, 10) {
        Ok(report) => report,
        Err(error) => panic!("the reload must apply: {error}"),
    }
}

fn refused(fleet: &Fleet, document: &FleetDocument) -> ReloadError {
    match fleet.apply_reload(document, 10) {
        Ok(report) => panic!("the reload must be refused, got {report:?}"),
        Err(error) => error,
    }
}

fn member_arc(fleet: &Fleet, name: &str) -> Arc<s3drive_fleet::MemberStore> {
    match fleet.member(&id(name)) {
        Some(member) => member,
        None => panic!("member {name} must be in the fleet"),
    }
}

fn control_store(fleet: &Fleet) -> Arc<dyn ObjectStore> {
    match fleet.control_store() {
        Some(store) => store,
        None => panic!("the control adapter must be pinned"),
    }
}

#[test]
fn reload_adds_a_member_bumps_the_epoch_and_keeps_unchanged_members() {
    let aws_store = support::store(support::confirmed());
    let r2_store = support::store(support::confirmed());
    let p0 = pool("aws", vec![support::spec("aws"), support::spec("r2")]);
    let aws = support::spec("aws");
    let r2 = support::spec("r2");
    let fleet = match Fleet::builder(p0, id("aws"))
        .member(aws, Arc::clone(&aws_store))
        .member(r2, Arc::clone(&r2_store))
        .build()
    {
        Ok(fleet) => fleet,
        Err(error) => panic!("the test fleet must build: {error}"),
    };
    let r2_before = member_arc(&fleet, "r2");
    let control_before = control_store(&fleet);
    assert_eq!(fleet.membership_epoch(), 0);

    let p1 = pool(
        "aws",
        vec![
            support::spec("aws"),
            support::spec("r2"),
            support::spec("r3"),
        ],
    );
    let doc = document(&p1, |_| support::confirmed());
    let report = apply(&fleet, &doc);

    assert!(report.applied);
    assert_eq!(report.pool, "production");
    assert_eq!(report.added, vec![id("r3")]);
    assert!(report.removed.is_empty());
    assert!(report.changed.is_empty());
    assert!(!report.capabilities_changed);
    assert_eq!(report.previous_epoch, 0);
    assert_eq!(report.epoch, 1);
    assert_eq!(fleet.membership_epoch(), 1);
    assert_eq!(fleet.members().len(), 3);
    assert_eq!(
        fleet.member(&id("r3")).map(|member| member.health()),
        Some(MemberHealth::Healthy)
    );

    // an unchanged member keeps the very same store: adapter, health tracker and all
    let r2_after = member_arc(&fleet, "r2");
    assert!(Arc::ptr_eq(&r2_before, &r2_after));
    assert!(Arc::ptr_eq(r2_after.store(), &r2_store));
    // the control adapter is still the same pointer
    let control_after = control_store(&fleet);
    assert!(Arc::ptr_eq(&control_before, &control_after));
    assert!(Arc::ptr_eq(&control_after, &aws_store));

    assert_eq!(fleet.last_reload(), Some(report.clone()));
    let line = report.describe();
    assert!(line.contains("added r3"), "describe: {line}");
    assert!(line.contains("epoch 0 -> 1"), "describe: {line}");

    // the same document again is a no-op: no swap, no bump
    let report_again = apply(&fleet, &doc);
    assert!(!report_again.applied);
    assert_eq!(report_again.previous_epoch, 1);
    assert_eq!(report_again.epoch, 1);
    assert!(report_again.added.is_empty());
    assert_eq!(report_again.describe(), "");
    assert_eq!(fleet.membership_epoch(), 1);
    assert_eq!(fleet.members().len(), 3);
    let r2_still = member_arc(&fleet, "r2");
    assert!(Arc::ptr_eq(&r2_before, &r2_still));
}

#[test]
fn reload_removes_a_member_and_keeps_the_others() {
    let p0 = pool(
        "aws",
        vec![
            support::spec("aws"),
            support::spec("r2"),
            support::spec("r3"),
        ],
    );
    let fleet = build_fleet(p0, |_| support::confirmed());
    let r2_before = member_arc(&fleet, "r2");
    let control_before = control_store(&fleet);

    let p1 = pool("aws", vec![support::spec("aws"), support::spec("r2")]);
    let report = apply(&fleet, &document(&p1, |_| support::confirmed()));

    assert!(report.applied);
    assert_eq!(report.removed, vec![id("r3")]);
    assert!(report.added.is_empty());
    assert_eq!(report.epoch, 1);
    assert!(fleet.member(&id("r3")).is_none());
    assert_eq!(fleet.members().len(), 2);
    assert!(Arc::ptr_eq(&r2_before, &member_arc(&fleet, "r2")));
    assert!(Arc::ptr_eq(&control_before, &control_store(&fleet)));
}

#[test]
fn reload_changes_a_member_and_seeds_its_health() {
    let p0 = pool("aws", vec![support::spec("aws"), support::spec("r2")]);
    let aws_store = support::store(support::confirmed());
    let old_r2_store = support::store(support::confirmed());
    let aws = support::spec("aws");
    let old_r2 = support::spec("r2");
    let fleet = match Fleet::builder(p0, id("aws"))
        .member(aws, Arc::clone(&aws_store))
        .member(old_r2, Arc::clone(&old_r2_store))
        .build()
    {
        Ok(fleet) => fleet,
        Err(error) => panic!("the test fleet must build: {error}"),
    };
    let aws_before = member_arc(&fleet, "aws");
    let r2_before = member_arc(&fleet, "r2");
    r2_before.set_health(MemberHealth::Offline);

    let mut new_r2 = support::spec("r2");
    new_r2.weight = 5;
    let new_r2_store = support::store(support::confirmed());
    let p1 = pool("aws", vec![support::spec("aws"), new_r2.clone()]);
    let doc = FleetDocument::new(
        p1.clone(),
        vec![
            (support::spec("aws"), Arc::clone(&aws_store)),
            (new_r2, Arc::clone(&new_r2_store)),
        ],
    );
    let report = apply(&fleet, &doc);

    assert!(report.applied);
    assert_eq!(report.changed, vec![id("r2")]);
    assert!(report.added.is_empty() && report.removed.is_empty());
    assert_eq!(report.epoch, 1);

    let r2_after = member_arc(&fleet, "r2");
    assert!(
        !Arc::ptr_eq(&r2_before, &r2_after),
        "a changed member gets a fresh store"
    );
    assert_eq!(r2_after.spec().weight, 5);
    assert_eq!(
        r2_after.health(),
        MemberHealth::Offline,
        "the fresh store inherits the health the old one observed"
    );
    assert!(Arc::ptr_eq(r2_after.store(), &new_r2_store));
    // the unchanged control member keeps its store and adapter
    assert!(Arc::ptr_eq(&aws_before, &member_arc(&fleet, "aws")));
    assert!(Arc::ptr_eq(&control_store(&fleet), &aws_store));
    // keep the document alive: p1 is only there to make the shapes explicit
    let _ = p1;
}

#[test]
fn a_member_that_moves_its_place_while_keeping_its_id_is_refused() {
    for moving in ["r2", "aws"] {
        let p0 = pool("aws", vec![support::spec("aws"), support::spec("r2")]);
        let fleet = build_fleet(p0, |_| support::confirmed());
        let before: Vec<Arc<s3drive_fleet::MemberStore>> = fleet.members();
        let control_before = control_store(&fleet);

        let mut moved_aws = support::spec("aws");
        let mut moved_r2 = support::spec("r2");
        if moving == "aws" {
            moved_aws.bucket = "aws-moved-bucket".into();
        } else {
            moved_r2.bucket = "r2-moved-bucket".into();
        }
        let p1 = pool("aws", vec![moved_aws, moved_r2]);
        let error = refused(&fleet, &document(&p1, |_| support::confirmed()));
        let message = error.to_string();
        assert!(
            matches!(error, ReloadError::Refused(_)),
            "{moving}: expected Refused, got {message}"
        );
        assert!(message.contains(moving), "{moving}: names the member");
        assert_eq!(fleet.membership_epoch(), 0);
        assert_eq!(fleet.members().len(), 2);
        assert_eq!(fleet.last_reload(), None);
        assert!(Arc::ptr_eq(&control_before, &control_store(&fleet)));
        for (before_member, after_member) in before.iter().zip(fleet.members()) {
            assert!(Arc::ptr_eq(before_member, &after_member));
        }
    }
}

#[test]
fn identity_changes_are_refused_without_touching_the_fleet() {
    let p0 = pool("aws", vec![support::spec("aws"), support::spec("r2")]);
    let fleet = build_fleet(p0, |_| support::confirmed());
    let before = fleet.members();
    let control_before = control_store(&fleet);

    // pool rename
    let other_id = match PoolId::new("other") {
        Ok(id) => id,
        Err(error) => panic!("test pool id is invalid: {error}"),
    };
    let renamed = match Pool::new(
        other_id,
        match MemberSet::new(vec![support::spec("aws"), support::spec("r2")]) {
            Ok(set) => set,
            Err(error) => panic!("test set is invalid: {error}"),
        },
        MetadataPolicy::new(id("aws")),
    ) {
        Ok(pool) => pool,
        Err(error) => panic!("test pool is invalid: {error}"),
    };
    let error = refused(&fleet, &document(&renamed, |_| support::confirmed()));
    assert!(matches!(error, ReloadError::Document(_)));
    assert!(error.to_string().contains("rename"), "{error}");

    // reserved prefix change
    let mut reprefixed = pool("aws", vec![support::spec("aws"), support::spec("r2")]);
    reprefixed.reserved_prefix = ".elsewhere/".into();
    let error = refused(&fleet, &document(&reprefixed, |_| support::confirmed()));
    assert!(matches!(error, ReloadError::Document(_)));
    assert!(error.to_string().contains("reserved prefix"), "{error}");

    // control member change
    let recontrolled = pool("r2", vec![support::spec("aws"), support::spec("r2")]);
    let error = refused(&fleet, &document(&recontrolled, |_| support::confirmed()));
    assert!(matches!(error, ReloadError::Document(_)));
    assert!(error.to_string().contains("control member"), "{error}");

    // every refusal left the fleet exactly as it was
    assert_eq!(fleet.membership_epoch(), 0);
    assert_eq!(fleet.members().len(), 2);
    assert_eq!(fleet.last_reload(), None);
    assert!(Arc::ptr_eq(&control_before, &control_store(&fleet)));
    for (before_member, after_member) in before.iter().zip(fleet.members()) {
        assert!(Arc::ptr_eq(before_member, &after_member));
    }
}

#[test]
fn adapter_mismatches_and_an_unusable_control_are_refused_on_reload() {
    let p0 = pool(
        "aws",
        vec![
            support::spec("aws"),
            support::spec("r2"),
            support::spec("r3"),
        ],
    );
    let fleet = build_fleet(p0.clone(), |_| support::confirmed());
    let before = fleet.members();
    let control_before = control_store(&fleet);
    let good = || document(&p0, |_| support::confirmed());

    // missing adapter
    let mut missing = good();
    missing.members.pop();
    let error = refused(&fleet, &missing);
    assert!(matches!(error, ReloadError::Document(_)));
    assert!(error.to_string().contains("no adapter"), "{error}");

    // extra adapter
    let mut extra = good();
    extra
        .members
        .push((support::spec("ghost"), support::store(support::confirmed())));
    let error = refused(&fleet, &extra);
    assert!(matches!(error, ReloadError::Document(_)));
    assert!(error.to_string().contains("ghost"), "{error}");

    // duplicate adapter
    let mut duplicate = good();
    duplicate
        .members
        .push((support::spec("r2"), support::store(support::confirmed())));
    let error = refused(&fleet, &duplicate);
    assert!(matches!(error, ReloadError::Document(_)));
    assert!(error.to_string().contains("two adapters"), "{error}");

    // spec mismatch
    let mut mismatched = good();
    let mut odd = support::spec("r2");
    odd.weight = 9;
    mismatched.members[1] = (odd, support::store(support::confirmed()));
    let error = refused(&fleet, &mismatched);
    assert!(matches!(error, ReloadError::Document(_)));
    assert!(
        error.to_string().contains("different description"),
        "{error}"
    );

    // the control adapter stops confirming conditional writes
    let error = refused(
        &fleet,
        &document(&p0, |name| {
            if name == "aws" {
                support::ignores_conditions()
            } else {
                support::confirmed()
            }
        }),
    );
    assert!(matches!(error, ReloadError::Document(_)));
    assert!(error.to_string().contains("control member"), "{error}");

    // every refusal left the fleet exactly as it was
    assert_eq!(fleet.membership_epoch(), 0);
    assert_eq!(fleet.members().len(), 3);
    assert_eq!(fleet.last_reload(), None);
    assert!(Arc::ptr_eq(&control_before, &control_store(&fleet)));
    for (before_member, after_member) in before.iter().zip(fleet.members()) {
        assert!(Arc::ptr_eq(before_member, &after_member));
    }
}

#[test]
fn a_reload_that_changes_capabilities_says_so_in_the_report() {
    let initial = pool(
        "aws",
        vec![support::spec("aws"), support::unconfirmed_spec("r2")],
    );
    let fleet = build_fleet(initial, |_| support::confirmed());
    // the control member is full and the only worker's spec is not confirmed:
    // nobody can take a guarded piece right now
    member_arc(&fleet, "aws").set_health(MemberHealth::Full);
    let before = fleet.capabilities();
    assert_eq!(
        before.conditional_writes,
        s3drive_storage::ConditionalWriteSupport::Unknown
    );
    assert!(!before.multipart);

    let next = pool(
        "aws",
        vec![
            support::spec("aws"),
            support::unconfirmed_spec("r2"),
            support::spec("r3"),
        ],
    );
    let report = apply(&fleet, &document(&next, |_| support::confirmed()));
    assert!(report.applied);
    assert_eq!(report.added, vec![id("r3")]);
    assert!(
        report.capabilities_changed,
        "adding a confirmed worker turns conditional writes from unknown to confirmed"
    );
    assert!(report.describe().contains("capabilities changed"));
    let after = fleet.capabilities();
    assert_eq!(
        after.conditional_writes,
        s3drive_storage::ConditionalWriteSupport::Confirmed
    );
    assert!(after.multipart);
}

#[test]
fn an_epoch_at_its_largest_value_refuses_to_wrap() {
    let mut p0 = pool("aws", vec![support::spec("aws"), support::spec("r2")]);
    p0.epoch = u64::MAX;
    let fleet = build_fleet(p0, |_| support::confirmed());
    assert_eq!(fleet.membership_epoch(), u64::MAX);

    let p1 = pool(
        "aws",
        vec![
            support::spec("aws"),
            support::spec("r2"),
            support::spec("r3"),
        ],
    );
    let error = refused(&fleet, &document(&p1, |_| support::confirmed()));
    assert!(matches!(error, ReloadError::Document(_)));
    assert!(error.to_string().contains("wrap"), "{error}");
    assert_eq!(fleet.membership_epoch(), u64::MAX);
    assert_eq!(fleet.members().len(), 2);
    assert!(fleet.member(&id("r3")).is_none());
}

struct ScriptedReloader {
    answers: Mutex<VecDeque<Result<Option<FleetDocument>, String>>>,
    calls: AtomicUsize,
    notes: Mutex<Vec<String>>,
}

impl ScriptedReloader {
    fn new(answers: Vec<Result<Option<FleetDocument>, String>>) -> Arc<Self> {
        Arc::new(Self {
            answers: Mutex::new(answers.into()),
            calls: AtomicUsize::new(0),
            notes: Mutex::new(Vec::new()),
        })
    }

    fn notes(&self) -> Vec<String> {
        self.notes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl PoolReloader for ScriptedReloader {
    fn reload(&self) -> Result<Option<FleetDocument>, String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.answers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop_front()
            .unwrap_or(Ok(None))
    }

    fn announce(&self, note: &str) {
        self.notes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(note.to_owned());
    }
}

#[test]
fn check_reload_honours_the_ttl_window_and_announces_each_note_once() {
    let p0 = pool("aws", vec![support::spec("aws"), support::spec("r2")]);
    let fleet = build_fleet(p0, |_| support::confirmed());
    assert!(
        fleet.check_reload(10_000).is_none(),
        "no reloader means no check"
    );

    let p1 = pool(
        "aws",
        vec![
            support::spec("aws"),
            support::spec("r2"),
            support::spec("r3"),
        ],
    );
    let add_doc = document(&p1, |_| support::confirmed());
    let reloader = ScriptedReloader::new(vec![
        Ok(Some(add_doc)),
        Err("document is broken".to_owned()),
        Err("document is broken".to_owned()),
        Ok(None),
    ]);
    fleet.set_reloader(Arc::clone(&reloader) as Arc<dyn PoolReloader>);

    // inside the window (last check is 0, default window is 2000 ms): nothing happens
    assert!(fleet.check_reload(100).is_none());
    assert_eq!(reloader.calls(), 0);
    assert_eq!(fleet.membership_epoch(), 0);

    // the window elapsed: the reloader is asked and the change applies
    let first = match fleet.check_reload(2_000) {
        Some(Ok(report)) => report,
        other => panic!("expected an applied report, got {other:?}"),
    };
    assert!(first.applied);
    assert_eq!(first.added, vec![id("r3")]);
    assert_eq!(first.epoch, 1);
    assert_eq!(fleet.membership_epoch(), 1);
    assert_eq!(fleet.members().len(), 3);
    assert_eq!(reloader.calls(), 1);
    let notes = reloader.notes();
    assert_eq!(notes.len(), 1);
    assert!(notes[0].contains("added r3"), "{:?}", notes[0]);
    assert!(notes[0].contains("epoch 0 -> 1"), "{:?}", notes[0]);

    // a call inside the same window does not ask again
    assert!(fleet.check_reload(2_100).is_none());
    assert_eq!(reloader.calls(), 1);

    // the next window gets an error; the fleet stays as it was and the refusal is said
    match fleet.check_reload(4_000) {
        Some(Err(ReloadError::Document(message))) => {
            assert!(message.contains("document is broken"), "{message}");
        }
        other => panic!("expected a refused document, got {other:?}"),
    }
    assert_eq!(reloader.calls(), 2);
    assert_eq!(fleet.membership_epoch(), 1);
    assert_eq!(fleet.members().len(), 3);
    let notes = reloader.notes();
    assert_eq!(notes.len(), 2);
    assert!(notes[1].contains("pool reload refused"), "{:?}", notes[1]);
    assert!(
        notes[1].contains("running member set is unchanged"),
        "{:?}",
        notes[1]
    );

    // the same refusal on another window is not announced twice
    match fleet.check_reload(6_000) {
        Some(Err(ReloadError::Document(_))) => {}
        other => panic!("expected the same refusal, got {other:?}"),
    }
    assert_eq!(reloader.calls(), 3);
    assert_eq!(reloader.notes().len(), 2);

    // "nothing changed" returns None and clears the remembered note
    assert!(fleet.check_reload(8_000).is_none());
    assert_eq!(reloader.calls(), 4);
    assert_eq!(reloader.notes().len(), 2);

    // a zero window checks on every call
    fleet.set_reload_every_ms(0);
    assert!(fleet.check_reload(8_000).is_none());
    assert_eq!(reloader.calls(), 5);
    assert_eq!(fleet.membership_epoch(), 1);
}

#[test]
fn a_chunk_protection_change_is_an_effective_reload() {
    use s3drive_pool::{FailureDomain, Protection, ProtectionPolicy, ProtectionRule};

    let mut aws = support::spec("aws");
    aws.failure_domain = Some(FailureDomain::Named("one".into()));
    let mut r2 = support::spec("r2");
    r2.failure_domain = Some(FailureDomain::Named("two".into()));
    let p0 = pool("aws", vec![aws.clone(), r2.clone()]);
    let fleet = build_fleet(p0, |_| support::confirmed());

    let mut single = pool("aws", vec![aws, r2]);
    let report = apply(&fleet, &document(&single, |_| support::confirmed()));
    assert!(!report.applied, "the same document is a no-op");

    // [pool.chunks] protection and rules land in Pool.protection, so a reload
    // comparing the Pool sees the edit and bumps the epoch once
    single.protection = ProtectionPolicy {
        protection: Protection::Mirror2,
        rules: vec![ProtectionRule::new("media/", Protection::Single)],
    };
    let report = apply(&fleet, &document(&single, |_| support::confirmed()));
    assert!(
        report.applied,
        "a chunk protection change must be effective"
    );
    assert_eq!(report.previous_epoch, 0);
    assert_eq!(report.epoch, 1);
    assert_eq!(fleet.membership_epoch(), 1);

    let again = apply(&fleet, &document(&single, |_| support::confirmed()));
    assert!(!again.applied);
    assert_eq!(again.epoch, 1);
}
