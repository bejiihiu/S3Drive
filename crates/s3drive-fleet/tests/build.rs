//! Building a fleet: the refusals are the contract, and the valid fleet answers for
//! every member, the pinned control adapter and the synthesised capabilities.

use std::sync::Arc;

use s3drive_fleet::{Fleet, FleetError, MemberHealth, MemberLifecycle};
use s3drive_pool::{MemberId, MemberSet, MemberSpec, MetadataPolicy, Pool, PoolId};
use s3drive_storage::{ConditionalWriteSupport, ObjectStore};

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

fn refusal(result: Result<Fleet, FleetError>) -> FleetError {
    match result {
        Ok(_) => panic!("the fleet must be refused, but it was built"),
        Err(error) => error,
    }
}

fn confirmed_store() -> Arc<dyn ObjectStore> {
    support::store(support::confirmed())
}

#[test]
fn a_valid_fleet_holds_every_member_and_pins_the_control_store() {
    let aws = support::spec("aws");
    let r2 = support::spec("r2");
    let aws_store = confirmed_store();
    let r2_store = confirmed_store();
    let fleet = match Fleet::builder(pool("aws", vec![aws.clone(), r2.clone()]), id("aws"))
        .member(aws.clone(), Arc::clone(&aws_store))
        .member(r2.clone(), Arc::clone(&r2_store))
        .build()
    {
        Ok(fleet) => fleet,
        Err(error) => panic!("a valid fleet must build: {error}"),
    };

    let ids: Vec<String> = fleet
        .members()
        .iter()
        .map(|member| member.id().as_str().to_owned())
        .collect();
    assert_eq!(ids, ["aws", "r2"], "members come back in id order");

    let aws_member = match fleet.member(&id("aws")) {
        Some(member) => member,
        None => panic!("aws must be a member"),
    };
    assert_eq!(aws_member.spec(), &aws);
    assert_eq!(aws_member.health(), MemberHealth::Healthy);
    assert_eq!(aws_member.lifecycle(), MemberLifecycle::Attached);
    assert!(Arc::ptr_eq(aws_member.store(), &aws_store));
    assert!(fleet.member(&id("nope")).is_none());

    assert_eq!(fleet.control_member(), &id("aws"));
    let control = match fleet.control_store() {
        Some(store) => store,
        None => panic!("the control adapter must be pinned"),
    };
    assert!(
        Arc::ptr_eq(&control, &aws_store),
        "control_store is the adapter given for the pinned member"
    );

    assert_eq!(
        fleet.membership_epoch(),
        0,
        "the document's epoch is the start"
    );
    assert_eq!(fleet.pool().id.as_str(), "production");

    let caps = fleet.capabilities();
    assert_eq!(caps.conditional_writes, ConditionalWriteSupport::Confirmed);
    assert_eq!(
        caps.conditional_complete,
        ConditionalWriteSupport::Confirmed
    );
    assert!(caps.multipart);
    assert!(caps.range_reads);
    assert!(!caps.copy);
    assert!(!caps.versioning);
    assert!(!caps.path_style);
    assert_eq!(
        caps.checksums,
        vec![s3drive_core::ChecksumAlgorithm::Sha256]
    );
}

#[test]
fn a_member_without_an_adapter_is_refused_by_name() {
    let aws = support::spec("aws");
    let r2 = support::spec("r2");
    let error = refusal(
        Fleet::builder(pool("aws", vec![aws.clone(), r2]), id("aws"))
            .member(aws, confirmed_store())
            .build(),
    );
    assert!(
        matches!(&error, FleetError::MissingMember(member) if *member == id("r2")),
        "expected MissingMember(r2), got {error}"
    );
}

#[test]
fn a_control_member_without_an_adapter_is_refused_as_missing() {
    let aws = support::spec("aws");
    let r2 = support::spec("r2");
    let error = refusal(
        Fleet::builder(pool("aws", vec![aws, r2.clone()]), id("aws"))
            .member(r2, confirmed_store())
            .build(),
    );
    assert!(
        matches!(&error, FleetError::MissingMember(member) if *member == id("aws")),
        "expected MissingMember(aws), got {error}"
    );
}

#[test]
fn an_extra_adapter_is_refused_by_name() {
    let aws = support::spec("aws");
    let ghost = support::spec("ghost");
    let error = refusal(
        Fleet::builder(pool("aws", vec![aws.clone()]), id("aws"))
            .member(aws, confirmed_store())
            .member(ghost, confirmed_store())
            .build(),
    );
    assert!(
        matches!(&error, FleetError::UnknownMember(member) if *member == id("ghost")),
        "expected UnknownMember(ghost), got {error}"
    );
}

#[test]
fn a_duplicate_adapter_is_refused() {
    let aws = support::spec("aws");
    let error = refusal(
        Fleet::builder(pool("aws", vec![aws.clone()]), id("aws"))
            .member(aws.clone(), confirmed_store())
            .member(aws, confirmed_store())
            .build(),
    );
    assert!(
        matches!(&error, FleetError::DuplicateMember(member) if *member == id("aws")),
        "expected DuplicateMember(aws), got {error}"
    );
}

#[test]
fn an_adapter_describing_a_different_member_is_refused() {
    let aws = support::spec("aws");
    let mut other = aws.clone();
    other.weight = 7;
    let error = refusal(
        Fleet::builder(pool("aws", vec![aws]), id("aws"))
            .member(other, confirmed_store())
            .build(),
    );
    assert!(
        matches!(&error, FleetError::SpecMismatch(member) if *member == id("aws")),
        "expected SpecMismatch(aws), got {error}"
    );
}

#[test]
fn a_control_member_that_differs_from_the_pool_pin_is_refused() {
    let aws = support::spec("aws");
    let r2 = support::spec("r2");
    let error = refusal(
        Fleet::builder(pool("aws", vec![aws.clone(), r2.clone()]), id("r2"))
            .member(aws, confirmed_store())
            .member(r2, confirmed_store())
            .build(),
    );
    let message = error.to_string();
    assert!(
        matches!(error, FleetError::ControlMemberNotUsable(_)),
        "expected ControlMemberNotUsable, got {message}"
    );
    assert!(
        message.contains("r2") && message.contains("aws"),
        "both ends are named: {message}"
    );
}

#[test]
fn a_control_adapter_that_does_not_confirm_conditional_writes_is_refused() {
    for (label, caps) in [
        ("unavailable", support::ignores_conditions()),
        ("unprobed", support::unprobed()),
    ] {
        let aws = support::spec("aws");
        let r2 = support::spec("r2");
        let error = refusal(
            Fleet::builder(pool("aws", vec![aws.clone(), r2.clone()]), id("aws"))
                .member(aws, support::store(caps))
                .member(r2, confirmed_store())
                .build(),
        );
        let message = error.to_string();
        assert!(
            matches!(error, FleetError::ControlMemberNotUsable(_)),
            "{label}: expected ControlMemberNotUsable, got {message}"
        );
        assert!(
            message.contains("aws"),
            "{label}: names the member: {message}"
        );
    }
}

#[test]
fn the_control_adapter_stays_pinned_until_the_member_is_detached() {
    let aws = support::spec("aws");
    let r2 = support::spec("r2");
    let aws_store = confirmed_store();
    let fleet = match Fleet::builder(pool("aws", vec![aws.clone(), r2.clone()]), id("aws"))
        .member(aws, Arc::clone(&aws_store))
        .member(r2, confirmed_store())
        .build()
    {
        Ok(fleet) => fleet,
        Err(error) => panic!("a valid fleet must build: {error}"),
    };
    let control = match fleet.member(&id("aws")) {
        Some(member) => member,
        None => panic!("aws must be a member"),
    };

    assert_eq!(
        control.advance_lifecycle(MemberLifecycle::Draining),
        Ok(MemberLifecycle::Draining)
    );
    let still_pinned = match fleet.control_store() {
        Some(store) => store,
        None => panic!("a draining control member still serves the control plane"),
    };
    assert!(Arc::ptr_eq(&still_pinned, &aws_store));

    for step in [
        MemberLifecycle::Migrating,
        MemberLifecycle::Verifying,
        MemberLifecycle::Detached,
    ] {
        assert_eq!(control.advance_lifecycle(step), Ok(step));
    }
    assert!(
        fleet.control_store().is_none(),
        "a detached control member serves nothing"
    );
    assert!(
        fleet.member(&id("aws")).is_some(),
        "the member card stays in the fleet; it just cannot serve"
    );
    assert!(!control.serves_reads());
    assert!(!control.may_take_new_pieces());
}

#[test]
fn capabilities_are_recomputed_from_the_observed_member_states() {
    let aws = support::spec("aws");
    let r2 = support::spec("r2");
    let fleet = match Fleet::builder(pool("aws", vec![aws.clone(), r2.clone()]), id("aws"))
        .member(aws, confirmed_store())
        .member(r2, confirmed_store())
        .build()
    {
        Ok(fleet) => fleet,
        Err(error) => panic!("a valid fleet must build: {error}"),
    };
    let aws_member = match fleet.member(&id("aws")) {
        Some(member) => member,
        None => panic!("aws must be a member"),
    };
    let r2_member = match fleet.member(&id("r2")) {
        Some(member) => member,
        None => panic!("r2 must be a member"),
    };

    for _ in 0..60 {
        if aws_member.note_failure(s3drive_fleet::FailureKind::Transport) == MemberHealth::Offline {
            break;
        }
    }
    assert_eq!(aws_member.health(), MemberHealth::Offline);
    let caps = fleet.capabilities();
    assert_eq!(
        caps.conditional_writes,
        ConditionalWriteSupport::Confirmed,
        "r2 still confirms conditions, so placement can route there"
    );
    assert!(
        caps.range_reads,
        "one readable member (r2) is enough for range reads"
    );

    for _ in 0..60 {
        if r2_member.note_failure(s3drive_fleet::FailureKind::Transport) == MemberHealth::Offline {
            break;
        }
    }
    let caps = fleet.capabilities();
    assert_eq!(
        caps.conditional_writes,
        ConditionalWriteSupport::Unknown,
        "nobody write-eligible is left, so nothing is promised"
    );
    assert_eq!(caps.conditional_complete, ConditionalWriteSupport::Unknown);
    assert!(!caps.multipart);
    assert!(!caps.range_reads, "no readable member, no range promise");
    assert!(caps.checksums.is_empty());

    // a degraded member is write-eligible again: placement scores it lower, but the
    // contract is back
    r2_member.set_health(MemberHealth::Degraded);
    let caps = fleet.capabilities();
    assert_eq!(caps.conditional_writes, ConditionalWriteSupport::Confirmed);
    assert!(caps.range_reads);
    assert!(caps.multipart);
}

#[test]
fn an_unprobed_worker_next_to_a_confirmed_control_is_unknown_once_the_control_is_gone() {
    let aws = support::spec("aws");
    let r2 = support::spec("r2");
    let fleet = match Fleet::builder(pool("aws", vec![aws.clone(), r2.clone()]), id("aws"))
        .member(aws, confirmed_store())
        .member(r2, support::store(support::unprobed()))
        .build()
    {
        Ok(fleet) => fleet,
        Err(error) => panic!("a valid fleet must build: {error}"),
    };
    assert_eq!(
        fleet.capabilities().conditional_writes,
        ConditionalWriteSupport::Confirmed
    );

    let aws_member = match fleet.member(&id("aws")) {
        Some(member) => member,
        None => panic!("aws must be a member"),
    };
    aws_member.set_health(MemberHealth::Offline);
    assert_eq!(
        fleet.capabilities().conditional_writes,
        ConditionalWriteSupport::Unknown,
        "the only eligible member is unprobed: unknown, never confirmed"
    );
}

#[test]
fn an_unconfirmed_spec_member_is_never_counted_as_write_eligible() {
    let aws = support::spec("aws");
    let plain = support::unconfirmed_spec("plain");
    let fleet = match Fleet::builder(pool("aws", vec![aws.clone(), plain.clone()]), id("aws"))
        .member(aws, confirmed_store())
        .member(plain, confirmed_store())
        .build()
    {
        Ok(fleet) => fleet,
        Err(error) => panic!("a valid fleet must build: {error}"),
    };
    let aws_member = match fleet.member(&id("aws")) {
        Some(member) => member,
        None => panic!("aws must be a member"),
    };
    aws_member.set_health(MemberHealth::Full);
    assert_eq!(
        fleet.capabilities().conditional_writes,
        ConditionalWriteSupport::Unknown,
        "plain's spec is not confirmed, so it cannot take a guarded piece"
    );
}
