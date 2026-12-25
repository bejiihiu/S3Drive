//! Drain-step tests: the legal next lifecycle state for a member being removed,
//! and the hard rule that a member holding bytes is never told to detach.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use s3drive_pool::{MemberId, MemberLifecycle};
use s3drive_rebalancer::{DrainNext, DrainState, drain_step};

fn id(raw: &str) -> MemberId {
    MemberId::new(raw).unwrap()
}

#[test]
fn a_draining_member_starts_migrating() {
    let state = DrainState::new(id("m"), MemberLifecycle::Draining).with_objects(3, 300);
    let progress = drain_step(&state);

    assert_eq!(progress.next, DrainNext::StartMigration);
    assert_eq!(progress.next.target(), Some(MemberLifecycle::Migrating));
    assert!(
        progress
            .lifecycle
            .advance(MemberLifecycle::Migrating)
            .is_ok()
    );
    assert!(!progress.can_detach());
    assert_eq!(progress.live_objects, 3);
}

#[test]
fn a_migrating_member_with_objects_keeps_moving() {
    let state = DrainState::new(id("m"), MemberLifecycle::Migrating).with_objects(3, 300);
    let progress = drain_step(&state);

    assert_eq!(
        progress.next,
        DrainNext::KeepMoving {
            objects: 3,
            bytes: 300
        }
    );
    assert_eq!(progress.next.target(), None, "staying put is no transition");
}

#[test]
fn a_migrating_member_that_is_empty_starts_verifying() {
    let state = DrainState::new(id("m"), MemberLifecycle::Migrating);
    let progress = drain_step(&state);

    assert_eq!(progress.next, DrainNext::BeginVerification);
    assert!(
        progress
            .lifecycle
            .advance(MemberLifecycle::Verifying)
            .is_ok()
    );
}

#[test]
fn a_clean_empty_verified_member_may_detach() {
    let state = DrainState::new(id("m"), MemberLifecycle::Verifying).with_verification(true);
    let progress = drain_step(&state);

    assert_eq!(progress.next, DrainNext::Detach);
    assert!(progress.can_detach());
    assert!(
        progress
            .lifecycle
            .advance(MemberLifecycle::Detached)
            .is_ok()
    );
}

#[test]
fn a_member_with_live_objects_never_detaches() {
    // the report is clean, but a copy still lives here: detaching would strand it
    let state = DrainState::new(id("m"), MemberLifecycle::Verifying)
        .with_objects(1, 100)
        .with_verification(true);
    let progress = drain_step(&state);

    assert_ne!(progress.next, DrainNext::Detach);
    assert_eq!(progress.next, DrainNext::ResumeMigration);
    assert!(!progress.can_detach());
    assert!(
        progress
            .lifecycle
            .advance(MemberLifecycle::Migrating)
            .is_ok()
    );
}

#[test]
fn an_open_intent_also_blocks_detach() {
    let state = DrainState::new(id("m"), MemberLifecycle::Verifying)
        .with_open_intents(1)
        .with_verification(true);
    let progress = drain_step(&state);

    assert!(!progress.can_detach());
    assert_eq!(progress.next, DrainNext::ResumeMigration);
}

#[test]
fn a_dirty_report_sends_the_member_back_to_migrating() {
    let state = DrainState::new(id("m"), MemberLifecycle::Verifying).with_verification(false);
    let progress = drain_step(&state);

    assert_eq!(progress.next, DrainNext::ResumeMigration);
    assert!(!progress.can_detach());
}

#[test]
fn attached_and_detached_have_nothing_to_do() {
    for lifecycle in [MemberLifecycle::Attached, MemberLifecycle::Detached] {
        let state = DrainState::new(id("m"), lifecycle);
        let progress = drain_step(&state);
        assert_eq!(progress.next, DrainNext::Idle, "{lifecycle}");
        assert_eq!(progress.next.target(), None);
        assert!(!progress.can_detach());
    }
}

#[test]
fn every_returned_target_is_a_legal_transition() {
    let states = [
        DrainState::new(id("m"), MemberLifecycle::Draining),
        DrainState::new(id("m"), MemberLifecycle::Migrating).with_objects(2, 200),
        DrainState::new(id("m"), MemberLifecycle::Migrating),
        DrainState::new(id("m"), MemberLifecycle::Verifying).with_verification(true),
        DrainState::new(id("m"), MemberLifecycle::Verifying).with_verification(false),
        DrainState::new(id("m"), MemberLifecycle::Verifying)
            .with_objects(1, 1)
            .with_verification(true),
    ];
    for state in states {
        let progress = drain_step(&state);
        if let Some(target) = progress.next.target() {
            assert!(
                state.lifecycle.advance(target).is_ok(),
                "{} -> {target} must be a legal transition",
                state.lifecycle
            );
        }
    }
}
