//! Member health EWMA, failure classification and the lifecycle table, through the
//! public `MemberStore` interface.

use std::time::Duration;

use s3drive_fleet::{FailureKind, HealthOutcome, MemberHealth, MemberLifecycle, MemberStore};
use s3drive_pool::ErrorKind;
use s3drive_storage::StorageError;

mod support;

fn ok(millis: u64) -> HealthOutcome {
    HealthOutcome::Ok {
        latency: Duration::from_millis(millis),
    }
}

fn failed(kind: ErrorKind) -> HealthOutcome {
    HealthOutcome::Err {
        kind,
        at: std::time::Instant::now(),
    }
}

#[test]
fn an_untouched_member_is_healthy_and_attached() {
    let member = support::member_store("aws", support::confirmed());
    assert_eq!(member.health(), MemberHealth::Healthy);
    assert_eq!(member.lifecycle(), MemberLifecycle::Attached);
    assert!(member.serves_reads());
    assert!(member.may_take_new_pieces());
    assert_eq!(member.id().as_str(), "aws");
    assert_eq!(member.spec().id.as_str(), "aws");
    assert!(member.capabilities().conditional_writes.is_confirmed());
}

#[test]
fn sustained_failures_take_a_member_degraded_then_offline() {
    // default thresholds: degrade at 10% error rate, offline at 50%, half-life 20
    // samples. Three faults out of ~21 is still under 10%: the state must not move
    // after a handful of failures.
    let member = support::member_store("aws", support::confirmed());
    for _ in 0..3 {
        member.note_failure(FailureKind::Transport);
    }
    assert_eq!(
        member.health(),
        MemberHealth::Healthy,
        "three failures on a fresh tracker are not enough to degrade"
    );

    // enough faults in a row cross the degraded threshold first, then offline
    let member = support::member_store("aws", support::confirmed());
    let mut seen_degraded = false;
    let mut went_offline = false;
    for _ in 0..60 {
        let health = member.note_failure(FailureKind::Timeout);
        if health == MemberHealth::Degraded {
            seen_degraded = true;
        }
        if health == MemberHealth::Offline {
            went_offline = true;
            break;
        }
    }
    assert!(seen_degraded, "a long fault run passes through degraded");
    assert!(went_offline, "a long fault run ends offline");
    assert!(!member.serves_reads(), "an offline member serves no reads");
    assert!(!member.may_take_new_pieces());
}

#[test]
fn one_success_is_not_a_recovery_and_a_long_series_brings_an_offline_member_back() {
    let member = support::member_store("aws", support::confirmed());
    for _ in 0..100 {
        if member.note_failure(FailureKind::Transport) == MemberHealth::Offline {
            break;
        }
    }
    assert_eq!(member.health(), MemberHealth::Offline);

    let first = member.observe(ok(5));
    assert_eq!(
        first,
        MemberHealth::Degraded,
        "one success after silence is a degraded member, not a healthy one"
    );
    let mut recovered_after = None;
    for attempt in 2..=200 {
        if member.observe(ok(5)) == MemberHealth::Healthy {
            recovered_after = Some(attempt);
            break;
        }
    }
    assert!(
        recovered_after.is_some_and(|attempt| attempt > 3),
        "recovery takes a sustained series of successes, not three of them"
    );
}

#[test]
fn not_found_is_not_a_fault() {
    let member = support::member_store("aws", support::confirmed());
    for _ in 0..100 {
        let health = member.observe(failed(ErrorKind::NotFound));
        assert_eq!(health, MemberHealth::Healthy);
    }
    let health = member.note_failure(FailureKind::NotFound);
    assert_eq!(health, MemberHealth::Healthy);
    assert!(!FailureKind::NotFound.counts_as_fault());
    assert!(FailureKind::Transport.counts_as_fault());
}

#[test]
fn a_slow_member_degrades_even_without_errors() {
    let member = support::member_store("aws", support::confirmed());
    let mut health = MemberHealth::Healthy;
    for _ in 0..40 {
        health = member.observe(ok(5_000));
        if health == MemberHealth::Degraded {
            break;
        }
    }
    assert_eq!(health, MemberHealth::Degraded);
}

#[test]
fn full_and_read_only_are_not_washed_away_by_successes_but_offline_is_stronger() {
    let member = support::member_store("aws", support::confirmed());
    member.set_health(MemberHealth::Full);
    for _ in 0..10 {
        assert_eq!(member.observe(ok(5)), MemberHealth::Full);
    }
    assert!(member.serves_reads(), "a full member still holds bytes");
    assert!(
        !member.may_take_new_pieces(),
        "a full member takes no new piece"
    );

    let member = support::member_store("aws", support::confirmed());
    member.set_health(MemberHealth::ReadOnly);
    for _ in 0..10 {
        assert_eq!(member.observe(ok(5)), MemberHealth::ReadOnly);
    }
    assert!(member.serves_reads());

    // silence is the only thing that replaces them: a long run of transport faults
    for _ in 0..100 {
        if member.note_failure(FailureKind::Transport) == MemberHealth::Offline {
            break;
        }
    }
    assert_eq!(member.health(), MemberHealth::Offline);
}

#[test]
fn a_seeded_degraded_member_waits_for_recovery_successes() {
    let member = support::member_store("aws", support::confirmed());
    member.set_health(MemberHealth::Degraded);
    assert_eq!(
        member.observe(ok(5)),
        MemberHealth::Degraded,
        "a seeded member has no tracker history, so one success is not recovery"
    );
    assert_eq!(member.observe(ok(5)), MemberHealth::Degraded);
    assert_eq!(member.observe(ok(5)), MemberHealth::Healthy);
}

#[test]
fn failure_kinds_map_storage_errors_conservatively() {
    let unavailable = StorageError::Unavailable {
        member: "aws".into(),
        reason: "connect timeout".into(),
    };
    assert_eq!(
        FailureKind::from_storage(&unavailable),
        Some(FailureKind::Transport)
    );

    let slow = StorageError::provider(Some("SlowDown".into()), "slow down");
    assert_eq!(
        FailureKind::from_storage(&slow),
        Some(FailureKind::Throttled)
    );

    let server = StorageError::provider(Some("503".into()), "service unavailable");
    assert_eq!(
        FailureKind::from_storage(&server),
        Some(FailureKind::Server)
    );

    // answers from a member that is up never move health
    for quiet in [
        StorageError::NotFound {
            key: match s3drive_core::ObjectKey::new("k") {
                Ok(key) => key,
                Err(_) => panic!("test key must be valid"),
            },
        },
        StorageError::PreconditionFailed,
        StorageError::ChecksumMismatch {
            expected: "a".into(),
            actual: "b".into(),
        },
        StorageError::InvalidRequest("bad".into()),
        StorageError::Cancelled,
        StorageError::InsufficientCapacity {
            member: "aws".into(),
            needed: 10,
            free: 1,
        },
        StorageError::provider(Some("InvalidPart".into()), "bad part"),
    ] {
        assert_eq!(FailureKind::from_storage(&quiet), None, "{quiet}");
    }

    assert_eq!(FailureKind::Transport.to_error_kind(), ErrorKind::Transport);
    assert_eq!(FailureKind::Throttled.as_str(), "throttled");
    assert_eq!(FailureKind::NotFound.as_str(), "not_found");
}

#[test]
fn the_lifecycle_chain_runs_and_back_steps_are_allowed() {
    let member = support::member_store("aws", support::confirmed());
    assert_eq!(
        member.advance_lifecycle(MemberLifecycle::Draining),
        Ok(MemberLifecycle::Draining)
    );
    assert!(!member.may_take_new_pieces(), "draining takes no new piece");
    assert!(member.serves_reads(), "draining still holds bytes");

    assert_eq!(
        member.advance_lifecycle(MemberLifecycle::Migrating),
        Ok(MemberLifecycle::Migrating)
    );
    assert_eq!(
        member.advance_lifecycle(MemberLifecycle::Verifying),
        Ok(MemberLifecycle::Verifying)
    );
    assert_eq!(
        member.advance_lifecycle(MemberLifecycle::Detached),
        Ok(MemberLifecycle::Detached)
    );
    assert!(!member.serves_reads(), "detached serves nothing");
    assert!(!member.may_take_new_pieces());

    // back steps from the table, and re-applying the current state is a no-op
    let member = support::member_store("aws", support::confirmed());
    assert_eq!(
        member.advance_lifecycle(MemberLifecycle::Draining),
        Ok(MemberLifecycle::Draining)
    );
    assert_eq!(
        member.advance_lifecycle(MemberLifecycle::Attached),
        Ok(MemberLifecycle::Attached)
    );
    assert_eq!(
        member.advance_lifecycle(MemberLifecycle::Attached),
        Ok(MemberLifecycle::Attached)
    );
    for step in [
        MemberLifecycle::Draining,
        MemberLifecycle::Migrating,
        MemberLifecycle::Verifying,
    ] {
        assert_eq!(member.advance_lifecycle(step), Ok(step));
    }
    assert_eq!(
        member.advance_lifecycle(MemberLifecycle::Migrating),
        Ok(MemberLifecycle::Migrating),
        "verifying may step back to migrating"
    );
}

#[test]
fn illegal_lifecycle_jumps_are_refused_with_both_ends_named_and_change_nothing() {
    use MemberLifecycle::{Attached, Detached, Draining, Migrating, Verifying};

    let illegal = [
        (Attached, Verifying),
        (Attached, Migrating),
        (Attached, Detached),
        (Draining, Verifying),
        (Draining, Detached),
        (Migrating, Attached),
        (Migrating, Draining),
        (Migrating, Detached),
        (Verifying, Attached),
        (Verifying, Draining),
    ];
    for (from, to) in illegal {
        let member = support::member_store("aws", support::confirmed());
        // walk to `from` through the legal chain
        let path: &[MemberLifecycle] = match from {
            Attached => &[],
            Draining => &[Draining],
            Migrating => &[Draining, Migrating],
            Verifying => &[Draining, Migrating, Verifying],
            Detached => &[Draining, Migrating, Verifying, Detached],
        };
        for step in path {
            assert_eq!(member.advance_lifecycle(*step), Ok(*step));
        }
        let error = match member.advance_lifecycle(to) {
            Ok(state) => panic!("an illegal transition must be refused, got {state}"),
            Err(error) => error,
        };
        assert_eq!((error.from, error.to), (from, to));
        assert_eq!(
            member.lifecycle(),
            from,
            "a refused transition leaves the lifecycle where it was"
        );
    }

    // detached is terminal, including every attempt to leave it
    for next in [Attached, Draining, Migrating, Verifying] {
        let member = support::member_store("aws", support::confirmed());
        for step in [Draining, Migrating, Verifying, Detached] {
            assert_eq!(member.advance_lifecycle(step), Ok(step));
        }
        let error = match member.advance_lifecycle(next) {
            Ok(state) => panic!("detached is terminal, got {state}"),
            Err(error) => error,
        };
        assert_eq!((error.from, error.to), (Detached, next));
        assert_eq!(member.lifecycle(), Detached);
    }
}

#[test]
fn a_member_without_a_confirmed_spec_is_not_write_eligible() {
    // the adapter is confirmed, but the spec never confirmed conditional writes:
    // capabilities synthesis must not count it as a place a guarded write can land
    let store = support::store(support::confirmed());
    let member = MemberStore::new(support::unconfirmed_spec("plain"), store);
    let facts = [s3drive_fleet::MemberFacts::of(&member)];
    let caps = s3drive_fleet::synthesise(&facts);
    assert_eq!(
        caps.conditional_writes,
        s3drive_storage::ConditionalWriteSupport::Unknown,
        "no write-eligible member can promise a condition"
    );
}
