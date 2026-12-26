//! Concurrency smoke: observers read and feed health while reloads swap the member
//! set; nobody sees a half-swapped snapshot, every effective swap bumps the epoch by
//! exactly one, and the control adapter stays pinned.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::time::Duration;

use s3drive_fleet::{
    FailureKind, Fleet, FleetDocument, HealthOutcome, MemberHealth, MemberLifecycle,
};
use s3drive_pool::{MemberId, MemberSet, MemberSpec, MetadataPolicy, Pool, PoolId};

mod support;

fn id(raw: &str) -> MemberId {
    support::id(raw)
}

fn pool(members: Vec<MemberSpec>) -> Pool {
    let set = match MemberSet::new(members) {
        Ok(set) => set,
        Err(error) => panic!("test member set is invalid: {error}"),
    };
    let pool_id = match PoolId::new("production") {
        Ok(id) => id,
        Err(error) => panic!("test pool id is invalid: {error}"),
    };
    match Pool::new(pool_id, set, MetadataPolicy::new(id("aws"))) {
        Ok(pool) => pool,
        Err(error) => panic!("test pool is invalid: {error}"),
    }
}

fn document(pool: &Pool) -> FleetDocument {
    let members = pool
        .members
        .iter()
        .map(|spec| (spec.clone(), support::store(support::confirmed())))
        .collect();
    FleetDocument::new(pool.clone(), members)
}

fn build(pool: Pool) -> Fleet {
    let control = pool.metadata.control_member.clone();
    let builder = pool
        .members
        .iter()
        .fold(Fleet::builder(pool.clone(), control), |builder, spec| {
            builder.member(spec.clone(), support::store(support::confirmed()))
        });
    match builder.build() {
        Ok(fleet) => fleet,
        Err(error) => panic!("the test fleet must build: {error}"),
    }
}

#[test]
fn observers_and_reloads_race_without_seeing_a_broken_snapshot() {
    let two = pool(vec![support::spec("aws"), support::spec("r2")]);
    let three = pool(vec![
        support::spec("aws"),
        support::spec("r2"),
        support::spec("r3"),
    ]);
    let fleet = Arc::new(build(two));
    let control_store = match fleet.control_store() {
        Some(store) => store,
        None => panic!("the control adapter must be pinned"),
    };
    let doc_two = Arc::new(document(&pool(vec![
        support::spec("aws"),
        support::spec("r2"),
    ])));
    let doc_three = Arc::new(document(&three));

    let barrier = Arc::new(Barrier::new(7));
    let applied = Arc::new(AtomicUsize::new(0));
    let done = Arc::new(AtomicBool::new(false));

    std::thread::scope(|scope| {
        // four observers keep feeding health and reading snapshots
        for worker in 0..4 {
            let fleet = Arc::clone(&fleet);
            let barrier = Arc::clone(&barrier);
            let done = Arc::clone(&done);
            let expected_control = Arc::clone(&control_store);
            scope.spawn(move || {
                barrier.wait();
                let mut rounds = 0usize;
                while !done.load(Ordering::Relaxed) || rounds < 200 {
                    let members = fleet.members();
                    assert!(
                        members.len() == 2 || members.len() == 3,
                        "a snapshot always holds a whole member set"
                    );
                    let aws = match fleet.member(&id("aws")) {
                        Some(member) => member,
                        None => panic!("aws is never removed"),
                    };
                    if worker % 2 == 0 {
                        aws.observe(HealthOutcome::Ok {
                            latency: Duration::from_millis(3),
                        });
                    } else {
                        aws.note_failure(FailureKind::Transport);
                    }
                    // degrade and recover r2's lifecycle through legal transitions
                    if let Some(r2) = fleet.member(&id("r2")) {
                        let current = r2.lifecycle();
                        let next = match current {
                            MemberLifecycle::Attached => MemberLifecycle::Draining,
                            MemberLifecycle::Draining => MemberLifecycle::Attached,
                            _ => MemberLifecycle::Attached,
                        };
                        assert!(r2.advance_lifecycle(next).is_ok());
                    }
                    let _caps = fleet.capabilities();
                    let _epoch = fleet.membership_epoch();
                    let store = match fleet.control_store() {
                        Some(store) => store,
                        None => panic!("the control member is never detached here"),
                    };
                    assert!(Arc::ptr_eq(&store, &expected_control));
                    rounds += 1;
                }
            });
        }

        // two reloaders alternate between the two documents
        for reloader in 0..2 {
            let fleet = Arc::clone(&fleet);
            let barrier = Arc::clone(&barrier);
            let doc_two = Arc::clone(&doc_two);
            let doc_three = Arc::clone(&doc_three);
            let applied = Arc::clone(&applied);
            scope.spawn(move || {
                barrier.wait();
                for round in 0..80 {
                    let doc = if (round + reloader) % 2 == 0 {
                        &doc_three
                    } else {
                        &doc_two
                    };
                    match fleet.apply_reload(doc, round as u64) {
                        Ok(report) => {
                            if report.applied {
                                assert_eq!(report.epoch, report.previous_epoch + 1);
                                applied.fetch_add(1, Ordering::SeqCst);
                            } else {
                                assert_eq!(report.epoch, report.previous_epoch);
                            }
                        }
                        Err(error) => panic!("test reloads must apply: {error}"),
                    }
                }
            });
        }

        // one observer watches the control pointer the entire time
        let fleet = Arc::clone(&fleet);
        let barrier = Arc::clone(&barrier);
        let done_watch = Arc::clone(&done);
        let watched_control = Arc::clone(&control_store);
        scope.spawn(move || {
            barrier.wait();
            while !done_watch.load(Ordering::Relaxed) {
                let store = match fleet.control_store() {
                    Some(store) => store,
                    None => panic!("the control adapter is never unpinned"),
                };
                assert!(Arc::ptr_eq(&store, &watched_control));
                std::thread::yield_now();
            }
        });

        // let the reloaders finish, then release the observers
        // (scope joins everything at the end; the observers use a bounded loop once done)
        std::thread::sleep(Duration::from_millis(20));
        done.store(true, Ordering::Relaxed);
    });

    // every effective swap bumped by one, so the final epoch equals the applied count
    let applied_count = applied.load(Ordering::SeqCst);
    assert!(applied_count > 0, "the reloaders applied something");
    assert_eq!(fleet.membership_epoch() as usize, applied_count);
    assert!(
        fleet.members().len() == 2 || fleet.members().len() == 3,
        "the final snapshot is a whole member set"
    );
    assert!(Arc::ptr_eq(
        &match fleet.control_store() {
            Some(store) => store,
            None => panic!("the control adapter must still be pinned"),
        },
        &control_store
    ));
    // health of the control member is a valid state, not a torn read
    let aws = match fleet.member(&id("aws")) {
        Some(member) => member,
        None => panic!("aws must be in the fleet"),
    };
    assert!(matches!(
        aws.health(),
        MemberHealth::Healthy | MemberHealth::Degraded | MemberHealth::Offline
    ));
}

#[test]
fn many_threads_hammering_one_member_keep_health_and_lifecycle_consistent() {
    let fleet = build(pool(vec![support::spec("aws"), support::spec("r2")]));
    let member = match fleet.member(&id("r2")) {
        Some(member) => member,
        None => panic!("r2 must be a member"),
    };
    let barrier = Arc::new(Barrier::new(8));
    std::thread::scope(|scope| {
        for worker in 0..8 {
            let member = Arc::clone(&member);
            let barrier = Arc::clone(&barrier);
            scope.spawn(move || {
                barrier.wait();
                for round in 0..500 {
                    match (worker + round) % 3 {
                        0 => {
                            let _ = member.observe(HealthOutcome::Ok {
                                latency: Duration::from_millis(2),
                            });
                        }
                        1 => {
                            let _ = member.note_failure(FailureKind::Timeout);
                        }
                        _ => {
                            let current = member.lifecycle();
                            let next = match current {
                                MemberLifecycle::Attached => MemberLifecycle::Draining,
                                MemberLifecycle::Draining => MemberLifecycle::Attached,
                                _ => MemberLifecycle::Attached,
                            };
                            let _ = member.advance_lifecycle(next);
                        }
                    }
                    // one snapshot is internally consistent: the axes are independent
                    // and readable follows the documented rule
                    let runtime = member.runtime();
                    let readable = runtime.health != MemberHealth::Offline
                        && runtime.lifecycle != MemberLifecycle::Detached;
                    assert_eq!(runtime.serves_reads(), readable);
                    let takes_pieces = matches!(
                        runtime.health,
                        MemberHealth::Healthy | MemberHealth::Degraded
                    ) && runtime.lifecycle == MemberLifecycle::Attached;
                    assert_eq!(runtime.may_take_new_objects(), takes_pieces);
                }
            });
        }
    });
    // the last transition left the member attached or draining; never detached
    assert_ne!(
        fleet.member(&id("r2")).map(|m| m.lifecycle()),
        Some(MemberLifecycle::Detached)
    );
}
