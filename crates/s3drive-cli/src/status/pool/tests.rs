//! The pool block, against a catalog the catalog crate itself wrote.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use super::fixtures::{self, Fixture, GIB, NOW};
use super::*;
use s3drive_catalog::federation::model::{JournalState, LocationState};

/// The document as the pool crate parses it.
fn pool_config(text: &str) -> PoolConfig {
    s3drive_config::Config::from_toml_str(text)
        .unwrap()
        .pool
        .unwrap()
}

#[test]
fn a_healthy_pool_reports_every_figure_with_its_source() {
    let fixture = Fixture::new("healthy");
    fixture.seed(&fixtures::healthy("prod"));
    let pool = pool_config(&fixtures::document());
    let facts = facts::read(&pool, &fixture.data_dir(), NOW);
    assert!(facts.measured, "{:?}", facts.problem);

    let block = block(&pool, &facts, NOW);
    assert_eq!(block.state, "healthy", "{:?}", block.reasons);
    assert!(block.reasons.is_empty());
    assert_eq!(block.name, "prod");
    assert_eq!(block.drive_letter, "S:");
    assert_eq!(block.mode, "quota");
    assert_eq!(block.control_member, "aws");
    assert_eq!(block.catalog.seq, Some(7));
    assert_eq!(block.catalog.live_objects, Some(2));

    // the total is the mode's claim, and the figure says so
    let total = block.capacity.total.as_ref().unwrap();
    assert_eq!(total.bytes, 200 * GIB);
    assert!(total.source.contains("quota mode"), "{}", total.source);
    assert_eq!(block.capacity.source, "configured");
    assert!(
        block.capacity.source_age_ms.is_none(),
        "a configured limit has no age"
    );

    // the used side is our ledger, because nobody reported a figure
    let used = block.capacity.used.as_ref().unwrap();
    assert_eq!(used.bytes, 6 << 20, "3 MiB on each member");
    assert!(used.source.contains("our ledger"), "{}", used.source);
    assert!(block.capacity.provider.is_none());

    // free is the admission budget, and the line says how it was computed
    let free = block.capacity.free.as_ref().unwrap();
    assert_eq!(free.bytes, 200 * GIB - (6 << 20));
    assert!(free.source.contains("total - max("), "{}", free.source);

    // reservations are a sum over the ledger, not a guess
    assert_eq!(block.capacity.reserved.as_ref().unwrap().bytes, 0);

    assert_eq!(block.members.len(), 2);
    let aws = &block.members[0];
    assert_eq!(aws.id, "aws");
    assert_eq!(aws.health.as_deref(), Some("healthy"));
    assert_eq!(aws.lifecycle.as_deref(), Some("attached"));
    assert_eq!(aws.limit, Some(100 * GIB));
    assert_eq!(aws.used.as_ref().unwrap().bytes, 3 << 20);
    assert_eq!(aws.used.as_ref().unwrap().source, "indexed");
    assert!(aws.write_eligible);
    assert_eq!(aws.conditional_writes, "confirmed");

    assert_eq!(block.journal.open, 0);
    assert_eq!(block.journal.rows, 1);
    assert_eq!(block.journal.seq, 7);
    assert_eq!(block.replication.objects, 0);
    assert!(block.replication.members_missing.is_empty());

    // and the screen says it in words
    let text = render(&block);
    assert!(
        text.contains("pool:     prod (2 members, S:, quota mode"),
        "{text}"
    );
    assert!(text.contains("state:     healthy"), "{text}");
    assert!(text.contains("every object holds the copies"), "{text}");
    assert!(
        text.contains("a claim in the document, so it has no age"),
        "{text}"
    );
}

/// A machine that has never mounted the pool: no catalog, so no figure -- and a
/// zero would read as "measured and empty".
#[test]
fn a_pool_with_no_catalog_says_what_it_did_not_measure() {
    let fixture = Fixture::new("absent");
    let pool = pool_config(&fixtures::document());
    let facts = facts::read(&pool, &fixture.data_dir(), NOW);
    assert!(!facts.present);

    let block = block(&pool, &facts, NOW);
    assert_eq!(block.state, "not measured");
    assert!(!block.catalog.present);
    assert!(block.catalog.problem.is_none());
    // the claim in the document is still printed, and the used side is not
    assert_eq!(block.capacity.total.as_ref().unwrap().bytes, 200 * GIB);
    assert!(block.capacity.used.is_none());
    assert!(block.capacity.free.is_none());
    assert!(block.journal.rows == 0);
    assert_eq!(block.replication.objects, 0);

    let text = render(&block);
    assert!(text.contains("not created yet"), "{text}");
    assert!(text.contains("used not measured"), "{text}");
    assert!(text.contains("copies:    not measured"), "{text}");
}

/// A catalog that belongs to another pool is refused by name, not read as if it
/// were ours.
#[test]
fn a_catalog_of_another_pool_is_a_finding_not_a_guess() {
    let fixture = Fixture::new("other-pool");
    // a file where `prod`'s catalog would be, written by a `staging` pool
    fixture.seed_as("prod", &fixtures::healthy("staging"));
    let pool = pool_config(&fixtures::document());
    let facts = facts::read(&pool, &fixture.data_dir(), NOW);
    assert!(facts.present);
    assert!(!facts.measured);
    let problem = facts.problem.clone().unwrap();
    assert!(problem.contains("staging"), "{problem}");
    assert!(problem.contains("prod"), "{problem}");

    let block = block(&pool, &facts, NOW);
    assert_eq!(block.state, "not measured");
    assert!(render(&block).contains("unreadable"), "{}", render(&block));
}

/// Under-replication is the replication crate's verdict, so the screen and
/// `pool repair` cannot disagree: a lost copy is a shortfall, an offline one is
/// not.
#[test]
fn a_lost_copy_makes_the_pool_degraded_and_names_the_member() {
    let mut doc = fixtures::healthy("prod");
    // the copy on r2 answered 404, so it is lost; the aws copy is still there
    doc.objects[1].locations = vec![
        fixtures::location("two.bin", "aws", 2 << 20, LocationState::Present),
        fixtures::location("two.bin", "r2", 2 << 20, LocationState::Missing),
    ];
    let fixture = Fixture::new("short");
    fixture.seed(&doc);
    let pool = pool_config(&fixtures::document());
    let facts = facts::read(&pool, &fixture.data_dir(), NOW);
    let block = block(&pool, &facts, NOW);

    assert_eq!(block.state, "degraded");
    assert!(
        block
            .reasons
            .iter()
            .any(|why| why.contains("below the copy")),
        "{:?}",
        block.reasons
    );
    assert_eq!(block.replication.objects, 1);
    assert_eq!(block.replication.bytes, 2 << 20);
    assert_eq!(block.replication.members_missing.len(), 1);
    assert_eq!(block.replication.members_missing[0].member, "r2");
    assert_eq!(block.replication.members_missing[0].bytes, 2 << 20);
}

/// An intent older than the grace window is a state the pool reports, not a
/// failure: the mount's recovery pass settles it.
#[test]
fn a_stale_intent_shows_up_as_a_reason_and_a_count() {
    let mut doc = fixtures::healthy("prod");
    doc.journal
        .push(fixtures::intent(8, JournalState::Pending, NOW - 3_600_000));
    doc.journal[0].state = JournalState::Committed;
    let fixture = Fixture::new("stale");
    fixture.seed(&doc);
    let pool = pool_config(&fixtures::document());
    let facts = facts::read(&pool, &fixture.data_dir(), NOW);
    let block = block(&pool, &facts, NOW);

    assert_eq!(facts.stale_intents.len(), 1);
    assert_eq!(block.journal.stale, 1);
    assert_eq!(block.journal.oldest_open_age_ms, Some(3_600_000));
    assert_eq!(block.state, "degraded");
    assert!(
        block.reasons.iter().any(|why| why.contains("journal")),
        "{:?}",
        block.reasons
    );
    // no object key ever reaches the screen
    let text = render(&block);
    assert!(!text.contains("payroll"), "{text}");
}

/// A provider figure is a report with an age, and the pool may not present it as
/// a measurement taken now.
#[test]
fn a_provider_figure_carries_its_age_and_never_replaces_the_ledger() {
    let fixture = Fixture::new("reported");
    fixture.seed(&fixtures::healthy("prod"));
    // the ledger and the provider disagree: the larger of the two is the used
    // side, and `provider_reported` is the mode's source only in provider mode
    {
        let conn = fixture.open("prod");
        conn.execute(
            "UPDATE capacity SET reported_used = 5, reported_at_ms = ?1, \
             reported_source = 'cloudwatch' WHERE member_id = 'aws'",
            [i64::try_from(NOW - 7_200_000).unwrap()],
        )
        .unwrap();
    }
    let pool = pool_config(&fixtures::document());
    let facts = facts::read(&pool, &fixture.data_dir(), NOW);
    let block = block(&pool, &facts, NOW);

    let aws = &block.members[0];
    let provider = aws.provider.as_ref().unwrap();
    assert_eq!(provider.value, 5);
    assert_eq!(provider.source, "cloudwatch");
    assert_eq!(provider.age_ms, Some(7_200_000));
    // a provider figure is a report, never a replacement: our ledger still says
    // 3 MiB, and the used side is the larger of the two
    assert_eq!(aws.indexed_used, Some(3 << 20));
    assert_eq!(aws.used.as_ref().unwrap().bytes, 3 << 20);
    assert_eq!(aws.used.as_ref().unwrap().source, "indexed");
    // one member reported, so there is no pool-wide provider figure
    assert!(block.capacity.provider.is_none());
    assert!(
        render(&block).contains("2h 0m old"),
        "the age is on the screen: {}",
        render(&block)
    );
}
