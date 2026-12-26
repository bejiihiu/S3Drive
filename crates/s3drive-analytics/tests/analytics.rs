//! The report, against a real pool catalog on a real sqlite file.
//!
//! The fixture writes the catalog through the catalog crate's own public openers
//! (`PoolCatalog::open`, `commit_put`, `begin_intent`, `multipart_begin`) wherever
//! one exists, so the schema stays in one place. The two things it writes by hand are
//! the ones the catalog has no writer for yet: the `members` row (the store's job at
//! mount) and the `counters_daily` traffic columns (the store's job on every call).
//!
//! What every test pins is a *statement*, not a shape: the physical figure is the
//! sum of the copies, the reported figure exists only when every member stated one,
//! a missing price is not zero, and a sum cannot wrap.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use rusqlite::Connection;
use s3drive_analytics::{
    AnalyticsError, CostModel, DailyRow, Day, Figure, FigureSource, Money, PoolAnalytics, Traffic,
    ViewRequest, prune, rollup, view,
};
use s3drive_catalog::federation::PoolCatalog;
use s3drive_catalog::federation::db::PoolMeta;
use s3drive_catalog::federation::journal::{IntentOutcome, NewIntent, begin_intent, finish_intent};
use s3drive_catalog::federation::model::{JournalOp, LocationRole, LocationState, ObjectOrigin};
use s3drive_catalog::federation::multipart::{MultipartBegin, encode_upload_id, multipart_begin};
use s3drive_catalog::federation::objects::{CommittedLocation, CommittedPut, commit_put};
use s3drive_pool::{Cost, Currency};
use s3drive_testkit::TestDir;

/// 2026-12-25T00:00:00Z, the day every test reports on.
const TODAY_MS: u64 = 1_798_156_800_000;
/// One GiB, because every figure in these tests is a multiple of it.
const GIB: u64 = 1 << 30;

/// A pool catalog on a temp file, plus the connection a report reads.
///
/// The connection is a second handle on the same file, which is exactly what a
/// `pool analytics` run does while a mount owns the catalog: WAL is what makes that
/// safe, and the fixture would fail loudly here if it were not.
struct Pool {
    conn: Connection,
    // last field: the temp dir must outlive the connection, and struct fields drop
    // in declaration order. Nothing reads it; it is the guard.
    #[allow(dead_code)]
    dir: TestDir,
}

impl Pool {
    fn new() -> Self {
        let dir = TestDir::new("analytics");
        let path = dir.path().join("catalog.db");
        {
            let catalog = PoolCatalog::open(&path, PoolMeta::new("test"), TODAY_MS).unwrap();
            assert_eq!(catalog.schema_version(), 3);
        }
        let conn = Connection::open(&path).unwrap();
        Self { conn, dir }
    }

    /// The row a store writes for a member when the pool loads.
    fn member(&self, id: &str, capacity_limit: Option<u64>) {
        self.conn
            .execute(
                "INSERT INTO members (id, provider, endpoint, region, bucket, prefix, mode,
                     weight, capacity_limit, failure_domain, health, lifecycle, health_at_ms,
                     added_at_ms, detached_at_ms)
                 VALUES (?1, 's3', 'https://s3.example', 'auto', ?1, '', 'managed', 1, ?2,
                     'provider:aws', 'healthy', 'attached', NULL, ?3, NULL)",
                rusqlite::params![id, capacity_limit.map(slot), slot(TODAY_MS)],
            )
            .unwrap();
    }

    /// The ledger row for a member, with an optional provider figure.
    ///
    /// An upsert: a committed put already created the row (the ledger is derived
    /// there), and this only adds the provider's own number.
    fn capacity(&self, id: &str, reported: Option<(u64, u64)>, reserve_floor: u64) {
        self.conn
            .execute(
                "INSERT INTO capacity (member_id, reported_used, reported_at_ms, reported_source,
                     indexed_used, reserve_floor)
                 VALUES (?1, ?2, ?3, 'cloudwatch', 0, ?4)
                 ON CONFLICT(member_id) DO UPDATE SET
                     reported_used = excluded.reported_used,
                     reported_at_ms = excluded.reported_at_ms,
                     reported_source = excluded.reported_source,
                     reserve_floor = excluded.reserve_floor",
                rusqlite::params![
                    id,
                    reported.map(|(value, _)| slot(value)),
                    reported.map(|(_, at_ms)| slot(at_ms)),
                    slot(reserve_floor)
                ],
            )
            .unwrap();
    }

    fn health(&self, id: &str, health: &str) {
        self.conn
            .execute(
                "UPDATE members SET health = ?2 WHERE id = ?1",
                rusqlite::params![id, health],
            )
            .unwrap();
    }

    /// Commit a live object with one copy per member. `None` for a copy's member size
    /// means the member never reported one, which is the fallback the catalog handles.
    fn put(&mut self, key: &str, size: u64, copies: &[(&str, Option<u64>)]) {
        let mut put = CommittedPut::new(key, size, ObjectOrigin::Created, TODAY_MS);
        put.locations = copies
            .iter()
            .map(|(member, member_size)| {
                let mut location = CommittedLocation::new(
                    *member,
                    format!("phys/{key}/{member}"),
                    LocationRole::Primary,
                );
                location.member_size = *member_size;
                location.state = LocationState::Present;
                location
            })
            .collect();
        let mut tx = self.conn.transaction().unwrap();
        commit_put(&mut tx, put).unwrap();
        tx.commit().unwrap();
    }

    /// One day of traffic, the way the store writes it.
    fn counters(&self, day: Day, member: &str, traffic: Traffic) {
        self.conn
            .execute(
                "INSERT INTO counters_daily (day, member_id, puts, gets, deletes, bytes_written,
                     bytes_read)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT(day, member_id) DO UPDATE SET
                     puts = excluded.puts, gets = excluded.gets, deletes = excluded.deletes,
                     bytes_written = excluded.bytes_written, bytes_read = excluded.bytes_read",
                rusqlite::params![
                    day.to_string(),
                    member,
                    slot(traffic.puts),
                    slot(traffic.gets),
                    slot(traffic.deletes),
                    slot(traffic.bytes_written),
                    slot(traffic.bytes_read)
                ],
            )
            .unwrap();
    }

    /// An unfinished multipart upload on a member.
    fn upload(&mut self, object: &str, member: &str, bytes: u64) {
        let key = encode_upload_id(member, "raw-upload").unwrap();
        let tx = self.conn.transaction().unwrap();
        multipart_begin(
            &tx,
            MultipartBegin::new(&key, object, member, &format!("phys/{object}"), bytes),
            TODAY_MS,
        )
        .unwrap();
        tx.commit().unwrap();
    }

    /// One journal intent for a move, optionally finished.
    fn move_intent(&mut self, key: &str, finish: Option<IntentOutcome>) {
        let intent = NewIntent::new(JournalOp::Move, key)
            .source("a")
            .source_physical(format!("phys/{key}/a"))
            .destination("b")
            .destination_physical(format!("phys/{key}/b"));
        let tx = self.conn.transaction().unwrap();
        let seq = begin_intent(&tx, intent, TODAY_MS).unwrap();
        match finish {
            // the journal's transition table has no pending -> committed edge: a
            // commit is what happens after the bytes landed
            Some(IntentOutcome::Committed) => {
                finish_intent(&tx, seq, IntentOutcome::Applied, TODAY_MS).unwrap();
                finish_intent(&tx, seq, IntentOutcome::Committed, TODAY_MS).unwrap();
            }
            Some(outcome) => finish_intent(&tx, seq, outcome, TODAY_MS).unwrap(),
            None => {}
        }
        tx.commit().unwrap();
    }

    fn day(&self, raw: &str) -> Day {
        Day::parse(raw).unwrap()
    }
}

fn today() -> Day {
    Day::from_unix_ms(TODAY_MS).unwrap()
}

fn usd(storage: u64, class_a: u64, class_b: u64, egress: u64) -> Cost {
    Cost {
        storage_per_gib_month_micros: storage,
        class_a_per_1k_micros: class_a,
        class_b_per_1k_micros: class_b,
        egress_per_gib_micros: egress,
        currency: Currency::new("USD").unwrap(),
    }
}

fn member_id(raw: &str) -> s3drive_pool::MemberId {
    s3drive_pool::MemberId::new(raw).unwrap()
}

/// A `u64` the fixture hands to sqlite, which speaks signed integers.
fn slot(value: u64) -> i64 {
    i64::try_from(value).unwrap()
}

fn no_cache(days: u32, costs: &CostModel) -> PoolAnalytics {
    view(&Pool::new().conn, ViewRequest::new(days, TODAY_MS, costs)).unwrap()
}

// ---------------------------------------------------------------------------
// empty
// ---------------------------------------------------------------------------

#[test]
fn an_empty_catalog_reports_zeros_and_admits_it_knows_nothing() {
    let pool = Pool::new();
    let row = rollup(&pool.conn, today(), &CostModel::new(), TODAY_MS).unwrap();
    assert_eq!(row.objects, 0);
    assert_eq!(row.logical_bytes.value, 0);
    assert_eq!(row.logical_bytes.source, FigureSource::Catalog);
    assert_eq!(row.physical_bytes.value, 0);
    assert_eq!(row.physical_bytes.source, FigureSource::Indexed);
    assert_eq!(row.traffic, Traffic::ZERO);
    assert_eq!(row.cost, None, "no prices, no number");
    assert!(row.members.is_empty());

    let report = no_cache(7, &CostModel::new());
    assert_eq!(report.members, 0);
    assert_eq!(report.objects, 0);
    assert_eq!(report.configured, None, "nothing states a limit");
    assert_eq!(report.available, None, "so nothing states free space");
    assert_eq!(report.physical_reported, None);
    assert_eq!(report.cached_locally, None);
    assert_eq!(report.degraded_members, 0);
    assert_eq!(report.pending_uploads, 0);
    assert_eq!(report.pending_migrations, 0);
    assert!(
        report.days.is_empty(),
        "a day nobody recorded is a gap, not a zero row"
    );
}

#[test]
fn a_day_with_no_rows_is_a_row_of_zeroes_not_an_error() {
    let pool = Pool::new();
    pool.member("a", Some(10 * GIB));
    let row = rollup(
        &pool.conn,
        pool.day("2026-01-01"),
        &CostModel::new(),
        TODAY_MS,
    )
    .unwrap();
    assert_eq!(row.day, pool.day("2026-01-01"));
    assert_eq!(row.objects, 0);
    assert_eq!(row.traffic, Traffic::ZERO);
    assert_eq!(
        row.members.len(),
        1,
        "the member is known, it just has nothing"
    );
    assert_eq!(row.members[0].physical_bytes.value, 0);
}

// ---------------------------------------------------------------------------
// logical vs physical
// ---------------------------------------------------------------------------

#[test]
fn replication_multiplies_physical_bytes_and_not_logical_ones() {
    let mut pool = Pool::new();
    pool.member("a", Some(100 * GIB));
    pool.member("b", Some(100 * GIB));
    // one 10 GiB file, two copies: the point of the whole distinction
    pool.put(
        "projects/reel.mov",
        10 * GIB,
        &[("a", Some(10 * GIB)), ("b", Some(10 * GIB))],
    );

    let row = rollup(&pool.conn, today(), &CostModel::new(), TODAY_MS).unwrap();
    assert_eq!(row.objects, 1);
    assert_eq!(row.logical_bytes.value, 10 * GIB, "what the user sees");
    assert_eq!(row.physical_bytes.value, 20 * GIB, "what the pool stores");
    assert_eq!(row.logical_bytes.source, FigureSource::Catalog);
    assert_eq!(row.physical_bytes.source, FigureSource::Indexed);
    assert_ne!(
        row.logical_bytes.source, row.physical_bytes.source,
        "the two figures are labelled differently because they answer different questions"
    );

    let by_member: Vec<(String, u64)> = row
        .members
        .iter()
        .map(|member| (member.member.clone(), member.physical_bytes.value))
        .collect();
    assert_eq!(
        by_member,
        vec![("a".to_owned(), 10 * GIB), ("b".to_owned(), 10 * GIB)]
    );

    let report = view(&pool.conn, ViewRequest::new(1, TODAY_MS, &CostModel::new())).unwrap();
    assert_eq!(report.logical.value, 10 * GIB);
    assert_eq!(report.physical_indexed.value, 20 * GIB);
    assert_eq!(report.objects, 1);
}

#[test]
fn a_copy_the_member_never_measured_falls_back_to_the_object_size() {
    let mut pool = Pool::new();
    pool.member("a", None);
    pool.put("notes.txt", 5 * GIB, &[("a", None)]);

    let row = rollup(&pool.conn, today(), &CostModel::new(), TODAY_MS).unwrap();
    assert_eq!(
        row.physical_bytes.value,
        5 * GIB,
        "no member size means the catalog's own accounted_size fallback"
    );
}

// ---------------------------------------------------------------------------
// traffic and the stored sample
// ---------------------------------------------------------------------------

#[test]
fn a_day_of_traffic_rolls_up_per_member_and_in_total() {
    let pool = Pool::new();
    pool.member("a", None);
    pool.member("b", None);
    pool.counters(
        today(),
        "a",
        Traffic {
            puts: 3,
            gets: 7,
            deletes: 1,
            bytes_written: 1_000,
            bytes_read: 2_000,
        },
    );
    pool.counters(
        today(),
        "b",
        Traffic {
            puts: 5,
            gets: 11,
            deletes: 2,
            bytes_written: 3_000,
            bytes_read: 4_000,
        },
    );

    let row = rollup(&pool.conn, today(), &CostModel::new(), TODAY_MS).unwrap();
    assert_eq!(row.traffic.puts, 8);
    assert_eq!(row.traffic.gets, 18);
    assert_eq!(row.traffic.deletes, 3);
    assert_eq!(row.traffic.bytes_written, 4_000);
    assert_eq!(row.traffic.bytes_read, 6_000);
    assert_eq!(
        row.members
            .iter()
            .map(|member| (member.member.as_str(), member.traffic.puts))
            .collect::<Vec<_>>(),
        vec![("a", 3), ("b", 5)],
        "the per-member numbers are kept, not just the total"
    );
}

#[test]
fn the_rollup_reads_back_and_never_touches_somebody_elses_counters() {
    let mut pool = Pool::new();
    pool.member("a", None);
    // the store wrote traffic first
    pool.counters(
        today(),
        "a",
        Traffic {
            puts: 9,
            gets: 4,
            deletes: 0,
            bytes_written: 100,
            bytes_read: 200,
        },
    );
    pool.put("one.bin", 2 * GIB, &[("a", Some(2 * GIB))]);
    rollup(&pool.conn, today(), &CostModel::new(), TODAY_MS).unwrap();

    // more bytes land, and a second rollup of the same day overwrites its sample
    pool.put("two.bin", 3 * GIB, &[("a", Some(3 * GIB))]);
    let second = rollup(&pool.conn, today(), &CostModel::new(), TODAY_MS).unwrap();
    assert_eq!(second.physical_bytes.value, 5 * GIB);

    let stored: (i64, i64, i64) = pool
        .conn
        .query_row(
            "SELECT physical_sampled, puts, gets FROM counters_daily WHERE member_id = 'a'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(stored.0 as u64, 5 * GIB, "the sample moved with the bytes");
    assert_eq!(stored.1, 9, "the store's put count survived the rollup");
    assert_eq!(stored.2, 4, "the store's get count survived the rollup");

    let report = view(&pool.conn, ViewRequest::new(1, TODAY_MS, &CostModel::new())).unwrap();
    assert_eq!(report.days.len(), 1);
    assert_eq!(report.days[0].day, today());
    assert_eq!(report.days[0].traffic.puts, 9);
    assert_eq!(report.days[0].physical_sampled.value, 5 * GIB);
    assert_eq!(
        report.days[0].physical_sampled.source,
        FigureSource::Indexed
    );
    assert_eq!(
        report.days[0].physical_sampled.at_ms,
        today().start_ms(),
        "a stored sample is stamped with its day: the catalog keeps the day, not the second"
    );
}

/// Direction one of two: the rollup *stores* what it sampled — the day's logical
/// bytes and object count next to the physical sample, per member, in the row the
/// store's traffic counters already live in (and without touching those).
#[test]
fn the_rollup_records_the_days_logical_bytes_and_object_count() {
    let mut pool = Pool::new();
    pool.member("a", None);
    pool.member("b", None);
    pool.counters(
        today(),
        "a",
        Traffic {
            puts: 2,
            gets: 0,
            deletes: 0,
            bytes_written: 100,
            bytes_read: 0,
        },
    );
    // a 2 GiB file on both members and a 1 GiB file on a: a holds three of the pool's
    // three logical GiB, b holds two of them
    pool.put(
        "one.bin",
        2 * GIB,
        &[("a", Some(2 * GIB)), ("b", Some(2 * GIB))],
    );
    pool.put("two.bin", GIB, &[("a", Some(GIB))]);

    let row = rollup(&pool.conn, today(), &CostModel::new(), TODAY_MS).unwrap();
    let sampled: Vec<(&str, u64, u64)> = row
        .members
        .iter()
        .map(|member| {
            (
                member.member.as_str(),
                member.objects,
                member.logical_bytes.value,
            )
        })
        .collect();
    assert_eq!(sampled, vec![("a", 2, 3 * GIB), ("b", 1, 2 * GIB)]);

    let stored: Vec<(String, i64, i64, i64, i64)> = pool
        .conn
        .prepare(
            "SELECT member_id, logical_bytes, objects, physical_sampled, puts
               FROM counters_daily WHERE day = ?1 ORDER BY member_id",
        )
        .unwrap()
        .query_map(rusqlite::params![today().to_string()], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(
        stored,
        vec![
            ("a".to_owned(), slot(3 * GIB), 2, slot(3 * GIB), 2),
            ("b".to_owned(), slot(2 * GIB), 1, slot(2 * GIB), 0),
        ],
        "the two new figures sit in the member's row, and the store's counters are intact"
    );
}

/// Direction two of two: a past day reads back from what was stored, not from the
/// live catalog. The pool keeps growing after that day was sampled, so the live
/// figure and the stored one disagree by design — the stored one is the answer for
/// that day, which is the whole reason the sample is written at rollup time.
#[test]
fn a_sampled_day_keeps_its_logical_usage_after_the_pool_moves_on() {
    let mut pool = Pool::new();
    pool.member("a", None);
    let yesterday = pool.day("2026-12-24");

    pool.put("one.bin", 2 * GIB, &[("a", Some(2 * GIB))]);
    rollup(&pool.conn, yesterday, &CostModel::new(), TODAY_MS).unwrap();

    pool.put("two.bin", 3 * GIB, &[("a", Some(3 * GIB))]);
    rollup(&pool.conn, today(), &CostModel::new(), TODAY_MS).unwrap();

    let report = view(&pool.conn, ViewRequest::new(2, TODAY_MS, &CostModel::new())).unwrap();
    assert_eq!(
        report.logical.value,
        5 * GIB,
        "the live figure counts what the pool holds now"
    );
    assert_eq!(report.days.len(), 2);

    assert_eq!(report.days[0].day, yesterday);
    assert_eq!(
        report.days[0].logical_bytes.value,
        2 * GIB,
        "the day keeps the figure it was sampled with, not the pool's current one"
    );
    assert_eq!(report.days[0].objects, 1);
    assert_eq!(report.days[0].logical_bytes.source, FigureSource::Catalog);
    assert_eq!(
        report.days[0].logical_bytes.at_ms,
        yesterday.start_ms(),
        "a stored figure is stamped with the day it was sampled on"
    );

    assert_eq!(report.days[1].day, today());
    assert_eq!(
        report.days[1].logical_bytes.value,
        5 * GIB,
        "the second day saw both files"
    );
    assert_eq!(report.days[1].objects, 2);
}

/// The stored day figures are per member, so the day total adds the members up: a
/// replicated object is counted once per member that held it. The figure that counts
/// a file once stays the live one, `PoolAnalytics::logical`.
#[test]
fn a_days_logical_figure_is_the_sum_of_the_members_that_recorded_it() {
    let mut pool = Pool::new();
    pool.member("a", None);
    pool.member("b", None);
    pool.put(
        "one.bin",
        2 * GIB,
        &[("a", Some(2 * GIB)), ("b", Some(2 * GIB))],
    );
    rollup(&pool.conn, today(), &CostModel::new(), TODAY_MS).unwrap();

    let report = view(&pool.conn, ViewRequest::new(1, TODAY_MS, &CostModel::new())).unwrap();
    assert_eq!(
        report.logical.value,
        2 * GIB,
        "the live figure counts the file once, however many copies it has"
    );
    assert_eq!(
        report.days[0].logical_bytes.value,
        4 * GIB,
        "the stored day adds the two members' samples: one object, two copies"
    );
    assert_eq!(report.days[0].objects, 2);
}

// ---------------------------------------------------------------------------
// the honesty rule
// ---------------------------------------------------------------------------

#[test]
fn a_reported_figure_exists_only_when_every_member_reported() {
    let mut pool = Pool::new();
    pool.member("a", Some(100 * GIB));
    pool.member("b", Some(100 * GIB));
    pool.put("x", 4 * GIB, &[("a", Some(4 * GIB)), ("b", Some(4 * GIB))]);
    pool.capacity("a", Some((9 * GIB, TODAY_MS - 1_000)), 0);

    let partial = view(&pool.conn, ViewRequest::new(1, TODAY_MS, &CostModel::new())).unwrap();
    assert_eq!(
        partial.physical_reported, None,
        "one member reported, so the pool has no reported figure at all"
    );
    assert_eq!(partial.physical_indexed.value, 8 * GIB);

    pool.capacity("b", Some((7 * GIB, TODAY_MS - 5_000)), 0);
    let complete = view(&pool.conn, ViewRequest::new(1, TODAY_MS, &CostModel::new())).unwrap();
    let reported = complete.physical_reported.unwrap();
    assert_eq!(reported.value, 16 * GIB, "9 + 7, both members reported");
    assert_eq!(reported.source, FigureSource::Reported);
    assert_eq!(
        reported.at_ms,
        TODAY_MS - 5_000,
        "a sum is as fresh as its oldest part"
    );
    assert_eq!(
        complete.physical_indexed.value,
        8 * GIB,
        "our own count stays what it was: the two are never merged"
    );
}

#[test]
fn a_provider_figure_is_never_added_to_ours() {
    let mut pool = Pool::new();
    pool.member("a", Some(100 * GIB));
    pool.put("x", 4 * GIB, &[("a", Some(4 * GIB))]);
    pool.capacity("a", Some((9 * GIB, TODAY_MS)), 0);

    let report = view(&pool.conn, ViewRequest::new(1, TODAY_MS, &CostModel::new())).unwrap();
    let ours = report.physical_indexed;
    let theirs = report.physical_reported.unwrap();
    let refused = ours.checked_add(theirs).unwrap_err();
    assert!(
        matches!(refused, AnalyticsError::MixedSources { .. }),
        "{refused}"
    );
    assert!(
        refused.to_string().contains("indexed") && refused.to_string().contains("reported"),
        "the refusal names both figures: {refused}"
    );

    // reported is the larger of the two for the *used* side of free space, and it
    // is never the sum: 100 - 9, not 100 - 13
    assert_eq!(report.available, Some(91 * GIB));
}

#[test]
fn available_is_the_quota_arithmetic_over_the_configured_limits() {
    let mut pool = Pool::new();
    pool.member("a", Some(100 * GIB));
    pool.member("b", Some(50 * GIB));
    pool.put("x", 4 * GIB, &[("a", Some(4 * GIB)), ("b", Some(4 * GIB))]);
    pool.put("y", 6 * GIB, &[("a", Some(6 * GIB))]);
    // a floor a member keeps back for itself
    pool.capacity("b", None, 5 * GIB);
    // a reservation nobody spent yet: bytes promised, not landed
    pool.conn
        .execute(
            "INSERT INTO reservations (id, member_id, object_key, seq, bytes, created_at_ms,
                 touched_at_ms)
             VALUES ('r1', 'a', 'z', NULL, 8, ?1, ?1)",
            rusqlite::params![slot(TODAY_MS)],
        )
        .unwrap();

    let report = view(&pool.conn, ViewRequest::new(1, TODAY_MS, &CostModel::new())).unwrap();
    let configured = report.configured.unwrap();
    assert_eq!(configured.value, 150 * GIB);
    assert_eq!(configured.source, FigureSource::Configured);
    assert_eq!(
        report.available,
        // a: 100 - 10 used - 8 reserved; b: 50 - 4 used - 5 floor
        Some(90 * GIB - 8 + 41 * GIB)
    );
}

// ---------------------------------------------------------------------------
// cost
// ---------------------------------------------------------------------------

#[test]
fn a_pool_of_mixed_currencies_refuses_a_cost_total() {
    let mut pool = Pool::new();
    pool.member("a", None);
    pool.member("b", None);
    pool.put("x", GIB, &[("a", Some(GIB)), ("b", Some(GIB))]);

    let mut eur = usd(23_000, 5_000, 400, 0);
    eur.currency = Currency::new("EUR").unwrap();
    let costs = CostModel::new()
        .with_price(member_id("a"), usd(23_000, 5_000, 400, 0))
        .with_price(member_id("b"), eur);

    let refused = rollup(&pool.conn, today(), &costs, TODAY_MS).unwrap_err();
    assert!(
        matches!(refused, AnalyticsError::MixedCurrencies { .. }),
        "{refused}"
    );
    let message = refused.to_string();
    assert!(
        message.contains("USD") && message.contains("EUR"),
        "the refusal names both currencies: {message}"
    );
}

#[test]
fn a_single_currency_adds_up_per_member_and_in_total() {
    let mut pool = Pool::new();
    pool.member("a", None);
    pool.member("b", None);
    pool.put("x", GIB, &[("a", Some(GIB)), ("b", Some(GIB))]);
    pool.counters(
        today(),
        "a",
        Traffic {
            puts: 1_000,
            gets: 0,
            deletes: 0,
            bytes_written: 0,
            bytes_read: 0,
        },
    );

    let price = usd(23_000, 5_000, 400, 0);
    let costs = CostModel::new()
        .with_price(member_id("a"), price.clone())
        .with_price(member_id("b"), price);
    let row = rollup(&pool.conn, today(), &costs, TODAY_MS).unwrap();

    let by_member: Vec<i64> = row
        .members
        .iter()
        .map(|member| member.cost.as_ref().unwrap().micros)
        .collect();
    // each member stores 1 GiB: 23000/30 = 766; member a also made 1000 puts
    assert_eq!(by_member, vec![766 + 5_000, 766]);
    let total = row.cost.unwrap();
    assert_eq!(total.micros, 766 + 5_000 + 766);
    assert_eq!(total.currency.as_str(), "USD");
}

#[test]
fn a_member_without_a_price_has_no_cost_and_the_pool_has_no_total() {
    let mut pool = Pool::new();
    pool.member("a", None);
    pool.member("b", None);
    pool.put("x", GIB, &[("a", Some(GIB)), ("b", Some(GIB))]);

    let costs = CostModel::new().with_price(member_id("a"), usd(23_000, 5_000, 400, 0));
    let row = rollup(&pool.conn, today(), &costs, TODAY_MS).unwrap();

    assert!(
        row.members[0].cost.is_some(),
        "the priced member has its number"
    );
    assert_eq!(
        row.members[1].cost, None,
        "an unpriced member is unknown, not free"
    );
    assert_eq!(
        row.cost, None,
        "a partial sum is not a pool total, so there is no pool total"
    );
}

// ---------------------------------------------------------------------------
// pending work
// ---------------------------------------------------------------------------

#[test]
fn pending_uploads_and_migrations_come_from_their_own_tables() {
    let mut pool = Pool::new();
    pool.member("a", None);
    pool.member("b", None);
    pool.put("reel", 100 * GIB, &[("a", Some(100 * GIB))]);

    pool.upload("reel", "a", 32 * GIB);
    pool.upload("reel-two", "b", 1); // a second upload of another object
    pool.move_intent("reel", None);
    pool.move_intent("other", Some(IntentOutcome::Committed));
    // a place is not a migration
    let intent = NewIntent::new(JournalOp::Place, "placed")
        .destination("a")
        .destination_physical("phys/placed");
    let tx = pool.conn.transaction().unwrap();
    begin_intent(&tx, intent, TODAY_MS).unwrap();
    tx.commit().unwrap();

    let report = view(&pool.conn, ViewRequest::new(1, TODAY_MS, &CostModel::new())).unwrap();
    assert_eq!(report.pending_uploads, 2, "two open multipart rows");
    assert_eq!(
        report.pending_migrations, 1,
        "one open move; the committed one is finished work and the place is not a move"
    );
}

// ---------------------------------------------------------------------------
// retention
// ---------------------------------------------------------------------------

#[test]
fn retention_prunes_exactly_the_old_rows() {
    let pool = Pool::new();
    let days = [
        pool.day("2026-12-21"),
        pool.day("2026-12-22"),
        pool.day("2026-12-23"),
        pool.day("2026-12-24"),
        pool.day("2026-12-25"),
    ];
    for day in days {
        pool.counters(
            day,
            "a",
            Traffic {
                puts: 1,
                ..Traffic::ZERO
            },
        );
    }

    let pruned = prune(&pool.conn, 3, today()).unwrap();
    assert_eq!(pruned, 2, "three days kept, two older rows went");

    let left: Vec<String> = pool
        .conn
        .prepare("SELECT day FROM counters_daily ORDER BY day")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(|day| day.unwrap())
        .collect();
    assert_eq!(left, vec!["2026-12-23", "2026-12-24", "2026-12-25"]);

    assert_eq!(
        prune(&pool.conn, 3, today()).unwrap(),
        0,
        "a second prune has nothing left to do"
    );
}

#[test]
fn retention_refuses_a_window_that_keeps_nothing() {
    let pool = Pool::new();
    let refused = prune(&pool.conn, 0, today()).unwrap_err();
    assert!(matches!(refused, AnalyticsError::ZeroRetentionWindow));
}

// ---------------------------------------------------------------------------
// the rest of the report
// ---------------------------------------------------------------------------

#[test]
fn a_member_that_is_not_healthy_is_counted_degraded() {
    let pool = Pool::new();
    pool.member("a", None);
    pool.member("b", None);
    pool.member("c", None);
    pool.health("b", "degraded");
    pool.health("c", "offline");

    let report = view(&pool.conn, ViewRequest::new(1, TODAY_MS, &CostModel::new())).unwrap();
    assert_eq!(report.members, 3);
    assert_eq!(report.degraded_members, 2, "everything but `healthy`");
}

#[test]
fn the_history_window_stops_at_the_requested_days() {
    let pool = Pool::new();
    pool.member("a", None);
    for offset in 0..5u32 {
        let day = today().checked_sub_days(offset).unwrap();
        pool.counters(
            day,
            "a",
            Traffic {
                puts: u64::from(offset + 1),
                ..Traffic::ZERO
            },
        );
    }

    let short = view(&pool.conn, ViewRequest::new(2, TODAY_MS, &CostModel::new())).unwrap();
    assert_eq!(short.days.len(), 2);
    assert_eq!(short.days[0].day, pool.day("2026-12-24"), "oldest first");
    assert_eq!(short.days[1].day, pool.day("2026-12-25"));
    assert_eq!(short.days[1].traffic.puts, 1, "today's own count");

    let all = view(
        &pool.conn,
        ViewRequest::new(90, TODAY_MS, &CostModel::new()),
    )
    .unwrap();
    assert_eq!(all.days.len(), 5);

    let none = view(&pool.conn, ViewRequest::new(0, TODAY_MS, &CostModel::new())).unwrap();
    assert!(
        none.days.is_empty(),
        "0 days means no table, not today only"
    );
}

#[test]
fn the_cache_figure_is_carried_but_never_added_to_a_pool_number() {
    let mut pool = Pool::new();
    pool.member("a", None);
    pool.put("x", GIB, &[("a", Some(GIB))]);

    let cache = Figure::local(3 * GIB, TODAY_MS);
    let report = view(
        &pool.conn,
        ViewRequest::new(1, TODAY_MS, &CostModel::new()).with_cache(cache),
    )
    .unwrap();
    let cached = report.cached_locally.unwrap();
    assert_eq!(cached.value, 3 * GIB);
    assert_eq!(cached.source, FigureSource::Local);
    assert!(
        report.physical_indexed.checked_add(cached).is_err(),
        "cached bytes belong to one mount and answer their own question"
    );
}

#[test]
fn absurd_sizes_saturate_instead_of_wrapping() {
    let mut pool = Pool::new();
    pool.member("a", None);
    pool.member("b", None);
    pool.member("c", None);
    // sqlite integers are signed, so i64::MAX is the largest size one row can hold
    let huge = i64::MAX as u64;
    // one object with three copies: each member's own physical figure fits, their
    // sum does not
    pool.put(
        "huge",
        huge,
        &[("a", Some(huge)), ("b", Some(huge)), ("c", Some(huge))],
    );
    for member in ["a", "b", "c"] {
        pool.counters(
            today(),
            member,
            Traffic {
                puts: huge,
                gets: huge,
                deletes: 0,
                bytes_written: 0,
                bytes_read: 0,
            },
        );
    }

    let row = rollup(&pool.conn, today(), &CostModel::new(), TODAY_MS).unwrap();
    assert_eq!(row.logical_bytes.value, huge, "one file, three copies");
    assert_eq!(
        row.physical_bytes.value,
        u64::MAX,
        "three copies at i64::MAX saturate instead of wrapping to a tiny number"
    );
    assert_eq!(row.traffic.puts, u64::MAX, "three members at i64::MAX");
    assert_eq!(row.traffic.gets, u64::MAX);

    // and the types themselves cannot be tricked into wrapping
    let almost = Figure::indexed(u64::MAX - 1, TODAY_MS);
    assert_eq!(
        almost
            .checked_add(Figure::indexed(5, TODAY_MS))
            .unwrap()
            .value,
        u64::MAX
    );
    let money = Money::new(i64::MAX, Currency::new("USD").unwrap());
    assert_eq!(money.clone().checked_add(money).unwrap().micros, i64::MAX);
}

#[test]
fn a_sample_the_column_cannot_hold_is_refused_rather_than_clamped() {
    let mut pool = Pool::new();
    pool.member("a", None);
    let huge = i64::MAX as u64;
    // one member holding two files this large: the figure is past what a signed
    // 64-bit column can store
    pool.put("huge-1", huge, &[("a", Some(huge))]);
    pool.put("huge-2", huge, &[("a", Some(huge))]);

    let refused = rollup(&pool.conn, today(), &CostModel::new(), TODAY_MS).unwrap_err();
    match refused {
        AnalyticsError::ValueTooLarge { column, value, .. } => {
            assert_eq!(column, "physical_sampled");
            assert!(value > i64::MAX as u64);
        }
        other => panic!("expected the stored-sample refusal, got {other}"),
    }

    // nothing was written: a refused rollup leaves no half-sample behind
    let stored: i64 = pool
        .conn
        .query_row("SELECT COUNT(*) FROM counters_daily", [], |row| row.get(0))
        .unwrap();
    assert_eq!(stored, 0);
}

#[test]
fn the_report_serializes_with_its_labels() {
    let pool = Pool::new();
    let row: DailyRow = rollup(&pool.conn, today(), &CostModel::new(), TODAY_MS).unwrap();
    let json = serde_json::to_string(&row).unwrap();
    assert!(json.contains("\"day\":\"2026-12-25\""), "{json}");
    assert!(json.contains("\"source\":\"catalog\""), "{json}");
    assert!(json.contains("\"source\":\"indexed\""), "{json}");
}
