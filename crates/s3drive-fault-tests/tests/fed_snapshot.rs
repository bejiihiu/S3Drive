//! Attack 8: a snapshot taken while the pool is being written, and what a restore
//! of it promises.
//!
//! A snapshot is the catalog as one document, with `pool_state.seq` as its
//! watermark. Two things have to hold:
//!
//! - the document is a state the catalog was really in: no object without copies,
//!   no copy on a member the document does not describe, no half of a write;
//! - the restored file carries the same watermark, and everything the document's
//!   journal tail lists below it is settled — otherwise the recovery pass above the
//!   restore has nothing to replay onto.
//!
//! The write is parked inside its member call rather than slept on, so the window
//! is exact.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod fed_support;

use std::sync::Arc;

use s3drive_catalog::federation::snapshot::{
    RestoreCheck, SnapshotDoc, snapshot_read, snapshot_restore, snapshot_write,
};
use s3drive_catalog::federation::{JournalState, PoolCatalog, PoolMeta};
use s3drive_fault_tests::fleet::MemberProfile;
use s3drive_federation::recovery;
use s3drive_storage::ObjectStore;
use tokio_util::sync::CancellationToken;

use fed_support::{Fixture, Violation, assert_clean, creating, host_now_ms, key, payload};

/// A snapshot document of an open catalog.
fn snapshot_of(session: &fed_support::Session) -> (SnapshotDoc, Vec<u8>) {
    let mut sink: Vec<u8> = Vec::new();
    let report = session
        .shared
        .lock()
        .unwrap()
        .read(|conn| {
            snapshot_write(conn, &mut sink).map_err(|error| {
                s3drive_catalog::federation::FederationError::CorruptRow {
                    table: "snapshot",
                    id: "snapshot".to_owned(),
                    reason: error.to_string(),
                }
            })
        })
        .unwrap();
    let doc = snapshot_read(std::io::Cursor::new(&sink)).unwrap();
    assert_eq!(report.seq, doc.seq, "the report and the document agree");
    assert_eq!(report.objects, doc.objects.len());
    (doc, sink)
}

/// Every copy in a snapshot belongs to an object in it, and to a member it names.
fn assert_document_agrees_with_itself(doc: &SnapshotDoc) {
    let members: std::collections::BTreeSet<&str> = doc
        .members
        .iter()
        .map(|member| member.id.as_str())
        .collect();
    for object in &doc.objects {
        assert!(
            !object.locations.is_empty(),
            "a live object with no copy cannot be read: {:?}",
            object.object.key
        );
        for copy in &object.locations {
            assert!(
                members.contains(copy.member_id.as_str()),
                "{} names a copy on {} which the document does not describe",
                object.object.key,
                copy.member_id
            );
        }
    }
    for row in &doc.journal {
        assert!(
            row.seq <= doc.seq || !matches!(row.state, JournalState::Committed),
            "the journal tail holds a committed row at seq {} above the watermark {}",
            row.seq,
            doc.seq
        );
    }
}

/// **A snapshot taken while a write is parked inside its member call** is a state
/// the catalog was really in: the write is not in it (visibility flips at the
/// commit), and everything that is in it can be read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_snapshot_during_a_write_is_a_state_that_agrees_with_itself() {
    let fixture = Fixture::four("fed-snapshot-live", 61);
    // whichever member placement picks, the write parks there: every member shares
    // one handshake
    let handshake = fed_support::Handshake::new();
    let mut wraps: Vec<Arc<fed_support::Pause>> = Vec::new();
    let mut by_id: std::collections::BTreeMap<String, Arc<dyn ObjectStore>> =
        std::collections::BTreeMap::new();
    for id in fixture.fleet.member_ids() {
        let inner: Arc<dyn ObjectStore> = fixture.fleet.handle(&id);
        let pause = fed_support::Pause::sharing(inner, Arc::clone(&handshake));
        by_id.insert(id, Arc::clone(&pause) as Arc<dyn ObjectStore>);
        wraps.push(pause);
    }
    let session = fixture.session_with(move |id, store| by_id.get(id).cloned().unwrap_or(store));

    // a settled object first, so the snapshot has something in it
    session
        .put(creating("docs/settled.txt", &payload(1, 32)))
        .await
        .unwrap();
    let settled_before = session.live_objects().len();

    // now a write that parks between its intent and its commit
    for pause in &wraps {
        pause.arm();
    }
    let write = session.put(creating("docs/in-flight.txt", &payload(2, 32)));
    // the snapshot is taken in the window and releases the write straight after, so
    // both futures finish and neither waits on the other
    let snapshot = async {
        handshake.reached().await;
        let taken = snapshot_of(&session);
        handshake.open();
        taken
    };
    let (answer, (doc, bytes)) = tokio::join!(write, snapshot);
    answer.expect("the parked write finishes once it is let go");

    assert_document_agrees_with_itself(&doc);
    assert!(
        !doc.objects
            .iter()
            .any(|object| object.object.key == "docs/in-flight.txt"),
        "a write that has not committed is not part of any state: {:?}",
        doc.objects
            .iter()
            .map(|object| object.object.key.as_str())
            .collect::<Vec<_>>()
    );
    assert_eq!(
        doc.objects.len(),
        settled_before,
        "the snapshot is the catalog before the parked write committed"
    );

    // and the document restores into a fresh file the pool can open
    let target = fixture.dir().join("restored.db");
    let report = snapshot_restore(
        &target,
        std::io::Cursor::new(&bytes),
        &RestoreCheck::bare(),
        host_now_ms(),
    )
    .unwrap();
    assert_eq!(
        report.seq, doc.seq,
        "the restored watermark is the document's"
    );
    assert_eq!(report.objects, doc.objects.len());
    let restored = PoolCatalog::open(&target, PoolMeta::new("test-pool"), host_now_ms()).unwrap();
    assert!(restored.reconcile().unwrap().is_clean());
    let restored_keys: usize = restored
        .read(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM objects WHERE state = 'live'",
                [],
                |row| Ok(row.get::<_, i64>(0)? as usize),
            )
            .map_err(Into::into)
        })
        .unwrap();
    assert_eq!(restored_keys, doc.objects.len());
}

/// **The restored catalog does not disagree with its journal watermark**: every
/// row it carries at or below the watermark is terminal, so the pass that runs
/// above the restore has nothing half-done to interpret.
#[tokio::test]
async fn a_restored_catalog_is_settled_up_to_its_watermark() {
    let fixture = Fixture::four("fed-snapshot-watermark", 62);
    let session = fixture.session();
    for index in 0..6u64 {
        let raw = format!("docs/{index}.txt");
        session
            .put(creating(&raw, &payload(index, 16 + index as usize)))
            .await
            .unwrap();
    }
    session
        .delete(s3drive_storage::DeleteRequest::new(key("docs/0.txt")))
        .await
        .unwrap();

    let (doc, bytes) = snapshot_of(&session);
    assert_document_agrees_with_itself(&doc);
    let watermark = session.seq();
    assert_eq!(doc.seq, watermark, "the watermark is the catalog's own seq");

    let target = fixture.dir().join("restored.db");
    let report = snapshot_restore(
        &target,
        std::io::Cursor::new(&bytes),
        &RestoreCheck::bare(),
        host_now_ms(),
    )
    .unwrap();
    assert_eq!(report.seq, watermark);

    let restored = PoolCatalog::open(&target, PoolMeta::new("test-pool"), host_now_ms()).unwrap();
    let open: Vec<String> = restored
        .read(|conn| {
            let mut statement = conn.prepare(
                "SELECT object_key FROM journal WHERE state NOT IN ('committed','abandoned') \
                 ORDER BY seq",
            )?;
            let mut rows = statement.query([])?;
            let mut out = Vec::new();
            while let Some(row) = rows.next()? {
                out.push(row.get::<_, String>(0)?);
            }
            Ok(out)
        })
        .unwrap();
    assert!(
        open.is_empty(),
        "the document is a settled state, so its journal holds no open row: {open:?}"
    );
    assert_eq!(
        restored.seq().unwrap(),
        watermark,
        "the restored file carries the snapshot's watermark, not one of its own"
    );
}

/// **A restore into a pool whose bytes are still there is readable**: the restored
/// catalog and the same fleet make a store that answers, and one recovery pass over
/// it changes nothing.
#[tokio::test]
async fn a_store_built_on_a_restored_catalog_reads_the_same_bytes() {
    let fixture = Fixture::four("fed-snapshot-read", 63);
    let session = fixture.session();
    let mut written = Vec::new();
    for index in 0..4u64 {
        let raw = format!("docs/{index}.txt");
        let bytes = payload(10 + index, 48);
        session.put(creating(&raw, &bytes)).await.unwrap();
        written.push((raw, bytes));
    }
    let (doc, snapshot) = snapshot_of(&session);
    assert_document_agrees_with_itself(&doc);
    let target = fixture.dir().join("restored.db");
    snapshot_restore(
        &target,
        std::io::Cursor::new(&snapshot),
        &RestoreCheck::bare(),
        host_now_ms(),
    )
    .unwrap();
    drop(session);

    // the way a mount opens a pool whose catalog came from a snapshot
    let restored = PoolCatalog::open(&target, PoolMeta::new("test-pool"), host_now_ms()).unwrap();
    let shared = Arc::new(std::sync::Mutex::new(restored));
    let handle = s3drive_federation::CatalogHandle::from_shared(Arc::clone(&shared));
    let capacity = Arc::new(RestoredCapacity {
        shared: Arc::clone(&shared),
    });
    let placement = Arc::new(
        s3drive_placement::PlacementEngine::new(fixture.pool.placement.clone())
            .unwrap()
            .with_reserved_prefix(&fixture.pool.reserved_prefix)
            .unwrap()
            .with_control_member(s3drive_pool::MemberId::new(fed_support::CONTROL).unwrap()),
    );
    let mut builder = s3drive_federation::FederatedStoreBuilder::new(
        fixture.pool.clone(),
        handle,
        capacity,
        placement,
    );
    for (id, store) in fixture.fleet.stores() {
        let spec = fixture
            .specs
            .iter()
            .find(|spec| spec.id.as_str() == id)
            .cloned()
            .unwrap();
        builder = builder.member(spec, store);
    }
    let store = builder.build(host_now_ms()).unwrap();
    let session = fed_support::Session {
        store,
        shared,
        stores: fixture.fleet.stores().into_iter().collect(),
        fleet: Arc::clone(&fixture.fleet),
        health: Arc::clone(&fixture.health),
    };

    for (raw, bytes) in &written {
        let answer = session
            .read(&key(raw))
            .await
            .unwrap_or_else(|error| panic!("a restored catalog cannot read {raw}: {error:?}"));
        assert_eq!(&answer.data[..], &bytes[..]);
    }
    let now = host_now_ms() + 120_000;
    let report = recovery::recover(&session.store, now - 60_000, now, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(
        report.intents_seen, 0,
        "nothing is left to settle: {report:?}"
    );
    let violations: Vec<Violation> = session.all_invariants();
    assert_clean(violations, 0, 63);
}

/// The capacity arithmetic a restored catalog needs: its own ledger rows.
struct RestoredCapacity {
    shared: Arc<std::sync::Mutex<PoolCatalog>>,
}

impl s3drive_federation::CapacitySource for RestoredCapacity {
    fn limits(&self) -> s3drive_capacity::PoolLimits {
        s3drive_capacity::PoolLimits::new(s3drive_capacity::CapacityPolicy::quota())
    }

    fn members(
        &self,
        _now_ms: u64,
    ) -> Result<Vec<s3drive_capacity::PoolMember>, s3drive_capacity::CapacityError> {
        let rows = self
            .shared
            .lock()
            .unwrap()
            .member_capacities()
            .expect("a restored catalog answers its own ledger");
        Ok(rows
            .iter()
            .filter_map(|row| {
                let mut capacity = row.as_capacity()?;
                capacity.limit = Some(s3drive_fault_tests::fleet::tib(1));
                Some(s3drive_capacity::PoolMember::new(
                    capacity,
                    s3drive_pool::MemberHealth::Healthy,
                    s3drive_pool::MemberLifecycle::Attached,
                ))
            })
            .collect())
    }
}

/// A snapshot of an empty catalog is a valid document with nothing in it, and
/// restoring it gives a file a store can open.
#[tokio::test]
async fn an_empty_pool_snapshots_and_restores() {
    let fixture = Fixture::new(
        "fed-snapshot-empty",
        64,
        vec![
            MemberProfile::new("aws")
                .domain("aws-production")
                .conditional_writes(true)
                .multipart(true),
        ],
    );
    let session = fixture.session();
    let (doc, bytes) = snapshot_of(&session);
    assert_eq!(doc.objects.len(), 0);
    assert_eq!(doc.seq, session.seq());
    let target = fixture.dir().join("restored.db");
    let report = snapshot_restore(
        &target,
        std::io::Cursor::new(&bytes),
        &RestoreCheck::bare(),
        host_now_ms(),
    )
    .unwrap();
    assert_eq!(report.objects, 0);
    let restored = PoolCatalog::open(&target, PoolMeta::new("test-pool"), host_now_ms()).unwrap();
    assert!(restored.reconcile().unwrap().is_clean());
}
