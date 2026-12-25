//! Conflict resolution: whoever wins, the local bytes are already somewhere.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::Duration;

use s3drive_consistency::conflict::{
    Conflict, ConflictPolicy, ConflictRecord, ConflictResolver, Resolution,
};
use s3drive_namespace::Revision;

use crate::support::Fixture;

fn resolver(fx: &Fixture, policy: ConflictPolicy) -> ConflictResolver {
    ConflictResolver::new(fx.dir.join("conflicts"), policy)
}

fn revisions() -> (Revision, Revision) {
    let local = Revision::new(Some("\"local-etag\""), None);
    let remote = Revision::new(None, Some("remote-version"));
    (local, remote)
}

#[tokio::test]
async fn local_wins_preserves_the_bytes_and_says_retry() {
    let mut fx = Fixture::new("conflict-local");
    let now = fx.now;
    let entry = fx.file("doc.txt");
    let local = fx.bytes("doc.txt");
    let (local_revision, remote_revision) = revisions();

    let outcome = resolver(&fx, ConflictPolicy::LocalWins)
        .resolve(
            Conflict {
                entry,
                local: &local,
                local_revision: &local_revision,
                remote_revision: &remote_revision,
                object_key: "docs/doc.txt",
            },
            now,
        )
        .await
        .unwrap();

    assert_eq!(outcome.resolution, Resolution::LocalWins);
    assert_eq!(outcome.entry, entry);
    assert_eq!(
        std::fs::read(&outcome.preserved).unwrap(),
        b"payload",
        "the local bytes are in the conflict area before anything is decided"
    );
    assert!(outcome.record.exists(), "and the record is on disk");
    assert!(
        local.exists(),
        "deciding local-wins does not eat the staging file either"
    );
}

#[tokio::test]
async fn remote_wins_still_keeps_a_copy_of_the_local_revision() {
    let mut fx = Fixture::new("conflict-remote");
    let now = fx.now;
    let entry = fx.file("doc.txt");
    let local = fx.bytes("doc.txt");
    let (local_revision, remote_revision) = revisions();

    let outcome = resolver(&fx, ConflictPolicy::RemoteWins)
        .resolve(
            Conflict {
                entry,
                local: &local,
                local_revision: &local_revision,
                remote_revision: &remote_revision,
                object_key: "docs/doc.txt",
            },
            now,
        )
        .await
        .unwrap();

    assert_eq!(outcome.resolution, Resolution::RemoteWins);
    assert_eq!(
        std::fs::read(&outcome.preserved).unwrap(),
        b"payload",
        "dropping the local edit must not mean losing it"
    );
}

#[tokio::test]
async fn manual_parks_a_record_that_shows_up_as_open() {
    let mut fx = Fixture::new("conflict-manual");
    let now = fx.now;
    let entry = fx.file("doc.txt");
    let local = fx.bytes("doc.txt");
    let (local_revision, remote_revision) = revisions();

    let resolver = resolver(&fx, ConflictPolicy::Manual);
    let outcome = resolver
        .resolve(
            Conflict {
                entry,
                local: &local,
                local_revision: &local_revision,
                remote_revision: &remote_revision,
                object_key: "docs/doc.txt",
            },
            now,
        )
        .await
        .unwrap();

    assert_eq!(outcome.resolution, Resolution::Parked);
    let open = resolver.open_conflicts().await.unwrap();
    assert_eq!(open.len(), 1, "parked conflicts are open: {open:?}");
    let record = &open[0];
    assert_eq!(record.id, outcome.id);
    assert_eq!(record.entry_id(), entry);
    assert_eq!(record.object_key, "docs/doc.txt");
    assert_eq!(record.local_revision, revision_record(&local_revision));
    assert_eq!(record.remote_revision, revision_record(&remote_revision));
    assert!(record.is_open());
    assert_eq!(
        record.preserved, outcome.preserved,
        "the record points at the copy that exists"
    );
    assert_eq!(record.size, 7, "the record says how many bytes it kept");
    assert_eq!(
        resolver.remote_copy(record.id),
        record.preserved.with_extension("remote"),
        "the bucket's copy would sit next to the local one, same id"
    );
}

/// A decision applied later (a person said which side wins) rewrites the
/// record in place: the bytes stay, the file stops showing up as open.
#[tokio::test]
async fn marking_a_record_decided_keeps_the_copy_and_closes_it() {
    let mut fx = Fixture::new("conflict-mark");
    let now = fx.now;
    let entry = fx.file("doc.txt");
    let local = fx.bytes("doc.txt");
    let (local_revision, remote_revision) = revisions();
    let resolver = resolver(&fx, ConflictPolicy::Manual);
    let outcome = resolver
        .resolve(
            Conflict {
                entry,
                local: &local,
                local_revision: &local_revision,
                remote_revision: &remote_revision,
                object_key: "docs/doc.txt",
            },
            now,
        )
        .await
        .unwrap();
    assert_eq!(resolver.open_conflicts().await.unwrap().len(), 1);

    let decided = resolver
        .mark_decided(&outcome.record, Resolution::LocalWins)
        .await
        .unwrap();
    assert_eq!(decided.resolution, Resolution::LocalWins);
    assert!(decided.preserved.exists(), "the audit copy is untouched");
    assert!(
        resolver.open_conflicts().await.unwrap().is_empty(),
        "a resolved conflict is no longer waiting"
    );

    // and the rewrite is idempotent from the caller's point of view: reading
    // it back says the same thing
    let records = resolver.records().await.unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].resolution, Resolution::LocalWins);
}

#[tokio::test]
async fn decided_conflicts_are_records_but_not_open() {
    let mut fx = Fixture::new("conflict-closed");
    let now = fx.now;
    let entry = fx.file("doc.txt");
    let local = fx.bytes("doc.txt");
    let (local_revision, remote_revision) = revisions();

    let resolver = resolver(&fx, ConflictPolicy::RemoteWins);
    resolver
        .resolve(
            Conflict {
                entry,
                local: &local,
                local_revision: &local_revision,
                remote_revision: &remote_revision,
                object_key: "docs/doc.txt",
            },
            now,
        )
        .await
        .unwrap();

    assert_eq!(resolver.records().await.unwrap().len(), 1, "audit trail");
    assert!(
        resolver.open_conflicts().await.unwrap().is_empty(),
        "a decided conflict is not waiting for anybody"
    );
}

#[tokio::test]
async fn open_conflicts_are_newest_first() {
    let mut fx = Fixture::new("conflict-order");
    let now = fx.now;
    let entry = fx.file("doc.txt");
    let local = fx.bytes("doc.txt");
    let (local_revision, remote_revision) = revisions();
    let resolver = resolver(&fx, ConflictPolicy::Manual);

    for offset in [0, 5] {
        resolver
            .resolve(
                Conflict {
                    entry,
                    local: &local,
                    local_revision: &local_revision,
                    remote_revision: &remote_revision,
                    object_key: "docs/doc.txt",
                },
                now + Duration::from_secs(offset),
            )
            .await
            .unwrap();
    }

    let open = resolver.open_conflicts().await.unwrap();
    assert_eq!(open.len(), 2);
    assert!(
        open[0].created_ms > open[1].created_ms,
        "newest first, got {:?}",
        open.iter().map(|r| r.created_ms).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn missing_local_bytes_fail_with_the_path_and_leave_no_record() {
    let mut fx = Fixture::new("conflict-missing");
    let now = fx.now;
    let entry = fx.file("doc.txt");
    let (local_revision, remote_revision) = revisions();
    let local = fx.dir.join("never-written.bin");
    let resolver = resolver(&fx, ConflictPolicy::Manual);

    let error = resolver
        .resolve(
            Conflict {
                entry,
                local: &local,
                local_revision: &local_revision,
                remote_revision: &remote_revision,
                object_key: "docs/doc.txt",
            },
            now,
        )
        .await
        .unwrap_err();

    match error {
        s3drive_consistency::ConsistencyError::Preserve { path, .. } => {
            assert_eq!(path, local, "the path is the point of a preserve failure")
        }
        other => panic!("expected Preserve, got {other:?}"),
    }
    assert!(
        resolver.records().await.unwrap().is_empty(),
        "no record for a conflict whose bytes we could not save"
    );
}

#[tokio::test]
async fn a_never_used_conflict_area_is_empty_not_an_error() {
    let fx = Fixture::new("conflict-fresh");
    let resolver = resolver(&fx, ConflictPolicy::Manual);

    assert!(resolver.records().await.unwrap().is_empty());
    assert!(resolver.open_conflicts().await.unwrap().is_empty());
}

#[tokio::test]
async fn a_malformed_record_is_reported_with_its_path() {
    let fx = Fixture::new("conflict-corrupt");
    let area = fx.dir.join("conflicts");
    std::fs::create_dir_all(&area).unwrap();
    let bad = area.join("0000.json");
    std::fs::write(&bad, "{ not a conflict }").unwrap();

    let error = resolver(&fx, ConflictPolicy::Manual)
        .records()
        .await
        .unwrap_err();
    match error {
        s3drive_consistency::ConsistencyError::CorruptConflict { path, .. } => {
            assert_eq!(path, bad)
        }
        other => panic!("expected CorruptConflict, got {other:?}"),
    }
}

/// The record form of a revision, without depending on private conversions.
fn revision_record(revision: &Revision) -> s3drive_consistency::conflict::RevisionRecord {
    s3drive_consistency::conflict::RevisionRecord::from_revision(revision)
}

/// A record written before the size field existed still parses: an area is a
/// log, and an upgrade must not turn yesterday's records into "unreadable".
#[tokio::test]
async fn a_record_without_the_size_field_still_parses() {
    let fx = Fixture::new("conflict-legacy");
    let area = fx.dir.join("conflicts");
    std::fs::create_dir_all(&area).unwrap();
    let legacy = area.join("0000.json");
    std::fs::write(
        &legacy,
        r#"{
            "id": "018f0000-0000-7000-8000-000000000000",
            "entry": "018f0000-0000-7000-8000-000000000001",
            "object_key": "docs/doc.txt",
            "local_revision": { "etag": "a", "version_id": null },
            "remote_revision": { "etag": "b", "version_id": null },
            "preserved": "C:/conflicts/018f0000-0000-7000-8000-000000000000.local",
            "resolution": "parked",
            "created_ms": 1700000000000
        }"#,
    )
    .unwrap();

    let records = resolver(&fx, ConflictPolicy::Manual)
        .records()
        .await
        .unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].size, 0, "unrecorded, not a claim of zero bytes");
    assert!(records[0].is_open());
}

#[tokio::test]
async fn records_round_trip_the_revisions_they_were_given() {
    let mut fx = Fixture::new("conflict-roundtrip");
    let now = fx.now;
    let entry = fx.file("doc.txt");
    let local = fx.bytes("doc.txt");
    let (local_revision, remote_revision) = revisions();
    let resolver = resolver(&fx, ConflictPolicy::Manual);
    resolver
        .resolve(
            Conflict {
                entry,
                local: &local,
                local_revision: &local_revision,
                remote_revision: &remote_revision,
                object_key: "docs/doc.txt",
            },
            now,
        )
        .await
        .unwrap();

    let record: ConflictRecord = resolver.records().await.unwrap().remove(0);
    assert_eq!(
        record.local_revision.etag.as_deref(),
        Some("local-etag"),
        "etags are stored canonically, without the quotes s3 wraps them in"
    );
    assert_eq!(record.local_revision.to_revision(), local_revision);
    assert_eq!(record.remote_revision.to_revision(), remote_revision);
    // records carry milliseconds, so compare at that resolution
    let created = record
        .created()
        .duration_since(std::time::SystemTime::UNIX_EPOCH)
        .unwrap();
    let expected = now
        .duration_since(std::time::SystemTime::UNIX_EPOCH)
        .unwrap();
    assert_eq!(created.as_millis(), expected.as_millis());
}
