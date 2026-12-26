//! T29 orphan metadata: manifests and heads without a catalog owner go after
//! the grace, under their listed etag; owned, young, open-txn, malformed and
//! foreign keys stay.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::{
    Fixture, NOW, cancelled, file_ref, head_key, head_key_of, hex64, manifest_key, manifest_key_of,
    raw_physical,
};
use s3drive_catalog::pool::model::ChunkEncoding;
use s3drive_gc::{GcError, sweep_orphan_metadata};
use tokio_util::sync::CancellationToken;

const GRACE: u64 = 1_000;
const OLD: u64 = 500_000;

fn fresh() -> CancellationToken {
    CancellationToken::new()
}

#[tokio::test]
async fn orphan_sweep_removes_only_old_unowned_manifests_and_heads() {
    let f = Fixture::new("gc-orphans-basic");

    // owned by a live file (generation row + chunk_files row)
    f.add_raw_chunk(1, 100, "m1", Some("\"e\""));
    f.commit(
        "s3drive/data/a",
        1,
        1,
        0,
        vec![f.ref_of(0, 1, 100, ChunkEncoding::Raw)],
        NOW,
    );
    let live_manifest = manifest_key_of("s3drive/data/a", 1);
    let live_head = head_key_of("s3drive/data/a");
    f.bucket
        .put_external_at(&live_manifest, b"live-manifest", NOW - OLD);
    f.bucket
        .put_external_at(&live_head, b"live-head", NOW - OLD);

    // owned by a tombstone (`chunk_files` row still exists, state deleted)
    f.commit("s3drive/data/dead", 2, 2, 0, Vec::new(), NOW);
    f.tombstone("s3drive/data/dead", 1, NOW);
    f.bucket.put_external_at(
        &head_key_of("s3drive/data/dead"),
        b"tombstone-head",
        NOW - OLD,
    );

    // an older generation pinned by a snapshot: its manifest is owned
    f.commit("s3drive/data/snap", 6, 6, 0, Vec::new(), NOW);
    f.commit("s3drive/data/snap", 6, 7, 1, Vec::new(), NOW);
    f.snapshot("snap-old", "s3drive/data/snap", 1, 6);
    let pinned_manifest = manifest_key_of("s3drive/data/snap", 1);
    f.bucket
        .put_external_at(&pinned_manifest, b"pinned-manifest", NOW - OLD);

    // pinned by an open transaction (head may still roll forward on recovery)
    let txn_manifest = manifest_key(3, 1);
    let txn_head = head_key(3);
    f.txn_naming("txn-open", "commit", 3, &txn_manifest);
    f.bucket
        .put_external_at(&txn_manifest, b"txn-manifest", NOW - OLD);
    f.bucket.put_external_at(&txn_head, b"txn-head", NOW - OLD);

    // an orphan that is younger than the grace
    let young_manifest = manifest_key(4, 1);
    let young_head = head_key(4);
    f.bucket
        .put_external_at(&young_manifest, b"young", NOW - 10);
    f.bucket.put_external_at(&young_head, b"young", NOW - 10);

    // the two real orphans
    let orphan_manifest = manifest_key(9, 1);
    let orphan_head = head_key(9);
    f.bucket
        .put_external_at(&orphan_manifest, b"orphan-manifest", NOW - OLD);
    f.bucket
        .put_external_at(&orphan_head, b"orphan-head", NOW - OLD);

    // keys that are not this build's layout, and other control prefixes
    let foreign = [
        ".s3drive/chunks/manifests/not-a-ref/00000000000000000001.cbor".to_owned(),
        format!(
            ".s3drive/chunks/manifests/{}/00000000000000000000.cbor",
            hex64(0xbb, 8)
        ),
        ".s3drive/chunks/heads/not-a-ref.json".to_owned(),
        ".s3drive/chunks/journal/00000000000000000001.json".to_owned(),
        ".s3drive/chunks/snapshots/snap-1.json".to_owned(),
        ".s3drive/chunks/catalog/snapshot.json".to_owned(),
    ];
    for key in &foreign {
        f.bucket.put_external_at(key, b"untouchable", NOW - OLD);
    }

    let removed = sweep_orphan_metadata(&f.ctx(), NOW, GRACE, &fresh())
        .await
        .unwrap();
    assert_eq!(removed, (1, 1));
    assert!(f.bucket.object(&orphan_manifest).is_none());
    assert!(f.bucket.object(&orphan_head).is_none());
    for kept in [
        &live_manifest,
        &live_head,
        &head_key_of("s3drive/data/dead"),
        &pinned_manifest,
        &txn_manifest,
        &txn_head,
        &young_manifest,
        &young_head,
    ] {
        assert!(f.bucket.object(kept).is_some(), "{kept} must stay");
    }
    for key in &foreign {
        assert!(f.bucket.object(key).is_some(), "{key} must stay");
    }
    // one bounded listing per prefix, no extra walks
    assert_eq!(f.bucket.counts().lists, 2);
}

#[tokio::test]
async fn orphan_sweep_grace_boundary_is_now_minus_grace() {
    let f = Fixture::new("gc-orphans-grace");
    let on_boundary = manifest_key(1, 1);
    let one_ms_young = manifest_key(2, 1);
    f.bucket.put_external_at(&on_boundary, b"old", NOW - GRACE);
    f.bucket
        .put_external_at(&one_ms_young, b"young", NOW - GRACE + 1);

    let removed = sweep_orphan_metadata(&f.ctx(), NOW, GRACE, &fresh())
        .await
        .unwrap();
    assert_eq!(removed, (1, 0));
    assert!(f.bucket.object(&on_boundary).is_none());
    assert!(f.bucket.object(&one_ms_young).is_some());
}

#[tokio::test]
async fn orphan_sweep_skips_objects_without_a_time_or_an_etag() {
    let f = Fixture::new("gc-orphans-missing-meta");
    let manifest = manifest_key(1, 1);
    let head = head_key(1);
    f.bucket.put_external_at(&manifest, b"m", NOW - OLD);
    f.bucket.put_external_at(&head, b"h", NOW - OLD);

    // no Last-Modified: cannot prove the grace passed
    f.bucket.hide_time(true);
    let removed = sweep_orphan_metadata(&f.ctx(), NOW, GRACE, &fresh())
        .await
        .unwrap();
    assert_eq!(removed, (0, 0));
    assert!(f.bucket.object(&manifest).is_some());
    assert!(f.bucket.object(&head).is_some());
    f.bucket.hide_time(false);

    // no etag: never delete a control object without a condition
    f.bucket.hide_etag(true);
    let removed = sweep_orphan_metadata(&f.ctx(), NOW, GRACE, &fresh())
        .await
        .unwrap();
    assert_eq!(removed, (0, 0));
    assert_eq!(f.bucket.counts().deletes, 0);
    assert!(f.bucket.object(&manifest).is_some());
    assert!(f.bucket.object(&head).is_some());
    f.bucket.hide_etag(false);

    // with both back the objects are eligible again
    let removed = sweep_orphan_metadata(&f.ctx(), NOW, GRACE, &fresh())
        .await
        .unwrap();
    assert_eq!(removed, (1, 1));
}

#[tokio::test]
async fn orphan_sweep_keeps_an_object_whose_condition_failed() {
    let f = Fixture::new("gc-orphans-condition");
    let manifest = manifest_key(1, 1);
    f.bucket.put_external_at(&manifest, b"m", NOW - OLD);
    f.bucket.reject_condition(true);

    let removed = sweep_orphan_metadata(&f.ctx(), NOW, GRACE, &fresh())
        .await
        .unwrap();
    assert_eq!(removed, (0, 0));
    assert!(f.bucket.object(&manifest).is_some());
    assert!(
        f.bucket.counts().deletes >= 1,
        "the delete was attempted under the etag"
    );

    f.bucket.reject_condition(false);
    let removed = sweep_orphan_metadata(&f.ctx(), NOW, GRACE, &fresh())
        .await
        .unwrap();
    assert_eq!(removed, (1, 0));
    assert!(f.bucket.object(&manifest).is_none());
}

#[tokio::test]
async fn orphan_sweep_skips_when_conditional_delete_is_not_confirmed() {
    let f = Fixture::new("gc-orphans-no-cond-del");
    let manifest = manifest_key(1, 1);
    let head = head_key(1);
    f.bucket.put_external_at(&manifest, b"m", NOW - OLD);
    f.bucket.put_external_at(&head, b"h", NOW - OLD);
    f.bucket.confirm_conditional_delete(false);

    let removed = sweep_orphan_metadata(&f.ctx(), NOW, GRACE, &fresh())
        .await
        .unwrap();
    assert_eq!(removed, (0, 0));
    assert_eq!(
        f.bucket.counts().deletes,
        0,
        "no delete may be attempted on a member that does not confirm If-Match on delete"
    );
    assert!(f.bucket.object(&manifest).is_some());
    assert!(f.bucket.object(&head).is_some());
    assert_eq!(f.bucket.counts().lists, 2);
}

#[tokio::test]
async fn orphan_sweep_refuses_a_cancelled_token_and_leaves_everything() {
    let f = Fixture::new("gc-orphans-cancel");
    let manifest = manifest_key(1, 1);
    f.bucket.put_external_at(&manifest, b"m", NOW - OLD);
    let refused = sweep_orphan_metadata(&f.ctx(), NOW, GRACE, &cancelled()).await;
    assert!(matches!(refused, Err(GcError::Cancelled)));
    assert!(f.bucket.object(&manifest).is_some());
    assert_eq!(f.bucket.counts().lists, 0);
}

#[tokio::test]
async fn sweep_runs_the_orphan_pass_and_reports_its_counts() {
    let f = Fixture::new("gc-orphans-in-sweep");
    f.add_raw_chunk(1, 1_000, "m1", Some("\"e1\""));
    let orphan_manifest = manifest_key(9, 1);
    let orphan_head = head_key(9);
    f.bucket.put_external_at(&orphan_manifest, b"m", NOW - OLD);
    f.bucket.put_external_at(&orphan_head, b"h", NOW - OLD);
    // a file that owns its manifest/head
    f.commit("s3drive/data/a", 1, 1, 0, Vec::new(), NOW);
    let live_manifest = manifest_key_of("s3drive/data/a", 1);
    let live_head = head_key_of("s3drive/data/a");
    f.bucket.put_external_at(&live_manifest, b"m", NOW - OLD);
    f.bucket.put_external_at(&live_head, b"h", NOW - OLD);
    f.mark(NOW).await;

    let report = f.sweep(NOW + GRACE, GRACE).await;
    assert_eq!(report.swept_chunks, 1);
    assert_eq!(report.orphan_manifests, 1);
    assert_eq!(report.orphan_heads, 1);
    assert!(f.bucket.object(&orphan_manifest).is_none());
    assert!(f.bucket.object(&orphan_head).is_none());
    assert!(f.bucket.object(&live_manifest).is_some());
    assert!(f.bucket.object(&live_head).is_some());
    // the file's generation still names a derived ref; file_ref helper is alive
    assert_eq!(
        file_ref("s3drive/data/a"),
        s3drive_catalog::pool::FileRef::of_key("s3drive/data/a")
    );
    assert!(raw_physical(1).starts_with("s3drive/chunks/"));
}
