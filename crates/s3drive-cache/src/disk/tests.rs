//! The disk layer's own tests: sidecar round-trips, the inspect/clear
//! reports, and the put/get/evict/reopen cycle against a real cachegirl
//! instance in a temp directory.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use super::entry::{format_sidecar, parse_sidecar};
use super::*;
use crate::metrics::CacheMetrics as Metrics;
use bytes::Bytes;
use s3drive_core::{Etag, FileId};

fn key(etag: &str, idx: u64) -> BlockKey {
    BlockKey::new(
        FileId::from_uuid(uuid::Uuid::from_bytes([7u8; 16])),
        s3drive_core::Revision::from_etag(Etag::new(etag).unwrap()),
        idx,
    )
}

fn root() -> PathBuf {
    std::env::temp_dir().join(format!("s3drive-disk-test-{}", FileId::new_v7()))
}

fn metrics() -> Arc<Metrics> {
    Arc::new(Metrics::default())
}

#[test]
fn sidecar_roundtrips() {
    let k = key("\"etag-1\"", 5);
    let hex = blake3::hash(b"payload").to_hex().to_string();
    let text = format_sidecar(&k, 7, &hex, true, false);
    let parsed = parse_sidecar(&text).unwrap();
    assert_eq!(parsed.key, k);
    assert_eq!(parsed.len, 7);
    assert_eq!(parsed.blake3_hex, hex);
    assert!(parsed.dirty && !parsed.pinned);
}

#[test]
fn sidecar_rejects_garbage() {
    assert!(parse_sidecar("").is_none());
    assert!(parse_sidecar("file_id=not-a-uuid\n").is_none());
    assert!(parse_sidecar("blake3=xyz\n").is_none());
}

#[tokio::test]
async fn cache_dir_report_counts_clean_dirty_and_pinned() {
    let root = std::env::temp_dir().join(format!("s3drive-inspect-test-{}", FileId::new_v7()));
    let metrics = Arc::new(Metrics::default());
    let disk = DiskCache::open(&root, 1024, 4096, metrics).await.unwrap();
    let clean = key("\"c\"", 0);
    let dirty = key("\"c\"", 1);
    let pinned = key("\"c\"", 2);
    disk.put(&clean, b"12345678", false, false).await.unwrap();
    disk.put(&dirty, b"12345678", true, false).await.unwrap();
    disk.put(&pinned, b"12345678", false, true).await.unwrap();

    let report = inspect_cache_dir(&root).unwrap();
    assert!(report.exists);
    assert_eq!(report.entries, 3);
    assert_eq!(report.clean_entries, 1);
    assert_eq!(report.dirty_entries, 1);
    assert_eq!(report.pinned_entries, 1);
    assert_eq!(report.malformed_entries, 0);
    assert_eq!(report.orphan_data_files, 0);
    assert_eq!(report.total_bytes, 24);
    assert_eq!(report.clean_bytes, 8);
    assert_eq!(report.protected_bytes, 16);

    let cleared = clear_cache_dir_clean(&root).unwrap();
    assert_eq!(cleared.removed_entries, 1);
    assert_eq!(cleared.removed_bytes, 8);
    assert_eq!(cleared.skipped_protected, 2);
    assert_eq!(cleared.skipped_malformed, 0);

    // dirty + pinned survive, the clean pair is gone.
    let after = inspect_cache_dir(&root).unwrap();
    assert_eq!(after.entries, 2);
    assert_eq!(after.clean_entries, 0);
    assert_eq!(after.orphan_data_files, 0);
    assert_eq!(after.total_bytes, 16);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn cache_dir_report_flags_orphans_and_garbage() {
    let root = std::env::temp_dir().join(format!("s3drive-inspect-bad-{}", FileId::new_v7()));
    let blocks = blocks_dir(&root);
    std::fs::create_dir_all(&blocks).unwrap();
    // .bin with no sidecar beside it.
    std::fs::write(blocks.join("deadbeef.bin"), b"orphan").unwrap();
    // sidecar that does not parse.
    std::fs::write(blocks.join("garbage.meta"), b"not a sidecar").unwrap();
    std::fs::write(blocks.join("garbage.bin"), b"x").unwrap();

    let report = inspect_cache_dir(&root).unwrap();
    assert_eq!(report.entries, 0);
    assert_eq!(report.orphan_data_files, 1);
    assert_eq!(report.malformed_entries, 1);
    assert_eq!(report.total_bytes, 7);

    // clearing leaves malformed entries alone for inspection.
    let cleared = clear_cache_dir_clean(&root).unwrap();
    assert_eq!(cleared.removed_entries, 0);
    assert_eq!(cleared.skipped_malformed, 1);
    assert!(blocks.join("garbage.meta").exists());
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn cache_dir_report_on_missing_root_is_empty_not_error() {
    let root = std::env::temp_dir().join(format!("s3drive-inspect-none-{}", FileId::new_v7()));
    let report = inspect_cache_dir(&root).unwrap();
    assert!(!report.exists);
    assert_eq!(report.entries, 0);
    let cleared = clear_cache_dir_clean(&root).unwrap();
    assert_eq!(cleared.removed_entries, 0);
}

#[tokio::test]
async fn put_get_evict_cycle() {
    let root = root();
    let disk = DiskCache::open(&root, 16, 4096, metrics()).await.unwrap();
    let a = key("\"a\"", 0);
    let b = key("\"a\"", 1);
    let c = key("\"a\"", 2);
    disk.put(&a, b"aaaaaaaa", false, false).await.unwrap();
    disk.put(&b, b"bbbbbbbb", true, false).await.unwrap();
    assert_eq!(
        disk.get(&a).await.unwrap().unwrap(),
        Bytes::from_static(b"aaaaaaaa")
    );
    disk.put(&c, b"cccccccc", false, false).await.unwrap();
    disk.evict_to_budget().await.unwrap();
    // a is LRU-clean, b is dirty -- the dirty binary must survive.
    assert!(disk.contains(&b));
    assert!(disk.total_bytes() <= 16);
    drop(disk);
    let _ = tokio::fs::remove_dir_all(&root).await;
}

#[tokio::test]
async fn oversized_block_is_refused_before_touching_disk() {
    let root = root();
    // capacity smaller than the block about to be stored
    let disk = DiskCache::open(&root, 8, 4096, metrics()).await.unwrap();
    let big = key("\"q\"", 0);
    let err = disk.put(&big, b"way-too-long-payload", false, false).await;
    assert!(matches!(err, Err(CacheError::BlockTooLarge { .. })));
    assert_eq!(disk.entry_count(), 0);
    drop(disk);
    let _ = tokio::fs::remove_dir_all(&root).await;
}

#[tokio::test]
async fn shutdown_then_reopen_adopts_sidecars() {
    let root = root();
    {
        let disk = DiskCache::open(&root, 64, 4096, metrics()).await.unwrap();
        disk.put(&key("\"r\"", 0), b"persist-me", true, false)
            .await
            .unwrap();
        drop(disk);
    }
    let disk2 = DiskCache::open(&root, 64, 4096, metrics()).await.unwrap();
    let (dirty, pinned, len) = disk2.peek(&key("\"r\"", 0)).unwrap();
    assert!(
        dirty && !pinned && len == 10,
        "sidecar flags must survive restart"
    );
    let data = disk2.get(&key("\"r\"", 0)).await.unwrap().unwrap();
    assert_eq!(data, Bytes::from_static(b"persist-me"));
    drop(disk2);
    let _ = tokio::fs::remove_dir_all(&root).await;
}

#[tokio::test]
async fn rewrite_of_an_adopted_block_reregisters_it() {
    let root = root();
    let k = key("\"s\"", 0);
    {
        let disk = DiskCache::open(&root, 64, 4096, metrics()).await.unwrap();
        disk.put(&k, b"first-write", false, false).await.unwrap();
        drop(disk);
    }
    // adopted: indexed, but the registration died with the process
    let disk2 = DiskCache::open(&root, 64, 4096, metrics()).await.unwrap();
    assert!(disk2.contains(&k));
    // rewriting has to free the name first -- cachegirl creates with
    // create_new and would refuse the existing path
    disk2.put(&k, b"second-write", true, false).await.unwrap();
    assert_eq!(
        disk2.get(&k).await.unwrap().unwrap(),
        Bytes::from_static(b"second-write")
    );
    assert!(disk2.peek(&k).unwrap().0, "flags follow the rewrite");
    drop(disk2);
    let _ = tokio::fs::remove_dir_all(&root).await;
}

#[tokio::test]
async fn eviction_defers_a_block_held_by_a_reader() {
    let root = root();
    let disk = DiskCache::open(&root, 8, 4096, metrics()).await.unwrap();
    let a = key("\"t\"", 0);
    let b = key("\"t\"", 1);
    disk.put(&a, b"aaaaaaaa", false, false).await.unwrap();
    let lease = {
        let index = disk.read_index();
        index
            .map
            .get(&a)
            .and_then(|e| e.resource.as_ref())
            .expect("a registered block has a handle")
            .acquire()
            .expect("no destruction is in flight")
    };
    disk.put(&b, b"bbbbbbbb", false, false).await.unwrap();
    assert_eq!(
        disk.evict_to_budget().await.unwrap(),
        1,
        "the reader's block is skipped, the other clean block pays"
    );
    assert!(disk.contains(&a), "a leased block must not be evicted");
    assert!(disk.data_path(&a).is_file());
    assert!(!disk.contains(&b));
    assert_eq!(disk.total_bytes(), 8);

    // once the lease is gone the block is ordinary eviction fodder again
    drop(lease);
    let c = key("\"t\"", 2);
    disk.put(&c, b"cccccccc", false, false).await.unwrap();
    assert_eq!(disk.evict_to_budget().await.unwrap(), 1);
    assert!(
        !disk.contains(&a),
        "the LRU block goes once the lease is gone"
    );
    assert!(!disk.data_path(&a).is_file());
    assert_eq!(disk.total_bytes(), 8);
    drop(disk);
    let _ = tokio::fs::remove_dir_all(&root).await;
}

/// A block file is named by index, so the block size is part of the layout:
/// opening a directory with a different one drops its blocks instead of
/// serving old bytes at new offsets.
#[tokio::test]
async fn a_different_block_size_costs_the_cache_its_blocks() {
    let root = root();
    {
        let disk = DiskCache::open(&root, 1 << 20, 4096, metrics())
            .await
            .unwrap();
        for index in 0..4 {
            disk.put(&key("\"b\"", index), b"0123456789ab", false, false)
                .await
                .unwrap();
        }
        assert_eq!(disk.entry_count(), 4);
    }
    // written with 4 KiB blocks: reopened the same way, the blocks are there
    {
        let disk = DiskCache::open(&root, 1 << 20, 4096, metrics())
            .await
            .unwrap();
        assert_eq!(disk.entry_count(), 4, "same block size keeps the cache");
    }
    // a larger block: the same index now means another offset
    let disk = DiskCache::open(&root, 1 << 20, 8192, metrics())
        .await
        .unwrap();
    assert_eq!(disk.entry_count(), 0, "a new block size starts cold");
    assert_eq!(inspect_cache_dir(&root).unwrap().entries, 0);
    drop(disk);
    let _ = tokio::fs::remove_dir_all(&root).await;
}

#[tokio::test]
async fn invalidate_outranks_a_lease() {
    let root = root();
    let disk = DiskCache::open(&root, 64, 4096, metrics()).await.unwrap();
    let a = key("\"u\"", 0);
    disk.put(&a, b"aaaaaaaa", true, false).await.unwrap();
    let lease = {
        let index = disk.read_index();
        index
            .map
            .get(&a)
            .and_then(|e| e.resource.as_ref())
            .unwrap()
            .acquire()
            .unwrap()
    };
    assert!(disk.remove(&a).await.unwrap());
    assert!(!disk.contains(&a));
    assert!(
        !disk.data_path(&a).is_file(),
        "explicit removal is not deferred"
    );
    drop(lease);
    drop(disk);
    let _ = tokio::fs::remove_dir_all(&root).await;
}

fn key_of(file: FileId, idx: u64) -> BlockKey {
    BlockKey::new(
        file,
        s3drive_core::Revision::from_etag(Etag::new("\"c\"").unwrap()),
        idx,
    )
}

/// The CLI path, end to end on a directory: no engine is open when the pin
/// happens, and the sidecar is the only state that changes. A second pass says
/// "already pinned" instead of rewriting files, and the report a person reads
/// comes from the same scan `cache inspect` uses.
#[tokio::test]
async fn pinning_offline_flips_the_sidecars_of_one_file_only() {
    let root = root();
    let kept = FileId::from_uuid(uuid::Uuid::from_bytes([7u8; 16]));
    let other = FileId::from_uuid(uuid::Uuid::from_bytes([8u8; 16]));
    {
        let disk = DiskCache::open(&root, 4096, 4096, metrics()).await.unwrap();
        for index in 0..3u64 {
            disk.put(&key_of(kept, index), b"12345678", false, false)
                .await
                .unwrap();
        }
        disk.put(&key_of(other, 0), b"abcdefgh", false, false)
            .await
            .unwrap();
    }

    let pinned = pin_file_blocks_in_dir(&root, PinAction::Pin, &[kept]).unwrap();
    assert_eq!(pinned.blocks, 3);
    assert_eq!(pinned.changed, 3);
    assert_eq!(pinned.unchanged, 0);
    assert_eq!(pinned.skipped_dirty, 0);
    assert_eq!(pinned.bytes, 24);
    assert!(pinned.matched_anything());

    let report = inspect_cache_dir(&root).unwrap();
    assert_eq!(report.pinned_entries, 3);
    assert_eq!(report.pinned_bytes, 24, "the status numbers come from here");
    assert_eq!(report.clean_entries, 1, "the other file is untouched");

    // idempotent: nothing to rewrite the second time
    let again = pin_file_blocks_in_dir(&root, PinAction::Pin, &[kept]).unwrap();
    assert_eq!(again.changed, 0);
    assert_eq!(again.unchanged, 3);

    let cleared = pin_file_blocks_in_dir(&root, PinAction::Unpin, &[kept]).unwrap();
    assert_eq!(cleared.changed, 3);
    assert_eq!(inspect_cache_dir(&root).unwrap().pinned_entries, 0);

    // and the flags survived every rewrite as a live sidecar, not a tmp file
    let after = inspect_cache_dir(&root).unwrap();
    assert_eq!(after.entries, 4);
    assert_eq!(after.orphan_data_files, 0);
    assert_eq!(after.malformed_entries, 0);
    let _ = std::fs::remove_dir_all(&root);
}

/// A pin leaves dirty blocks alone, and a directory that was never written is
/// an empty report rather than an error -- the same shape every other offline
/// cache call has.
#[test]
fn pinning_offline_skips_dirty_blocks_and_missing_roots() {
    let root = root();
    let empty = pin_file_blocks_in_dir(&root, PinAction::Pin, &[FileId::new_v7()]).unwrap();
    assert!(!empty.matched_anything());
    let _ = std::fs::remove_dir_all(&root);

    let blocks = blocks_dir(&root);
    std::fs::create_dir_all(&blocks).unwrap();
    let file = FileId::from_uuid(uuid::Uuid::from_bytes([5u8; 16]));
    let dirty = key_of(file, 0);
    let hex = blake3::hash(b"dirty-payload").to_hex().to_string();
    std::fs::write(
        blocks.join(format!("{}.bin", dirty.fingerprint())),
        b"dirty-payload",
    )
    .unwrap();
    std::fs::write(
        blocks.join(format!("{}.meta", dirty.fingerprint())),
        format_sidecar(&dirty, 13, &hex, true, false),
    )
    .unwrap();

    let report = pin_file_blocks_in_dir(&root, PinAction::Pin, &[file]).unwrap();
    assert_eq!(report.blocks, 1);
    assert_eq!(report.changed, 0);
    assert_eq!(report.skipped_dirty, 1);
    let after = inspect_cache_dir(&root).unwrap();
    assert_eq!(after.pinned_entries, 0, "staged bytes stay unprotected");
    assert_eq!(after.dirty_entries, 1);
    let _ = std::fs::remove_dir_all(&root);
}
