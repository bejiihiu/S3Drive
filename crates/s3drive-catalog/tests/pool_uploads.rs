//! Seam multipart upload rows through the public surface: create/get/touch,
//! stale and future-stamped scans, part upsert with counter deltas, part pages
//! with markers, contiguous chunk finalization, state transitions and the
//! open-upload listing with RFC 3339 `initiated`.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use rusqlite::Connection;
use s3drive_catalog::pool::model::{
    Checksum, ChunkEncoding, ChunkId, FileRef, Protection, UploadState,
};
use s3drive_catalog::pool::uploads::{
    MAX_UPLOAD_PAGE, NewFinalizedChunk, NewUpload, NewUploadPart, UploadError, UploadListRequest,
    create_upload, delete_upload, finalized_chunk_get, initiated_rfc3339, new_upload_id,
    open_uploads, open_uploads_for_key, part_get, part_page, part_upsert, parts_of_upload,
    record_finalized_chunk, set_upload_state, stale_uploads, synthetic_part_etag, upload_chunks,
    upload_get, upload_page, upload_touch,
};
use s3drive_catalog::pool::{FederationError, PoolCatalog, PoolMeta};
use s3drive_testkit::TestDir;

const NOW: u64 = 1_700_000_000_000;
const FILE_REF: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const CHUNK_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const CHUNK_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

struct Fixture {
    catalog: PoolCatalog,
    _dir: TestDir,
}

impl Fixture {
    fn new(tag: &str) -> Self {
        let dir = TestDir::new(tag);
        let path = dir.join("catalog.db");
        let catalog = PoolCatalog::open(&path, PoolMeta::new("pool"), NOW).unwrap();
        Self { catalog, _dir: dir }
    }

    fn open_upload(&mut self, key: &str, now_ms: u64) -> String {
        let new = NewUpload {
            file_key: key.to_owned(),
            file_ref: FileRef::parse(FILE_REF).unwrap(),
            base_generation: 0,
            base_etag: None,
            chunk_size: 4,
            protection: Protection::Single,
            spool_dir: Some(format!("spool/{key}")),
        };
        self.catalog
            .write_immediate(|tx| create_upload(tx, new.clone(), now_ms))
            .unwrap()
            .upload_id
    }
}

fn checksum() -> Checksum {
    Checksum::parse("sha256:AAAA").unwrap()
}

fn chunk(text: &str) -> ChunkId {
    ChunkId::parse(text).unwrap()
}

fn part<'a>(upload_id: &'a str, number: u32, size: u64) -> NewUploadPart<'a> {
    NewUploadPart {
        upload_id,
        part_number: number,
        etag: synthetic_part_etag(&checksum()),
        size,
        checksum: checksum(),
    }
}

fn finalized(upload_id: &str, index: u64, chunk_id: &str) -> NewFinalizedChunk {
    NewFinalizedChunk {
        upload_id: upload_id.to_owned(),
        chunk_index: index,
        chunk_id: chunk(chunk_id),
        size: 4,
        checksum: checksum(),
        encoding: ChunkEncoding::Raw,
        copies: 1,
    }
}

#[test]
fn upload_ids_are_chk1_uuid_v7_and_etags_are_p_stable() {
    let id = new_upload_id();
    assert!(id.starts_with("chk1:"), "{id}");
    let uuid: uuid::Uuid = id["chk1:".len()..].parse().unwrap();
    assert_eq!(uuid.get_version_num(), 7);
    assert_ne!(new_upload_id(), new_upload_id());

    let tag = synthetic_part_etag(&checksum());
    assert_eq!(tag.len(), 18, "{tag}");
    assert!(tag.starts_with("p-"), "{tag}");
    assert!(tag[2..].chars().all(|c| c.is_ascii_hexdigit()));
    assert_eq!(tag, synthetic_part_etag(&checksum()), "deterministic");
    assert_ne!(
        tag,
        synthetic_part_etag(&Checksum::parse("sha256:BBBB").unwrap())
    );
}

#[test]
fn create_and_get_round_trip_and_defaults_are_zero() {
    let mut f = Fixture::new("pool-uploads-create");
    let id = f.open_upload("s3drive/data/f1", NOW);
    let row = f
        .catalog
        .read(|conn| upload_get(conn, &id))
        .unwrap()
        .unwrap();
    assert_eq!(row.upload_id, id);
    assert_eq!(row.file_key, "s3drive/data/f1");
    assert_eq!(row.file_ref.as_str(), FILE_REF);
    assert_eq!(row.base_generation, 0);
    assert_eq!(row.new_generation, 1);
    assert_eq!(row.base_etag, None);
    assert_eq!(row.chunk_size, 4);
    assert_eq!(row.protection, Protection::Single);
    assert_eq!(row.state, UploadState::Open);
    assert_eq!(row.bytes_received, 0);
    assert_eq!(row.chunks_finalized, 0);
    assert_eq!(row.spool_dir.as_deref(), Some("spool/s3drive/data/f1"));
    assert_eq!(row.created_at_ms, NOW);
    assert_eq!(row.touched_at_ms, NOW);

    // a full shape: base generation 2, base etag, mirror-2
    let new = NewUpload {
        file_key: "s3drive/data/f2".to_owned(),
        file_ref: FileRef::parse(FILE_REF).unwrap(),
        base_generation: 2,
        base_etag: Some("\"c2-abc\"".to_owned()),
        chunk_size: 16_777_216,
        protection: Protection::Mirror2,
        spool_dir: None,
    };
    let full = f
        .catalog
        .write_immediate(|tx| create_upload(tx, new, NOW + 1))
        .unwrap();
    assert_eq!(full.new_generation, 3);
    assert_eq!(full.base_etag.as_deref(), Some("\"c2-abc\""));
    assert_eq!(full.protection, Protection::Mirror2);
    assert_eq!(full.spool_dir, None);

    assert!(
        f.catalog
            .read(|conn| upload_get(conn, "chk1:missing"))
            .unwrap()
            .is_none()
    );
}

#[test]
fn create_refuses_bad_shape_before_the_insert() {
    let mut f = Fixture::new("pool-uploads-create-bad");
    let base = NewUpload {
        file_key: "s3drive/data/f1".to_owned(),
        file_ref: FileRef::parse(FILE_REF).unwrap(),
        base_generation: 0,
        base_etag: None,
        chunk_size: 0,
        protection: Protection::Single,
        spool_dir: None,
    };
    let refused = f
        .catalog
        .write_immediate(|tx| create_upload(tx, base.clone(), NOW))
        .unwrap_err();
    assert!(matches!(
        refused,
        UploadError::ZeroBytes { what: "chunk size" }
    ));

    let mut overflow = base.clone();
    overflow.chunk_size = 4;
    overflow.base_generation = u64::MAX;
    let refused = f
        .catalog
        .write_immediate(|tx| create_upload(tx, overflow, NOW))
        .unwrap_err();
    assert!(matches!(
        refused,
        UploadError::OutOfRange {
            field: "base_generation",
            ..
        }
    ));

    let mut bad_key = base.clone();
    bad_key.chunk_size = 4;
    bad_key.file_key = "bad\nkey".to_owned();
    let refused = f
        .catalog
        .write_immediate(|tx| create_upload(tx, bad_key, NOW))
        .unwrap_err();
    assert!(matches!(
        refused,
        UploadError::Catalog(FederationError::InvalidKey { .. })
    ));

    let mut bad_etag = base;
    bad_etag.chunk_size = 4;
    bad_etag.base_etag = Some("bad\netag".to_owned());
    let refused = f
        .catalog
        .write_immediate(|tx| create_upload(tx, bad_etag, NOW))
        .unwrap_err();
    assert!(matches!(
        refused,
        UploadError::Catalog(FederationError::InvalidKey { .. })
    ));

    // nothing written, and a rolled-back transaction leaves nothing behind
    let count: i64 = f
        .catalog
        .read(|conn| Ok(conn.query_row("SELECT COUNT(*) FROM chunk_uploads", [], |r| r.get(0))?))
        .unwrap();
    assert_eq!(count, 0);
}

#[test]
fn open_stale_and_future_scans_and_touch() {
    let mut f = Fixture::new("pool-uploads-scan");
    let old = f.open_upload("s3drive/data/a", NOW);
    let future = f.open_upload("s3drive/data/b", NOW + 10_000);
    let live = f.open_upload("s3drive/data/a", NOW + 1_000);
    let closed = f.open_upload("s3drive/data/c", NOW);
    f.catalog
        .write_immediate(|tx| set_upload_state(tx, &closed, UploadState::Completed, NOW))
        .unwrap();

    let opens = f.catalog.read(open_uploads).unwrap();
    let ids: Vec<String> = opens.iter().map(|row| row.upload_id.clone()).collect();
    assert!(ids.contains(&old) && ids.contains(&future) && ids.contains(&live));
    assert!(!ids.contains(&closed), "completed uploads are not open");

    let for_key = f
        .catalog
        .read(|conn| open_uploads_for_key(conn, "s3drive/data/a"))
        .unwrap();
    let ids: Vec<String> = for_key.iter().map(|row| row.upload_id.clone()).collect();
    assert_eq!(ids.len(), 2);
    assert!(ids.contains(&old) && ids.contains(&live));

    // stale_before = NOW+500, now = NOW+5000: `old` touched at NOW is stale,
    // `live` at NOW+1000 is inside the window, `future` at NOW+10000 is ahead
    let stale = f
        .catalog
        .read(|conn| stale_uploads(conn, NOW + 500, NOW + 5_000))
        .unwrap();
    let ids: Vec<String> = stale.iter().map(|row| row.upload_id.clone()).collect();
    assert_eq!(ids, vec![old.clone(), future.clone()]);
    assert!(!ids.contains(&live));

    // touch moves the lease forward and never backwards
    let touched = f
        .catalog
        .write_immediate(|tx| upload_touch(tx, &old, NOW + 2_000))
        .unwrap();
    assert_eq!(touched.touched_at_ms, NOW + 2_000);
    let touched = f
        .catalog
        .write_immediate(|tx| upload_touch(tx, &old, NOW + 1))
        .unwrap();
    assert_eq!(touched.touched_at_ms, NOW + 2_000);

    let stale = f
        .catalog
        .read(|conn| stale_uploads(conn, NOW + 500, NOW + 5_000))
        .unwrap();
    let ids: Vec<String> = stale.iter().map(|row| row.upload_id.clone()).collect();
    assert_eq!(ids, vec![future.clone()]);

    let refused = f
        .catalog
        .write_immediate(|tx| upload_touch(tx, &closed, NOW + 3_000))
        .unwrap_err();
    assert!(matches!(refused, UploadError::UploadNotOpen { .. }));
    let refused = f
        .catalog
        .write_immediate(|tx| upload_touch(tx, "chk1:missing", NOW))
        .unwrap_err();
    assert!(matches!(refused, UploadError::UnknownUpload { .. }));
}

#[test]
fn part_upsert_counts_deltas_replaces_and_refuses_bad_input() {
    let mut f = Fixture::new("pool-uploads-parts");
    let id = f.open_upload("s3drive/data/f1", NOW);

    let recorded = f
        .catalog
        .write_immediate(|tx| part_upsert(tx, part(&id, 1, 100), NOW + 1))
        .unwrap();
    assert_eq!(recorded.part.part_number, 1);
    assert_eq!(recorded.part.size, 100);
    assert_eq!(recorded.part.etag, synthetic_part_etag(&checksum()));
    assert_eq!(recorded.part.received_at_ms, NOW + 1);
    assert_eq!(recorded.upload.bytes_received, 100);
    assert_eq!(recorded.upload.touched_at_ms, NOW + 1);

    // part 2 arrives out of order (still recorded)
    let recorded = f
        .catalog
        .write_immediate(|tx| part_upsert(tx, part(&id, 2, 40), NOW + 2))
        .unwrap();
    assert_eq!(recorded.upload.bytes_received, 140);

    // replaying part 1 with the same size adds nothing
    let recorded = f
        .catalog
        .write_immediate(|tx| part_upsert(tx, part(&id, 1, 100), NOW + 3))
        .unwrap();
    assert_eq!(recorded.upload.bytes_received, 140);

    // replaying part 1 with a bigger size replaces the row and moves by the delta
    let recorded = f
        .catalog
        .write_immediate(|tx| part_upsert(tx, part(&id, 1, 150), NOW + 4))
        .unwrap();
    assert_eq!(recorded.upload.bytes_received, 190);
    assert_eq!(
        f.catalog
            .read(|conn| part_get(conn, &id, 1))
            .unwrap()
            .unwrap()
            .size,
        150
    );
    let parts: Vec<u32> = f
        .catalog
        .read(|conn| parts_of_upload(conn, &id))
        .unwrap()
        .into_iter()
        .map(|row| row.part_number)
        .collect();
    assert_eq!(parts, vec![1, 2]);

    // bad numbers and zero sizes are refused before the insert
    for number in [0, 10_001] {
        let refused = f
            .catalog
            .write_immediate(|tx| part_upsert(tx, part(&id, number, 10), NOW))
            .unwrap_err();
        assert!(
            matches!(refused, UploadError::InvalidPartNumber { part_number } if part_number == number),
            "{refused:?}"
        );
    }
    let refused = f
        .catalog
        .write_immediate(|tx| part_upsert(tx, part(&id, 3, 0), NOW))
        .unwrap_err();
    assert!(matches!(refused, UploadError::ZeroBytes { what: "part" }));
    let refused = f
        .catalog
        .write_immediate(|tx| part_upsert(tx, part("chk1:missing", 1, 10), NOW))
        .unwrap_err();
    assert!(matches!(refused, UploadError::UnknownUpload { .. }));

    // a closed upload takes no parts
    f.catalog
        .write_immediate(|tx| set_upload_state(tx, &id, UploadState::Aborted, NOW + 5))
        .unwrap();
    let refused = f
        .catalog
        .write_immediate(|tx| part_upsert(tx, part(&id, 3, 10), NOW + 6))
        .unwrap_err();
    assert!(matches!(refused, UploadError::UploadNotOpen { .. }));

    // the refused upserts left the counters exactly where the last good one put them
    let row = f
        .catalog
        .read(|conn| upload_get(conn, &id))
        .unwrap()
        .unwrap();
    assert_eq!(row.bytes_received, 190);
}

#[test]
fn a_part_upsert_that_fails_rolls_back_both_rows() {
    let mut f = Fixture::new("pool-uploads-rollback");
    let id = f.open_upload("s3drive/data/f1", NOW);
    let refused = f.catalog.write_immediate(|tx| {
        part_upsert(tx, part(&id, 1, 100), NOW)?;
        Err::<(), UploadError>(UploadError::ZeroBytes { what: "test" })
    });
    assert!(refused.is_err());
    assert!(
        f.catalog
            .read(|conn| part_get(conn, &id, 1))
            .unwrap()
            .is_none()
    );
    assert_eq!(
        f.catalog
            .read(|conn| upload_get(conn, &id))
            .unwrap()
            .unwrap()
            .bytes_received,
        0
    );
}

#[test]
fn part_page_walks_markers_and_reports_truncation_honestly() {
    let mut f = Fixture::new("pool-uploads-part-page");
    let id = f.open_upload("s3drive/data/f1", NOW);
    for (offset, number) in [1_u32, 2, 3, 5, 10].into_iter().enumerate() {
        f.catalog
            .write_immediate(|tx| part_upsert(tx, part(&id, number, 10), NOW + offset as u64))
            .unwrap();
    }

    let page = f
        .catalog
        .read_with(|conn| part_page(conn, &id, None, 2))
        .unwrap();
    let numbers: Vec<u32> = page.parts.iter().map(|row| row.part_number).collect();
    assert_eq!(numbers, vec![1, 2]);
    assert!(page.is_truncated);
    assert_eq!(page.next_marker, Some(2));

    let page = f
        .catalog
        .read_with(|conn| part_page(conn, &id, page.next_marker, 2))
        .unwrap();
    let numbers: Vec<u32> = page.parts.iter().map(|row| row.part_number).collect();
    assert_eq!(numbers, vec![3, 5]);
    assert!(page.is_truncated);
    assert_eq!(page.next_marker, Some(5));

    let page = f
        .catalog
        .read_with(|conn| part_page(conn, &id, page.next_marker, 2))
        .unwrap();
    let numbers: Vec<u32> = page.parts.iter().map(|row| row.part_number).collect();
    assert_eq!(numbers, vec![10]);
    assert!(!page.is_truncated);
    assert_eq!(page.next_marker, None);

    // an exactly-full page is not truncated
    let page = f
        .catalog
        .read_with(|conn| part_page(conn, &id, None, 5))
        .unwrap();
    assert_eq!(page.parts.len(), 5);
    assert!(!page.is_truncated);
    assert_eq!(page.next_marker, None);

    for bad in [0, MAX_UPLOAD_PAGE + 1] {
        let refused = f
            .catalog
            .read_with(|conn| part_page(conn, &id, None, bad))
            .unwrap_err();
        assert!(matches!(refused, UploadError::InvalidPageSize { .. }));
    }
    let refused = f
        .catalog
        .read_with(|conn| part_page(conn, "chk1:missing", None, 10))
        .unwrap_err();
    assert!(matches!(refused, UploadError::UnknownUpload { .. }));
}

#[test]
fn finalized_chunks_advance_the_contiguous_prefix() {
    let mut f = Fixture::new("pool-uploads-chunks");
    let id = f.open_upload("s3drive/data/f1", NOW);

    let upload = f
        .catalog
        .write_immediate(|tx| record_finalized_chunk(tx, finalized(&id, 0, CHUNK_A), NOW + 1))
        .unwrap();
    assert_eq!(upload.chunks_finalized, 1);
    assert_eq!(upload.touched_at_ms, NOW + 1);
    let upload = f
        .catalog
        .write_immediate(|tx| record_finalized_chunk(tx, finalized(&id, 1, CHUNK_B), NOW + 2))
        .unwrap();
    assert_eq!(upload.chunks_finalized, 2);

    // repeating index 0 with identical bytes is idempotent
    let upload = f
        .catalog
        .write_immediate(|tx| record_finalized_chunk(tx, finalized(&id, 0, CHUNK_A), NOW + 3))
        .unwrap();
    assert_eq!(upload.chunks_finalized, 2);
    assert_eq!(
        upload.touched_at_ms,
        NOW + 2,
        "idempotent repeat does not touch"
    );
    // ... with different bytes is a conflict
    let refused = f
        .catalog
        .write_immediate(|tx| record_finalized_chunk(tx, finalized(&id, 0, CHUNK_B), NOW + 4))
        .unwrap_err();
    assert!(matches!(
        refused,
        UploadError::ChunkConflict { chunk_index: 0, .. }
    ));

    // index 3 while 2 is expected is a gap
    let refused = f
        .catalog
        .write_immediate(|tx| record_finalized_chunk(tx, finalized(&id, 3, CHUNK_A), NOW + 5))
        .unwrap_err();
    assert!(matches!(
        refused,
        UploadError::ChunkGap {
            expected: 2,
            got: 3,
            ..
        }
    ));

    let chunks = f.catalog.read(|conn| upload_chunks(conn, &id)).unwrap();
    assert_eq!(chunks.len(), 2);
    assert_eq!(chunks[0].chunk_index, 0);
    assert_eq!(chunks[0].chunk_id.as_str(), CHUNK_A);
    assert_eq!(chunks[0].encoding, ChunkEncoding::Raw);
    assert_eq!(chunks[0].copies, 1);
    let stored = f
        .catalog
        .read(|conn| finalized_chunk_get(conn, &id, 1))
        .unwrap()
        .unwrap();
    assert_eq!(stored.chunk_id.as_str(), CHUNK_B);
    assert!(
        f.catalog
            .read(|conn| finalized_chunk_get(conn, &id, 9))
            .unwrap()
            .is_none()
    );

    // validation refusals
    let zero = NewFinalizedChunk {
        size: 0,
        ..finalized(&id, 2, CHUNK_A)
    };
    let refused = f
        .catalog
        .write_immediate(|tx| record_finalized_chunk(tx, zero, NOW))
        .unwrap_err();
    assert!(matches!(refused, UploadError::ZeroBytes { what: "chunk" }));
    let ec_two = NewFinalizedChunk {
        encoding: ChunkEncoding::Ec42,
        copies: 2,
        ..finalized(&id, 2, CHUNK_A)
    };
    let refused = f
        .catalog
        .write_immediate(|tx| record_finalized_chunk(tx, ec_two, NOW))
        .unwrap_err();
    assert!(matches!(refused, UploadError::InvalidCopies { .. }));
    let copies_three = NewFinalizedChunk {
        copies: 3,
        ..finalized(&id, 2, CHUNK_A)
    };
    let refused = f
        .catalog
        .write_immediate(|tx| record_finalized_chunk(tx, copies_three, NOW))
        .unwrap_err();
    assert!(matches!(refused, UploadError::InvalidCopies { .. }));
    // ec with one copy is fine
    let ec_one = NewFinalizedChunk {
        encoding: ChunkEncoding::Ec42,
        copies: 1,
        ..finalized(&id, 2, CHUNK_A)
    };
    let upload = f
        .catalog
        .write_immediate(|tx| record_finalized_chunk(tx, ec_one, NOW + 6))
        .unwrap();
    assert_eq!(upload.chunks_finalized, 3);
}

#[test]
fn state_machine_and_delete_cascade() {
    let mut f = Fixture::new("pool-uploads-state");
    let id = f.open_upload("s3drive/data/f1", NOW);

    let completed = f
        .catalog
        .write_immediate(|tx| set_upload_state(tx, &id, UploadState::Completed, NOW + 1))
        .unwrap();
    assert_eq!(completed.state, UploadState::Completed);
    assert_eq!(completed.touched_at_ms, NOW + 1);

    // terminal states never move
    for to in [
        UploadState::Open,
        UploadState::Aborted,
        UploadState::Completed,
    ] {
        let refused = f
            .catalog
            .write_immediate(|tx| set_upload_state(tx, &id, to, NOW + 2))
            .unwrap_err();
        assert!(
            matches!(refused, UploadError::InvalidTransition { .. }),
            "{to:?}: {refused:?}"
        );
    }

    let second = f.open_upload("s3drive/data/f2", NOW);
    let aborted = f
        .catalog
        .write_immediate(|tx| set_upload_state(tx, &second, UploadState::Aborted, NOW + 3))
        .unwrap();
    assert_eq!(aborted.state, UploadState::Aborted);
    let refused = f
        .catalog
        .write_immediate(|tx| set_upload_state(tx, &second, UploadState::Completed, NOW + 4))
        .unwrap_err();
    assert!(matches!(refused, UploadError::InvalidTransition { .. }));

    let refused = f
        .catalog
        .write_immediate(|tx| set_upload_state(tx, "chk1:missing", UploadState::Aborted, NOW))
        .unwrap_err();
    assert!(matches!(refused, UploadError::UnknownUpload { .. }));

    // delete takes parts and finalized chunks along
    let third = f.open_upload("s3drive/data/f3", NOW);
    f.catalog
        .write_immediate(|tx| part_upsert(tx, part(&third, 1, 10), NOW))
        .unwrap();
    f.catalog
        .write_immediate(|tx| record_finalized_chunk(tx, finalized(&third, 0, CHUNK_A), NOW))
        .unwrap();
    assert!(f.catalog.read(|conn| delete_upload(conn, &third)).unwrap());
    assert!(!f.catalog.read(|conn| delete_upload(conn, &third)).unwrap());
    assert!(
        f.catalog
            .read(|conn| upload_get(conn, &third))
            .unwrap()
            .is_none()
    );
    assert!(
        f.catalog
            .read(|conn| parts_of_upload(conn, &third))
            .unwrap()
            .is_empty()
    );
    assert!(
        f.catalog
            .read(|conn| upload_chunks(conn, &third))
            .unwrap()
            .is_empty()
    );
}

#[test]
fn upload_page_filters_pages_and_stamps_rfc3339_initiated() {
    let mut f = Fixture::new("pool-uploads-page");
    // a known instant: 1_797_724_800_000 ms = 2026-12-20T00:00:00Z
    let known = 1_797_724_800_000;
    let first = f.open_upload("s3drive/data/a1", known);
    let second = f.open_upload("s3drive/data/a2", known + 1_000);
    let third = f.open_upload("foreign/m1/b", known + 2_000);
    let closed = f.open_upload("s3drive/data/a3", known);
    f.catalog
        .write_immediate(|tx| set_upload_state(tx, &closed, UploadState::Aborted, known))
        .unwrap();

    let page = f
        .catalog
        .read_with(|conn| {
            upload_page(
                conn,
                UploadListRequest {
                    prefix: "s3drive/data/",
                    after_upload_id: None,
                    max_uploads: 10,
                },
            )
        })
        .unwrap();
    assert!(!page.is_truncated);
    assert_eq!(page.next_marker, None);
    let ids: Vec<String> = page
        .uploads
        .iter()
        .map(|s| s.upload.upload_id.clone())
        .collect();
    assert_eq!(ids.len(), 2);
    assert!(ids.contains(&first) && ids.contains(&second));
    assert!(!ids.contains(&third) && !ids.contains(&closed));
    let by_id = |id: &str| {
        page.uploads
            .iter()
            .find(|s| s.upload.upload_id == id)
            .unwrap()
            .clone()
    };
    assert_eq!(by_id(&first).initiated, "2026-12-20T00:00:00Z");
    assert_eq!(by_id(&second).initiated, "2026-12-20T00:00:01Z");

    // empty prefix lists every open upload regardless of key
    let all = f
        .catalog
        .read_with(|conn| {
            upload_page(
                conn,
                UploadListRequest {
                    prefix: "",
                    after_upload_id: None,
                    max_uploads: 10,
                },
            )
        })
        .unwrap();
    assert_eq!(all.uploads.len(), 3);

    // page size 2 over 3 uploads: truncated, marker walks to the end
    let mut seen = Vec::new();
    let mut marker: Option<String> = None;
    loop {
        let page = f
            .catalog
            .read_with(|conn| {
                upload_page(
                    conn,
                    UploadListRequest {
                        prefix: "",
                        after_upload_id: marker.as_deref(),
                        max_uploads: 2,
                    },
                )
            })
            .unwrap();
        for summary in &page.uploads {
            seen.push(summary.upload.upload_id.clone());
        }
        if !page.is_truncated {
            assert_eq!(page.next_marker, None);
            break;
        }
        marker = page.next_marker;
        assert!(marker.is_some());
    }
    seen.sort();
    let mut expected = vec![first, second, third];
    expected.sort();
    assert_eq!(seen, expected);

    let refused = f
        .catalog
        .read_with(|conn| {
            upload_page(
                conn,
                UploadListRequest {
                    prefix: "",
                    after_upload_id: None,
                    max_uploads: 0,
                },
            )
        })
        .unwrap_err();
    assert!(matches!(refused, UploadError::InvalidPageSize { .. }));
    let refused = f
        .catalog
        .read_with(|conn| {
            upload_page(
                conn,
                UploadListRequest {
                    prefix: "bad\nprefix",
                    after_upload_id: None,
                    max_uploads: 10,
                },
            )
        })
        .unwrap_err();
    assert!(matches!(
        refused,
        UploadError::Catalog(FederationError::InvalidKey { .. })
    ));
}

#[test]
fn initiated_and_open_uploads_stay_inside_the_catalog() {
    let mut f = Fixture::new("pool-uploads-initiated");
    let id = f.open_upload("s3drive/data/f1", 0);
    let row = f
        .catalog
        .read(|conn| upload_get(conn, &id))
        .unwrap()
        .unwrap();
    assert_eq!(initiated_rfc3339(&row), "1970-01-01T00:00:00Z");

    // the raw Connection sees the same committed state (WAL readers included)
    let conn = Connection::open(f.catalog.path().unwrap()).unwrap();
    let seen = open_uploads(&conn).unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].upload_id, id);
}
