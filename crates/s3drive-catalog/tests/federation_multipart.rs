//! The upload map and the `fed1:<member>:<raw>` codec, through their public
//! surface: every refusal the codec has by name, the property that an accepted
//! key always decodes back to the pair it was built from, and the lifecycle of a
//! row — begin, part by part, end — with `bytes_reserved` checked against the
//! ledger the member's free number is computed from.
//!
//! The map is written through a second connection to the same file, exactly the
//! way `federation_objects.rs` does it: the write paths take a `&mut Transaction`
//! and WAL is what lets this connection write while `PoolCatalog` holds the file.
//! `_dir` is the last field of the fixture on purpose — the tree goes away only
//! after both connections are closed.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::{Connection, Transaction, TransactionBehavior, params};
use s3drive_catalog::federation::multipart::{
    BegunUpload, MultipartBegin, MultipartError, UPLOAD_KEY_VERSION, decode_upload_id,
    encode_upload_id, multipart_begin, multipart_end, multipart_get, multipart_touch,
    open_uploads_for_key, part_ceiling, stale_uploads,
};
use s3drive_catalog::federation::{MultipartRow, PoolCatalog, PoolMeta, validate_member_id};
use s3drive_core::{MAX_PART_NUMBER, PartNumber};
use s3drive_pool::{Endpoint, HostPolicy, MemberId, MemberSet, MemberSpec, ProviderKind};
use s3drive_testkit::TestDir;

/// A fixed, late timestamp: big enough that `now - grace` is still positive, so a
/// cutoff is arithmetic a reader can check by hand.
const NOW: u64 = 1_700_000_000_000;

/// One catalog on a file, plus the connection the tests write through.
struct Fixture {
    catalog: PoolCatalog,
    db: Connection,
    path: PathBuf,
    _dir: TestDir,
}

impl Fixture {
    fn new(tag: &str) -> Self {
        let dir = TestDir::new(tag);
        let path = dir.join("catalog.db");
        let catalog = PoolCatalog::open(&path, PoolMeta::new("test-pool"), 1_000).unwrap();
        let db = Connection::open(&path).unwrap();
        // the second connection needs the invariants the catalog relies on
        db.pragma_update(None, "foreign_keys", "ON").unwrap();
        db.busy_timeout(Duration::from_secs(5)).unwrap();
        let fixture = Self {
            catalog,
            db,
            path,
            _dir: dir,
        };
        fixture.member("aws");
        fixture.member("r2");
        fixture
    }

    fn member(&self, id: &str) {
        register_member(&self.path, "test-pool", id);
        self.db
            .execute(
                "INSERT INTO capacity(member_id, indexed_used) VALUES (?1, 0)",
                params![id],
            )
            .unwrap();
    }

    fn write(&mut self) -> Transaction<'_> {
        self.db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap()
    }

    /// What the ledger says this member holds: live reservations plus every
    /// `multipart.bytes_reserved` row. This is the number `Free` is computed from,
    /// so a begun upload has to move it and an ended one has to move it back.
    fn reserved_by_ledger(&self, member: &str) -> u64 {
        let row = self
            .catalog
            .member_capacities()
            .unwrap()
            .into_iter()
            .find(|row| row.member_id == member)
            .expect("the member is in the catalog");
        row.reserved_bytes
    }

    fn multipart_rows(&self) -> u64 {
        self.db
            .query_row("SELECT COUNT(*) FROM multipart", [], |row| {
                row.get::<_, i64>(0)
            })
            .map(|value| u64::try_from(value).unwrap())
            .unwrap()
    }

    fn reservation_rows(&self) -> u64 {
        self.db
            .query_row("SELECT COUNT(*) FROM reservations", [], |row| {
                row.get::<_, i64>(0)
            })
            .map(|value| u64::try_from(value).unwrap())
            .unwrap()
    }

    fn get(&self, upload_key: &str) -> Option<MultipartRow> {
        multipart_get(&self.db, upload_key).unwrap()
    }

    fn open_for(&self, object_key: &str) -> Vec<MultipartRow> {
        open_uploads_for_key(&self.db, object_key).unwrap()
    }
}

/// A begin for `aws` with no layout and a claim of `bytes`.
fn begin<'a>(
    upload_key: &'a str,
    object_key: &'a str,
    member: &'a str,
    physical: &'a str,
    bytes: u64,
) -> MultipartBegin<'a> {
    MultipartBegin::new(upload_key, object_key, member, physical, bytes)
}

fn part(number: u32) -> PartNumber {
    PartNumber::new(number).unwrap()
}

/// Begin and commit in one go: the ordinary way the store opens an upload.
fn begin_committed(f: &mut Fixture, request: MultipartBegin<'_>, now_ms: u64) -> BegunUpload {
    let tx = f.write();
    let begun = multipart_begin(&tx, request, now_ms).unwrap();
    tx.commit().unwrap();
    begun
}

/// Touch and commit.
fn touch_committed(
    f: &mut Fixture,
    upload_key: &str,
    number: u32,
    added: u64,
    now_ms: u64,
) -> MultipartRow {
    let tx = f.write();
    let row = multipart_touch(&tx, upload_key, part(number), added, now_ms).unwrap();
    tx.commit().unwrap();
    row
}

// ---------------------------------------------------------------------------
// the codec
// ---------------------------------------------------------------------------

#[test]
fn the_codec_round_trips_the_documented_shape() {
    let cases = [
        ("aws", "upload-1"),
        // a colon-heavy raw id round-trips: only the first two separators count
        ("aws", "a:b:c"),
        ("r2", "u:2::4"),
        // the raw id is the provider's string, so spaces and unicode survive
        ("r2", "part session/2 + more"),
        ("aws", "загрузка"),
        ("gpu.01", "🔵:x"),
        ("a", ":"),
    ];
    for (member, raw) in cases {
        let key = encode_upload_id(member, raw).unwrap();
        assert_eq!(key, format!("{UPLOAD_KEY_VERSION}:{member}:{raw}"));
        assert_eq!(
            decode_upload_id(&key).unwrap(),
            (member.to_owned(), raw.to_owned())
        );
    }
}

#[test]
fn the_codec_refuses_everything_else_by_name() {
    // no separator at all: not an upload key, whatever else it is
    for text in ["", "aws", "fed1"] {
        assert!(
            matches!(
                decode_upload_id(text),
                Err(s3drive_catalog::federation::multipart::UploadKeyError::NotAnUploadKey { .. })
            ),
            "{text:?} should be NotAnUploadKey"
        );
    }

    // anything with a separator is read as version + rest, and a version this
    // build does not write is refused as such — including `fed` and `aws:…`
    for text in [
        "fed0:aws:u",
        "fed2:aws:u",
        "fed:aws:u",
        "fed10:aws:u",
        "aws:upload-1",
        "not fed1:aws:x",
    ] {
        assert!(
            matches!(
                decode_upload_id(text),
                Err(s3drive_catalog::federation::multipart::UploadKeyError::UnknownVersion { .. })
            ),
            "{text:?} should be UnknownVersion"
        );
    }

    // the member is never separated from the raw id
    for text in ["fed1:", "fed1:aws"] {
        assert!(
            matches!(
                decode_upload_id(text),
                Err(
                    s3drive_catalog::federation::multipart::UploadKeyError::MissingSeparator { .. }
                )
            ),
            "{text:?} should be MissingSeparator"
        );
    }

    assert!(matches!(
        decode_upload_id("fed1::upload-1"),
        Err(s3drive_catalog::federation::multipart::UploadKeyError::EmptyMember)
    ));
    assert!(matches!(
        decode_upload_id("fed1:aws:"),
        Err(s3drive_catalog::federation::multipart::UploadKeyError::EmptyRawId)
    ));

    // a member the pool cannot spell
    assert!(matches!(
        decode_upload_id("fed1:AWS:u"),
        Err(s3drive_catalog::federation::multipart::UploadKeyError::InvalidMember { .. })
    ));
    assert!(matches!(
        decode_upload_id("fed1:.aws:u"),
        Err(s3drive_catalog::federation::multipart::UploadKeyError::InvalidMember { .. })
    ));

    // a raw id with a control character would forge a log line
    assert!(matches!(
        decode_upload_id("fed1:aws:a\u{7}b"),
        Err(s3drive_catalog::federation::multipart::UploadKeyError::RawIdHoldsControl)
    ));

    // a key longer than the catalog's key ceiling
    let long = "u".repeat(1_100);
    assert!(matches!(
        decode_upload_id(&format!("fed1:aws:{long}")),
        Err(s3drive_catalog::federation::multipart::UploadKeyError::TooLong { .. })
    ));

    // encode refuses the same shapes from the other side
    assert!(matches!(
        encode_upload_id("", "u"),
        Err(s3drive_catalog::federation::multipart::UploadKeyError::EmptyMember)
    ));
    assert!(matches!(
        encode_upload_id("aws", ""),
        Err(s3drive_catalog::federation::multipart::UploadKeyError::EmptyRawId)
    ));
    // a member holding the separator would encode to a key that decodes to a
    // *different* member, which is the one way this codec could silently lie
    assert!(matches!(
        encode_upload_id("aws:r2", "u"),
        Err(s3drive_catalog::federation::multipart::UploadKeyError::MemberHoldsSeparator { .. })
    ));
    assert!(matches!(
        encode_upload_id("AWS", "u"),
        Err(s3drive_catalog::federation::multipart::UploadKeyError::InvalidMember { .. })
    ));
    assert!(matches!(
        encode_upload_id("aws", "u\n"),
        Err(s3drive_catalog::federation::multipart::UploadKeyError::RawIdHoldsControl)
    ));
    assert!(matches!(
        encode_upload_id("aws", &long),
        Err(s3drive_catalog::federation::multipart::UploadKeyError::TooLong { .. })
    ));
}

/// A tiny seeded generator, not proptest: this crate's manifest has no property
/// crate on the commit this lands on, and the codec's interesting inputs are an
/// alphabet (separators, dots, empty strings, control characters, unicode), not
/// search-shaped. A fixed seed range keeps every failure reproducible.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed | 1)
    }

    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, bound: usize) -> usize {
        usize::try_from(self.next() % u64::try_from(bound).unwrap()).unwrap()
    }
}

const ALPHABET: &[char] = &[
    'a', 'z', '0', '9', '.', '_', '-', ':', ':', '/', ' ', '\u{7}', 'é', '🔵', '"',
];

fn random_text(rng: &mut Rng) -> String {
    let len = rng.below(20);
    (0..len)
        .map(|_| ALPHABET[rng.below(ALPHABET.len())])
        .collect()
}

fn legal_member(text: &str) -> bool {
    !text.is_empty() && !text.contains(':') && validate_member_id(text).is_ok()
}

fn legal_raw(text: &str) -> bool {
    !text.is_empty() && !text.chars().any(char::is_control)
}

#[test]
fn the_codec_is_total_over_the_documented_shape_and_refuses_the_rest() {
    for round in 0..4_000_u64 {
        let mut rng = Rng::new(round.wrapping_mul(0x9E37_79B9_7F4A_7C15).wrapping_add(11));

        // encode accepts exactly the pairs the rules allow, and what it accepts
        // decodes back to the same pair — the codec never rewrites a member or a
        // raw id on the way through
        let member = random_text(&mut rng);
        let raw = random_text(&mut rng);
        match encode_upload_id(&member, &raw) {
            Ok(key) => {
                assert!(
                    legal_member(&member) && legal_raw(&raw),
                    "encoded {member:?}/{raw:?}"
                );
                assert_eq!(
                    decode_upload_id(&key).unwrap(),
                    (member.clone(), raw.clone()),
                    "round trip of {key:?}"
                );
                assert_eq!(
                    encode_upload_id(&member, &raw).unwrap(),
                    key,
                    "encoding is deterministic"
                );
            }
            Err(_) => assert!(
                !(legal_member(&member) && legal_raw(&raw)),
                "refused a legal pair {member:?} / {raw:?}"
            ),
        }

        // decode accepts a key only when it is the canonical spelling of the pair
        // it reports, and a well-formed key is never refused
        let text = random_text(&mut rng);
        if let Ok((decoded_member, decoded_raw)) = decode_upload_id(&text) {
            assert_eq!(
                text,
                format!("{UPLOAD_KEY_VERSION}:{decoded_member}:{decoded_raw}")
            );
            assert!(legal_member(&decoded_member) && legal_raw(&decoded_raw));
        }

        // the string means the first-two-colons split, whatever the pair it was
        // built from looked like: that is the whole grammar, so the oracle is the
        // split itself and not the pair we generated
        let member = random_text(&mut rng);
        let raw = random_text(&mut rng);
        let wrapped = format!("{UPLOAD_KEY_VERSION}:{member}:{raw}");
        let expected = wrapped
            .strip_prefix("fed1:")
            .and_then(|rest| rest.split_once(':'))
            .expect("the wrapper always has both separators");
        let shaped = legal_member(expected.0) && legal_raw(expected.1) && wrapped.len() <= 1_024;
        match decode_upload_id(&wrapped) {
            Ok(pair) => {
                assert!(shaped, "accepted an out-of-shape key {wrapped:?}");
                assert_eq!(
                    pair,
                    (expected.0.to_owned(), expected.1.to_owned()),
                    "decoded {wrapped:?} into the wrong pair"
                );
            }
            Err(_) => assert!(!shaped, "refused a well-shaped key {wrapped:?}"),
        }
    }
}

// ---------------------------------------------------------------------------
// the map
// ---------------------------------------------------------------------------

#[test]
fn begin_touch_end_keeps_bytes_reserved_truthful() {
    let mut f = Fixture::new("mp-lifecycle");
    let key = encode_upload_id("aws", "upload-1").unwrap();

    let begun = begin_committed(
        &mut f,
        begin(&key, "docs/big.bin", "aws", "data/aws/obj-7", 1_024),
        NOW,
    );
    assert!(begun.replaced.is_none());
    assert_eq!(begun.row.bytes_reserved, 1_024);
    assert_eq!(begun.row.started_at_ms, NOW);
    assert_eq!(begun.row.touched_at_ms, NOW);
    assert_eq!(begun.row.member_id, "aws");
    assert_eq!(begun.row.object_key, "docs/big.bin");
    // the claim is live the moment the row is: the ledger counts it against the
    // member's free number, which is the whole point of reserving at begin
    assert_eq!(f.reserved_by_ledger("aws"), 1_024);
    assert_eq!(f.reserved_by_ledger("r2"), 0);

    // two parts land: the claim grows by exactly what they weigh
    let after_one = touch_committed(&mut f, &key, 1, 1_024, NOW + 10);
    assert_eq!(after_one.bytes_reserved, 2_048);
    assert_eq!(after_one.touched_at_ms, NOW + 10);
    let after_two = touch_committed(&mut f, &key, 2, 512, NOW + 20);
    assert_eq!(after_two.bytes_reserved, 2_560);
    assert_eq!(f.reserved_by_ledger("aws"), 2_560);

    // a part of nothing still refreshes the stamp: a stalled-then-resumed upload
    // must not look stale
    let idle = touch_committed(&mut f, &key, 3, 0, NOW + 30);
    assert_eq!(idle.bytes_reserved, 2_560);
    assert_eq!(idle.touched_at_ms, NOW + 30);

    // a clock that jumps back does not shorten the lease, same rule the ledger's
    // own touch follows
    let backwards = touch_committed(&mut f, &key, 3, 0, NOW + 5);
    assert_eq!(backwards.touched_at_ms, NOW + 30);

    let stored = f.get(&key).expect("the row is there");
    assert_eq!(stored.bytes_reserved, 2_560);
    assert_eq!(stored.started_at_ms, NOW);

    let tx = f.write();
    let ended = multipart_end(&tx, &key)
        .unwrap()
        .expect("the row was there");
    tx.commit().unwrap();
    // end hands back exactly what it released, so the caller can log the claim it
    // gave up and no arithmetic has to be redone by hand
    assert_eq!(ended.bytes_reserved, 2_560);
    assert!(f.get(&key).is_none());
    assert_eq!(f.reserved_by_ledger("aws"), 0);
}

#[test]
fn a_complete_releases_the_remainder_and_leaves_nothing_behind() {
    let mut f = Fixture::new("mp-complete");
    let key = encode_upload_id("aws", "upload-2").unwrap();
    let request = begin(&key, "docs/big.bin", "aws", "data/aws/obj-8", 4_096)
        .with_layout(1_024, 3_072)
        .expecting(4);
    let begun = begin_committed(&mut f, request, NOW);
    assert_eq!(begun.row.layout_part_size, Some(1_024));
    assert_eq!(begun.row.layout_object_size, Some(3_072));
    assert_eq!(begun.row.expected_version, Some(4));

    touch_committed(&mut f, &key, 1, 1_024, NOW + 10);
    touch_committed(&mut f, &key, 2, 1_024, NOW + 20);
    assert_eq!(f.reserved_by_ledger("aws"), 6_144);

    // the complete: one transaction that writes the object and forgets the upload
    let tx = f.write();
    let released = multipart_end(&tx, &key)
        .unwrap()
        .expect("the row was there");
    tx.commit().unwrap();
    assert_eq!(released.bytes_reserved, 6_144);
    assert_eq!(released.physical_key, "data/aws/obj-8");
    assert_eq!(f.reserved_by_ledger("aws"), 0);
    assert_eq!(f.multipart_rows(), 0);
    assert!(f.open_for("docs/big.bin").is_empty());
}

#[test]
fn an_aborted_upload_leaves_no_rows() {
    let mut f = Fixture::new("mp-abort");
    let key = encode_upload_id("r2", "upload-3").unwrap();
    begin_committed(
        &mut f,
        begin(&key, "docs/other.bin", "r2", "data/r2/obj-9", 2_048),
        NOW,
    );
    touch_committed(&mut f, &key, 1, 2_048, NOW + 10);
    assert_eq!(f.reserved_by_ledger("r2"), 4_096);

    let tx = f.write();
    assert!(multipart_end(&tx, &key).unwrap().is_some());
    // and it is idempotent: a sweep that already ended it is not an error, the
    // caller is not told it did something twice
    assert!(multipart_end(&tx, &key).unwrap().is_none());
    tx.commit().unwrap();

    assert_eq!(f.multipart_rows(), 0);
    // an upload claims its bytes in its own row, so aborting takes the claim with
    // it and leaves no reservation behind
    assert_eq!(f.reservation_rows(), 0);
    assert_eq!(f.reserved_by_ledger("r2"), 0);
}

#[test]
fn open_uploads_for_key_finds_a_crashed_writers_upload() {
    let mut f = Fixture::new("mp-crash");
    let first = encode_upload_id("aws", "upload-4").unwrap();
    let second = encode_upload_id("aws", "upload-5").unwrap();
    begin_committed(
        &mut f,
        begin(&first, "docs/big.bin", "aws", "data/aws/obj-10", 500),
        NOW,
    );
    touch_committed(&mut f, &first, 1, 500, NOW + 10);
    begin_committed(
        &mut f,
        begin(&second, "docs/other.bin", "aws", "data/aws/obj-11", 700),
        NOW,
    );
    // nothing ended: the writer died here

    // a fresh connection, the way the next mount sees the file
    drop(f.db);
    let reopened = Connection::open(&f.path).unwrap();
    let found = open_uploads_for_key(&reopened, "docs/big.bin").unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].upload_key, first);
    assert_eq!(found[0].bytes_reserved, 1_000);

    // the resume query is per key and ordered, so a sweep is deterministic
    let stale = stale_uploads(&reopened, NOW + 5, NOW + 60).unwrap();
    assert_eq!(
        stale.len(),
        1,
        "only the upload nobody touched after the cutoff"
    );
    assert_eq!(stale[0].upload_key, second);
}

#[test]
fn stale_detection_counts_a_future_stamp_and_an_old_one() {
    let mut f = Fixture::new("mp-stale");
    let old = encode_upload_id("aws", "upload-old").unwrap();
    let fresh = encode_upload_id("aws", "upload-fresh").unwrap();
    let future = encode_upload_id("aws", "upload-future").unwrap();

    begin_committed(
        &mut f,
        begin(&old, "docs/a", "aws", "data/aws/a", 10),
        NOW - 100_000,
    );
    begin_committed(
        &mut f,
        begin(&fresh, "docs/b", "aws", "data/aws/b", 10),
        NOW - 1_000,
    );
    // a stamp in the future is stale too: this repo has already paid for a
    // recovery pass that could not see one
    begin_committed(
        &mut f,
        begin(&future, "docs/c", "aws", "data/aws/c", 10),
        NOW + 60_000,
    );

    let stale = stale_uploads(&f.db, NOW - 60_000, NOW).unwrap();
    let keys: Vec<&str> = stale.iter().map(|row| row.upload_key.as_str()).collect();
    assert_eq!(keys, vec![old.as_str(), future.as_str()]);

    // a row exactly at the cutoff survives: only strictly older ones go, the same
    // boundary the ledger's sweep uses
    let boundary = stale_uploads(&f.db, NOW - 1_000, NOW).unwrap();
    assert_eq!(boundary.len(), 2, "fresh sits exactly on the cutoff");

    // nothing older than the oldest stamp is stale
    assert!(stale_uploads(&f.db, 0, NOW).unwrap().len() <= 1);
}

#[test]
fn two_uploads_for_one_key_are_refused_unless_asked_to_replace() {
    let mut f = Fixture::new("mp-one-open");
    let first = encode_upload_id("aws", "upload-6").unwrap();
    let second = encode_upload_id("aws", "upload-7").unwrap();
    begin_committed(
        &mut f,
        begin(&first, "docs/big.bin", "aws", "data/aws/obj-12", 300),
        NOW,
    );

    let tx = f.write();
    let refused = multipart_begin(
        &tx,
        begin(&second, "docs/big.bin", "aws", "data/aws/obj-12", 400),
        NOW + 5,
    )
    .unwrap_err();
    tx.rollback().unwrap();
    assert!(matches!(
        refused,
        MultipartError::UploadAlreadyOpen { ref upload_key, .. }
            if *upload_key == format!("\"{first}\"")
    ));

    // a different object is fine: the rule is one open upload per key, not per
    // member
    begin_committed(
        &mut f,
        begin(&second, "docs/small.bin", "aws", "data/aws/obj-13", 400),
        NOW,
    );
    assert_eq!(f.multipart_rows(), 2);

    // asking to replace clears the old row and its claim in the same transaction,
    // and hands the caller the row so it can abort that upload at the member
    let third = encode_upload_id("aws", "upload-8").unwrap();
    let tx = f.write();
    let begun = multipart_begin(
        &tx,
        begin(&third, "docs/big.bin", "aws", "data/aws/obj-12", 500).replacing_open_upload(),
        NOW + 10,
    )
    .unwrap();
    tx.commit().unwrap();
    let replaced = begun.replaced.expect("the old row comes back");
    assert_eq!(replaced.upload_key, first);
    assert_eq!(replaced.bytes_reserved, 300);
    assert!(f.get(&first).is_none());
    // 400 for docs/small.bin + 500 for the fresh upload: the replaced claim is gone
    assert_eq!(f.reserved_by_ledger("aws"), 900);

    // the same upload key twice is a wiring bug, not a second upload
    let tx = f.write();
    let duplicate = multipart_begin(
        &tx,
        begin(&third, "docs/another.bin", "aws", "data/aws/obj-12", 100),
        NOW + 20,
    )
    .unwrap_err();
    tx.rollback().unwrap();
    assert!(matches!(
        duplicate,
        MultipartError::DuplicateUploadKey { ref upload_key }
            if *upload_key == format!("\"{third}\"")
    ));
}

#[test]
fn a_part_past_the_recorded_ceiling_is_refused_without_asking_the_member() {
    let mut f = Fixture::new("mp-parts");
    let key = encode_upload_id("aws", "upload-9").unwrap();
    // a 3 072-byte object cut at 1 024 is three parts, and the map knows it
    begin_committed(
        &mut f,
        begin(&key, "docs/big.bin", "aws", "data/aws/obj-14", 1_024).with_layout(1_024, 3_072),
        NOW,
    );
    assert_eq!(part_ceiling(&f.get(&key).unwrap()), 3);

    touch_committed(&mut f, &key, 3, 1_024, NOW + 10);

    let tx = f.write();
    let refused = multipart_touch(&tx, &key, part(4), 1_024, NOW + 20).unwrap_err();
    tx.rollback().unwrap();
    assert!(matches!(
        refused,
        MultipartError::PartOutOfRange {
            part_number: 4,
            ceiling: 3
        }
    ));

    // an upload with no layout is bounded by the provider ceiling only, because
    // that is all the map was told
    let loose = encode_upload_id("aws", "upload-10").unwrap();
    begin_committed(
        &mut f,
        begin(&loose, "docs/blind.bin", "aws", "data/aws/obj-15", 10),
        NOW,
    );
    assert_eq!(part_ceiling(&f.get(&loose).unwrap()), MAX_PART_NUMBER);
    touch_committed(&mut f, &loose, MAX_PART_NUMBER, 10, NOW + 10);
}

#[test]
fn begin_refuses_a_claim_of_nothing_a_stranger_member_and_a_foreign_key() {
    let mut f = Fixture::new("mp-begin-refusals");
    let key = encode_upload_id("aws", "upload-11").unwrap();

    // an upload that reserves nothing is how a pool overfills a member with
    // half-written files
    let tx = f.write();
    let nothing =
        multipart_begin(&tx, begin(&key, "docs/a", "aws", "data/aws/a", 0), NOW).unwrap_err();
    tx.rollback().unwrap();
    assert!(matches!(nothing, MultipartError::NothingReserved { .. }));

    // a member the catalog does not hold
    let stranger = encode_upload_id("gcs", "upload-12").unwrap();
    let tx = f.write();
    let unknown = multipart_begin(
        &tx,
        begin(&stranger, "docs/a", "gcs", "data/gcs/a", 10),
        NOW,
    )
    .unwrap_err();
    tx.rollback().unwrap();
    assert!(matches!(
        unknown,
        MultipartError::UnknownMember { ref member } if *member == "\"gcs\""
    ));

    // the key carries the member: a begin that names another one is a wiring bug
    let tx = f.write();
    let mismatch =
        multipart_begin(&tx, begin(&key, "docs/a", "r2", "data/r2/a", 10), NOW).unwrap_err();
    tx.rollback().unwrap();
    assert!(matches!(
        mismatch,
        MultipartError::MemberMismatch { ref from_key, ref asked }
            if from_key == "aws" && asked == "\"r2\""
    ));

    // half a layout is not a layout
    let tx = f.write();
    let half = multipart_begin(&tx, begin(&key, "docs/a", "aws", "data/aws/a", 10), NOW);
    tx.rollback().unwrap();
    assert!(half.is_ok());

    let mut request = begin(&key, "docs/a", "aws", "data/aws/a", 10);
    request.layout_part_size = Some(1_024);
    let tx = f.write();
    let incomplete = multipart_begin(&tx, request, NOW).unwrap_err();
    tx.rollback().unwrap();
    assert!(matches!(
        incomplete,
        MultipartError::IncompleteLayout { .. }
    ));

    let mut request = begin(&key, "docs/a", "aws", "data/aws/a", 10);
    request.layout_part_size = Some(0);
    request.layout_object_size = Some(1_024);
    let tx = f.write();
    let zero = multipart_begin(&tx, request, NOW).unwrap_err();
    tx.rollback().unwrap();
    assert!(matches!(zero, MultipartError::ZeroPartSize));

    let mut request = begin(&key, "docs/a", "aws", "data/aws/a", 10);
    request.layout_part_size = Some(1_024);
    request.layout_object_size = Some(0);
    let tx = f.write();
    let zero = multipart_begin(&tx, request, NOW).unwrap_err();
    tx.rollback().unwrap();
    assert!(matches!(zero, MultipartError::ZeroObjectSize));

    // nothing was written by any of the refusals
    assert_eq!(f.multipart_rows(), 0);
}

#[test]
fn a_part_for_a_forgotten_upload_names_it() {
    let mut f = Fixture::new("mp-forgotten");
    let key = encode_upload_id("aws", "upload-13").unwrap();
    begin_committed(&mut f, begin(&key, "docs/a", "aws", "data/aws/a", 10), NOW);
    let tx = f.write();
    multipart_end(&tx, &key).unwrap();
    tx.commit().unwrap();

    let tx = f.write();
    let forgotten = multipart_touch(&tx, &key, part(1), 10, NOW + 10).unwrap_err();
    tx.rollback().unwrap();
    assert!(matches!(
        forgotten,
        MultipartError::UploadNotMapped { ref upload_key }
            if *upload_key == format!("\"{key}\"")
    ));
}

#[test]
fn the_claim_counter_does_not_wrap() {
    let mut f = Fixture::new("mp-overflow");
    let key = encode_upload_id("aws", "upload-14").unwrap();
    // the largest claim the column can hold, so one more byte is the overflow
    let biggest = u64::try_from(i64::MAX).unwrap();
    begin_committed(
        &mut f,
        begin(&key, "docs/a", "aws", "data/aws/a", biggest),
        NOW,
    );

    let tx = f.write();
    let overflow = multipart_touch(&tx, &key, part(1), 1, NOW + 10).unwrap_err();
    tx.rollback().unwrap();
    assert!(matches!(overflow, MultipartError::BytesOverflow { .. }));
    // the stored row is untouched by a refused touch
    assert_eq!(f.get(&key).unwrap().bytes_reserved, biggest);
}

/// Register one more member in the catalog at `path`, on top of the ones already there.
///
/// A connection of its own, the way `pool add` opens one next to a running mount: the file
/// is WAL, and [`PoolCatalog::sync_members`] is the product's door to this table.
fn register_member(path: &Path, pool: &str, id: &str) {
    let mut catalog = PoolCatalog::open(path, PoolMeta::new(pool), 1_000).unwrap();
    let mut ids: Vec<String> = catalog
        .members()
        .unwrap()
        .into_iter()
        .map(|row| row.id)
        .collect();
    ids.push(id.to_owned());
    let members = MemberSet::new(ids.iter().map(|id| member_spec(id))).unwrap();
    catalog.sync_members(&members, 1_000).unwrap();
}

/// The pool's own description of one of these members.
fn member_spec(id: &str) -> MemberSpec {
    let endpoint = Endpoint::parse_strict(&format!("https://{id}.example")).unwrap();
    let mut builder = MemberSpec::builder(
        MemberId::new(id).unwrap(),
        ProviderKind::S3,
        endpoint,
        HostPolicy::strict(),
        "eu-west-1",
        format!("pool-{id}"),
    );
    builder.spec_mut().prefix = format!("data/{id}/");
    builder.spec_mut().capacity_limit = Some(100_000);
    builder.build().unwrap()
}
