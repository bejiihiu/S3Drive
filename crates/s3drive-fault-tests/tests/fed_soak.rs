//! Attack 1: a seeded walk through the trait over four members, with the four
//! bookkeeping places asked after every step.
//!
//! The model is a `BTreeMap` of key to bytes. Every operation goes through
//! `&dyn ObjectStore`, exactly as the engine holds the store, and the answer is
//! compared with the model before anything else is looked at. Then, every few
//! steps, the catalog is asked whether it agrees with the members and with
//! itself:
//!
//! - every location row of a live object points at bytes of the size it claims;
//! - each member holds exactly the objects the catalog names on it;
//! - `capacity.indexed_used` is the sum of the rows (`reconcile` clean);
//! - no finished operation left a reservation or an open intent;
//! - a listing shows exactly the live keys;
//! - the pool revision never goes backwards.
//!
//! The step count and the seed set are environment-tunable so a longer run is
//! the same test, not a second one:
//!
//! ```text
//! S3DRIVE_SOAK_STEPS=2000 S3DRIVE_SOAK_SEEDS=1-8 cargo test -p s3drive-fault-tests --test fed_soak
//! ```

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod fed_support;

use std::collections::BTreeMap;

use s3drive_core::{ByteRange, CompletedPart, WriteCondition};
use s3drive_fault_tests::support::SplitMix64;
use s3drive_storage::{
    CopyRequest, DeleteRequest, GetRangeRequest, ListRequest, PutRequest, StorageError,
};
use tokio_util::sync::CancellationToken;

use fed_support::{Fixture, Violation, assert_clean, creating, key, payload};

/// The keys a walk may touch. Deliberately a small set with a nested prefix, so
/// overwrites, collisions and prefix listings all happen inside one lifetime.
const KEYS: &[&str] = &[
    "docs/a.txt",
    "docs/b.txt",
    "docs/nested/c.txt",
    "media/small.bin",
    "media/large.bin",
    "root.txt",
];

/// One operation the walk knows, plus what a model of it says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Op {
    Put,
    Read,
    ReadSlice,
    Head,
    List,
    Copy,
    Delete,
    MultipartComplete,
    MultipartAbort,
}

impl Op {
    fn name(self) -> &'static str {
        match self {
            Self::Put => "put",
            Self::Read => "read",
            Self::ReadSlice => "read_slice",
            Self::Head => "head",
            Self::List => "list",
            Self::Copy => "copy",
            Self::Delete => "delete",
            Self::MultipartComplete => "multipart_complete",
            Self::MultipartAbort => "multipart_abort",
        }
    }
}

/// The model: what the user would see.
#[derive(Default)]
struct Model {
    objects: BTreeMap<String, Vec<u8>>,
    /// Highest pool revision seen per key, for the monotonicity check.
    revisions: BTreeMap<String, u64>,
}

impl Model {
    fn keys_under(&self, prefix: &str) -> Vec<String> {
        self.objects
            .keys()
            .filter(|key| key.starts_with(prefix))
            .cloned()
            .collect()
    }
}

fn steps() -> usize {
    std::env::var("S3DRIVE_SOAK_STEPS")
        .ok()
        .and_then(|raw| raw.parse().ok())
        .unwrap_or(120)
}

fn seeds() -> Vec<u64> {
    match std::env::var("S3DRIVE_SOAK_SEEDS") {
        Ok(raw) => raw
            .split(',')
            .flat_map(|part| {
                let part = part.trim();
                match part.split_once('-') {
                    Some((from, to)) => {
                        let from: u64 = from.parse().unwrap();
                        let to: u64 = to.parse().unwrap();
                        (from..=to).collect::<Vec<_>>()
                    }
                    None => vec![part.parse().unwrap()],
                }
            })
            .collect(),
        Err(_) => vec![1, 2, 3],
    }
}

/// The revision number of a pool etag, `"p<version>"` with its quotes on.
fn revision_of(etag: &str) -> u64 {
    etag.trim_matches('"')
        .strip_prefix('p')
        .and_then(|raw| raw.parse().ok())
        .unwrap_or(0)
}

#[tokio::test]
async fn a_seeded_walk_keeps_the_pool_agreeing_with_itself() {
    for seed in seeds() {
        walk(seed, steps()).await;
    }
}

#[tokio::test]
async fn the_same_walk_with_two_copies_per_object() {
    for seed in seeds() {
        walk_with_copies(seed, steps(), 2).await;
    }
}

async fn walk(seed: u64, steps: usize) {
    walk_with_copies(seed, steps, 1).await;
}

async fn walk_with_copies(seed: u64, steps: usize, copies: u8) {
    let fixture = if copies > 1 {
        replicated("fed-soak-two-copies", seed, copies)
    } else {
        Fixture::four("fed-soak", seed)
    };
    let session = fixture.session();
    let mut rng = SplitMix64::new(seed ^ 0x5EED_50A1);
    let mut model = Model::default();

    for step in 0..steps {
        let op = pick(&mut rng);
        let raw = KEYS[(rng.below(KEYS.len() as u64)) as usize];
        let bytes = payload(rng.next_u64(), 1 + (rng.below(64) as usize));

        match op {
            Op::Put => {
                let live = model.objects.contains_key(raw);
                let request = if live || rng.below(2) == 0 {
                    if live {
                        fed_support::overwriting(raw, &bytes)
                    } else {
                        creating(raw, &bytes)
                    }
                } else {
                    creating(raw, &bytes)
                };
                match session.put(request).await {
                    Ok(outcome) => {
                        assert_eq!(outcome.size, bytes.len() as u64, "a put says what it wrote");
                        model.objects.insert(raw.to_owned(), bytes.clone());
                        let revision =
                            revision_of(outcome.revision.etag.as_ref().unwrap().as_str());
                        let seen = model.revisions.entry(raw.to_owned()).or_insert(0);
                        assert!(
                            revision >= *seen,
                            "the pool revision of {raw} went backwards: {seen} then {revision} \
                             (seed {seed}, step {step})"
                        );
                        *seen = revision;
                    }
                    // a create over a live key is the one refusal a put may give here
                    Err(StorageError::PreconditionFailed) => {
                        assert!(
                            model.objects.contains_key(raw),
                            "a create over {raw} was refused although the key is not live \
                             (seed {seed}, step {step})"
                        );
                    }
                    Err(error) => panic!(
                        "put {raw} failed with {error:?} on a healthy pool (seed {seed}, step {step})"
                    ),
                }
            }
            Op::Read => match session.read(&key(raw)).await {
                Ok(outcome) => {
                    let want = model.objects.get(raw).unwrap_or_else(|| {
                        panic!("read {raw} answered although nothing is live (seed {seed}, step {step})")
                    });
                    assert_eq!(
                        &outcome.data[..],
                        &want[..],
                        "read {raw} served other bytes (seed {seed}, step {step})"
                    );
                    assert_eq!(
                        outcome
                            .revision
                            .etag
                            .as_ref()
                            .unwrap()
                            .as_str()
                            .trim_matches('"'),
                        format!("p{}", model.revisions[raw]),
                        "a read reports the pool revision the model saw (seed {seed}, step {step})"
                    );
                }
                Err(StorageError::NotFound { .. }) => {
                    assert!(
                        !model.objects.contains_key(raw),
                        "read {raw} said NotFound although the model has it (seed {seed}, step {step})"
                    );
                }
                Err(error) => panic!("read {raw} failed with {error:?} (seed {seed}, step {step})"),
            },
            Op::ReadSlice => {
                if let Some(want) = model.objects.get(raw) {
                    let start = rng.below(want.len() as u64);
                    let len = 1 + rng.below((want.len() as u64) - start);
                    let request = GetRangeRequest::new(
                        key(raw),
                        ByteRange::from_start_len(start, len).unwrap(),
                    );
                    let outcome = session
                        .seam()
                        .get_range(request, CancellationToken::new())
                        .await
                        .unwrap_or_else(|error| {
                            panic!(
                                "slice of {raw} failed with {error:?} (seed {seed}, step {step})"
                            )
                        });
                    assert_eq!(
                        &outcome.data[..],
                        &want[start as usize..(start + len) as usize],
                        "slice {start}+{len} of {raw} served other bytes (seed {seed}, step {step})"
                    );
                }
            }
            Op::Head => match session.head(&key(raw)).await {
                Ok(metadata) => {
                    let want = model.objects.get(raw).unwrap_or_else(|| {
                        panic!("head {raw} answered although nothing is live (seed {seed}, step {step})")
                    });
                    assert_eq!(
                        metadata.size,
                        want.len() as u64,
                        "head {raw} reported another size (seed {seed}, step {step})"
                    );
                }
                Err(StorageError::NotFound { .. }) => {
                    assert!(
                        !model.objects.contains_key(raw),
                        "head {raw} said NotFound although the model has it (seed {seed}, step {step})"
                    );
                }
                Err(error) => panic!("head {raw} failed with {error:?} (seed {seed}, step {step})"),
            },
            Op::List => {
                let prefix = if rng.below(2) == 0 { "docs/" } else { "" };
                let listed = session.listing(prefix).await.unwrap_or_else(|error| {
                    panic!("listing {prefix:?} failed with {error:?} (seed {seed}, step {step})")
                });
                let mut want = model.keys_under(prefix);
                want.sort();
                let mut got = listed.clone();
                got.sort();
                assert_eq!(
                    got, want,
                    "the listing of {prefix:?} is not the live keys (seed {seed}, step {step})"
                );
            }
            Op::Copy => {
                if let Some(want) = model.objects.get(raw).cloned() {
                    let destination = KEYS[(rng.below(KEYS.len() as u64)) as usize];
                    if destination == raw {
                        continue;
                    }
                    let mut request = CopyRequest::new(key(raw), key(destination));
                    request.condition = WriteCondition::CreateNew;
                    match session.copy(request).await {
                        Ok(outcome) => {
                            assert!(
                                !model.objects.contains_key(destination),
                                "copy over the live {destination} was not refused \
                                 (seed {seed}, step {step})"
                            );
                            model.objects.insert(destination.to_owned(), want);
                            let revision =
                                revision_of(outcome.revision.etag.as_ref().unwrap().as_str());
                            model.revisions.insert(destination.to_owned(), revision);
                        }
                        Err(StorageError::PreconditionFailed) => {
                            assert!(
                                model.objects.contains_key(destination),
                                "copy to {destination} was refused although the key is not live \
                                 (seed {seed}, step {step})"
                            );
                        }
                        Err(error) => panic!(
                            "copy {raw} -> {destination} failed with {error:?} (seed {seed}, step {step})"
                        ),
                    }
                }
            }
            Op::Delete => {
                session
                    .delete(DeleteRequest::new(key(raw)))
                    .await
                    .unwrap_or_else(|error| {
                        panic!("delete {raw} failed with {error:?} (seed {seed}, step {step})")
                    });
                model.objects.remove(raw);
            }
            Op::MultipartComplete => {
                let parts = 1 + rng.below(3) as usize;
                let mut assembled = Vec::new();
                let mut completed = Vec::new();
                let upload = session.create_multipart(&key(raw)).await.unwrap_or_else(|error| {
                    panic!("create_multipart {raw} failed with {error:?} (seed {seed}, step {step})")
                });
                for number in 1..=parts {
                    let part = payload(rng.next_u64(), 1 + rng.below(32) as usize);
                    let outcome = session
                        .upload_part(&key(raw), &upload.upload_id, number as u32, &part)
                        .await
                        .unwrap_or_else(|error| {
                            panic!("part {number} of {raw} failed with {error:?} (seed {seed}, step {step})")
                        });
                    assembled.extend_from_slice(&part);
                    completed.push(CompletedPart::new(
                        s3drive_core::PartNumber::new(number as u32).unwrap(),
                        outcome.etag,
                    ));
                }
                let live = model.objects.contains_key(raw);
                let condition = if live {
                    WriteCondition::Unconditional
                } else {
                    WriteCondition::CreateNew
                };
                match session
                    .complete_multipart(&key(raw), &upload.upload_id, completed, condition)
                    .await
                {
                    Ok(outcome) => {
                        assert_eq!(
                            outcome.size,
                            Some(assembled.len() as u64),
                            "a completed upload says what it assembled (seed {seed}, step {step})"
                        );
                        model.objects.insert(raw.to_owned(), assembled);
                        let revision =
                            revision_of(outcome.revision.etag.as_ref().unwrap().as_str());
                        model.revisions.insert(raw.to_owned(), revision);
                    }
                    Err(error) => {
                        panic!("complete of {raw} failed with {error:?} (seed {seed}, step {step})")
                    }
                }
            }
            Op::MultipartAbort => {
                let upload = session.create_multipart(&key(raw)).await.unwrap_or_else(|error| {
                    panic!("create_multipart {raw} failed with {error:?} (seed {seed}, step {step})")
                });
                let part = payload(rng.next_u64(), 16);
                session
                    .upload_part(&key(raw), &upload.upload_id, 1, &part)
                    .await
                    .unwrap_or_else(|error| {
                        panic!("part of {raw} failed with {error:?} (seed {seed}, step {step})")
                    });
                session
                    .abort_multipart(&key(raw), &upload.upload_id)
                    .await
                    .unwrap_or_else(|error| {
                        panic!("abort of {raw} failed with {error:?} (seed {seed}, step {step})")
                    });
                assert!(
                    session
                        .list_parts(&key(raw), &upload.upload_id)
                        .await
                        .is_err(),
                    "an aborted upload is gone from the catalog (seed {seed}, step {step})"
                );
            }
        }

        // every step: the model's view is the store's view
        if matches!(op, Op::List) {
            // already compared above
        }

        // every eighth step the cheap bookkeeping, every thirty-second the
        // member-side counts as well
        if step % 8 == 7 {
            let violations = session.cheap_invariants();
            assert_clean(violations, step, seed);
            let listed = session.listing("").await.unwrap();
            let mut want = model.objects.keys().cloned().collect::<Vec<_>>();
            want.sort();
            let mut got = listed;
            got.sort();
            assert_eq!(got, want, "listing after step {step} (seed {seed})");
        }
        if step % 32 == 31 {
            let violations = session.all_invariants();
            assert_clean(violations, step, seed);
        }

        // the walk stays in one shape: no upload survives a completed step
        assert_eq!(
            session.open_intents_all().len(),
            0,
            "open intent after {} at step {step} (seed {seed})",
            op.name()
        );
    }

    // after the walk the pool must be describable by the model and nothing else
    let violations: Vec<Violation> = session.all_invariants();
    assert_clean(violations, steps, seed);
    let mut want = model.objects.keys().cloned().collect::<Vec<_>>();
    want.sort();
    let mut got = session.listing("").await.unwrap();
    got.sort();
    assert_eq!(got, want, "the final listing (seed {seed})");
    let expected_bytes: u64 = model.objects.values().map(|bytes| bytes.len() as u64).sum();
    let indexed: u64 = fixture
        .fleet
        .member_ids()
        .iter()
        .map(|id| session.indexed_used(id))
        .sum();
    if copies == 1 {
        assert_eq!(
            indexed, expected_bytes,
            "one copy per object: the ledger must be exactly the live bytes (seed {seed})"
        );
    }
}

/// The fixture again, with the replication policy asking for more than one copy.
fn replicated(tag: &str, seed: u64, copies: u8) -> Fixture {
    let mut fixture = Fixture::four(tag, seed);
    fixture.pool.replication = s3drive_pool::ReplicationPolicy {
        default_copies: copies,
        // every member is its own bucket, so "one domain per bucket" is the
        // scope that has to consider them distinct
        failure_domain: s3drive_pool::DomainScope::Bucket,
        ..s3drive_pool::ReplicationPolicy::single_copy()
    };
    fixture
}

fn pick(rng: &mut SplitMix64) -> Op {
    // needs a spread wide enough that every branch shows up in a short walk
    match rng.below(100) {
        0..=33 => Op::Put,
        34..=45 => Op::Read,
        46..=53 => Op::ReadSlice,
        54..=60 => Op::Head,
        61..=67 => Op::List,
        68..=75 => Op::Copy,
        76..=85 => Op::Delete,
        86..=93 => Op::MultipartComplete,
        _ => Op::MultipartAbort,
    }
}

/// The keys the walk never touches: a reserved-prefix key belongs to the
/// control member and to no catalog row, and a listing must still not show it.
#[tokio::test]
async fn a_control_key_lives_outside_the_catalog_and_the_listing() {
    let fixture = Fixture::four("fed-soak-control", 11);
    let session = fixture.session();
    let control = key(".s3drive/locks/exclusive.json");
    session
        .seam()
        .put(
            PutRequest::new(control.clone(), bytes::Bytes::from_static(b"lock")),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        session.live_objects().len(),
        0,
        "a control key is not a pool object"
    );
    assert_eq!(session.listing("").await.unwrap(), Vec::<String>::new());
    assert_eq!(
        session.calls(
            fed_support::CONTROL,
            s3drive_fault_tests::fleet::Method::Put
        ),
        1,
        "the control key went to the pinned member"
    );
    let read = session.read(&control).await.unwrap();
    assert_eq!(&read.data[..], b"lock");
}

/// A walk through `list_page` with a small page budget: the token must advance,
/// every key must appear exactly once, and the union must be the live set.
#[tokio::test]
async fn a_paged_listing_shows_every_live_key_exactly_once() {
    let fixture = Fixture::four("fed-soak-pages", 12);
    let session = fixture.session();
    let mut model = Vec::new();
    for index in 0..37u64 {
        let raw = format!("pages/{index:02}.txt");
        session
            .put(creating(&raw, &payload(index, 8)))
            .await
            .unwrap();
        model.push(raw);
    }
    let mut seen = Vec::new();
    let mut token: Option<String> = None;
    loop {
        let page: fed_support::Page = session
            .seam()
            .list_page(
                ListRequest {
                    prefix: "pages/".to_owned(),
                    delimiter: None,
                    max_keys: 5,
                    continuation_token: token.clone(),
                },
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert!(page.entries.len() <= 5);
        for entry in page.entries {
            seen.push(entry.key.as_str().to_owned());
        }
        match page.next_continuation_token {
            Some(next) => {
                assert_ne!(
                    Some(&next),
                    token.as_ref(),
                    "the continuation token did not advance"
                );
                token = Some(next);
            }
            None => break,
        }
    }
    assert_eq!(seen, model, "every live key once, in key order");
}
