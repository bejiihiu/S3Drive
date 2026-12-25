//! Reconciliation the other way: ask a member what it still holds, and say what the
//! catalog thinks.
//!
//! `pool import` walks a member and feeds the catalog. `verify` walks the catalog and
//! asks the member — the only way to find out that the two have drifted, and the only
//! evidence a detach decision may rest on.
//!
//! ## What it reports
//!
//! | finding | what the member said |
//! |---|---|
//! | `missing` | `404`: the copy the catalog points at is not there |
//! | `differs` | the object is there but its size or its etag is not the one the catalog recorded — and, on a [`VerifyDepth::Bytes`] pass, when the bytes are not the recorded digest either |
//! | `unreachable` | the call was not an answer at all — a timeout, a broken endpoint, a 5xx |
//! | `foreign` | the member holds a key the catalog does not know (a full pass only) |
//!
//! A [`VerifyDepth::Metadata`] pass compares the catalog's numbers with the member's:
//! the size and the etag. A [`VerifyDepth::Bytes`] pass reads each copy whole and
//! compares the digest `objects.checksum` recorded, which is the only check that says
//! the content is the same — and costs one full read per copy, so it is opt-in. A copy
//! the catalog has no digest for (a multipart object, an imported key, an algorithm this
//! build cannot hash) is counted in [`VerifyReport::unverifiable`] at either depth: the
//! report never claims to have compared bytes it did not read.
//!
//! The pass **writes nothing**: not a location state, not a timestamp. A read must not
//! turn into a write, and "this copy is missing" is a decision for a repair pass, not a
//! side effect of looking. `pool verify` is therefore safe against a mounted pool.
//!
//! ## Sampling, and why a detach needs the whole pass
//!
//! `--sample N` is drawn by **one stated rule**: the member's live copies are sorted by
//! pool key, and a Fisher–Yates shuffle driven by a SplitMix64 stream seeded with
//! [`SAMPLE_SEED`] picks the first `N` of that order. The ordering and the seed are
//! constants, so the same catalog always yields the same sample — a "random" sample that
//! moved between runs could not be used to say "I checked, it was fine yesterday".
//!
//! A sample can find a *missing* object and a *differing* one. It cannot find `foreign`
//! keys: "the member holds keys the catalog does not know" is a statement about the whole
//! bucket, not about a sample of the catalog. So:
//!
//! **Only a full, content pass can back a detach.** [`VerifyReport::detach_ready`] says
//! so in code: a sampled or metadata-only pass never answers `true`, however clean it
//! was, and a full [`VerifyDepth::Bytes`] pass answers `true` only when nothing was
//! missing, nothing differed, nothing was foreign, the member never stopped answering
//! and the listing was not cut short.

use std::collections::BTreeSet;

use rusqlite::Connection;
use s3drive_catalog::federation::Checksum as StoredChecksum;
use s3drive_core::ObjectKey;
use s3drive_pool::MemberId;
use s3drive_storage::{GetRangeRequest, HeadRequest, StorageError, ensure_not_cancelled};
use tokio_util::sync::CancellationToken;

use crate::import::scan::{MAX_PAGES_IN_FLIGHT, Walk};
use crate::import::types::{ImportError, REPORTED_EXAMPLES, reportable};
use crate::{FederatedStore, StoreError};

/// How many pages a full verify may read before it calls itself cut short.
pub const VERIFY_MAX_PAGES: u32 = 100_000;

/// The seed of the sampling shuffle. A constant, so "sample 100" means the same 100
/// objects on every run against an unchanged catalog.
pub const SAMPLE_SEED: u64 = 0x5EED_1D3A_0000_0001;

/// How much of a member to check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VerifyScope {
    /// Every copy the catalog holds on the member, plus a walk of its bucket for keys
    /// the catalog does not know. The only scope a detach decision may rest on.
    Full,
    /// At most this many copies, drawn by [`SAMPLE_SEED`]'s stated rule.
    Sample(u32),
}

/// What one finding is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum VerifyKind {
    /// The member answered `404` for a copy the catalog holds.
    Missing,
    /// The object is there, and not the one the catalog recorded.
    Differs,
    /// The member did not answer at all.
    Unreachable,
    /// The member holds a key the catalog does not know.
    Foreign,
}

impl VerifyKind {
    /// The word a CLI prints.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Missing => "missing",
            Self::Differs => "differs",
            Self::Unreachable => "unreachable",
            Self::Foreign => "foreign",
        }
    }
}

/// One thing a verify pass found, named by pool key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifyFinding {
    /// The pool key (`foreign/<member>/…` for a foreign key, which the catalog does not
    /// know).
    pub key: String,
    /// What kind of drift it is.
    pub kind: VerifyKind,
    /// One line, in the member's or the catalog's own words.
    pub detail: String,
}

/// What one verify pass found.
///
/// Every count is complete and every list is capped at [`REPORTED_EXAMPLES`], for the
/// same reason the import report is: a member with 10 000 missing objects must not
/// produce a 10 000-line report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifyReport {
    /// The member that was asked.
    pub member: MemberId,
    /// How much was checked.
    pub scope: VerifyScope,
    /// Copies the catalog holds on the member.
    pub copies: u64,
    /// Copies actually asked about.
    pub checked: u64,
    /// Copies the member confirmed at the catalog's size and etag.
    pub ok: u64,
    /// Copies whose whole bytes were read back and matched the catalog's digest. Zero
    /// on a metadata-only pass, and zero on a deep pass over copies the catalog has no
    /// digest for.
    pub compared: u64,
    /// Copies the catalog records no digest for (a multipart object, an import, an
    /// algorithm this build cannot hash), so their bytes could not be compared.
    pub unverifiable: u64,
    /// Copies the member said were gone.
    pub missing: u64,
    /// Copies that are there and not the recorded ones.
    pub differs: u64,
    /// Copies the member did not answer about.
    pub unreachable: u64,
    /// Keys on the member the catalog does not know.
    pub foreign: u64,
    /// The first [`REPORTED_EXAMPLES`] findings of each kind.
    pub findings: Vec<VerifyFinding>,
    /// Did this pass compare the copies' bytes? A metadata-only pass compares size
    /// and etag, which is not content, and it says so here.
    pub content: bool,
    /// Was the member's bucket walked for unknown keys? A sampled pass never walks it,
    /// and a pass that stopped early walked only part of it.
    pub foreign_scanned: bool,
    /// Listing pages read during the foreign check.
    pub pages: u64,
    /// Why the pass stopped early, when it did.
    pub stopped: Option<String>,
}

impl VerifyReport {
    fn new(member: MemberId, scope: VerifyScope, content: bool) -> Self {
        Self {
            member,
            scope,
            copies: 0,
            checked: 0,
            ok: 0,
            compared: 0,
            unverifiable: 0,
            missing: 0,
            differs: 0,
            unreachable: 0,
            foreign: 0,
            findings: Vec::new(),
            content,
            foreign_scanned: false,
            pages: 0,
            stopped: None,
        }
    }

    /// May this member be detached on this evidence?
    ///
    /// `false` for a sampled pass, always — a sample is not a statement about the whole
    /// bucket. `false` for a metadata-only pass, whatever it found: size and etag are the
    /// catalog's guess about the bytes, not the bytes. `true` for a full pass that read
    /// the content where the catalog holds a digest, found nothing and finished its walk.
    /// Copies the catalog holds no digest for are counted in
    /// [`VerifyReport::unverifiable`] and are the one thing this answer cannot promise —
    /// they are printed, not hidden.
    #[must_use]
    pub fn detach_ready(&self) -> bool {
        matches!(self.scope, VerifyScope::Full)
            && self.content
            && self.foreign_scanned
            && self.stopped.is_none()
            && self.missing == 0
            && self.differs == 0
            && self.unreachable == 0
            && self.foreign == 0
    }

    /// Did the pass find nothing at all?
    #[must_use]
    pub fn is_clean(&self) -> bool {
        self.missing == 0 && self.differs == 0 && self.unreachable == 0 && self.foreign == 0
    }

    fn push(&mut self, kind: VerifyKind, key: &str, detail: impl Into<String>) {
        let seen = self
            .findings
            .iter()
            .filter(|finding| finding.kind == kind)
            .count();
        if seen < REPORTED_EXAMPLES {
            self.findings.push(VerifyFinding {
                key: reportable(key),
                kind,
                detail: detail.into(),
            });
        }
    }
}

/// One copy the catalog holds on the member.
#[derive(Debug, Clone)]
struct CopyRow {
    key: String,
    physical: String,
    etag: Option<String>,
    size: u64,
    /// the whole-object digest the catalog recorded, when it holds one
    checksum: Option<StoredChecksum>,
}

/// How much of a copy a pass compares.
///
/// `Metadata` asks the member for size and etag — the catalog's own numbers. `Bytes`
/// reads the whole object back and compares the digest the catalog recorded, which is
/// the only way to know the copy is the same *content*; it costs one full read per copy
/// and is therefore opt-in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VerifyDepth {
    /// size and etag only.
    Metadata,
    /// the whole object, hashed, against the catalog's digest.
    Bytes,
}

impl VerifyDepth {
    /// Whether this depth reads the copies' bytes.
    #[must_use]
    pub const fn reads_bytes(self) -> bool {
        matches!(self, Self::Bytes)
    }
}

/// Ask `member` about every copy the catalog holds there (or a sample of them), and —
/// on a full pass — about the keys the catalog does not know.
///
/// `depth` decides whether the bytes are read back: `Metadata` is size and etag,
/// `Bytes` reads each copy whole and compares the catalog's digest. Copies the catalog
/// holds no digest for are counted as `unverifiable` at either depth.
///
/// # Errors
///
/// [`ImportError::UnknownMember`] when the pool does not describe the member,
/// [`ImportError::EmptySample`] for `Sample(0)`, [`ImportError::Storage`] for
/// cancellation, and [`ImportError::Store`] when the catalog cannot be read.
pub async fn verify_member(
    store: &FederatedStore,
    member: &MemberId,
    scope: VerifyScope,
    depth: VerifyDepth,
    cancel: CancellationToken,
) -> Result<VerifyReport, ImportError> {
    ensure_not_cancelled(&cancel)?;
    if matches!(scope, VerifyScope::Sample(0)) {
        return Err(ImportError::EmptySample);
    }
    if store.member(member).is_none() {
        return Err(ImportError::UnknownMember {
            member: member.as_str().to_owned(),
        });
    }
    let peer = match store.member(member) {
        Some(peer) => std::sync::Arc::clone(peer),
        None => {
            return Err(ImportError::UnknownMember {
                member: member.as_str().to_owned(),
            });
        }
    };

    let mut report = VerifyReport::new(member.clone(), scope, depth.reads_bytes());
    let mut copies = read_copies(store, member).await?;
    report.copies = copies.len() as u64;

    let selected: Vec<CopyRow> = match scope {
        VerifyScope::Full => copies,
        VerifyScope::Sample(take) => {
            sample(&mut copies, take as usize, SAMPLE_SEED);
            copies.truncate(take as usize);
            copies
        }
    };

    for copy in &selected {
        ensure_not_cancelled(&cancel)?;
        let key = match ObjectKey::new(copy.physical.clone()) {
            Ok(key) => key,
            Err(error) => {
                report.push(
                    VerifyKind::Differs,
                    &copy.key,
                    format!("the catalog records a physical key this build cannot use: {error}"),
                );
                report.differs += 1;
                continue;
            }
        };
        report.checked += 1;
        match peer
            .object_store()
            .head(HeadRequest::new(key.clone()), cancel.clone())
            .await
        {
            Ok(metadata) => {
                let size_differs = metadata.size != copy.size;
                let etag_differs = match (&copy.etag, &metadata.revision.etag) {
                    (Some(held), Some(found)) => held != found.as_str(),
                    _ => false,
                };
                if size_differs || etag_differs {
                    report.differs += 1;
                    report.push(
                        VerifyKind::Differs,
                        &copy.key,
                        format!(
                            "the catalog holds {} bytes at {}; the member has {} at {}",
                            copy.size,
                            copy.etag.as_deref().unwrap_or("-"),
                            metadata.size,
                            metadata
                                .revision
                                .etag
                                .as_ref()
                                .map_or("-", s3drive_core::Etag::as_str),
                        ),
                    );
                    continue;
                }
                if !report.content {
                    report.ok += 1;
                    continue;
                }
                // the size and the etag agree; read the copy whole and compare the
                // digest, because agreement between two metadata answers is not the
                // same statement as "these are the bytes the catalog recorded"
                let Some(expected) = crate::read::comparable_checksum(copy.checksum.as_ref())
                else {
                    // no digest this build can compare: a multipart object, an
                    // imported key, or an algorithm we cannot hash. Counted, not
                    // hidden — the caller decides what a pass without content is worth
                    report.unverifiable += 1;
                    report.ok += 1;
                    continue;
                };
                let whole = GetRangeRequest {
                    key: key.clone(),
                    range: s3drive_core::ByteRange::open_ended(0),
                    condition: s3drive_core::ReadCondition::unconditional(),
                    // we hash here, not in the adapter: a member that ignores the
                    // header must not be the last word on its own content
                    expected_checksum: None,
                };
                match peer.object_store().get_range(whole, cancel.clone()).await {
                    Ok(outcome) => {
                        if let Some(actual) = crate::read::mismatch(&expected, &outcome.data) {
                            report.differs += 1;
                            report.push(
                                VerifyKind::Differs,
                                &copy.key,
                                format!(
                                    "the bytes are not the catalog's {}: the member served {actual}",
                                    expected.algorithm()
                                ),
                            );
                        } else {
                            report.compared += 1;
                            report.ok += 1;
                        }
                    }
                    Err(StorageError::NotFound { .. }) => {
                        report.missing += 1;
                        report.push(
                            VerifyKind::Missing,
                            &copy.key,
                            "the member does not hold this copy any more",
                        );
                    }
                    Err(StorageError::Cancelled) => {
                        return Err(ImportError::Storage(StorageError::Cancelled));
                    }
                    Err(error) => {
                        report.unreachable += 1;
                        report.push(VerifyKind::Unreachable, &copy.key, error.to_string());
                        report.stopped = Some(format!(
                            "the member stopped answering at {}: {error}",
                            reportable(&copy.key)
                        ));
                        return Ok(report);
                    }
                }
            }
            Err(StorageError::NotFound { .. }) => {
                report.missing += 1;
                report.push(
                    VerifyKind::Missing,
                    &copy.key,
                    "the member does not hold this copy any more",
                );
            }
            Err(StorageError::Cancelled) => {
                return Err(ImportError::Storage(StorageError::Cancelled));
            }
            Err(error) => {
                // one unanswered call is not one bad object: a member that cannot answer
                // about one key will not answer about a thousand, and the pass says so
                // once instead of a thousand times
                report.unreachable += 1;
                report.push(VerifyKind::Unreachable, &copy.key, error.to_string());
                report.stopped = Some(format!(
                    "the member stopped answering at {}: {error}",
                    reportable(&copy.key)
                ));
                return Ok(report);
            }
        }
    }

    if scope == VerifyScope::Full {
        foreign_keys(store, &peer, &mut report, &cancel).await?;
    }
    Ok(report)
}

/// The member's copies as the catalog holds them, in pool-key order (the sample rule
/// depends on that order).
async fn read_copies(
    store: &FederatedStore,
    member: &MemberId,
) -> Result<Vec<CopyRow>, ImportError> {
    let id = member.as_str().to_owned();
    let rows = store
        .catalog()
        .read(move |catalog| {
            catalog.read(|conn| {
                let mut statement = conn.prepare(
                    "SELECT l.object_key, l.physical_key, l.member_etag, o.size, o.checksum
                       FROM locations l
                       JOIN objects o ON o.key = l.object_key
                      WHERE l.member_id = ?1 AND o.state = 'live'
                      ORDER BY l.object_key",
                )?;
                let mapped = statement.query_map([id], |row| {
                    let size: i64 = row.get(3)?;
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        u64::try_from(size).unwrap_or(0),
                        row.get::<_, Option<String>>(4)?,
                    ))
                })?;
                let mut out = Vec::new();
                for row in mapped {
                    let (key, physical, etag, size, checksum) = row?;
                    out.push(CopyRow {
                        key,
                        physical,
                        etag,
                        size,
                        // a digest the catalog cannot even spell is not one this
                        // pass can compare: it counts as "no digest", which the
                        // report calls unverifiable rather than a finding
                        checksum: StoredChecksum::parse_optional(checksum.as_deref())
                            .ok()
                            .flatten(),
                    });
                }
                Ok(out)
            })
        })
        .await;
    // a catalog failure is not a member's fault; both arrive as `Store`
    rows.map_err(|error: StoreError| ImportError::Store(error))
}

/// Walk the member's bucket and report the keys the catalog does not know.
async fn foreign_keys(
    store: &FederatedStore,
    member: &std::sync::Arc<crate::MemberStore>,
    report: &mut VerifyReport,
    cancel: &CancellationToken,
) -> Result<(), ImportError> {
    let known = known_physical_keys(store, member.id()).await?;
    let mut walk = Walk::new(
        std::sync::Arc::clone(member),
        store.pool().reserved_prefix.clone(),
        s3drive_storage::objects::MAX_LIST_KEYS,
        VERIFY_MAX_PAGES,
    )
    .gate(std::sync::Arc::new(tokio::sync::Semaphore::new(
        MAX_PAGES_IN_FLIGHT,
    )));

    while let Some(page) = walk.next_page(cancel).await? {
        for key in &page.keys {
            if known.contains(&key.key) {
                continue;
            }
            report.foreign += 1;
            report.push(
                VerifyKind::Foreign,
                &key.key,
                "the member holds this key and the catalog does not know it",
            );
        }
    }
    report.pages = walk.pages();
    report.foreign_scanned = true;
    if walk.truncated() {
        report.foreign_scanned = false;
        report.stopped = Some(format!(
            "the listing stopped after {} pages with keys still unread",
            walk.pages()
        ));
    }
    Ok(())
}

/// Every physical key the catalog records on one member.
async fn known_physical_keys(
    store: &FederatedStore,
    member: &MemberId,
) -> Result<BTreeSet<String>, ImportError> {
    let id = member.as_str().to_owned();
    let keys = store
        .catalog()
        .read(move |catalog| {
            catalog.read(|conn: &Connection| {
                let mut statement =
                    conn.prepare("SELECT physical_key FROM locations WHERE member_id = ?1")?;
                let mapped = statement.query_map([id], |row| row.get::<_, String>(0))?;
                let mut out = BTreeSet::new();
                for key in mapped {
                    out.insert(key?);
                }
                Ok(out)
            })
        })
        .await?;
    Ok(keys)
}

/// Draw `take` of `items` by the stated rule: a SplitMix64-driven Fisher–Yates shuffle
/// over the order the caller supplied.
fn sample<T>(items: &mut [T], take: usize, seed: u64) {
    if take >= items.len() || take == 0 {
        return;
    }
    let mut state = seed;
    for index in 0..take {
        let remaining = items.len() - index;
        let offset = (splitmix64(&mut state) % remaining as u64) as usize;
        items.swap(index, index + offset);
    }
}

/// The one pseudo-random stream this crate has: SplitMix64, four lines, no dependency
/// and no state that survives a call.
fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn the_same_seed_draws_the_same_sample() {
        let mut first: Vec<u32> = (0..50).collect();
        let mut second: Vec<u32> = (0..50).collect();
        sample(&mut first, 10, SAMPLE_SEED);
        sample(&mut second, 10, SAMPLE_SEED);
        assert_eq!(first[..10], second[..10]);
        let mut seen = first[..10].to_vec();
        seen.sort_unstable();
        seen.dedup();
        assert_eq!(seen.len(), 10, "a sample names ten different objects");
    }

    #[test]
    fn a_sample_bigger_than_the_catalog_is_the_catalog() {
        let mut items: Vec<u32> = (0..3).collect();
        sample(&mut items, 10, SAMPLE_SEED);
        assert_eq!(items, vec![0, 1, 2]);
    }

    #[test]
    fn a_different_seed_draws_a_different_sample() {
        let mut first: Vec<u32> = (0..50).collect();
        let mut second: Vec<u32> = (0..50).collect();
        sample(&mut first, 10, SAMPLE_SEED);
        sample(&mut second, 10, SAMPLE_SEED + 1);
        assert_ne!(first[..10], second[..10]);
    }

    #[test]
    fn a_sampled_pass_never_backs_a_detach() {
        let mut report =
            VerifyReport::new(MemberId::new("aws").unwrap(), VerifyScope::Sample(5), true);
        report.foreign_scanned = true;
        assert!(!report.detach_ready(), "a sample is not the whole bucket");
        assert!(report.is_clean(), "and it did find nothing");
    }

    #[test]
    fn a_metadata_only_pass_never_backs_a_detach() {
        let mut report = VerifyReport::new(
            MemberId::new("aws").unwrap(),
            VerifyScope::Full,
            VerifyDepth::Metadata.reads_bytes(),
        );
        report.foreign_scanned = true;
        assert!(
            !report.detach_ready(),
            "size and etag are not the bytes: only a content pass can back a detach"
        );
    }

    #[test]
    fn a_full_clean_pass_backs_a_detach() {
        let mut report = VerifyReport::new(
            MemberId::new("aws").unwrap(),
            VerifyScope::Full,
            VerifyDepth::Bytes.reads_bytes(),
        );
        assert!(!report.detach_ready(), "nothing was walked yet");
        report.foreign_scanned = true;
        assert!(report.detach_ready());
        report.missing = 1;
        assert!(!report.detach_ready(), "a missing copy blocks the detach");
    }

    #[test]
    fn findings_are_capped_per_kind() {
        let mut report = VerifyReport::new(
            MemberId::new("aws").unwrap(),
            VerifyScope::Full,
            VerifyDepth::Bytes.reads_bytes(),
        );
        for index in 0..25 {
            report.missing += 1;
            report.push(VerifyKind::Missing, &format!("k{index}"), "gone");
            report.foreign += 1;
            report.push(VerifyKind::Foreign, &format!("f{index}"), "unknown");
        }
        assert_eq!(report.missing, 25);
        assert_eq!(
            report
                .findings
                .iter()
                .filter(|finding| finding.kind == VerifyKind::Missing)
                .count(),
            REPORTED_EXAMPLES
        );
        assert_eq!(
            report
                .findings
                .iter()
                .filter(|finding| finding.kind == VerifyKind::Foreign)
                .count(),
            REPORTED_EXAMPLES
        );
    }
}
