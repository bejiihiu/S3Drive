//! Walking one member's bucket: pages in, keys out, a hostile listing refused.
//!
//! `pool import` starts from a listing, and a listing is the member's own word about
//! its own keys. The walk therefore treats every page as untrusted input:
//!
//! * **The page chain must advance.** S3 pagination is a continuation token, and the
//!   only way it fails is by handing back a token it already handed back — which is
//!   also the only way a "walk everything" loop never ends. A repeated token is a
//!   typed refusal ([`ImportError::ListingRepeats`]), not a retry and not a silent
//!   stop.
//! * **A page may not lie about its size.** More entries than the `max_keys` asked
//!   for is a refusal: honouring it would let one page grow without bound in memory.
//! * **A page may not repeat a key.** Two entries for one key in one page means the
//!   listing is being assembled from something that is not a namespace; importing it
//!   twice would double a row and halve a delta.
//! * **A key may be unusable.** That is *not* a refusal of the pass: the key is
//!   skipped and reported, because one `a//b` in a bucket of 900 000 files is not a
//!   reason to leave the rest out of the pool. What makes a key unusable is
//!   [`crate::import::conflicts::namespace_refusal`].
//!
//! ## Bounded, and why one page at a time
//!
//! The pass keeps a page budget ([`crate::import::ImportOptions::max_pages`]) so a bucket
//! that keeps claiming another page cannot run for ever, and it checks cancellation between
//! pages. [`MAX_PAGES_IN_FLIGHT`] is the ceiling on listings on the wire: a single
//! member's listing is a *chain* — page N+1's token only exists once page N answered —
//! so a walk holds one listing in flight at a time, and four is what a fan-out over
//! several members (sharing one [`Walk::gate`]) may spend. Parallelising one chain
//! would mean guessing `start-after` positions, which is exactly what makes keys
//! repeat or go missing.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::SystemTime;

use s3drive_pool::path_is_under;
use s3drive_storage::{ListRequest, StorageError, ensure_not_cancelled};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;

use crate::MemberStore;
use crate::import::conflicts::namespace_refusal;
use crate::import::types::{ImportError, reportable};

/// Listings allowed on the wire at once, across every walk that shares a gate.
pub const MAX_PAGES_IN_FLIGHT: usize = 4;

/// One key a member listed, as far as the pool needs to know it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScannedKey {
    /// The key inside the member, exactly as listed.
    pub key: String,
    /// The size the listing reported.
    pub size: u64,
    /// The member's own etag, when the listing carried one.
    pub etag: Option<String>,
    /// The member's `LastModified`, when the listing carried one.
    pub modified_ms: Option<u64>,
}

/// A key the walk would not hand to the catalog, and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkippedKey {
    /// The key as the member spelled it.
    pub key: String,
    /// One clause saying what is wrong with it.
    pub reason: &'static str,
}

/// One page: the keys a pass may import, the pool's own keys it counted, and the keys
/// it skipped.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScannedPage {
    /// Keys the member holds and the pool may import.
    pub keys: Vec<ScannedKey>,
    /// Keys under the pool's reserved prefix: the pool's own area, not the member's
    /// data. Counted, never imported.
    pub own: u64,
    /// Keys that are not legal namespace segments.
    pub skipped: Vec<SkippedKey>,
}

/// The page chain of one member.
///
/// Holding the [`MemberStore`] rather than the whole store keeps the walk usable from
/// a verify pass, which is not importing anything.
pub struct Walk {
    member: Arc<MemberStore>,
    reserved_prefix: String,
    skip_prefix: Option<String>,
    page_size: u32,
    max_pages: u32,
    pages: u64,
    token: Option<String>,
    seen: BTreeSet<String>,
    gate: Option<Arc<Semaphore>>,
    done: bool,
    truncated: bool,
}

impl Walk {
    /// Start at the first page of `member`'s bucket.
    ///
    /// The listing prefix is empty because a member's store is the composition root's
    /// view of that member *scoped to its configured prefix*: the walk sees the
    /// member's own root, and re-applying the prefix here would list the prefix twice.
    #[must_use]
    pub fn new(
        member: Arc<MemberStore>,
        reserved_prefix: impl Into<String>,
        page_size: u32,
        max_pages: u32,
    ) -> Self {
        Self {
            member,
            reserved_prefix: reserved_prefix.into(),
            skip_prefix: None,
            page_size: page_size.clamp(1, s3drive_storage::objects::MAX_LIST_KEYS),
            max_pages: max_pages.max(1),
            pages: 0,
            token: None,
            seen: BTreeSet::new(),
            gate: None,
            done: false,
            truncated: false,
        }
    }

    /// Also count — and skip — the keys under `prefix`, a place the pool writes itself.
    ///
    /// A copy-mode import puts `foreign/<member>/<original>` *into* the member, so the
    /// next pass would find the pool's own copies as new keys and import them again.
    /// They are counted as the pool's own area, exactly like the reserved prefix.
    #[must_use]
    pub fn skipping(mut self, prefix: impl Into<String>) -> Self {
        self.skip_prefix = Some(prefix.into());
        self
    }

    /// Share a ceiling of [`MAX_PAGES_IN_FLIGHT`] listings with other walks.
    ///
    /// A pass over one member does not need this: its listing is one chain and only
    /// one page of it can be in flight. It exists for a fan-out, and for the test that
    /// pins the ceiling.
    #[must_use]
    pub fn gate(mut self, gate: Arc<Semaphore>) -> Self {
        self.gate = Some(gate);
        self
    }

    /// Pages read so far.
    #[must_use]
    pub const fn pages(&self) -> u64 {
        self.pages
    }

    /// Did the walk stop at its page budget with a token still in hand?
    #[must_use]
    pub const fn truncated(&self) -> bool {
        self.truncated
    }

    /// Read the next page, or `None` when the member's listing ended (or the budget
    /// ran out).
    ///
    /// # Errors
    ///
    /// [`ImportError::ListingRepeats`], [`ImportError::DuplicateKey`],
    /// [`ImportError::ListingOverflow`] and [`ImportError::MissingToken`] for a member
    /// that lies about its own listing; [`ImportError::Storage`] for a member that
    /// fails, cancels or times out.
    pub async fn next_page(
        &mut self,
        cancel: &CancellationToken,
    ) -> Result<Option<ScannedPage>, ImportError> {
        if self.done {
            return Ok(None);
        }
        if self.pages >= u64::from(self.max_pages) {
            self.done = true;
            self.truncated = true;
            return Ok(None);
        }
        ensure_not_cancelled(cancel)?;

        let request = ListRequest {
            prefix: String::new(),
            delimiter: None,
            max_keys: self.page_size,
            continuation_token: self.token.clone(),
        };
        let permit = self.take_permit().await?;
        let answer = self
            .member
            .object_store()
            .list_page(request, cancel.clone())
            .await;
        drop(permit);

        let page = answer?;
        let scanned = read_page(
            self.member.id().as_str(),
            &page,
            self.page_size,
            &self.reserved_prefix,
            self.skip_prefix.as_deref(),
        )?;

        self.pages += 1;
        match page.next_continuation_token {
            Some(token) if page.is_truncated => {
                if !self.seen.insert(token.clone()) {
                    return Err(ImportError::ListingRepeats {
                        member: self.member.id().as_str().to_owned(),
                        token: reportable(&token),
                    });
                }
                self.token = Some(token);
            }
            None if page.is_truncated => {
                return Err(ImportError::MissingToken {
                    member: self.member.id().as_str().to_owned(),
                });
            }
            _ => {
                self.done = true;
            }
        }
        Ok(Some(scanned))
    }

    /// Hold one of the pass's listing slots for the duration of one request.
    async fn take_permit(&self) -> Result<Option<OwnedSemaphorePermit>, ImportError> {
        match &self.gate {
            // the semaphore is never closed in this tree; a closed one means the pass
            // is over, which is the same answer as cancellation
            Some(gate) => {
                Ok(Some(Arc::clone(gate).acquire_owned().await.map_err(
                    |_| ImportError::Storage(StorageError::Cancelled),
                )?))
            }
            None => Ok(None),
        }
    }
}

/// The member's etag as a plain string: the catalog stores etags, never revisions.
/// A listing that named none is not an error — the key is still a key.
fn etag_of(etag: Option<&s3drive_core::Etag>) -> Option<String> {
    etag.map(|etag| etag.as_str().to_owned())
}

/// Turn one answered page into the keys a pass may import.
///
/// Pure on purpose: the hostile-listing rules are the part of the walk that must be
/// pinned hardest, and a rule that needs a bucket to test is a rule that gets tested
/// once and never again.
fn read_page(
    member: &str,
    page: &s3drive_core::ListPageOutcome,
    page_size: u32,
    reserved_prefix: &str,
    skip_prefix: Option<&str>,
) -> Result<ScannedPage, ImportError> {
    if page.entries.len() > page_size as usize {
        return Err(ImportError::ListingOverflow {
            member: member.to_owned(),
            asked: page_size,
            count: page.entries.len(),
        });
    }
    let mut scanned = ScannedPage::default();
    let mut in_page: BTreeSet<&str> = BTreeSet::new();
    for entry in &page.entries {
        let raw = entry.key.as_str();
        if !in_page.insert(raw) {
            return Err(ImportError::DuplicateKey {
                member: member.to_owned(),
                key: reportable(raw),
            });
        }
        if path_is_under(raw, reserved_prefix)
            || skip_prefix.is_some_and(|prefix| path_is_under(raw, prefix))
        {
            scanned.own += 1;
            continue;
        }
        match namespace_refusal(raw) {
            Some(reason) => scanned.skipped.push(SkippedKey {
                key: raw.to_owned(),
                reason,
            }),
            None => scanned.keys.push(ScannedKey {
                key: raw.to_owned(),
                size: entry.size,
                etag: etag_of(entry.revision.etag.as_ref()),
                modified_ms: millis(entry.last_modified),
            }),
        }
    }
    Ok(scanned)
}

/// `SystemTime` to milliseconds since the epoch, saturating into nothing when the host
/// clock cannot represent it (before 1970 is not a member's timestamp).
fn millis(at: Option<SystemTime>) -> Option<u64> {
    let at = at?;
    let millis = at.duration_since(SystemTime::UNIX_EPOCH).ok()?.as_millis();
    u64::try_from(millis).ok()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use s3drive_core::{Etag, ListPageOutcome, ObjectKey, ObjectMetadata, Revision};

    use super::*;

    fn entry(key: &str, size: u64) -> ObjectMetadata {
        ObjectMetadata::new(
            ObjectKey::new(key).unwrap(),
            size,
            Revision::from_etag(Etag::new("\"m-e1\"").unwrap()),
        )
    }

    fn page(keys: &[(&str, u64)]) -> ListPageOutcome {
        ListPageOutcome {
            entries: keys.iter().map(|(key, size)| entry(key, *size)).collect(),
            ..ListPageOutcome::default()
        }
    }

    #[test]
    fn the_pools_own_keys_are_counted_and_never_imported() {
        let read = read_page(
            "aws",
            &page(&[(".s3drive/locks/exclusive.json", 1), ("projects/a", 2)]),
            100,
            ".s3drive/",
            None,
        )
        .unwrap();
        assert_eq!(read.own, 1);
        assert_eq!(read.keys.len(), 1);
        assert_eq!(read.keys[0].key, "projects/a");
        assert_eq!(
            read.keys[0].etag.as_deref(),
            Some("\"m-e1\""),
            "the member's etag travels with the key"
        );
    }

    #[test]
    fn an_unusable_key_is_skipped_with_its_reason() {
        // a key like `a//b` never reaches here: `ListPageOutcome` carries `ObjectKey`s, and
        // the seam refused it already. What the pool adds on top of that is the Windows
        // shapes — a trailing dot, an alternate data stream — and the key length.
        let read = read_page(
            "aws",
            &page(&[("notes.", 1), ("dir/name:stream", 1), ("fine.txt", 3)]),
            100,
            ".s3drive/",
            None,
        )
        .unwrap();
        assert_eq!(read.keys.len(), 1);
        assert_eq!(read.keys[0].key, "fine.txt");
        assert_eq!(read.skipped.len(), 2);
        assert!(read.skipped.iter().any(|skipped| skipped.key == "notes."));
        assert!(
            read.skipped
                .iter()
                .any(|skipped| skipped.key == "dir/name:stream")
        );
    }

    #[test]
    fn a_key_twice_in_one_page_is_refused() {
        let error = read_page(
            "aws",
            &page(&[("a.txt", 1), ("a.txt", 1)]),
            100,
            ".s3drive/",
            None,
        )
        .unwrap_err();
        assert!(matches!(error, ImportError::DuplicateKey { .. }), "{error}");
    }

    #[test]
    fn a_page_bigger_than_asked_for_is_refused() {
        let error = read_page(
            "aws",
            &page(&[("a", 1), ("b", 1), ("c", 1)]),
            2,
            ".s3drive/",
            None,
        )
        .unwrap_err();
        assert!(
            matches!(
                error,
                ImportError::ListingOverflow {
                    asked: 2,
                    count: 3,
                    ..
                }
            ),
            "{error}"
        );
    }
}
