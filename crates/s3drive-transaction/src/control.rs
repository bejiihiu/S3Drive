//! The control plane handle: prefix, epoch, chain key, key layout and the
//! shared object plumbing (bounded reads, conditional puts, bounded listings).
//!
//! The object kinds live in sibling modules as `impl ChunkControlPlane`
//! blocks over the same fields: [`crate::manifest`], [`crate::head`],
//! [`crate::txn`], [`crate::journal`] and [`crate::snapshot`].

use std::fmt;
use std::sync::Arc;

use bytes::Bytes;
use s3drive_catalog::pool::control::MacKey;
use s3drive_core::{ByteRange, Etag, ObjectKey, WriteCondition};
use s3drive_manifest::FileRef;
use s3drive_storage::objects::MAX_LIST_KEYS;
use s3drive_storage::{
    GetRangeRequest, ListRequest, ObjectMetadata, ObjectStore, PutOutcome, PutRequest, StorageError,
};
use tokio_util::sync::CancellationToken;

use crate::MAX_MANIFEST_BYTES;
use crate::errors::{ControlError, Result, preview};
use crate::validate::{validate_epoch, validate_id};

/// How many listing pages one control-plane walk may ask for.
///
/// One page is [`MAX_LIST_KEYS`] keys, so this is sixty-four thousand keys —
/// far past any journal still worth reading, and far short of "keep asking
/// until the disk fills".
pub const MAX_LIST_PAGES: usize = 64;

/// Hard ceiling on keys a single bounded listing may return.
pub const MAX_LISTED_KEYS: usize = MAX_LIST_PAGES * MAX_LIST_KEYS as usize;

/// The chunk control plane on one control member: manifests, heads,
/// transaction records, the keyed journal chain and the snapshots.
///
/// Built once per pool mount over the pinned control member's adapter. Every
/// method takes a [`CancellationToken`] and returns a typed [`ControlError`];
/// nothing here spawns a task, sleeps or opens a connection of its own.
pub struct ChunkControlPlane {
    pub(crate) store: Arc<dyn ObjectStore>,
    /// The reserved prefix with trailing slashes trimmed.
    pub(crate) prefix: String,
    /// `<prefix>/chunks`, the root of every key this plane writes.
    pub(crate) base: String,
    pub(crate) epoch: String,
    pub(crate) key: MacKey,
    pub(crate) max_pages: usize,
    pub(crate) max_manifest_bytes: usize,
    pub(crate) max_listed_keys: usize,
}

// hand-written: the store behind the `Arc` has no `Debug`, and the key must
// not be printed anyway
impl fmt::Debug for ChunkControlPlane {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChunkControlPlane")
            .field("prefix", &self.prefix)
            .field("epoch", &self.epoch)
            .finish_non_exhaustive()
    }
}

impl ChunkControlPlane {
    /// Pin a control plane to `control` under `reserved_prefix` for the pool
    /// `epoch`, chaining with `key`.
    ///
    /// The layout root is `<reserved_prefix trimmed of trailing '/'>/chunks`
    /// (the default `.s3drive` reserved prefix gives `.s3drive/chunks`).
    ///
    /// # Errors
    ///
    /// [`ControlError::InvalidKey`] for a prefix that is not a safe relative
    /// key prefix (empty, absolute, dot segments, backslash, control
    /// characters, too long for the layout) or an epoch that is empty,
    /// over-long or carries whitespace/control characters.
    pub fn new(
        control: Arc<dyn ObjectStore>,
        reserved_prefix: &str,
        epoch: impl Into<String>,
        key: MacKey,
    ) -> Result<Self> {
        let prefix = clean_prefix(reserved_prefix)?;
        let epoch = epoch.into();
        validate_epoch("control epoch", &epoch)?;
        let base = base_of(&prefix);
        Ok(Self {
            store: control,
            prefix,
            base,
            epoch,
            key,
            max_pages: MAX_LIST_PAGES,
            max_manifest_bytes: MAX_MANIFEST_BYTES,
            max_listed_keys: MAX_LISTED_KEYS,
        })
    }

    /// Lower the manifest byte cap (the tests use a small one to hit
    /// [`ControlError::TooLarge`] without allocating sixty-four megabytes).
    #[must_use]
    pub fn with_max_manifest_bytes(mut self, bytes: usize) -> Self {
        self.max_manifest_bytes = bytes;
        self
    }

    /// The manifest byte cap this plane reads, writes and lets `publish`
    /// decode under.
    #[must_use]
    pub fn max_manifest_bytes(&self) -> usize {
        self.max_manifest_bytes
    }

    /// The pool epoch this plane stamps on records and checks on reads.
    #[must_use]
    pub fn epoch(&self) -> &str {
        &self.epoch
    }

    /// The layout root (`<reserved prefix>/chunks`).
    #[must_use]
    pub fn base_prefix(&self) -> &str {
        &self.base
    }

    /// Key of one manifest generation:
    /// `<cp>/manifests/<file_ref>/<gen:020>.cbor`.
    ///
    /// Zero-padded so a listing is in generation order.
    #[must_use]
    pub fn manifest_key(&self, file_ref: &FileRef, generation: u64) -> String {
        format!(
            "{}/manifests/{}/{generation:020}.cbor",
            self.base,
            file_ref.as_str()
        )
    }

    /// Key of one file's head record: `<cp>/heads/<file_ref>.json`.
    #[must_use]
    pub fn head_key(&self, file_ref: &FileRef) -> String {
        format!("{}/heads/{}.json", self.base, file_ref.as_str())
    }

    /// Key of one transaction record: `<cp>/transactions/<id>.json`.
    ///
    /// # Errors
    ///
    /// [`ControlError::InvalidKey`] for an id that is not
    /// `[A-Za-z0-9._-]{1,200}`.
    pub fn txn_key(&self, txn_id: &str) -> Result<String> {
        validate_id("transaction id", txn_id)?;
        Ok(format!("{}/transactions/{txn_id}.json", self.base))
    }

    /// Key of one file snapshot record: `<cp>/snapshots/<id>.json`.
    ///
    /// # Errors
    ///
    /// [`ControlError::InvalidKey`] for an id that is not
    /// `[A-Za-z0-9._-]{1,200}`.
    pub fn snapshot_key(&self, id: &str) -> Result<String> {
        validate_id("snapshot id", id)?;
        Ok(format!("{}/snapshots/{id}.json", self.base))
    }

    /// Key of the signed catalog snapshot envelope:
    /// `<cp>/catalog/snapshot.json`.
    #[must_use]
    pub fn catalog_snapshot_key(&self) -> String {
        catalog_snapshot_key_in(&self.base)
    }

    /// Key of the signed catalog snapshot envelope under `reserved_prefix`:
    /// `<reserved prefix trimmed of trailing '/'>/chunks/catalog/snapshot.json`.
    ///
    /// The layout [`Self::catalog_snapshot_key`] uses, available before the
    /// plane is built: restore reads the envelope's epoch from this key before
    /// it can construct a plane.
    ///
    /// # Errors
    ///
    /// [`ControlError::InvalidKey`] for a prefix that is not a safe relative
    /// key prefix.
    pub fn catalog_snapshot_key_for(reserved_prefix: &str) -> Result<String> {
        let prefix = clean_prefix(reserved_prefix)?;
        Ok(catalog_snapshot_key_in(&base_of(&prefix)))
    }

    /// Key of one journal record: `<cp>/journal/<seq:020>.json`.
    #[must_use]
    pub fn journal_record_key(&self, seq: u64) -> String {
        format!("{}/journal/{seq:020}.json", self.base)
    }

    /// Key of the old whole-object federation snapshot, only ever looked at
    /// to refuse a bucket that still holds one.
    pub(crate) fn legacy_snapshot_key(&self) -> String {
        format!("{}/snapshot.json", self.prefix)
    }

    /// Prefix every journal record lives under.
    pub(crate) fn journal_prefix(&self) -> String {
        format!("{}/journal/", self.base)
    }

    // -----------------------------------------------------------------------
    // shared object plumbing
    // -----------------------------------------------------------------------

    /// One whole object, bounded to `cap` bytes before it is parsed.
    ///
    /// Asks for `cap + 1` bytes so an oversized object is noticed without
    /// reading it all; a member answer over the cap is
    /// [`ControlError::TooLarge`]. `Ok(None)` is a missing object.
    pub(crate) async fn read_capped(
        &self,
        key: &str,
        what: &'static str,
        cap: usize,
        cancel: &CancellationToken,
    ) -> Result<Option<(Bytes, Option<Etag>)>> {
        ensure(cancel)?;
        let range = ByteRange::from_start_len(0, cap as u64 + 1).map_err(|error| {
            ControlError::Corrupt {
                what: what.to_owned(),
                reason: format!("unusable read cap {cap}: {error}"),
            }
        })?;
        let request = GetRangeRequest::new(object_key(key)?, range);
        match self.store.get_range(request, cancel.clone()).await {
            Ok(outcome) => {
                let reported = outcome
                    .total_size
                    .and_then(|total| usize::try_from(total).ok())
                    .unwrap_or(0);
                let bytes = outcome.data.len().max(reported);
                if outcome.data.len() > cap || reported > cap {
                    return Err(ControlError::TooLarge {
                        what,
                        bytes,
                        limit: cap,
                    });
                }
                Ok(Some((outcome.data, outcome.revision.etag)))
            }
            Err(StorageError::NotFound { .. }) => Ok(None),
            Err(error) => Err(storage(error)),
        }
    }

    /// One conditional put through the store seam.
    pub(crate) async fn put_conditional(
        &self,
        key: &str,
        body: Bytes,
        condition: WriteCondition,
        cancel: &CancellationToken,
    ) -> Result<PutOutcome> {
        ensure(cancel)?;
        let mut request = PutRequest::new(object_key(key)?, body);
        request.condition = condition;
        self.store
            .put(request, cancel.clone())
            .await
            .map_err(storage)
    }

    /// One bounded listing under `prefix`: at most [`MAX_LIST_PAGES`] pages
    /// and [`MAX_LISTED_KEYS`] keys, sorted by key.
    ///
    /// A lister that hands back the token it was given is stopped on the spot
    /// ([`ControlError::ListingUnbounded`]), and so is one that makes fresh
    /// tokens forever once the page bound is hit.
    pub(crate) async fn list_entries(
        &self,
        prefix: &str,
        cancel: &CancellationToken,
    ) -> Result<Vec<ObjectMetadata>> {
        ensure(cancel)?;
        let inside =
            prefix.starts_with(&format!("{}/", self.base)) && !prefix.chars().any(char::is_control);
        if !inside {
            return Err(ControlError::InvalidKey {
                what: "listing prefix",
                value: preview(prefix),
                reason: "a control listing prefix must sit under the plane's chunks prefix",
            });
        }
        let mut entries: Vec<ObjectMetadata> = Vec::new();
        let mut token: Option<String> = None;
        let mut pages = 0usize;
        loop {
            ensure(cancel)?;
            let mut request = ListRequest::new(prefix.to_owned());
            request.max_keys = MAX_LIST_KEYS;
            request.continuation_token = token.clone();
            let page = self
                .store
                .list_page(request, cancel.clone())
                .await
                .map_err(storage)?;
            pages += 1;
            if pages > self.max_pages {
                return Err(ControlError::ListingUnbounded {
                    limit: self.max_pages,
                });
            }
            entries.extend(page.entries);
            if entries.len() > self.max_listed_keys {
                return Err(ControlError::ListingUnbounded {
                    limit: self.max_listed_keys,
                });
            }
            if !page.is_truncated {
                break;
            }
            let Some(next) = page.next_continuation_token else {
                break;
            };
            if token.as_deref() == Some(next.as_str()) {
                // a lister handing back the token it was given would list the
                // same page until the process dies
                return Err(ControlError::ListingUnbounded { limit: pages });
            }
            token = Some(next);
        }
        entries.sort_by(|left, right| left.key.as_str().cmp(right.key.as_str()));
        Ok(entries)
    }

    /// One bounded listing of object keys under a control-plane prefix.
    ///
    /// `prefix` must sit under [`Self::base_prefix`] (for example
    /// `<cp>/manifests/<file_ref>/` or `<cp>/journal/`). At most
    /// [`MAX_LIST_PAGES`] pages and [`MAX_LISTED_KEYS`] keys are walked; a
    /// listing that will not end is [`ControlError::ListingUnbounded`].
    ///
    /// # Errors
    ///
    /// [`ControlError::InvalidKey`] for a prefix outside the plane,
    /// [`ControlError::ListingUnbounded`], [`ControlError::Cancelled`], and
    /// storage failures.
    pub async fn list_prefix(
        &self,
        prefix: &str,
        cancel: CancellationToken,
    ) -> Result<Vec<String>> {
        let entries = self.list_entries(prefix, &cancel).await?;
        Ok(entries
            .into_iter()
            .map(|meta| meta.key.to_string())
            .collect())
    }
}

/// Fail fast when the caller's token already fired.
pub(crate) fn ensure(cancel: &CancellationToken) -> Result<()> {
    if cancel.is_cancelled() {
        Err(ControlError::Cancelled)
    } else {
        Ok(())
    }
}

/// Map a storage failure to the control plane's error, keeping cancellation
/// typed as [`ControlError::Cancelled`].
pub(crate) fn storage(error: StorageError) -> ControlError {
    match error {
        StorageError::Cancelled => ControlError::Cancelled,
        other => ControlError::Storage(other),
    }
}

/// True for the two storage failures a conditional write returns when the
/// object moved under it.
pub(crate) fn is_condition_failure(error: &ControlError) -> bool {
    matches!(
        error,
        ControlError::Storage(StorageError::PreconditionFailed | StorageError::ConditionalConflict)
    )
}

/// The etag an answer carries, or a loud refusal when the member did not say.
pub(crate) fn etag_of(key: &str, etag: &Option<Etag>) -> Result<Etag> {
    etag.clone().ok_or_else(|| ControlError::Corrupt {
        what: key.to_owned(),
        reason: "the member's answer carries no etag to report".to_owned(),
    })
}

pub(crate) fn object_key(key: &str) -> Result<ObjectKey> {
    ObjectKey::new(key.to_owned()).map_err(|error| ControlError::InvalidKey {
        what: "object key",
        value: preview(key),
        reason: match error {
            s3drive_core::CoreError::EmptyObjectKey => "it is empty",
            s3drive_core::CoreError::ObjectKeyContainsNul => "it carries a NUL byte",
            s3drive_core::CoreError::AbsoluteObjectKey(_) => "it must be relative",
            _ => "it has an empty, dot, backslash or control segment",
        },
    })
}

fn base_of(prefix: &str) -> String {
    format!("{prefix}/chunks")
}

fn catalog_snapshot_key_in(base: &str) -> String {
    format!("{base}/catalog/snapshot.json")
}

fn clean_prefix(raw: &str) -> Result<String> {
    let prefix = raw.trim_end_matches('/');
    let bad = |reason: &'static str| ControlError::InvalidKey {
        what: "control prefix",
        value: preview(raw),
        reason,
    };
    if prefix.is_empty() {
        return Err(bad("the reserved prefix is empty"));
    }
    if prefix.len() > 900 {
        return Err(bad(
            "the reserved prefix is too long for the control key layout",
        ));
    }
    if prefix.starts_with('/') || prefix.starts_with('\\') {
        return Err(bad("the reserved prefix must be relative"));
    }
    for segment in prefix.split('/') {
        if segment.is_empty()
            || segment == "."
            || segment == ".."
            || segment.contains('\\')
            || segment.chars().any(char::is_control)
        {
            return Err(bad(
                "the reserved prefix has an empty, dot, backslash or control segment",
            ));
        }
    }
    Ok(prefix.to_owned())
}
