//! Listing: the pool's namespace, served from the catalog.
//!
//! Not implemented yet — this module documents the contract its owner builds.
//!
//! A federated `list_page` reads the **catalog**, not the members. Walking member
//! buckets cannot work here and must not be attempted:
//!
//! - a member's bucket holds keys this pool did not write (another pool's prefix, a
//!   previous attach, somebody else's files), and a listing that merged them would
//!   invent objects the catalog cannot route to;
//! - the same key can be on several members (a replica), so a merge would return
//!   duplicates;
//! - a per-member continuation token cannot be combined into one page without asking
//!   every member for every page, which is a fan-out per keystroke.
//!
//! The catalog's `objects` table is already ordered by key and already knows which
//! rows are live, so a page is one indexed range scan and the continuation token is
//! simply the last key of the previous page. That also makes `namespace rebuild` a
//! local operation.
//!
//! ## What the page must honour
//!
//! [`s3drive_storage::ListRequest::validate`] first (an empty prefix, a leading slash
//! or `max_keys` outside `1..=1000` is refused, not clamped), then `prefix`,
//! `delimiter` and `max_keys`. With a delimiter, keys past the delimiter collapse into
//! `common_prefixes` — the shape the directory listing expects — and a page may end
//! early to keep the counts honest. Tombstones are not listed. A reserved key
//! (`.s3drive/…`) is not a user object and does not appear.
//!
//! A page of `ListPageOutcome` carries `is_truncated` and `next_continuation_token`;
//! the token is opaque to the caller and is only ever the catalog's last key, so a
//! token from another pool cannot list this one's keys (it simply names no row).
//!
//! ## The signatures this module is expected to provide
//!
//! ```ignore
//! pub async fn list_page(
//!     store: &FederatedStore,
//!     request: ListRequest,
//!     cancel: CancellationToken,
//! ) -> Result<ListPageOutcome, StorageError>;
//! ```
