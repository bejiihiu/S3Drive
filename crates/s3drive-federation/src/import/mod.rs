//! Attach, import, reconcile: what the pool does with the keys a member already holds.
//!
//! A pool assumes its members are empty, or hold nothing but the pool's own keys. A
//! member that already holds a bucket somebody filled breaks that assumption in one of
//! three documented ways, and this module is the only place that changes the catalog by
//! walking a member instead of by a write.
//!
//! ## Three modes, one rule
//!
//! | mode | the member's existing objects | who owns paths | what it costs |
//! |---|---|---|---|
//! | `managed` | expected empty, or S3Drive's own keys. A foreign key **refuses the pass**, naming the count and the first examples, unless the caller asked to adopt it ([`ImportOptions::adopt_foreign`]) — which turns it into `import` | the catalog | nothing |
//! | `attach` | exposed as they are: catalog rows with `origin = attached`, keys under `foreign/<member>/<original path>` so nothing collides | the member (the pool mirrors) | nothing moves; an edit is written back to the same member, because a live object is never re-placed |
//! | `import` | adopted in place (`adopt`, the default: no byte moves) or copied into the pool layout (`--copy`: bytes move once) | the catalog | adopt: those keys must never be renamed by another client. copy: the network, once |
//!
//! The rule above the table is the one that matters: **an existing catalog row is never
//! overwritten.** Every write this module makes happens under `CreateNew`, so a key that
//! appeared between the scan and the commit is a recorded conflict and not a lost object.
//!
//! ## Conflict policy
//!
//! Two members can hold the same logical path. One of three answers is required, and the
//! policy is the same object in a dry run, in the real pass and in a test
//! ([`conflicts`]):
//!
//! * [`ConflictPolicy::Namespace`] (default) — the later member's tree becomes visible
//!   under `foreign/<member>/<original>`. Nothing collides, nothing is renamed.
//! * [`ConflictPolicy::Rename`] — the later copy lands as `name (2).txt` and the chain is
//!   walked (`name (3).txt`, …) until a free name exists. A stem is what precedes the
//!   last dot of the file name; the directory is never touched.
//! * [`ConflictPolicy::ConflictArea`] — the copy the catalog already holds keeps the path,
//!   and the loser is handed to the mount's conflict area (bytes, member, etag, holder)
//!   *and* indexed under `foreign/<member>/<original>`, which is what makes a second pass
//!   idempotent instead of depositing the same bytes again.
//!
//! A dry run reports the count and the first ten conflicts **before** anything is written;
//! it writes no row, opens no transaction, and asks no member for anything beyond the
//! listing.
//!
//! ## The scan, and the transaction it does not hold
//!
//! [`scan`] walks `list_page` pages: one chain per member, at most
//! [`scan::MAX_PAGES_IN_FLIGHT`] listings on the wire across a pass, a page budget, and a
//! cancellation check between pages. Every page is untrusted input: an illegal key is
//! skipped and reported, a key repeated inside one page and a continuation token that
//! repeats itself are typed refusals, and a page bigger than the size asked for is one
//! too.
//!
//! [`land`] then works a batch in three phases — decide from the catalog (a read), move
//! the bytes a copy or a deposit needs (member calls, no transaction held), commit every
//! row in **one transaction**. A re-run classifies everything as already present, opens
//! no transaction at all, and reports a delta of zero.
//!
//! ## Reconciliation the other way
//!
//! [`verify`] asks each member about the copies the catalog holds there, and reports
//! `missing`, `differs`, `unreachable` and (on a full pass) `foreign` — keys the member
//! holds that the catalog does not know. It writes nothing. A sample is drawn by one
//! stated rule with a fixed seed, and **a detach decision requires the full pass, and a
//! content pass**: [`VerifyReport::detach_ready`] is `false` for a sampled or
//! metadata-only pass however clean it was, because size and etag are not the bytes.
//!
//! ## Standing on the composition root
//!
//! The crate has no namespace index and must not grow one, so the two things a pass makes
//! visible outside the catalog go through [`ImportSink`]: an [`ImportedEntry`] per row it
//! created, and a [`ConflictDeposit`] per losing copy. The CLI implements it over the
//! mount's index and conflict area; [`DiscardSink`] is the sink for a pass that only wants
//! the catalog filled.

pub mod conflicts;
mod decide;
pub mod land;
pub mod scan;
pub mod types;
pub mod verify;

pub use conflicts::{
    IMPORT_NAMESPACE, MAX_RENAME_ATTEMPTS, catalog_key_refusal, member_namespace, namespace_key,
    namespace_refusal, rename_candidate,
};
pub use land::import_member;
pub use scan::{MAX_PAGES_IN_FLIGHT, ScannedKey, ScannedPage, SkippedKey, Walk};
pub use types::{
    ConflictDeposit, ConflictPolicy, ConflictRecord, DiscardSink, ImportError, ImportOptions,
    ImportReport, ImportSink, ImportVia, ImportedEntry, REPORTED_EXAMPLES, RefusedKey,
};
pub use verify::{
    SAMPLE_SEED, VERIFY_MAX_PAGES, VerifyDepth, VerifyFinding, VerifyKind, VerifyReport,
    VerifyScope, verify_member,
};
