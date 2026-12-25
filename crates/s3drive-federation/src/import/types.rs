//! The shapes an import pass speaks in: its knobs, its report, and its refusals.
//!
//! Everything a caller can set is in [`ImportOptions`]; everything a pass found out
//! is in [`ImportReport`]. A report is a *value*: it can be printed, stored by a CLI
//! or asserted by a test, and it never borrows the catalog or a member.
//!
//! Two rules shape the report fields, and both come from the same place — a member
//! is hostile by default:
//!
//! 1. **Nothing in it is unbounded.** A bucket with a million bad keys produces a
//!    report with ten examples and a count, not a million strings; the same for
//!    conflicts. [`REPORTED_EXAMPLES`] is the cap.
//! 2. **Every string that came from a member is escaped and shortened** before it
//!    reaches a report line. A key with a newline in it would otherwise forge a log
//!    entry, and a key that is 8 KiB of UTF-8 would otherwise be a report nobody can
//!    read.

use std::fmt;

use s3drive_pool::{MemberId, MemberMode};
use s3drive_storage::StorageError;

use crate::StoreError;

/// How many examples of one finding a report keeps while counting all of them.
pub const REPORTED_EXAMPLES: usize = 10;

/// How a conflicted key is resolved when two members hold the same path.
///
/// The rule above all three is the same: **an existing catalog row is never
/// overwritten**. A policy only decides where the *second* copy becomes visible.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ConflictPolicy {
    /// The later member's tree lands under `foreign/<member>/<original>`. Nothing
    /// collides and nothing is renamed.
    #[default]
    Namespace,
    /// The later copy lands as `name (2).txt` next to the first; the chain is walked
    /// until a free name exists.
    Rename,
    /// The first copy (by catalog state, not by scan order) keeps the path, and the
    /// loser is indexed under `foreign/<member>/<original>` *and* handed to the
    /// conflict area of the mount.
    ConflictArea,
}

impl ConflictPolicy {
    /// The word a CLI prints and a user typed.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Namespace => "namespace",
            Self::Rename => "rename",
            Self::ConflictArea => "conflict-area",
        }
    }
}

impl fmt::Display for ConflictPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// How one object entered the pool, which is what the sink reports to the mount.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImportVia {
    /// Adopted where it lies: the member's key is the pool's copy and no byte moved.
    Adopted,
    /// Copied into the pool's own key on the same member; the source was removed.
    Copied,
    /// Attached: the member keeps its tree, the pool mirrors it under
    /// `foreign/<member>/…`.
    Attached,
}

/// One row an import created, as the composition root hears about it.
#[derive(Debug, Clone)]
pub struct ImportedEntry<'a> {
    /// The federation key the object is now visible at.
    pub key: &'a str,
    /// The member the bytes live on.
    pub member: &'a MemberId,
    /// The key inside that member.
    pub physical_key: &'a str,
    /// Logical size in bytes.
    pub size: u64,
    /// The pool revision the row now carries; `"p<version>"` is its etag.
    pub version: u64,
    /// The object's last-modified time, ms since the unix epoch.
    pub modified_at_ms: u64,
    /// How the object entered the pool.
    pub via: ImportVia,
}

/// A losing copy on its way to the mount's conflict area.
///
/// The bytes are already read: the federation owns the member connection and the
/// sink owns the place they go. A sink that cannot afford to hold them should refuse
/// (an `Err` from [`ImportSink::conflicted`]) rather than drop them silently.
#[derive(Debug, Clone)]
pub struct ConflictDeposit<'a> {
    /// The key the member holds, unchanged.
    pub key: &'a str,
    /// The member that lost the path.
    pub member: &'a MemberId,
    /// The member whose row already owns the path, when the catalog names one.
    pub held_by: Option<&'a str>,
    /// The member's own etag for these bytes, so two deposits of the same copy are
    /// tellable apart.
    pub etag: Option<&'a str>,
    /// The bytes themselves.
    pub bytes: &'a [u8],
}

/// What an import tells the mount: which path became visible, and what it could not
/// take.
///
/// The trait is the seam T18 exists for: the federation crate has no namespace index
/// and must not grow one, so the composition root implements this over the mount's
/// index (and its conflict area) and passes it in.
///
/// Both methods may fail, and a failure is reported but does not roll the catalog
/// back: the catalog row is the truth about where the bytes are, and a namespace
/// entry can be rebuilt from it. The pass carries on and the report says what was
/// not announced, so a CLI can fail the command honestly.
pub trait ImportSink: Send + Sync {
    /// A pool object became visible at `key`.
    ///
    /// # Errors
    ///
    /// any message the caller's own implementation has; it is collected into
    /// [`ImportReport::sink_failures`] and does not stop the pass.
    fn imported(&self, entry: &ImportedEntry<'_>) -> Result<(), String>;

    /// A losing copy is ready for the conflict area.
    ///
    /// # Errors
    ///
    /// as [`ImportSink::imported`].
    fn conflicted(&self, deposit: &ConflictDeposit<'_>) -> Result<(), String>;
}

/// A sink that keeps nothing: for a pass that only wants the catalog filled, and for
/// tests that do not care about the namespace side.
pub struct DiscardSink;

impl ImportSink for DiscardSink {
    fn imported(&self, _entry: &ImportedEntry<'_>) -> Result<(), String> {
        Ok(())
    }

    fn conflicted(&self, _deposit: &ConflictDeposit<'_>) -> Result<(), String> {
        Ok(())
    }
}

/// The knobs of one pass.
///
/// The member's *mode* is not here: it is a fact about the member, stated once in the
/// pool document, and a second copy in a command line is a second answer to the same
/// question.
#[derive(Debug, Clone)]
pub struct ImportOptions {
    /// The member whose keys are scanned.
    pub member: MemberId,
    /// How a collision on a path is resolved.
    pub policy: ConflictPolicy,
    /// `import` mode: adopt in place (no bytes move) or copy into the pool layout.
    pub adopt: bool,
    /// `managed` mode: a prefix that holds foreign keys is refused unless this is set,
    /// which turns the pass into an `import`. Deliberately *not* the same flag as
    /// [`ImportOptions::adopt`]: an import adopts by default, while a managed member's
    /// foreign prefix is a decision the operator has to make out loud.
    pub adopt_foreign: bool,
    /// Report what would happen and write nothing — not to the catalog, and not a
    /// byte to a member beyond the listing.
    pub dry_run: bool,
    /// Keys per listing request (`1..=1000`).
    pub page_size: u32,
    /// Pages this pass may read before it stops and says it was cut short.
    pub max_pages: u32,
    /// Scanned keys per catalog transaction. One batch is one transaction, so this is
    /// also the size of the work a crash can lose.
    pub batch: usize,
    /// The instant the pass started. Only used where the member stated no time for an
    /// object: an imported row's timestamps are the member's own `LastModified`.
    pub now_ms: u64,
}

impl ImportOptions {
    /// A pass over `member`, started at `now_ms`, with the documented defaults:
    /// namespace policy, adopt in place, 1000 keys a page, 10 000 pages, 200 keys a
    /// transaction, not a dry run, and a managed member's foreign prefix refused.
    #[must_use]
    pub fn new(member: MemberId, now_ms: u64) -> Self {
        Self {
            member,
            policy: ConflictPolicy::Namespace,
            adopt: true,
            adopt_foreign: false,
            dry_run: false,
            page_size: s3drive_storage::objects::MAX_LIST_KEYS,
            max_pages: 10_000,
            batch: 200,
            now_ms,
        }
    }

    /// Resolve a path collision this way.
    #[must_use]
    pub fn with_policy(mut self, policy: ConflictPolicy) -> Self {
        self.policy = policy;
        self
    }

    /// Copy the bytes into the pool layout instead of adopting them where they lie
    /// (`import` mode only; costs the network once).
    #[must_use]
    pub fn with_copy(mut self) -> Self {
        self.adopt = false;
        self
    }

    /// Accept a managed member's foreign prefix and treat it as an import.
    #[must_use]
    pub fn adopting_foreign(mut self) -> Self {
        self.adopt_foreign = true;
        self
    }

    /// Read the listing and the catalog, write nothing.
    #[must_use]
    pub fn dry_run(mut self) -> Self {
        self.dry_run = true;
        self
    }

    /// Ask for a smaller or larger listing page (`0` and values above the provider
    /// ceiling are clamped).
    #[must_use]
    pub fn with_page_size(mut self, page_size: u32) -> Self {
        self.page_size = page_size.clamp(1, s3drive_storage::objects::MAX_LIST_KEYS);
        self
    }

    /// Stop after this many pages (`0` is read as one).
    #[must_use]
    pub fn with_max_pages(mut self, max_pages: u32) -> Self {
        self.max_pages = max_pages.max(1);
        self
    }

    /// Commit this many scanned keys per transaction (`0` is read as one).
    #[must_use]
    pub fn with_batch(mut self, batch: usize) -> Self {
        self.batch = batch.max(1);
        self
    }
}

/// One path two members both hold, and what the policy did with it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConflictRecord {
    /// The key the member holds, escaped and shortened.
    pub key: String,
    /// The member being scanned.
    pub member: MemberId,
    /// The member whose row already owns the path, when the catalog names one.
    pub held_by: Option<String>,
    /// Where the later copy was made visible: the namespaced or renamed key, or
    /// `None` when nothing was written.
    pub resolved: Option<String>,
    /// The policy that decided.
    pub policy: ConflictPolicy,
    /// Was a copy handed to the conflict area?
    pub deposited: bool,
    /// One line saying what the collision was or what became of it.
    pub detail: String,
}

/// A key the pass would not import, and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefusedKey {
    /// The key as the member spelled it, escaped and shortened.
    pub key: String,
    /// One clause saying what is wrong with it.
    pub reason: String,
}

/// Everything one pass did (or, in a dry run, would do).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportReport {
    /// The member that was scanned.
    pub member: MemberId,
    /// The mode the pass actually used: `managed` with `adopt` is an `import`.
    pub mode: MemberMode,
    /// Was anything written?
    pub dry_run: bool,
    /// Listing pages read.
    pub pages: u64,
    /// Keys the member listed.
    pub scanned: u64,
    /// Of those, keys under the pool's reserved prefix: the pool's own area, not the
    /// member's data.
    pub own: u64,
    /// Objects the pass created (in a dry run: would create).
    pub created: u64,
    /// Keys the catalog already held identically: the delta of a re-run.
    pub skipped: u64,
    /// Copied objects whose source was left behind on the member (a copy-mode source
    /// the pass did not delete, or a crash between copy and delete).
    pub leftovers: u64,
    /// The first [`REPORTED_EXAMPLES`] conflicts; [`Self::conflicts_total`] counts all.
    pub conflicts: Vec<ConflictRecord>,
    /// Every conflict found.
    pub conflicts_total: u64,
    /// The first [`REPORTED_EXAMPLES`] refused keys; [`Self::refused_total`] counts all.
    pub refused: Vec<RefusedKey>,
    /// Every key the pass refused.
    pub refused_total: u64,
    /// Bytes read from members to make copies or deposits.
    pub copied_bytes: u64,
    /// What the sink refused to announce, as it said it.
    pub sink_failures: Vec<String>,
    /// Things an operator should read that are not refusals: a copy-mode source that
    /// could not be removed, for instance.
    pub warnings: Vec<String>,
    /// The pass stopped at [`ImportOptions::max_pages`] with keys still unread.
    pub truncated: bool,
}

impl ImportReport {
    /// An empty report for a pass that has not looked at anything yet.
    #[must_use]
    pub fn new(member: MemberId, mode: MemberMode, dry_run: bool, truncated: bool) -> Self {
        Self {
            member,
            mode,
            dry_run,
            pages: 0,
            scanned: 0,
            own: 0,
            created: 0,
            skipped: 0,
            leftovers: 0,
            conflicts: Vec::new(),
            conflicts_total: 0,
            refused: Vec::new(),
            refused_total: 0,
            copied_bytes: 0,
            sink_failures: Vec::new(),
            warnings: Vec::new(),
            truncated,
        }
    }

    /// How much this pass changed: the number a second run is expected to report as
    /// zero.
    #[must_use]
    pub const fn changed(&self) -> u64 {
        self.created
    }

    /// Did the pass finish with nothing refused, no conflict, no sink failure and no
    /// truncation?
    #[must_use]
    pub fn is_clean(&self) -> bool {
        self.conflicts_total == 0
            && self.refused_total == 0
            && self.sink_failures.is_empty()
            && !self.truncated
    }
    /// Add one refused key, keeping the first [`REPORTED_EXAMPLES`] examples.
    pub fn refuse(&mut self, key: &str, reason: impl Into<String>) {
        self.refused_total += 1;
        if self.refused.len() < REPORTED_EXAMPLES {
            self.refused.push(RefusedKey {
                key: reportable(key),
                reason: reason.into(),
            });
        }
    }

    /// Add one conflict, keeping the first [`REPORTED_EXAMPLES`] examples.
    pub fn conflict(&mut self, record: ConflictRecord) {
        self.conflicts_total += 1;
        if self.conflicts.len() < REPORTED_EXAMPLES {
            self.conflicts.push(record);
        }
    }
}

/// What an import pass (or a verify pass) can fail with.
///
/// A refusal is not a panic and not a silent skip: each variant names the member and
/// says what it did. Keys that are merely unusable are *not* here — they are reported
/// in [`ImportReport::refused`] and the pass carries on, because one bad key in a
/// bucket is not a reason to leave the other 900 000 out of the pool.
#[derive(Debug, thiserror::Error)]
pub enum ImportError {
    /// The pool's own bookkeeping refused; nothing a member did.
    #[error(transparent)]
    Store(#[from] StoreError),
    /// A member call failed where the pass needed an answer.
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// The pool document does not describe this member.
    #[error("member {member} is not part of this pool")]
    UnknownMember {
        /// The member the caller named.
        member: String,
    },
    /// The member is on its way out of the pool.
    #[error("member {member} is detached: nothing can be imported from it")]
    Detached {
        /// The member the caller named.
        member: String,
    },
    /// A managed member's prefix is not S3Drive's alone, and the caller did not ask to
    /// adopt it.
    #[error(
        "member {member} is managed but its prefix holds foreign keys ({count} seen); \
         pass --adopt to import them instead: {examples:?}"
    )]
    ForeignPrefix {
        /// The member the caller named.
        member: String,
        /// How many foreign keys were seen before the pass stopped looking.
        count: u64,
        /// The first few of them, escaped and shortened.
        examples: Vec<String>,
    },
    /// The listing handed back a continuation token it had already handed back: the
    /// page chain does not end.
    #[error(
        "the listing of member {member} repeats its continuation token {token:?}; \
         a page chain that never advances is refused rather than walked forever"
    )]
    ListingRepeats {
        /// The member that answered.
        member: String,
        /// The token it repeated.
        token: String,
    },
    /// One page carried the same key twice.
    #[error("the listing of member {member} carries the key {key:?} twice in one page")]
    DuplicateKey {
        /// The member that answered.
        member: String,
        /// The key it repeated.
        key: String,
    },
    /// One page carried more keys than the page size the caller asked for.
    #[error("member {member} answered {count} keys for a page of {asked}")]
    ListingOverflow {
        /// The member that answered.
        member: String,
        /// The page size the caller asked for.
        asked: u32,
        /// How many keys came back.
        count: usize,
    },
    /// The listing said there was another page and gave nothing to continue from.
    #[error("the listing of member {member} is truncated but carries no continuation token")]
    MissingToken {
        /// The member that answered.
        member: String,
    },
    /// A copy-mode import needs a member that honours `If-None-Match`: the pool never
    /// writes a new object unconditionally.
    #[error(
        "member {member} cannot take an imported copy: its conditional writes are not \
         confirmed, so a copy could overwrite an object that appeared underneath it"
    )]
    CopyNeedsConditions {
        /// The member the caller named.
        member: String,
    },
    /// A sample of zero objects checks nothing and cannot back a decision.
    #[error("a sample of zero objects checks nothing")]
    EmptySample,
}

/// A value from a member, made safe for a report line: control characters escaped,
/// long values cut.
pub(super) fn reportable(value: &str) -> String {
    const LIMIT: usize = 120;
    let mut out = String::with_capacity(value.len() + 2);
    for (index, c) in value.chars().enumerate() {
        if index == LIMIT {
            out.push('…');
            break;
        }
        if c.is_control() {
            out.extend(c.escape_debug());
        } else {
            out.push(c);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn a_report_keeps_ten_examples_and_counts_the_rest() {
        let mut report = ImportReport::new(
            MemberId::new("aws").unwrap(),
            MemberMode::Import,
            true,
            false,
        );
        for index in 0..25 {
            report.refuse(&format!("k{index}"), "bad");
        }
        assert_eq!(report.refused_total, 25);
        assert_eq!(report.refused.len(), REPORTED_EXAMPLES);
        assert_eq!(report.refused[0].key, "k0");
        assert!(!report.is_clean());
    }

    #[test]
    fn a_report_line_cannot_be_forged_by_a_key() {
        let mut report = ImportReport::new(
            MemberId::new("aws").unwrap(),
            MemberMode::Attach,
            false,
            false,
        );
        report.refuse("notes\r\ninjected: yes", "bad segment");
        assert_eq!(report.refused[0].key, r"notes\r\ninjected: yes");
        let long = "a/".repeat(500);
        report.refuse(&long, "long");
        assert!(report.refused[1].key.ends_with('…'));
        assert!(report.refused[1].key.chars().count() <= 121);
    }

    #[test]
    fn a_dry_run_report_of_nothing_is_clean() {
        let report = ImportReport::new(
            MemberId::new("aws").unwrap(),
            MemberMode::Import,
            true,
            false,
        );
        assert!(report.is_clean());
        assert_eq!(report.changed(), 0);
    }
}
