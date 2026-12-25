//! Deciding one scanned key from the catalog alone — no member, no clock, no writes.
//!
//! Every question a pass has to answer about a key is answered here, and the answer is a
//! value ([`Decision`]): where the row goes, whether the key is already in the pool, or
//! why it cannot be imported. That shape is what lets a dry run and a real pass agree by
//! construction — they call the same function and only differ in what they do with the
//! answer.
//!
//! ## The order the questions are asked in
//!
//! 1. **Can the pool hold the key at all?** The base key (the member's own key for
//!    `import`/`managed`, `foreign/<member>/<key>` for `attach`) is checked against the
//!    catalog's key rules before anything else is looked up.
//! 2. **Does a live row exist there?** No (or only a tombstone) — create.
//! 3. **Is this member's copy the one the row describes?** Same size and the same etag —
//!    skip, and this is the whole of idempotency: a re-run asks nothing else.
//! 4. **Does this member already hold the pool's copy somewhere else?** A `--copy` whose
//!    source was left behind: skip, and say so (never delete the user's object as a side
//!    effect of a scan).
//! 5. **Otherwise it is a conflict**, and the policy decides where the later copy becomes
//!    visible.
//!
//! ## What a conflict may never do
//!
//! Overwrite. Not the winner's bytes, not the winner's key, not a namespaced key that
//! already holds something else: that last case is a refusal ("the namespaced key already
//! holds different bytes"), not a second overwrite. The one thing a resolved conflict
//! does reuse is its own earlier resolution — a namespaced row whose copy is the member's
//! same bytes is the delta of a re-run, so it skips instead of depositing again.

use rusqlite::Connection;
use s3drive_catalog::federation::objects;
use s3drive_catalog::federation::{FederationError, LocationRow, ObjectOrigin};
use s3drive_pool::{MemberId, MemberMode};

use crate::import::conflicts::{self, MAX_RENAME_ATTEMPTS};
use crate::import::scan::ScannedKey;
use crate::import::types::{ConflictPolicy, ConflictRecord, ImportVia, reportable};

/// What every key of one pass is decided against.
#[derive(Debug, Clone)]
pub(super) struct Context {
    /// The member being scanned.
    pub(super) member: MemberId,
    /// The mode the pass really uses.
    pub(super) mode: MemberMode,
    /// How a collision on a path is resolved.
    pub(super) policy: ConflictPolicy,
    /// Does a row live at `foreign/<member>/<key>` inside the member?
    pub(super) copy: bool,
    /// The instant the pass started, for rows the member gave no time for.
    pub(super) now_ms: u64,
}

impl Context {
    /// The key the pool knows this member's `raw` key by.
    pub(super) fn base_key(&self, raw: &str) -> String {
        match self.mode {
            MemberMode::Attach => conflicts::namespace_key(&self.member, raw),
            MemberMode::Managed | MemberMode::Import => raw.to_owned(),
        }
    }

    /// The key inside the member the pool's copy lives at.
    pub(super) fn physical_key(&self, raw: &str) -> String {
        if self.copy {
            conflicts::namespace_key(&self.member, raw)
        } else {
            raw.to_owned()
        }
    }

    /// The origin an imported row carries.
    pub(super) const fn origin(&self) -> ObjectOrigin {
        match self.mode {
            MemberMode::Attach => ObjectOrigin::Attached,
            MemberMode::Managed | MemberMode::Import => ObjectOrigin::Imported,
        }
    }

    /// How the object entered the pool, for the sink.
    pub(super) const fn via(&self) -> ImportVia {
        match (self.mode, self.copy) {
            (MemberMode::Attach, _) => ImportVia::Attached,
            (_, true) => ImportVia::Copied,
            _ => ImportVia::Adopted,
        }
    }
}

/// What the pass should do with one scanned key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Action {
    /// The catalog already holds this copy.
    Skip {
        /// A copy-mode source the pass did not remove.
        leftover: bool,
    },
    /// Write a new catalog row at `catalog_key`; `deposit` also hands the bytes to the
    /// conflict area.
    Create {
        /// The key the row will live at.
        catalog_key: String,
        /// Does the conflict area get a copy of the bytes?
        deposit: bool,
    },
    /// The pass will not import this key.
    Refused {
        /// One clause saying why.
        reason: String,
    },
}

/// One scanned key's decision, and the conflict it came from when it came from one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Decision {
    /// The key the member listed.
    pub(super) scanned: ScannedKey,
    /// What to do with it.
    pub(super) action: Action,
    /// The conflict, when the answer came from one.
    pub(super) conflict: Option<ConflictRecord>,
}

/// Decide one key from the catalog alone.
pub(super) fn classify(
    conn: &Connection,
    context: &Context,
    scanned: &ScannedKey,
) -> Result<Decision, FederationError> {
    let base = context.base_key(&scanned.key);
    if let Some(reason) = conflicts::catalog_key_refusal(&base) {
        return Ok(refused(scanned, reason));
    }
    let physical = context.physical_key(&scanned.key);
    let Some(row) = objects::object_get(conn, &base)? else {
        return Ok(create(scanned, base, false));
    };
    if row.is_deleted() {
        // a tombstone is not a file any more: a fresh row under the same key is what the
        // pool does about a key that comes back
        return Ok(create(scanned, base, false));
    }

    let copies = objects::locations_of(conn, &base)?;
    let here = copies
        .iter()
        .find(|location| location.member_id == context.member.as_str());
    if here.is_some_and(|location| holds_copy(location, context, &physical, scanned)) {
        return Ok(Decision {
            scanned: scanned.clone(),
            action: Action::Skip { leftover: false },
            conflict: None,
        });
    }
    if let Some(location) = here
        && location.physical_key != scanned.key
    {
        // the pool's copy of this key already lives at another physical key on this
        // member: a `--copy` whose source was left behind. Nothing to import — and
        // nothing to delete silently either, so the report says so.
        return Ok(Decision {
            scanned: scanned.clone(),
            action: Action::Skip { leftover: true },
            conflict: None,
        });
    }

    let held_by = copies
        .iter()
        .find(|location| location.member_id != context.member.as_str())
        .map(|location| location.member_id.clone());
    resolve(conn, context, scanned, &base, &physical, held_by, row.size)
}

/// Resolve a conflict the way the policy says. Only reached for a key the catalog holds
/// with different bytes (or on another member).
fn resolve(
    conn: &Connection,
    context: &Context,
    scanned: &ScannedKey,
    base: &str,
    physical: &str,
    held_by: Option<String>,
    held_size: u64,
) -> Result<Decision, FederationError> {
    let mut record = ConflictRecord {
        key: reportable(&scanned.key),
        member: context.member.clone(),
        held_by,
        resolved: None,
        policy: context.policy,
        deposited: false,
        detail: format!("the path is already held by {held_size} bytes the pool owns"),
    };

    match context.policy {
        ConflictPolicy::Namespace | ConflictPolicy::ConflictArea => {
            let target = conflicts::namespace_key(&context.member, &scanned.key);
            record.resolved = Some(reportable(&target));
            if target == base {
                let mut decision = refused(
                    scanned,
                    "the path is a conflict and the namespaced key is the key it is already at",
                );
                decision.conflict = Some(record);
                return Ok(decision);
            }
            if let Some(reason) = conflicts::catalog_key_refusal(&target) {
                let mut decision = refused(scanned, reason);
                decision.conflict = Some(record);
                return Ok(decision);
            }
            match objects::object_get(conn, &target)? {
                Some(row) if !row.is_deleted() => {
                    let copies = objects::locations_of(conn, &target)?;
                    let same = copies
                        .iter()
                        .any(|location| holds_copy(location, context, physical, scanned));
                    if same {
                        // a previous pass resolved this conflict and the bytes have not
                        // moved since: the delta of a re-run
                        record.detail = "already resolved by an earlier pass".to_owned();
                        return Ok(Decision {
                            scanned: scanned.clone(),
                            action: Action::Skip { leftover: false },
                            conflict: Some(record),
                        });
                    }
                    record.detail = format!(
                        "the namespaced key already holds different bytes ({} of them)",
                        row.size
                    );
                    let mut decision = refused(scanned, record.detail.clone());
                    decision.conflict = Some(record);
                    Ok(decision)
                }
                _ => {
                    let deposit = context.policy == ConflictPolicy::ConflictArea;
                    record.deposited = deposit;
                    Ok(Decision {
                        scanned: scanned.clone(),
                        action: Action::Create {
                            catalog_key: target,
                            deposit,
                        },
                        conflict: Some(record),
                    })
                }
            }
        }
        ConflictPolicy::Rename => {
            for attempt in 2..=MAX_RENAME_ATTEMPTS {
                let target = conflicts::rename_candidate(&scanned.key, attempt);
                if let Some(reason) = conflicts::catalog_key_refusal(&target) {
                    let mut decision = refused(scanned, reason);
                    decision.conflict = Some(record);
                    return Ok(decision);
                }
                match objects::object_get(conn, &target)? {
                    Some(row) if !row.is_deleted() => {
                        let copies = objects::locations_of(conn, &target)?;
                        if copies
                            .iter()
                            .any(|location| holds_copy(location, context, physical, scanned))
                        {
                            record.resolved = Some(reportable(&target));
                            record.detail = "already resolved by an earlier pass".to_owned();
                            return Ok(Decision {
                                scanned: scanned.clone(),
                                action: Action::Skip { leftover: false },
                                conflict: Some(record),
                            });
                        }
                        continue;
                    }
                    _ => {
                        record.resolved = Some(reportable(&target));
                        return Ok(Decision {
                            scanned: scanned.clone(),
                            action: Action::Create {
                                catalog_key: target,
                                deposit: false,
                            },
                            conflict: Some(record),
                        });
                    }
                }
            }
            record.detail = format!("no free name after {MAX_RENAME_ATTEMPTS} rename attempts");
            let mut decision = refused(scanned, record.detail.clone());
            decision.conflict = Some(record);
            Ok(decision)
        }
    }
}

/// Does this location row already hold the bytes the member just listed?
///
/// Adopt: the member's own key, the size it listed, and its etag — a changed etag is a
/// changed object and therefore a conflict, not a skip. Copy: the pool's namespaced key
/// and the size; the etags differ by construction, because a copy is a new object on the
/// member.
fn holds_copy(
    location: &LocationRow,
    context: &Context,
    physical: &str,
    scanned: &ScannedKey,
) -> bool {
    if location.physical_key != physical
        || location
            .member_size
            .is_some_and(|size| size != scanned.size)
    {
        return false;
    }
    if context.copy {
        return true;
    }
    match (&location.member_etag, &scanned.etag) {
        (Some(held), Some(listed)) => held == listed,
        _ => true,
    }
}

fn create(scanned: &ScannedKey, catalog_key: String, deposit: bool) -> Decision {
    Decision {
        scanned: scanned.clone(),
        action: Action::Create {
            catalog_key,
            deposit,
        },
        conflict: None,
    }
}

fn refused(scanned: &ScannedKey, reason: impl Into<String>) -> Decision {
    Decision {
        scanned: scanned.clone(),
        action: Action::Refused {
            reason: reason.into(),
        },
        conflict: None,
    }
}
