//! The `members` table: the pool document is the only thing allowed to say which
//! buckets exist, and this is the door it comes through.
//!
//! `chunk_pieces.member_id` and `capacity.member_id` are foreign keys into
//! `members`, so a catalog with no member rows physically cannot hold a single
//! piece. [`PoolCatalog::sync_members`] takes the pool's own `MemberSet` and
//! makes the table agree with it, once per store, before any byte is routed.
//!
//! Three rules it is built around:
//!
//! - **A member the pool dropped is not deleted.** Its `chunk_pieces` rows point
//!   at it, and a piece nobody can explain is worse than a row that says
//!   `detached`. Detaching is only allowed when the member holds no pieces at all
//!   and no open intent or reservation names it; otherwise the whole call is
//!   refused and the operator drains first.
//! - **Health is not ours.** A probe, a write path or a tracker writes it, not a
//!   config reload: an insert starts at `healthy` and [`PoolCatalog::set_health`]
//!   is the one door that moves it after that.
//! - **`added_at_ms` is stamped once.** On the first insert, never moved; a member
//!   that leaves the document and comes back keeps the day it joined.

use std::collections::BTreeSet;

use rusqlite::{Connection, OptionalExtension, Transaction, params};
use s3drive_pool::{MemberHealth, MemberLifecycle, MemberSet, MemberSpec};

use super::db::{PoolCatalog, ms_to_i64};
use super::error::{CatalogError, Result};
use super::model::{MemberRow, validate_member_id};

/// What one [`PoolCatalog::sync_members`] call changed.
///
/// `inserted + updated + unchanged` is the size of the set it was handed;
/// `detached` counts rows the catalog had and the pool no longer does. A second
/// call with the same set answers `{ 0, 0, 0, n }` — the idempotency the store
/// relies on every time it opens.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SyncReport {
    /// Members the catalog did not know.
    pub inserted: usize,
    /// Members whose configuration the pool changed, plus a member that comes back
    /// after being detached.
    pub updated: usize,
    /// Members the pool dropped and the catalog marked `detached`.
    pub detached: usize,
    /// Members that were already exactly as the pool describes them.
    pub unchanged: usize,
}

impl SyncReport {
    /// Did this call change anything at all?
    #[must_use]
    pub fn changed(&self) -> bool {
        self.inserted + self.updated + self.detached > 0
    }
}

/// What one [`PoolCatalog::sync_members_bumping`] left behind: what the member
/// table moved and the epoch the pool counts from afterwards.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReloadSync {
    /// What the member sync changed.
    pub report: SyncReport,
    /// The catalog's `membership_epoch` after the call (bumped in the same
    /// transaction when the caller asked for one).
    pub epoch: u64,
}

/// Everything in the catalog that still depends on a member.
///
/// A member with pieces cannot leave the pool, and neither can one with work in
/// flight: an open piece intent or a reservation names bytes a member may already
/// hold. A reload asks this before it moves a member's place, and the strict
/// detach asks inside its own transaction.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MemberWork {
    /// `chunk_pieces` rows that point at the member.
    pub pieces: u64,
    /// `piece_journal` rows not yet committed or abandoned that name it on either
    /// side.
    pub open_journal: u64,
    /// Ledger reservations it holds for writes in flight.
    pub reservations: u64,
}

impl MemberWork {
    /// Is anything at all still tied to the member?
    #[must_use]
    pub fn any(&self) -> bool {
        self.pieces + self.open_journal + self.reservations > 0
    }

    /// A short clause naming what is left, for an error message.
    #[must_use]
    pub fn describe(&self) -> String {
        let mut parts = Vec::new();
        if self.pieces > 0 {
            parts.push(format!("{} piece(s)", self.pieces));
        }
        if self.open_journal > 0 {
            parts.push(format!("{} open journal row(s)", self.open_journal));
        }
        if self.reservations > 0 {
            parts.push(format!("{} reservation(s)", self.reservations));
        }
        if parts.is_empty() {
            "nothing".to_owned()
        } else {
            parts.join(", ")
        }
    }
}

/// What one [`PoolCatalog::set_health`] did: the row moved, or it already said so.
///
/// The previous value comes back so a caller can log the transition ("aws: healthy ->
/// offline") without a second read of the row it just wrote.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HealthChange {
    /// The health the row held before the call.
    pub previous: MemberHealth,
    /// The health the row holds after it.
    pub current: MemberHealth,
    /// Was there a write? `false` when the row already stated [`Self::current`].
    pub changed: bool,
}

/// The configured columns, the ones the pool document owns. `health` and its stamp are
/// absent on purpose — see the module docs.
const INSERT_MEMBER: &str = "\
    INSERT INTO members(id, provider, endpoint, region, bucket, prefix, mode, weight,
                        capacity_limit, failure_domain, health, lifecycle, health_at_ms,
                        added_at_ms, detached_at_ms)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, NULL, ?13, NULL)";

const UPDATE_MEMBER: &str = "\
    UPDATE members
       SET provider = ?2, endpoint = ?3, region = ?4, bucket = ?5, prefix = ?6,
           mode = ?7, weight = ?8, capacity_limit = ?9, failure_domain = ?10,
           lifecycle = ?11, detached_at_ms = ?12
     WHERE id = ?1";

const SET_HEALTH: &str = "UPDATE members SET health = ?2, health_at_ms = ?3 WHERE id = ?1";

const DETACH_MEMBER: &str = "UPDATE members SET lifecycle = ?2, detached_at_ms = ?3 WHERE id = ?1";

impl PoolCatalog {
    /// Make the `members` table agree with the pool document.
    ///
    /// One transaction: either the catalog ends up describing exactly the members the
    /// pool declares (plus the detached history of the ones it dropped), or nothing
    /// moved at all.
    ///
    /// # Errors
    ///
    /// [`CatalogError::MemberStillHoldsData`] when a dropped member still holds
    /// pieces (nothing is written), [`CatalogError::MemberLocationTaken`] when a
    /// declared member asks for a place the catalog already gave to another one,
    /// [`CatalogError::TimestampOutOfRange`] for a `now_ms` sqlite cannot store,
    /// sqlite failures otherwise.
    pub fn sync_members(&mut self, members: &MemberSet, now_ms: u64) -> Result<SyncReport> {
        let outcome = self.sync_members_bumping(members, now_ms, false)?;
        Ok(outcome.report)
    }

    /// Make the table agree with the pool and, when `bump` is true, move the
    /// membership epoch in the same transaction.
    ///
    /// This is the reload door: a dropped member is refused while anything still
    /// depends on it ([`CatalogError::MemberStillBusy`]), and the epoch moves
    /// exactly once per call.
    ///
    /// # Errors
    ///
    /// as [`Self::sync_members`], plus [`CatalogError::MemberStillBusy`] and
    /// [`CatalogError::CounterOutOfRange`] for an epoch that cannot be stored.
    pub fn sync_members_bumping(
        &mut self,
        members: &MemberSet,
        now_ms: u64,
        bump: bool,
    ) -> Result<ReloadSync> {
        let now_ms = ms_to_i64(now_ms)?;
        self.write(|tx| {
            let mut report = SyncReport::default();
            for spec in members.iter() {
                upsert_member(tx, spec, now_ms, &mut report)?;
            }
            let declared: BTreeSet<&str> = members.ids().map(|id| id.as_str()).collect();
            detach_undeclared(tx, &declared, now_ms, bump, &mut report)?;
            let epoch = if bump {
                bump_epoch_in(tx, now_ms)?
            } else {
                read_membership_epoch(tx)?
            };
            Ok(ReloadSync { report, epoch })
        })
    }

    /// What still depends on one member right now.
    ///
    /// # Errors
    ///
    /// [`CatalogError::InvalidMemberId`] for an id the pool cannot spell, and
    /// sqlite failures.
    pub fn member_work(&self, member: &str) -> Result<MemberWork> {
        validate_member_id(member)?;
        work_of(self.conn(), member)
    }

    /// Every member the catalog holds, in id order — detached ones included, because
    /// `pool status` has to be able to say a member left and why.
    ///
    /// # Errors
    ///
    /// sqlite failures, or [`CatalogError::CorruptRow`] for a row this build cannot
    /// read.
    pub fn members(&self) -> Result<Vec<MemberRow>> {
        let mut statement = self.conn().prepare("SELECT * FROM members ORDER BY id")?;
        let mut rows = statement.query([])?;
        let mut members = Vec::new();
        while let Some(row) = rows.next()? {
            members.push(MemberRow::from_row(row)?);
        }
        Ok(members)
    }

    /// One member, when the catalog holds it.
    ///
    /// The id is validated first: a lookup for something the pool could never call a
    /// member is a caller bug, and an `Ok(None)` would hide it.
    ///
    /// # Errors
    ///
    /// [`CatalogError::InvalidMemberId`], sqlite failures, or
    /// [`CatalogError::CorruptRow`].
    pub fn member(&self, id: &str) -> Result<Option<MemberRow>> {
        validate_member_id(id)?;
        read_member(self.conn(), id)
    }

    /// Record what somebody just observed about a member's health.
    ///
    /// Idempotent by design: a call that asks for the state the row already has writes
    /// nothing and answers `changed: false`.
    ///
    /// # Errors
    ///
    /// [`CatalogError::InvalidMemberId`] for an id the pool could never spell,
    /// [`CatalogError::UnknownMember`] for a well-formed id the catalog never
    /// registered, [`CatalogError::CorruptRow`] for a stored health this build
    /// cannot read, and [`CatalogError::TimestampOutOfRange`] for an `at_ms`
    /// sqlite cannot store.
    pub fn set_health(
        &mut self,
        member: &str,
        health: MemberHealth,
        at_ms: u64,
    ) -> Result<HealthChange> {
        validate_member_id(member)?;
        let at_ms = ms_to_i64(at_ms)?;
        self.write(|tx| {
            let Some(row) = read_member(tx, member)? else {
                return Err(CatalogError::UnknownMember {
                    member: member.to_owned(),
                });
            };
            let previous = parse_health(&row.health, &row.id)?;
            if previous == health {
                return Ok(HealthChange {
                    previous,
                    current: health,
                    changed: false,
                });
            }
            tx.execute(SET_HEALTH, params![member, health.as_str(), at_ms])?;
            Ok(HealthChange {
                previous,
                current: health,
                changed: true,
            })
        })
    }
}

/// One declared member, inserted or brought up to date.
fn upsert_member(
    tx: &Transaction<'_>,
    spec: &MemberSpec,
    now_ms: i64,
    report: &mut SyncReport,
) -> Result<()> {
    let id = spec.id.as_str();
    let endpoint = spec.endpoint.as_str();
    let failure_domain = spec.failure_domain_key();
    let capacity_limit = spec.capacity_limit.map(capacity_of).transpose()?;
    let Some(row) = read_member(tx, id)? else {
        refuse_taken_place(tx, spec)?;
        tx.execute(
            INSERT_MEMBER,
            params![
                id,
                spec.provider.label(),
                endpoint,
                spec.region,
                spec.bucket,
                spec.prefix,
                spec.mode.as_str(),
                spec.weight,
                capacity_limit,
                failure_domain,
                MemberHealth::Healthy.as_str(),
                MemberLifecycle::Attached.as_str(),
                now_ms,
            ],
        )?;
        report.inserted += 1;
        return Ok(());
    };

    if row.endpoint != endpoint || row.bucket != spec.bucket || row.prefix != spec.prefix {
        refuse_taken_place(tx, spec)?;
    }

    let returning = row.lifecycle == MemberLifecycle::Detached.as_str();
    let changed = returning
        || row.provider != spec.provider.label()
        || row.endpoint != endpoint
        || row.region != spec.region
        || row.bucket != spec.bucket
        || row.prefix != spec.prefix
        || row.mode != spec.mode.as_str()
        || row.weight != spec.weight
        || row.capacity_limit != spec.capacity_limit
        || row.failure_domain != failure_domain;
    if !changed {
        report.unchanged += 1;
        return Ok(());
    }

    let lifecycle = if returning {
        MemberLifecycle::Attached.as_str()
    } else {
        row.lifecycle.as_str()
    };
    let detached_at_ms = if returning {
        None
    } else {
        row.detached_at_ms.map(ms_to_i64).transpose()?
    };
    tx.execute(
        UPDATE_MEMBER,
        params![
            id,
            spec.provider.label(),
            endpoint,
            spec.region,
            spec.bucket,
            spec.prefix,
            spec.mode.as_str(),
            spec.weight,
            capacity_limit,
            failure_domain,
            lifecycle,
            detached_at_ms,
        ],
    )?;
    report.updated += 1;
    Ok(())
}

/// Rows the pool no longer declares: detached when empty, refused when not.
///
/// `strict` is the reload rule: a member that still has work in flight is refused
/// as well as one that still holds pieces.
fn detach_undeclared(
    tx: &Transaction<'_>,
    declared: &BTreeSet<&str>,
    now_ms: i64,
    strict: bool,
    report: &mut SyncReport,
) -> Result<()> {
    let stale = {
        let mut statement = tx.prepare("SELECT id, lifecycle FROM members ORDER BY id")?;
        let mut rows = statement.query([])?;
        let mut stale = Vec::new();
        while let Some(row) = rows.next()? {
            let id: String = row.get(0)?;
            let lifecycle: String = row.get(1)?;
            if lifecycle != MemberLifecycle::Detached.as_str() && !declared.contains(id.as_str()) {
                stale.push(id);
            }
        }
        stale
    };

    for member in stale {
        let pieces: i64 = tx.query_row(
            "SELECT COUNT(*) FROM chunk_pieces WHERE member_id = ?1",
            params![member],
            |row| row.get(0),
        )?;
        if pieces > 0 {
            return Err(CatalogError::MemberStillHoldsData {
                member,
                pieces: u64::try_from(pieces).unwrap_or(u64::MAX),
            });
        }
        if strict {
            let work = work_in(tx, &member)?;
            if work.any() {
                return Err(CatalogError::MemberStillBusy {
                    member,
                    what: work.describe(),
                });
            }
        }
        tx.execute(
            DETACH_MEMBER,
            params![member, MemberLifecycle::Detached.as_str(), now_ms],
        )?;
        report.detached += 1;
    }
    Ok(())
}

/// Everything that still points at one member, read on a connection or a
/// transaction (both are one `&Connection` underneath).
fn work_of(conn: &Connection, member: &str) -> Result<MemberWork> {
    let count = |sql: &str, args: &[&dyn rusqlite::ToSql]| -> Result<u64> {
        let value: i64 = conn.query_row(sql, args, |row| row.get(0))?;
        Ok(u64::try_from(value).unwrap_or(0))
    };
    let one: [&dyn rusqlite::ToSql; 1] = [&member];
    let two: [&dyn rusqlite::ToSql; 2] = [&member, &member];
    Ok(MemberWork {
        pieces: count(
            "SELECT COUNT(*) FROM chunk_pieces WHERE member_id = ?1",
            &one,
        )?,
        open_journal: count(
            "SELECT COUNT(*) FROM piece_journal \
              WHERE state NOT IN ('committed', 'abandoned') \
                AND (src_member = ?1 OR dst_member = ?2)",
            &two,
        )?,
        reservations: count(
            "SELECT COUNT(*) FROM reservations WHERE member_id = ?1",
            &one,
        )?,
    })
}

fn work_in(tx: &Transaction<'_>, member: &str) -> Result<MemberWork> {
    work_of(tx, member)
}

/// Move the membership epoch inside an open transaction and answer the new value.
fn bump_epoch_in(tx: &Transaction<'_>, now_ms: i64) -> Result<u64> {
    tx.execute(
        "UPDATE pool_state SET membership_epoch = membership_epoch + 1, updated_at_ms = ?1
         WHERE id = 1",
        params![now_ms],
    )?;
    read_membership_epoch(tx)
}

fn read_membership_epoch(conn: &Connection) -> Result<u64> {
    let stored: i64 = conn.query_row(
        "SELECT membership_epoch FROM pool_state WHERE id = 1",
        [],
        |row| row.get(0),
    )?;
    u64::try_from(stored).map_err(|_| CatalogError::CorruptRow {
        table: "pool_state",
        id: "1".to_owned(),
        reason: format!("membership_epoch does not fit u64: {stored}"),
    })
}

/// Refuse a place another member already holds in the catalog.
fn refuse_taken_place(tx: &Transaction<'_>, spec: &MemberSpec) -> Result<()> {
    let holder: Option<String> = tx
        .query_row(
            "SELECT id FROM members WHERE endpoint = ?1 AND bucket = ?2 AND prefix = ?3 \
             AND id <> ?4",
            params![
                spec.endpoint.as_str(),
                spec.bucket,
                spec.prefix,
                spec.id.as_str()
            ],
            |row| row.get(0),
        )
        .optional()?;
    match holder {
        Some(holder) => Err(CatalogError::MemberLocationTaken {
            member: spec.id.as_str().to_owned(),
            holder,
            place: format!(
                "({}, bucket {:?}, prefix {:?})",
                spec.endpoint.as_str(),
                spec.bucket,
                spec.prefix
            ),
        }),
        None => Ok(()),
    }
}

/// The `members.health` column as the pool crate spells it.
fn parse_health(raw: &str, id: &str) -> Result<MemberHealth> {
    match raw {
        "healthy" => Ok(MemberHealth::Healthy),
        "degraded" => Ok(MemberHealth::Degraded),
        "offline" => Ok(MemberHealth::Offline),
        "read_only" | "readonly" => Ok(MemberHealth::ReadOnly),
        "full" => Ok(MemberHealth::Full),
        other => Err(CatalogError::CorruptRow {
            table: "members",
            id: id.to_owned(),
            reason: format!("unknown health {other:?}"),
        }),
    }
}

/// One row of `members`, through the mapper that owns the table.
fn read_member(conn: &Connection, id: &str) -> Result<Option<MemberRow>> {
    let mut statement = conn.prepare("SELECT * FROM members WHERE id = ?1")?;
    let mut rows = statement.query(params![id])?;
    match rows.next()? {
        Some(row) => MemberRow::from_row(row).map(Some),
        None => Ok(None),
    }
}

/// A configured ceiling as the signed integer the column stores.
fn capacity_of(limit: u64) -> Result<i64> {
    i64::try_from(limit).map_err(|_| CatalogError::InvalidKey {
        field: "member capacity_limit",
        value: limit.to_string(),
        reason: "it does not fit a signed 64-bit column",
    })
}
