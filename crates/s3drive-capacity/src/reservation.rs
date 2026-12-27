//! Reservations as data: what writers have already promised themselves, and
//! whether one more claim still fits.
//!
//! Nothing here persists anything. The ledger's rows live in the catalog crate;
//! this is the view of them the arithmetic needs, so a caller that already holds
//! the rows can ask "would this fit" inside its own transaction without a second
//! source of truth.
//!
//! A reservation is short by design: place it, do the network call, release it in
//! the same transaction that bumps `indexed_used`. A leaked reservation shrinks
//! `Free` forever, which is exactly the kind of lie the split between `reserved`
//! and `pending_uploads` is meant to make visible.

use std::collections::BTreeMap;

use s3drive_pool::MemberId;
use serde::{Deserialize, Serialize};

use crate::arithmetic::free_of;
use crate::error::CapacityError;
use crate::info::MemberCapacity;
use crate::limits::PoolLimits;

/// What a reservation is holding space for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReservationKind {
    /// a put that has not completed yet.
    Put,
    /// one part of a multipart upload. Counted as an unfinished upload, not as a
    /// whole object, because the complete may still be aborted.
    Multipart,
    /// bytes the rebalancer will write at the destination of a move.
    Move,
    /// bytes a replication repair will write.
    Repair,
}

impl ReservationKind {
    /// Whether this kind is part of the unfinished-multipart figure.
    pub fn is_pending_upload(self) -> bool {
        self == ReservationKind::Multipart
    }

    /// The label used in status output and in the catalog.
    pub fn as_str(self) -> &'static str {
        match self {
            ReservationKind::Put => "put",
            ReservationKind::Multipart => "multipart",
            ReservationKind::Move => "move",
            ReservationKind::Repair => "repair",
        }
    }
}

/// One claim on one member.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reservation {
    /// which member the bytes will land on.
    pub member: MemberId,
    /// how many bytes.
    pub bytes: u64,
    /// what the bytes are for.
    pub kind: ReservationKind,
    /// when the owner last touched the row, in milliseconds since the Unix
    /// epoch. The expiry sweep compares it against its own idea of now; nothing
    /// in this crate reads a clock.
    pub at_ms: u64,
}

impl Reservation {
    /// A reservation for `bytes` on `member`.
    pub fn new(member: MemberId, bytes: u64, kind: ReservationKind, at_ms: u64) -> Self {
        Self {
            member,
            bytes,
            kind,
            at_ms,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Held {
    /// reservations that are not multipart parts.
    plain: u64,
    /// multipart parts.
    pending: u64,
}

/// Reservations per member, summed once.
///
/// Sums are saturating: a corrupt row with `u64::MAX` bytes must shrink the pool
/// to nothing, not wrap it back to empty.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReservationBook {
    held: BTreeMap<MemberId, Held>,
}

impl ReservationBook {
    /// Sum a set of reservations by member.
    pub fn new(reservations: &[Reservation]) -> Self {
        let mut held: BTreeMap<MemberId, Held> = BTreeMap::new();
        for reservation in reservations {
            let entry = held.entry(reservation.member.clone()).or_default();
            if reservation.kind.is_pending_upload() {
                entry.pending = entry.pending.saturating_add(reservation.bytes);
            } else {
                entry.plain = entry.plain.saturating_add(reservation.bytes);
            }
        }
        Self { held }
    }

    /// Everything reserved on one member: plain reservations plus unfinished
    /// multipart parts, which is the `Reserved` figure of the capacity account.
    pub fn reserved_bytes(&self, member: &MemberId) -> u64 {
        self.held
            .get(member)
            .map_or(0, |held| held.plain.saturating_add(held.pending))
    }

    /// The unfinished-multipart part of that figure.
    pub fn pending_uploads(&self, member: &MemberId) -> u64 {
        self.held.get(member).map_or(0, |held| held.pending)
    }

    /// Every reservation in the book.
    pub fn total_reserved(&self) -> u64 {
        self.held.values().fold(0u64, |sum, held| {
            sum.saturating_add(held.plain.saturating_add(held.pending))
        })
    }

    /// Whether anything at all is reserved.
    pub fn is_empty(&self) -> bool {
        self.held.is_empty()
    }

    /// A copy of the member with its reservation fields filled from the book.
    ///
    /// The book is the authority for those two fields; whatever the caller had
    /// in them is replaced, so the numbers cannot disagree with the rows.
    pub fn apply(&self, capacity: &MemberCapacity) -> MemberCapacity {
        let held = self.held.get(&capacity.id).copied().unwrap_or_default();
        let mut filled = capacity.clone();
        filled.reserved = held.plain;
        filled.pending_uploads = held.pending;
        filled
    }

    /// Would one more claim of `bytes` still fit on this member?
    ///
    /// `Ok(())` when it fits, and a refusal carrying the numbers when it does
    /// not. The member's own reservation fields are ignored in favour of the
    /// book, so a caller that computed them separately cannot get a different
    /// answer than the ledger would.
    pub fn check(
        &self,
        capacity: &MemberCapacity,
        limits: &PoolLimits,
        bytes: u64,
    ) -> Result<(), CapacityError> {
        let current = self.apply(capacity);
        let free = free_of(&current, limits);
        if bytes > free {
            return Err(CapacityError::NoRoom {
                member: capacity.id.clone(),
                need: bytes,
                free,
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::info::MemberCapacity;

    fn id(raw: &str) -> MemberId {
        MemberId::new(raw).unwrap()
    }

    fn member(raw: &str, limit: u64, used: u64) -> MemberCapacity {
        let mut capacity = MemberCapacity::new(id(raw));
        capacity.limit = Some(limit);
        capacity.indexed_used = used;
        capacity
    }

    #[test]
    fn sums_are_per_member_and_split_by_kind() {
        let rows = [
            Reservation::new(id("a"), 100, ReservationKind::Put, 1),
            Reservation::new(id("a"), 50, ReservationKind::Move, 2),
            Reservation::new(id("a"), 30, ReservationKind::Multipart, 3),
            Reservation::new(id("b"), 7, ReservationKind::Repair, 4),
        ];
        let book = ReservationBook::new(&rows);
        assert_eq!(book.reserved_bytes(&id("a")), 180);
        assert_eq!(book.pending_uploads(&id("a")), 30);
        assert_eq!(book.reserved_bytes(&id("b")), 7);
        assert_eq!(book.pending_uploads(&id("b")), 0);
        assert_eq!(book.reserved_bytes(&id("absent")), 0);
        assert_eq!(book.total_reserved(), 187);
        assert!(!book.is_empty());
        assert!(ReservationBook::new(&[]).is_empty());
    }

    #[test]
    fn a_corrupt_row_saturates_instead_of_wrapping() {
        let rows = [
            Reservation::new(id("a"), u64::MAX, ReservationKind::Put, 1),
            Reservation::new(id("a"), u64::MAX, ReservationKind::Multipart, 2),
        ];
        let book = ReservationBook::new(&rows);
        assert_eq!(book.reserved_bytes(&id("a")), u64::MAX);
        assert_eq!(book.total_reserved(), u64::MAX);
    }

    #[test]
    fn apply_replaces_whatever_the_caller_had() {
        let mut capacity = member("a", 1000, 100);
        capacity.reserved = 999;
        capacity.pending_uploads = 999;
        let book = ReservationBook::new(&[
            Reservation::new(id("a"), 40, ReservationKind::Put, 1),
            Reservation::new(id("a"), 10, ReservationKind::Multipart, 2),
        ]);
        let filled = book.apply(&capacity);
        assert_eq!(filled.reserved, 40);
        assert_eq!(filled.pending_uploads, 10);
        assert_eq!(filled.reserved_total(), 50);
    }

    #[test]
    fn the_check_refuses_with_the_numbers() {
        let capacity = member("a", 1000, 100);
        let book = ReservationBook::new(&[Reservation::new(id("a"), 400, ReservationKind::Put, 1)]);
        let limits = PoolLimits::default();
        assert!(
            book.check(&capacity, &limits, 500).is_ok(),
            "500 fits exactly"
        );
        assert_eq!(
            book.check(&capacity, &limits, 501),
            Err(CapacityError::NoRoom {
                member: id("a"),
                need: 501,
                free: 500
            })
        );
    }

    #[test]
    fn the_book_beats_the_members_own_reserved_field() {
        let mut capacity = member("a", 1000, 0);
        capacity.reserved = 0;
        let book = ReservationBook::new(&[Reservation::new(id("a"), 900, ReservationKind::Put, 1)]);
        assert_eq!(
            book.check(&capacity, &PoolLimits::default(), 200),
            Err(CapacityError::NoRoom {
                member: id("a"),
                need: 200,
                free: 100
            }),
            "the rows say 900 is taken even though the field says 0"
        );
    }
}
