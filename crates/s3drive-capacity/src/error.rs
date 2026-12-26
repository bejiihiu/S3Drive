//! Why a capacity question was refused.
//!
//! Every refusal carries the numbers that produced it, because "no room" without
//! a `free` figure is a number the caller has to guess at, and a guessed figure
//! becomes a lie on a status screen. Nothing here clamps: an admission that
//! cannot be honoured is refused by name.

use std::fmt;

use s3drive_pool::{CapacityError as PolicyError, MemberHealth, MemberId, MemberLifecycle};
use thiserror::Error;

/// One or more members, printed as `a, b` in a refusal message.
///
/// It exists so a `ModeNeedsProviderTotal` reads as a list of member names
/// instead of a debug dump of a `Vec`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberList(Vec<MemberId>);

impl MemberList {
    /// The members, in the order they were found.
    pub fn as_slice(&self) -> &[MemberId] {
        &self.0
    }

    /// How many members are named.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether the list is empty. An empty list is never used in an error, but
    /// a caller matching on the variant can still ask.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl From<Vec<MemberId>> for MemberList {
    fn from(ids: Vec<MemberId>) -> Self {
        Self(ids)
    }
}

impl fmt::Display for MemberList {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut first = true;
        for id in &self.0 {
            if !first {
                f.write_str(", ")?;
            }
            first = false;
            f.write_str(id.as_str())?;
        }
        Ok(())
    }
}

/// Why a capacity question was refused.
///
/// `#[error]` carries the message; the enum is exempt from per-variant docs.
#[allow(missing_docs)]
#[derive(Debug, Error, PartialEq, Eq)]
pub enum CapacityError {
    /// The capacity mode and its numbers do not describe a pool at all: a
    /// virtual pool without a limit, a provider pool with one, an overcommit
    /// nobody asked for. The pool crate owns those rules and this variant only
    /// carries them, so there is one place that decides what a mode may claim.
    #[error(transparent)]
    Policy(#[from] PolicyError),

    /// The member has less free space than the write needs. `free` is the
    /// number this crate computed, not a provider's opinion.
    #[error("member {member} has {free} bytes free and the write needs {need}")]
    NoRoom {
        member: MemberId,
        need: u64,
        free: u64,
    },

    /// No member that may receive a piece has room for it.
    #[error("no member that takes new pieces has room for the piece")]
    AllMembersFull,

    /// The named member is offline: it is not a question of room, we cannot
    /// reach it at all.
    #[error("member {0} is offline and takes no writes")]
    MemberOffline(MemberId),

    /// The member is reachable but will not take a new piece: read-only, full,
    /// or on its way out of the pool.
    #[error("member {member} is {health} and {lifecycle}, so it takes no new pieces")]
    MemberNotEligible {
        member: MemberId,
        health: MemberHealth,
        lifecycle: MemberLifecycle,
    },

    /// The member states no total in this mode, so it admits nothing until one
    /// is set. In quota mode this is the member that needs a `capacity_limit`;
    /// in provider mode the whole pool is refused instead.
    #[error("member {member} states no total in this mode, so it admits nothing until one is set")]
    NoLimitDeclared { member: MemberId },

    /// The piece is larger than any single member object this pool admits.
    #[error("a {bytes}-byte piece is over the {max_object_bytes}-byte ceiling for one object")]
    ObjectTooLarge { bytes: u64, max_object_bytes: u64 },

    /// The named member is not part of the pool being asked about.
    #[error("member {0} is not part of this pool")]
    UnknownMember(MemberId),

    /// Provider mode wants a total from every member and at least one provider
    /// states none. AWS, R2 and B2 state no per-bucket ceiling at all; MinIO is
    /// the only one that does, which is exactly why this mode refuses instead of
    /// quietly falling back to configured limits.
    #[error("provider capacity needs a total from every member, and these state none: {members}")]
    ModeNeedsProviderTotal { members: MemberList },

    /// A piece must carry bytes. Chunks are never empty — the zero-byte file is
    /// a manifest with no chunks at all — so a zero-byte piece is a caller bug,
    /// not something to admit as a fake success.
    #[error("a piece must carry at least one byte")]
    EmptyPiece,

    /// A chunk is larger than the catalog's 64 MiB ceiling, so no footprint can
    /// describe one and no row should ever name one.
    #[error("a {bytes}-byte chunk is over the {limit}-byte chunk ceiling")]
    ChunkTooLarge { bytes: u64, limit: u64 },

    /// The stored footprint arithmetic overflowed 64 bits. Defensive: the
    /// chunk ceiling is far below the overflow boundary, so this only fires if
    /// the ceiling is ever raised past what the arithmetic can hold.
    #[error("the stored footprint of a {bytes}-byte chunk overflows 64-bit byte arithmetic")]
    FootprintOverflow { bytes: u64 },
}
