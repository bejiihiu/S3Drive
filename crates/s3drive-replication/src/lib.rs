//! Accounting and ordering for a pool of S3 buckets: what the catalog's copy
//! and piece rows add up to.
//!
//! One responsibility: **accounting and ordering**, never bytes. This crate does
//! not put, copy or delete anything. It reads rows the catalog already holds plus
//! the health the caller already observed, and answers what they mean: what the
//! copies add up to ([`status_of`]), in which order a read should try them
//! ([`read_order`]), which copy has to be made where ([`repair_tasks`]), and how
//! much of the pool is under its promise ([`UnderReplicationReport`]).
//!
//! The reading it settles on is the point of the crate. A copy whose member is
//! **offline** is *unreachable*, not *missing*: the bytes very probably still
//! exist and we simply cannot see them. Conflating the two would trigger a repair
//! that copies bytes over a healthy object, and would leave two copies behind when
//! the member returns. A copy the member answered `404` for is `missing`, and that
//! is the only shape of loss a repair acts on.
//!
//! Replication here means **copies, not RAID**. Nothing in this crate decides
//! whether a copy survives a provider losing a region; it decides whether the pool
//! has the number of copies it said it would keep, and whether those copies sit in
//! domains far enough apart to be worth counting twice. Two copies in two buckets
//! of one provider are two copies and one domain, and a repair that counted only
//! copies would call that healthy.
//!
//! ## Two vocabularies while the chunk cutover runs
//!
//! The whole-object API at the crate root ([`status_of`], [`read_order`],
//! [`repair_tasks`], [`CopyStatus`], [`RepairTask`]) reads `objects`/`locations`
//! rows and stays until the cutover deletes it. The chunk model's API lives in
//! [`pieces`] and [`ec`]: [`pieces::status_of`], [`pieces::read_order`],
//! [`pieces::repair_tasks`] read `chunks`/`chunk_pieces` rows, and
//! [`ec::ec_status`] is the six-shard view of an `ec-4-2` chunk. The new
//! functions share names with the old ones, so the root re-exports the piece
//! side under `piece_*` aliases ([`piece_status_of`], [`piece_read_order`],
//! [`piece_repair_tasks`], [`PieceStatus`], [`PieceRepairTask`], [`EcStatus`]).
//!
//! No I/O, no database, no async, no clock: rows in, decision out. The store and
//! the rebalancer execute; the catalog records.

#![warn(missing_docs)]

mod copies;
pub mod ec;
mod error;
mod health_map;
mod piece_repair;
mod piece_target;
pub mod pieces;
mod read;
mod repair;
mod report;
mod status;

pub use ec::{EcStatus, ec_status};
pub use error::ReplicationError;
pub use health_map::MemberHealthMap;
pub use pieces::{
    DomainReport, PieceStatus, RepairTask as PieceRepairTask, domain_report,
    read_order as piece_read_order, repair_tasks as piece_repair_tasks,
    status_of as piece_status_of,
};
pub use read::read_order;
pub use repair::{RepairTask, repair_tasks};
pub use report::UnderReplicationReport;
pub use status::{CopyStatus, status_of};
