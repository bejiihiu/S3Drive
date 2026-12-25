//! Copy accounting for a pool of S3 buckets: what the catalog's copy rows add up
//! to.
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
//! No I/O, no database, no async, no clock: rows in, decision out. The store and
//! the rebalancer execute; the catalog records.

#![warn(missing_docs)]

mod copies;
mod error;
mod health_map;
mod read;
mod repair;
mod report;
mod status;

pub use error::ReplicationError;
pub use health_map::MemberHealthMap;
pub use read::read_order;
pub use repair::{RepairTask, repair_tasks};
pub use report::UnderReplicationReport;
pub use status::{CopyStatus, status_of};
