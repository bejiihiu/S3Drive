//! Accounting and ordering for a chunk's pieces in a pool of S3 buckets.
//!
//! One responsibility: **accounting and ordering**, never bytes. This crate does
//! not put, copy or delete anything. It reads rows the catalog already holds plus
//! the health the caller already observed, and answers what they mean: what a
//! chunk's pieces add up to ([`pieces::status_of`]), in which order a read should
//! try them ([`pieces::read_order`]), which piece has to be rebuilt where
//! ([`pieces::repair_tasks`]), which failure domains the chunk holds
//! ([`pieces::domain_report`]), and how the six shards of an `ec-4-2` chunk stand
//! ([`ec::ec_status`]).
//!
//! The reading it settles on is the point of the crate. A piece whose member is
//! **offline** is *unreachable*, not *missing*: the bytes very probably still
//! exist and we simply cannot see them. Conflating the two would trigger a repair
//! that copies bytes over a healthy object, and would leave two pieces behind when
//! the member returns. A piece the member answered `404` for is `missing`, and that
//! is the only shape of loss a repair acts on.
//!
//! Replication here means **pieces in distinct failure domains**: `mirror-2`
//! keeps two raw copies in two domains, `ec-4-2` six shards in six. Nothing in
//! this crate decides whether a domain survives a provider losing a region; it
//! decides whether the pool has the pieces it said it would keep, whether those
//! pieces sit far enough apart to be worth counting twice, and what a repair has
//! to rebuild.
//!
//! No I/O, no database, no async, no clock: rows in, decision out. The store and
//! the rebalancer execute; the catalog records.

#![warn(missing_docs)]

pub mod ec;
mod error;
mod health_map;
mod piece_repair;
mod piece_target;
pub mod pieces;

pub use ec::{EcStatus, ec_status};
pub use error::ReplicationError;
pub use health_map::MemberHealthMap;
pub use pieces::{
    DomainReport, PieceStatus, RepairTask, domain_report, read_order, repair_tasks, status_of,
};
