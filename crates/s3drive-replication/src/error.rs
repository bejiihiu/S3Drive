//! What this crate refuses, and why.
//!
//! Every refusal names the thing that refused: the member id the catalog holds
//! that the pool cannot read back, the object nobody can copy from, the domain
//! count the member set cannot reach. A caller printing one of these never has to
//! guess which half was wrong.

use s3drive_pool::DomainScope;
use thiserror::Error;

/// Why a copy decision could not be made.
/// `#[error]` carries the message; the enum is exempt from per-variant docs.
#[allow(missing_docs)]
#[derive(Debug, Error, PartialEq, Eq)]
pub enum ReplicationError {
    #[error("a location row names member {value:?}, which the pool cannot read back: {reason}")]
    UnreadableMember { value: String, reason: String },
    #[error(
        "no copy of {key:?} is readable right now, so there is nothing to repair from; \
         wait for a member to answer instead of making a third copy out of nothing"
    )]
    NoSourceCopy { key: String },
    #[error(
        "object {key:?} needs {needed} more copy/copies in a distinct {domain} domain, it already \
         occupies {used}, and only {available} further domain(s) exist among the members that take \
         new objects (free space and object ceilings narrow that further)"
    )]
    PolicyUnsatisfiable {
        key: String,
        needed: u8,
        domain: DomainScope,
        used: u32,
        available: u32,
    },
}
