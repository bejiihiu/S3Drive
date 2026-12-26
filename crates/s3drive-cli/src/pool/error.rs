//! What a `pool` verb can refuse with, and the exit code each refusal carries.
//!
//! The five codes below are the table this CLI publishes (exit codes 20-24) and they
//! exist for one reason: a script has to be able to tell "the document is wrong"
//! from "the endpoint is down" from "the pool is out of room" without parsing
//! prose. Nothing else in this crate reuses them, and no new code is invented
//! here -- a refusal that is not one of the five is a plain failure (1).

use thiserror::Error;

/// The pool document is invalid; the message names the key.
pub const EXIT_POOL_DOCUMENT: u8 = 20;
/// A member the command needed did not answer.
pub const EXIT_MEMBER_UNREACHABLE: u8 = 21;
/// The pool refuses for capacity: it would over-account, or cannot state a total.
pub const EXIT_REFUSED_CAPACITY: u8 = 22;
/// `drain`/`detach`/`remove` refused: the member still holds locations.
pub const EXIT_MEMBER_HOLDS_LOCATIONS: u8 = 23;
/// Catalog restore refused: snapshot and journal disagree.
pub const EXIT_CATALOG_DISAGREES: u8 = 24;
/// Integrity: a manifest does not match the digest the catalog recorded, or a
/// piece/digest check failed.
pub const EXIT_INTEGRITY: u8 = 25;
/// Chunk-model refusal: a runtime config refusal (domains, missing control
/// credentials, a v2 catalog before migration) or a verb not converted yet.
pub const EXIT_CHUNK_REFUSAL: u8 = 26;

/// A refusal that has its own exit code.
///
/// The text is built by the verb that refuses, because only it knows the key,
/// the member or the seq the person reading the message has to act on. This type
/// only decides which number leaves the process.
#[derive(Debug, Error)]
pub enum PoolError {
    /// 20: the document would not load, and the message says which key.
    #[error("{0}")]
    Document(String),
    /// 21: a member the command needed did not answer.
    #[error("{0}")]
    MemberUnreachable(String),
    /// 22: the pool refuses a capacity number (overcommit, or no total stated).
    #[error("{0}")]
    RefusedForCapacity(String),
    /// 23: the member still holds locations, so it cannot leave.
    #[error("{0}")]
    MemberHoldsLocations(String),
    /// 24: the snapshot and the journal this machine holds disagree.
    #[error("{0}")]
    CatalogDisagrees(String),
    /// 25: the catalog, a manifest or the bytes on a member disagree with the
    /// digest that was recorded.
    #[error("{0}")]
    Integrity(String),
    /// 26: the chunk model refuses the pool: a domain shortfall, missing
    /// control credentials, a v2 catalog, or a verb not converted yet.
    #[error("{0}")]
    ChunkRefusal(String),
}

impl PoolError {
    /// The number the process exits with.
    pub fn exit_code(&self) -> u8 {
        match self {
            Self::Document(_) => EXIT_POOL_DOCUMENT,
            Self::MemberUnreachable(_) => EXIT_MEMBER_UNREACHABLE,
            Self::RefusedForCapacity(_) => EXIT_REFUSED_CAPACITY,
            Self::MemberHoldsLocations(_) => EXIT_MEMBER_HOLDS_LOCATIONS,
            Self::CatalogDisagrees(_) => EXIT_CATALOG_DISAGREES,
            Self::Integrity(_) => EXIT_INTEGRITY,
            Self::ChunkRefusal(_) => EXIT_CHUNK_REFUSAL,
        }
    }
}
