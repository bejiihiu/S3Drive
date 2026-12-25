//! The pool-wide numbers every member calculation needs: which mode, how much
//! space to keep back, and the largest object one write may carry.
//!
//! The mode lives in `s3drive-pool` — it is a statement about what a pool may
//! claim, and one crate owns that vocabulary. This type only adds the two
//! numbers the arithmetic needs on top of it, so a caller builds the policy once
//! and passes the same object to every call.

use s3drive_pool::{CapacityMode, CapacityPolicy};
use serde::{Deserialize, Serialize};

use crate::error::CapacityError;

/// What the pool is allowed to promise, plus the two knobs the arithmetic reads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolLimits {
    /// quota, provider or virtual, with the virtual limit when there is one.
    pub policy: CapacityPolicy,
    /// bytes kept out of every member's free figure so a pool never fills one to
    /// the last byte and then fails a multipart complete. It is a floor: a
    /// member that reserves more of its own keeps the larger of the two.
    pub reserve: u64,
    /// the largest object one write may carry. `None` means nobody said, and the
    /// structural ceilings in the pool crate still apply per member.
    pub max_object_bytes: Option<u64>,
}

impl Default for PoolLimits {
    fn default() -> Self {
        Self {
            policy: CapacityPolicy::quota(),
            reserve: 0,
            max_object_bytes: None,
        }
    }
}

impl PoolLimits {
    /// A pool with the given policy, no reserve and no object ceiling.
    pub fn new(policy: CapacityPolicy) -> Self {
        Self {
            policy,
            ..Self::default()
        }
    }

    /// The same limits with a reserve floor.
    pub fn with_reserve(mut self, reserve: u64) -> Self {
        self.reserve = reserve;
        self
    }

    /// The same limits with an object ceiling.
    pub fn with_max_object_bytes(mut self, max: u64) -> Self {
        self.max_object_bytes = Some(max);
        self
    }

    /// Which mode totals come from.
    pub fn mode(&self) -> CapacityMode {
        self.policy.mode
    }

    /// The pool-wide claim, in virtual mode.
    pub fn virtual_limit(&self) -> Option<u64> {
        self.policy.limit
    }

    /// The rules that do not need the members: a virtual limit that exists and
    /// is not zero, no limit in provider mode, no overcommit outside virtual.
    pub fn validate(&self) -> Result<(), CapacityError> {
        self.policy.validate_structure()?;
        Ok(())
    }
}
