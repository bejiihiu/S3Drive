//! The shape of one member: what it advertises and what it will accept.
//!
//! Built once and handed to [`super::FakeMember::new`]; everything that makes
//! one member a different provider from its neighbour lives here, so a fixture
//! can be read as a table of capabilities rather than a pile of setters.

use s3drive_core::ChecksumAlgorithm;
use s3drive_storage::{Capabilities, ConditionalWriteSupport};

/// What one member will accept, byte- and part-wise.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Largest single object the member stores, whole. A put or a completed
    /// multipart over this is refused with `EntityTooLarge`.
    pub max_object_bytes: u64,
    /// Highest part number the member accepts (provider maximum is 10 000).
    pub max_parts: u32,
    /// Most keys the member will return in one listing page, whatever the
    /// caller asked for.
    pub list_page_cap: u32,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_object_bytes: 5 * 1024 * 1024 * 1024,
            max_parts: 10_000,
            list_page_cap: 1_000,
        }
    }
}

/// Everything that makes one member a different provider from the next.
#[derive(Debug, Clone)]
pub struct MemberProfile {
    id: String,
    domain: String,
    capacity_bytes: u64,
    conditional_writes: bool,
    conditional_complete: Option<bool>,
    conditional_delete: bool,
    multipart: bool,
    copy: bool,
    range_reads: bool,
    versioning: bool,
    checksums: Vec<ChecksumAlgorithm>,
    limits: Limits,
    latency_ms: u64,
    jitter_ms: u64,
    seed: u64,
}

impl MemberProfile {
    /// A member that behaves like a well-behaved endpoint: conditional writes
    /// confirmed, multipart and copy supported, a 5 GiB object ceiling.
    #[must_use]
    pub fn new(id: impl Into<String>) -> Self {
        let id = id.into();
        Self {
            domain: id.clone(),
            id,
            capacity_bytes: 0,
            conditional_writes: true,
            conditional_complete: None,
            conditional_delete: true,
            multipart: true,
            copy: true,
            range_reads: true,
            versioning: false,
            checksums: Vec::new(),
            limits: Limits::default(),
            latency_ms: 0,
            jitter_ms: 0,
            seed: 0,
        }
    }

    /// Declare which provider/account this member belongs to, for failure
    /// domains: two members with the same domain are expected to fail together.
    #[must_use]
    pub fn domain(mut self, domain: impl Into<String>) -> Self {
        self.domain = domain.into();
        self
    }

    /// The member's configured capacity, in bytes. `0` means "no capacity
    /// configured".
    ///
    /// A non-zero capacity is the member's own ledger: a write that would push
    /// what it holds past it is refused with `StorageError::InsufficientCapacity`
    /// before anything is stored, and the `free` it reports is capacity minus
    /// what it already holds (an overwrite gives its key's bytes back first).
    /// A placement test reads the same number through `configured_capacity()`.
    #[must_use]
    pub fn capacity_bytes(mut self, bytes: u64) -> Self {
        self.capacity_bytes = bytes;
        self
    }

    /// Whether the member honours `If-Match` / `If-None-Match` on a put. When
    /// false the headers are accepted and **ignored**, which is exactly the
    /// silent-rewrite bug: a caller that trusts its condition overwrites.
    #[must_use]
    pub fn conditional_writes(mut self, supported: bool) -> Self {
        self.conditional_writes = supported;
        self
    }

    /// Whether the member honours a condition on `complete_multipart`. `None`
    /// means "same as its puts", the inheritance rule `Capabilities` documents.
    #[must_use]
    pub fn conditional_complete(mut self, supported: Option<bool>) -> Self {
        self.conditional_complete = supported;
        self
    }

    /// Whether the member honours `If-Match` on `DeleteObject` (a conditional
    /// delete). This is a separate axis from `conditional_writes`: a provider
    /// may confirm creating gates on a put and ignore them on a delete.
    #[must_use]
    pub fn conditional_delete(mut self, supported: bool) -> Self {
        self.conditional_delete = supported;
        self
    }

    #[must_use]
    pub fn multipart(mut self, supported: bool) -> Self {
        self.multipart = supported;
        self
    }

    #[must_use]
    pub fn copy(mut self, supported: bool) -> Self {
        self.copy = supported;
        self
    }

    #[must_use]
    pub fn range_reads(mut self, supported: bool) -> Self {
        self.range_reads = supported;
        self
    }

    #[must_use]
    pub fn versioning(mut self, enabled: bool) -> Self {
        self.versioning = enabled;
        self
    }

    #[must_use]
    pub fn checksums(mut self, algorithms: Vec<ChecksumAlgorithm>) -> Self {
        self.checksums = algorithms;
        self
    }

    #[must_use]
    pub fn limits(mut self, limits: Limits) -> Self {
        self.limits = limits;
        self
    }

    /// Charge `latency_ms` to the logical clock on every call. Recorded, never
    /// slept.
    #[must_use]
    pub fn latency_ms(mut self, latency_ms: u64) -> Self {
        self.latency_ms = latency_ms;
        self
    }

    /// Add up to `jitter_ms` of seeded, reproducible extra latency per call.
    #[must_use]
    pub fn jitter_ms(mut self, jitter_ms: u64) -> Self {
        self.jitter_ms = jitter_ms;
        self
    }

    /// The rng seed for this member's jitter. Same seed, same trace.
    #[must_use]
    pub fn seed(mut self, seed: u64) -> Self {
        self.seed = seed;
        self
    }

    /// The seed this profile carries, for the member's own rng.
    #[must_use]
    pub fn rng_seed(&self) -> u64 {
        self.seed
    }

    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    #[must_use]
    pub fn domain_name(&self) -> &str {
        &self.domain
    }

    #[must_use]
    pub fn configured_capacity(&self) -> u64 {
        self.capacity_bytes
    }

    #[must_use]
    pub fn limit_list(&self) -> Limits {
        self.limits
    }

    /// Per-call latency charged to the logical clock, in milliseconds.
    #[must_use]
    pub fn latency(&self) -> u64 {
        self.latency_ms
    }

    /// Upper bound of the seeded per-call jitter, in milliseconds.
    #[must_use]
    pub fn jitter(&self) -> u64 {
        self.jitter_ms
    }

    /// Whether this member actually honours `If-Match` / `If-None-Match`.
    #[must_use]
    pub fn honours_conditional_writes(&self) -> bool {
        self.conditional_writes
    }

    /// Whether this member honours `If-Match` on `DeleteObject`.
    #[must_use]
    pub fn honours_conditional_delete(&self) -> bool {
        self.conditional_delete
    }

    /// Whether the member implements server-side copy.
    #[must_use]
    pub fn copy_supported(&self) -> bool {
        self.copy
    }

    /// Whether the member implements the multipart lifecycle.
    #[must_use]
    pub fn multipart_supported(&self) -> bool {
        self.multipart
    }

    /// The capability matrix this profile advertises.
    #[must_use]
    pub fn capabilities(&self) -> Capabilities {
        let complete = match self.conditional_complete {
            Some(true) => ConditionalWriteSupport::Confirmed,
            Some(false) => ConditionalWriteSupport::Unavailable,
            None => ConditionalWriteSupport::Unknown,
        };
        Capabilities {
            conditional_writes: if self.conditional_writes {
                ConditionalWriteSupport::Confirmed
            } else {
                ConditionalWriteSupport::Unavailable
            },
            conditional_complete: complete,
            multipart: self.multipart,
            checksums: self.checksums.clone(),
            path_style: false,
            versioning: self.versioning,
            copy: self.copy,
            range_reads: self.range_reads,
        }
    }
}
