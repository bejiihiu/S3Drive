//! One member of a fleet: a single S3-compatible bucket that behaves like *its
//! own* provider.
//!
//! The point is not to be a second general-purpose fake store -- the crate
//! already has one -- but to be several of them at once, each with a different
//! capability matrix, a different size ceiling and its own idea of when a call
//! fails. Federation tests need to ask "what happens when the member that got
//! this file cannot honour a conditional write" and get an answer that is
//! really different from the member next door.
//!
//! Everything here is deterministic: one logical clock, one seeded rng per
//! member, so a repeated run draws the same jitter and stamps the same
//! `last_modified` values.
//!
//! Split by role: `profile` is what the member advertises, `state` is what
//! it holds, `store` is the single-object trait surface and `multipart` the
//! lifecycle.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod multipart;
mod profile;
mod state;
mod store;

use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use s3drive_core::{Etag, ObjectKey, ObjectMetadata, Revision};
use s3drive_storage::StorageError;

use crate::support::SplitMix64;

use super::clock::LogicalClock;
use super::faults::{self, LiveFaults};
use super::timeline::{Call, Method, Timeline};
use state::{Counters, State};

pub use profile::{Limits, MemberProfile};

/// One call in flight: its sequence number, its start instant and whatever the
/// timeline or the member's standing knobs handed it.
pub(crate) struct Ticket {
    pub(crate) seq: u64,
    pub(crate) method: Method,
    pub(crate) key: Option<String>,
    pub(crate) bytes_in: u64,
    pub(crate) clock_ms: u64,
    pub(crate) fault: Option<super::Fault>,
}

/// One provider in the fleet.
pub struct FakeMember {
    profile: MemberProfile,
    caps: s3drive_storage::Capabilities,
    state: Mutex<State>,
    live: Mutex<LiveFaults>,
    timeline: Timeline,
    clock: Arc<LogicalClock>,
    rng: Mutex<SplitMix64>,
    counters: Counters,
}

impl FakeMember {
    /// A member with its own private logical clock (fine for a one-member
    /// test; a fleet hands every member the shared clock instead).
    #[must_use]
    pub fn new(profile: MemberProfile) -> Self {
        let seed = profile.rng_seed();
        Self::with_clock(profile, LogicalClock::shared(), seed)
    }

    /// A member on a shared clock and rng seed.
    #[must_use]
    pub fn with_clock(profile: MemberProfile, clock: Arc<LogicalClock>, seed: u64) -> Self {
        let caps = profile.capabilities();
        Self {
            profile,
            caps,
            state: Mutex::new(State::new()),
            live: Mutex::new(LiveFaults::default()),
            timeline: Timeline::new(),
            clock,
            rng: Mutex::new(SplitMix64::new(seed ^ 0x5EED)),
            counters: Counters::default(),
        }
    }

    #[must_use]
    pub fn id(&self) -> &str {
        self.profile.id()
    }

    #[must_use]
    pub fn domain(&self) -> &str {
        self.profile.domain_name()
    }

    #[must_use]
    pub fn profile(&self) -> &MemberProfile {
        &self.profile
    }

    #[must_use]
    pub fn limits(&self) -> Limits {
        self.profile.limit_list()
    }

    #[must_use]
    pub fn configured_capacity(&self) -> u64 {
        self.profile.configured_capacity()
    }

    /// The timeline faults are armed on and the call log is read from. Cloning
    /// it is another handle on the same schedule.
    #[must_use]
    pub fn timeline(&self) -> &Timeline {
        &self.timeline
    }

    /// Schedule `fault` on the `n`-th call this member will answer.
    pub fn expect_at_call(&self, n: u64, fault: super::Fault) {
        self.timeline.arm_at_call(n, fault);
    }

    /// Schedule `fault` on the call that takes the member past `n` bytes.
    pub fn expect_after_bytes(&self, n: u64, fault: super::Fault) {
        self.timeline.arm_after_bytes(n, fault);
    }

    /// The standing faults currently in force.
    #[must_use]
    pub fn live(&self) -> LiveFaults {
        *self.live.lock().unwrap()
    }

    /// Change the standing faults in one go.
    pub fn set_faults(&self, edit: impl FnOnce(&mut LiveFaults)) {
        edit(&mut self.live.lock().unwrap());
    }

    pub fn set_offline(&self, on: bool) {
        self.live.lock().unwrap().offline = on;
    }

    pub fn set_rate_limit(&self, retry_after_secs: Option<u32>) {
        self.live.lock().unwrap().rate_limit = retry_after_secs;
    }

    pub fn set_server_error(&self, code: Option<&'static str>) {
        self.live.lock().unwrap().server_error = code;
    }

    pub fn set_corrupt_reads(&self, on: bool) {
        self.live.lock().unwrap().corrupt_reads = on;
    }

    pub fn set_short_reads(&self, on: bool) {
        self.live.lock().unwrap().short_reads = on;
    }

    pub fn set_lose_put_response(&self, on: bool) {
        self.live.lock().unwrap().lose_put_response = on;
    }

    pub fn set_complete_conflicts(&self, on: bool) {
        self.live.lock().unwrap().complete_conflicts = on;
    }

    pub fn set_repeat_list_token(&self, on: bool) {
        self.live.lock().unwrap().repeat_list_token = on;
    }

    pub fn set_stale_head_after_delete(&self, heads: Option<u32>) {
        self.live.lock().unwrap().stale_head_after_delete = heads;
    }

    /// Make every `head` answer a size the bytes do not have (`size + delta`),
    /// which is the lie a size check cannot see through.
    pub fn set_head_size_delta(&self, delta: i64) {
        self.live.lock().unwrap().head_size_delta = delta;
    }

    pub fn set_clock_skew_ms(&self, millis: i64) {
        self.live.lock().unwrap().clock_skew_ms = millis;
    }

    /// The bytes the member holds under `key`, if any.
    #[must_use]
    pub fn object(&self, key: &str) -> Option<bytes::Bytes> {
        self.state
            .lock()
            .unwrap()
            .objects
            .get(key)
            .map(|object| object.data.clone())
    }

    /// The checksum the member holds for an object, which is what it answers on a
    /// read: the same value it verified on the write.
    #[must_use]
    pub fn object_checksum(&self, key: &str) -> Option<s3drive_core::Checksum> {
        self.state
            .lock()
            .unwrap()
            .objects
            .get(key)
            .and_then(|object| object.checksum.clone())
    }

    /// The etag the member gave the object, if any.
    #[must_use]
    pub fn object_etag(&self, key: &str) -> Option<String> {
        self.state
            .lock()
            .unwrap()
            .objects
            .get(key)
            .map(|object| object.etag.clone())
    }

    #[must_use]
    pub fn object_count(&self) -> usize {
        self.state.lock().unwrap().objects.len()
    }

    #[must_use]
    pub fn upload_count(&self) -> usize {
        self.state.lock().unwrap().uploads.len()
    }

    /// The provider expired every in-progress upload, the way a lifecycle rule
    /// does: the ids are unknown from now on.
    pub fn expire_uploads(&self) {
        self.state.lock().unwrap().uploads.clear();
    }

    /// Somebody else wrote the object: new bytes, new etag, fresh timestamp.
    pub fn put_external(&self, key: &str, data: &[u8]) -> String {
        let mut state = self.state.lock().unwrap();
        let etag = state.next_etag(self.profile.id());
        let modified_ms = self.clock.now_ms();
        // a member that holds bytes holds their digest too, and answers with it: this
        // is the value a `verify = "checksum"` move compares against
        let checksum = own_checksum(data).ok();
        state.objects.insert(
            key.to_owned(),
            state::StoredObject {
                data: bytes::Bytes::copy_from_slice(data),
                etag: etag.clone(),
                modified_ms,
                checksum,
            },
        );
        etag
    }

    /// Total calls this member has been asked to answer, succeeded or not.
    #[must_use]
    pub fn requests(&self) -> u64 {
        self.counters.requests.load(Ordering::SeqCst)
    }

    /// Bytes callers offered this member (put and part bodies).
    #[must_use]
    pub fn bytes_in(&self) -> u64 {
        self.counters.bytes_in.load(Ordering::SeqCst)
    }

    /// Bytes this member actually accepted into objects.
    #[must_use]
    pub fn bytes_accepted(&self) -> u64 {
        self.counters.bytes_accepted.load(Ordering::SeqCst)
    }

    /// Bytes this member handed back (range reads).
    #[must_use]
    pub fn bytes_out(&self) -> u64 {
        self.counters.bytes_out.load(Ordering::SeqCst)
    }

    #[must_use]
    pub fn calls(&self) -> Vec<Call> {
        self.timeline.calls()
    }

    /// Scheduled faults that never fired.
    #[must_use]
    pub fn pending_faults(&self) -> Vec<super::Fault> {
        self.timeline.pending()
    }

    /// The instant of the shared logical clock, for a test that wants to assert
    /// "the recorded latency moved time forward, nothing slept".
    #[must_use]
    pub fn logical_now_ms(&self) -> u64 {
        self.clock.now_ms()
    }

    fn next_jitter(&self) -> u64 {
        if self.profile.jitter() == 0 {
            return 0;
        }
        self.rng.lock().unwrap().below(self.profile.jitter() + 1)
    }

    fn honours_conditional_writes(&self) -> bool {
        self.profile.honours_conditional_writes()
    }

    fn honours_conditional_complete(&self) -> bool {
        self.caps
            .supports_complete_condition(&s3drive_core::WriteCondition::CreateNew)
    }

    /// Open a call: stamp it, count it, and decide up front whether it is
    /// refused by a standing knob or a gate-shaped scheduled fault.
    fn begin(
        &self,
        method: Method,
        key: Option<&ObjectKey>,
        bytes_in: u64,
    ) -> (Ticket, Option<StorageError>) {
        let live = self.live();
        let gate = if live.offline {
            Some(faults::unavailable(self.id(), method.as_str()))
        } else if let Some(secs) = live.rate_limit {
            Some(faults::rate_limited(self.id(), method.as_str(), secs))
        } else {
            live.server_error
                .map(|code| faults::server_error(self.id(), method.as_str(), code))
        };

        let jitter = self.next_jitter();
        let clock_ms = self.clock.advance(self.profile.latency() + jitter);
        self.counters.requests.fetch_add(1, Ordering::SeqCst);
        self.counters.bytes_in.fetch_add(bytes_in, Ordering::SeqCst);
        let projected = self.counters.bytes_accepted.load(Ordering::SeqCst) + bytes_in;
        let (seq, fault) = self.timeline.open(projected, gate.is_none());

        let mut ticket = Ticket {
            seq,
            method,
            key: key.map(|key| key.as_str().to_owned()),
            bytes_in,
            clock_ms,
            fault: None,
        };
        if let Some(error) = gate {
            return (ticket, Some(error));
        }
        match fault {
            Some(super::Fault::Offline) => (
                ticket,
                Some(faults::unavailable(self.id(), method.as_str())),
            ),
            Some(super::Fault::RateLimited { retry_after_secs }) => (
                ticket,
                Some(faults::rate_limited(
                    self.id(),
                    method.as_str(),
                    retry_after_secs,
                )),
            ),
            Some(super::Fault::ServerError { code }) => (
                ticket,
                Some(faults::server_error(self.id(), method.as_str(), code)),
            ),
            Some(other) => {
                ticket.fault = Some(other);
                (ticket, None)
            }
            None => (ticket, None),
        }
    }

    /// Record a finished call.
    fn close(&self, ticket: &Ticket, bytes_out: u64, error: Option<&StorageError>) {
        if error.is_none() {
            self.counters
                .bytes_accepted
                .fetch_add(ticket.bytes_in, Ordering::SeqCst);
        }
        self.counters
            .bytes_out
            .fetch_add(bytes_out, Ordering::SeqCst);
        self.timeline.record(Call {
            seq: ticket.seq,
            method: ticket.method,
            key: ticket.key.clone(),
            bytes_in: ticket.bytes_in,
            bytes_out,
            ok: error.is_none(),
            code: error.map(faults::error_code),
            clock_ms: ticket.clock_ms,
        });
    }

    fn check_object_ceiling(&self, bytes: u64) -> Result<(), StorageError> {
        let limit = self.limits().max_object_bytes;
        if bytes > limit {
            return Err(faults::too_large(self.id(), limit, bytes));
        }
        Ok(())
    }

    /// What a write put leaves as the object's checksum.
    ///
    /// A real endpoint checks the `x-amz-checksum-<algorithm>` header it was given: the
    /// value has to be the digest of the bytes that actually arrived, or the answer is
    /// `BadDigest` (`StorageError::ChecksumMismatch` here) and nothing is stored. The
    /// *form* is already the caller's problem — a [`s3drive_core::Checksum`] cannot hold
    /// anything but its algorithm's base64 spelling — so what is left to check here is
    /// the digest itself, which is the part a lenient member used to swallow.
    ///
    /// A write with no checksum at all still gets the member's own: that is the value
    /// `head` and `get_range` answer with, so `verify = "checksum"` has something to
    /// compare against.
    fn landed_checksum(
        &self,
        given: Option<&s3drive_core::Checksum>,
        data: &[u8],
    ) -> Result<Option<s3drive_core::Checksum>, StorageError> {
        let own = own_checksum(data)?;
        let Some(given) = given else {
            return Ok(Some(own));
        };
        if given.clone().algorithm() != s3drive_core::ChecksumAlgorithm::Sha256 {
            return Err(StorageError::InvalidRequest(format!(
                "member {} checks sha256 only, not {}",
                self.id(),
                given.clone().algorithm()
            )));
        }
        if given != &own {
            return Err(StorageError::ChecksumMismatch {
                expected: given.value().to_owned(),
                actual: format!(
                    "SHA256:{}",
                    own.hex().unwrap_or_else(|| own.value().to_owned())
                ),
            });
        }
        Ok(Some(given.clone()))
    }

    /// Whether the member's own ledger has room for `needed` bytes under `key`.    ///
    /// The ledger is `capacity_bytes` minus what the member already holds; an
    /// overwrite gives its key's bytes back before the new ones are measured,
    /// so replacing an object the same size is never refused. A profile with no
    /// configured capacity (`0`) never refuses on room.
    fn check_capacity(
        &self,
        key: &ObjectKey,
        needed: u64,
        state: &State,
    ) -> Result<(), StorageError> {
        let capacity = self.configured_capacity();
        if capacity == 0 {
            return Ok(());
        }
        let held = state
            .used_bytes()
            .saturating_sub(state.held_at(key.as_str()));
        let free = capacity.saturating_sub(held);
        if needed > free {
            return Err(faults::insufficient_capacity(self.id(), needed, free));
        }
        Ok(())
    }
}

/// Etags cannot carry spaces or control characters; a member id is a label, so
/// fold anything awkward to a dash rather than refusing the profile.
pub(crate) fn sanitize(id: &str) -> String {
    id.chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect()
}

pub(crate) fn not_found(key: &ObjectKey) -> StorageError {
    StorageError::NotFound { key: key.clone() }
}

pub(crate) fn revision_of(etag: &str) -> Revision {
    Revision::from_etag(Etag::new(etag).unwrap())
}

pub(crate) fn metadata_of(
    key: &ObjectKey,
    size: u64,
    etag: &str,
    modified_ms: u64,
    checksum: Option<s3drive_core::Checksum>,
) -> ObjectMetadata {
    let mut metadata = ObjectMetadata::new(key.clone(), size, revision_of(etag))
        .with_last_modified(std::time::UNIX_EPOCH + std::time::Duration::from_millis(modified_ms));
    metadata.checksum = checksum;
    metadata
}

/// The digest a member computes over a body it accepted: sha256 is the one algorithm
/// this fake can hash itself.
pub(crate) fn own_checksum(data: &[u8]) -> Result<s3drive_core::Checksum, StorageError> {
    use sha2::Digest as _;

    s3drive_core::Checksum::from_digest(
        s3drive_core::ChecksumAlgorithm::Sha256,
        &sha2::Sha256::digest(data),
    )
    .map_err(|error| {
        StorageError::InvalidRequest(format!("a body this member cannot digest: {error}"))
    })
}
