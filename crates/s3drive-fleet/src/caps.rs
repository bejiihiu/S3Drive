//! What a fleet may claim about itself, and why a claim is a routing promise.
//!
//! [`s3drive_storage::ObjectStore::capabilities`] answers once for the whole store,
//! and the layer above gates real behaviour on it: the filesystem commits a large file
//! only when `multipart` is true and sends a condition only when the adapter confirmed
//! one. So an answer here is load-bearing in two directions, and both wrong answers are
//! expensive:
//!
//! - claiming a capability a member does not have is a **silent overwrite**: the
//!   condition is sent to an endpoint that ignores it, the commit looks guarded and is
//!   not;
//! - claiming the absence of one makes the whole pool read-only for that operation,
//!   including the members that do honour it.
//!
//! The fleet escapes both horns with the thing it has and a single bucket does not: a
//! **router**. Placement hard-refuses a conditional write to a member that has not
//! confirmed conditional writes (`require_condition` in the placement request), so if
//! *any* write-eligible member confirms them, every conditional write can be placed
//! somewhere that honours it. The fleet may then say `confirmed` — and it is telling
//! the truth about what the pool will do, not about what most of its members do.
//!
//! ## The rules, one per field
//!
//! | field | answer |
//! |---|---|
//! | `conditional_writes` | `confirmed` iff at least one write-eligible member confirms it (placement does the routing); `unknown` when nobody confirms and somebody — or nobody — is unprobed; `unavailable` only when every eligible member was measured and cannot |
//! | `conditional_complete` | the same rule over `CompleteMultipartUpload`'s own answer, which an endpoint may give differently from its puts |
//! | `multipart` | true iff at least one write-eligible member supports it: a large commit is placed, so one member that can take the upload is enough |
//! | `checksums` | the **intersection** over the members that can serve reads — a read verifies where the bytes are, and only the algorithms every readable member can check are worth promising |
//! | `copy` | always false: the chunk store never asks a member to copy server-side, and claiming the members can would promise a mechanism the pool does not use |
//! | `range_reads` | the intersection over readable members: a ranged read is answered by the member holding the copy, so a member that cannot range takes its copies out of ranged reads |
//! | `versioning` | always false: the pool owns the revision, and a member's version id is never surfaced |
//! | `path_style` | always false, and meaningless at this level: addressing is a fact about *one* endpoint, decided per member by its own adapter |
//!
//! A member that cannot serve reads (offline, detached) is not counted in the
//! intersections: its copies are out of reach, and a pool of one live member should
//! not lose `sha256` because a second member is switched off for the night. The moment
//! it comes back, the intersection shrinks and the next synthesis says so — the fleet
//! recomputes on every call.
//!
//! The synthesis is a pure function of facts the fleet already holds, so it is a
//! table in a test rather than a promise in a comment.

use s3drive_core::{ChecksumAlgorithm, WriteCondition};
use s3drive_pool::MemberId;
use s3drive_storage::{Capabilities, ConditionalWriteSupport};

use crate::MemberStore;

/// One member as the capability question sees it.
///
/// Facts, not handles: a `MemberStore` cannot be built without a real adapter, and a
/// table test has no business owning one. The three that matter are the two axes that
/// decide whether the member may take a new piece or serve a read, and what its
/// adapter says it can do.
#[derive(Debug, Clone, Copy)]
pub struct MemberFacts<'a> {
    id: &'a MemberId,
    write_eligible: bool,
    readable: bool,
    capabilities: &'a Capabilities,
}

impl<'a> MemberFacts<'a> {
    /// The facts of one pool member, as the fleet holds it right now.
    #[must_use]
    pub fn of(member: &'a MemberStore) -> Self {
        Self {
            id: member.id(),
            write_eligible: member.is_write_eligible(),
            readable: member.serves_reads(),
            capabilities: member.capabilities(),
        }
    }

    /// Facts stated by hand, for a test or a caller that already knows them.
    #[must_use]
    pub fn new(
        id: &'a MemberId,
        write_eligible: bool,
        readable: bool,
        capabilities: &'a Capabilities,
    ) -> Self {
        Self {
            id,
            write_eligible,
            readable,
            capabilities,
        }
    }

    /// Which member these facts are about.
    #[must_use]
    pub fn id(&self) -> &'a MemberId {
        self.id
    }
}

/// What a fleet over this member set may claim — see the module docs for the table
/// this implements.
///
/// Pure and total: every combination of facts has an answer, including an empty fleet
/// (which promises nothing, rather than panicking or claiming the optimistic default).
#[must_use]
pub fn synthesise(facts: &[MemberFacts<'_>]) -> Capabilities {
    let eligible: Vec<&MemberFacts<'_>> =
        facts.iter().filter(|facts| facts.write_eligible).collect();
    let readable: Vec<&MemberFacts<'_>> = facts.iter().filter(|facts| facts.readable).collect();

    let conditional_writes = tri_state(
        eligible
            .iter()
            .map(|facts| facts.capabilities.conditional_writes),
    );
    let conditional_complete = tri_state(
        eligible
            .iter()
            .map(|facts| complete_support(facts.capabilities)),
    );

    let multipart = eligible.iter().any(|facts| facts.capabilities.multipart);
    let range_reads = all_readable(&readable, |capabilities| capabilities.range_reads);
    let checksums = common_checksums(&readable);

    Capabilities {
        conditional_writes,
        conditional_complete,
        multipart,
        checksums,
        // the pool owns the revision; a member's version id is never surfaced
        versioning: false,
        // addressing is a fact about one endpoint, and there is more than one here
        path_style: false,
        // the chunk store never asks a member to copy server-side
        copy: false,
        range_reads,
    }
}

/// One answer from many members: present if anybody has it, absent only if everybody
/// was measured without it, unknown when nobody confirmed and somebody (or nobody) is
/// unprobed.
///
/// "Nobody eligible" lands in `Unknown` on purpose: a pool where no member may take a
/// new piece cannot promise a guarded write, and claiming `Unavailable` would say
/// somebody measured it.
fn tri_state(supports: impl Iterator<Item = ConditionalWriteSupport>) -> ConditionalWriteSupport {
    let mut unprobed = false;
    let mut any = false;
    for support in supports {
        any = true;
        match support {
            ConditionalWriteSupport::Confirmed => return ConditionalWriteSupport::Confirmed,
            ConditionalWriteSupport::Unknown => unprobed = true,
            ConditionalWriteSupport::Unavailable => {}
        }
    }
    if unprobed || !any {
        ConditionalWriteSupport::Unknown
    } else {
        ConditionalWriteSupport::Unavailable
    }
}

/// What one member says about a *complete* condition, in three states.
///
/// [`Capabilities::supports_complete_condition`] is the rule that decides it (an
/// unprobed complete inherits the put answer), and it answers a bool; the third state
/// is reconstructed so the pool can say "nobody checked" instead of "measured absent":
/// only a member that is unprobed on both axes is unknown, everything else answered.
fn complete_support(capabilities: &Capabilities) -> ConditionalWriteSupport {
    if capabilities.supports_complete_condition(&WriteCondition::CreateNew) {
        return ConditionalWriteSupport::Confirmed;
    }
    if capabilities.conditional_writes == ConditionalWriteSupport::Unknown
        && capabilities.conditional_complete == ConditionalWriteSupport::Unknown
    {
        ConditionalWriteSupport::Unknown
    } else {
        ConditionalWriteSupport::Unavailable
    }
}

/// True when there is somebody to read from and every one of them agrees.
fn all_readable(readable: &[&MemberFacts<'_>], test: impl Fn(&Capabilities) -> bool) -> bool {
    !readable.is_empty() && readable.iter().all(|facts| test(facts.capabilities))
}

/// The algorithms every readable member can verify, in the first member's order.
///
/// Intersection, not union: an algorithm only one member can check is a checksum the
/// pool cannot honour when the bytes happen to sit on the other one. No readable
/// members means no promise at all, which is the empty list.
fn common_checksums(readable: &[&MemberFacts<'_>]) -> Vec<ChecksumAlgorithm> {
    let mut common: Option<Vec<ChecksumAlgorithm>> = None;
    for facts in readable {
        match &mut common {
            None => common = Some(facts.capabilities.checksums.clone()),
            Some(kept) => kept.retain(|algorithm| facts.capabilities.checksums.contains(algorithm)),
        }
    }
    common.unwrap_or_default()
}
