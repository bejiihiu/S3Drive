//! What the store may claim about itself, and why a claim is a routing promise.
//!
//! [`s3drive_storage::ObjectStore::capabilities`] answers once for the whole store,
//! and the layer above gates real behaviour on it: `commit.rs` reads
//! `capabilities().multipart` before committing a large file and
//! `supports_condition(..)` before every conditional write. So an answer here is not
//! documentation, it is load-bearing in two directions, and both wrong answers are
//! expensive:
//!
//! - claiming a capability a member does not have is a **silent overwrite**: the
//!   condition is sent to an endpoint that ignores it, the commit looks guarded and
//!   is not;
//! - claiming the absence of one makes the whole pool read-only for that operation,
//!   including the members that do honour it.
//!
//! The pool escapes both horns with the thing it has and a single bucket does not: a
//! **router**. Placement hard-refuses a conditional write to a member that has not
//! confirmed conditional writes (`require_condition` in the placement request), so if
//! *any* write-eligible member confirms them, every conditional write can be placed
//! somewhere that honours it. The store may then say `confirmed` — and it is telling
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
//! | `copy` | always false: the store's own `copy` is a read of the source and a write of the destination ([`crate::listing::copy`]), so it never asks a member to copy server-side, and claiming the members can would promise a mechanism the pool does not use |
//! | `range_reads` | the intersection over readable members: a ranged read is answered by the member holding the copy, so a member that cannot range takes its copies out of ranged reads |
//! | `versioning` | always false: the pool owns the revision, and a member's version id is never surfaced (`"p<version>"` is the only revision the layer above sees) |
//! | `path_style` | always false, and meaningless at this level: addressing is a fact about *one* endpoint, decided per member by its own adapter from the document |
//!
//! A member that cannot serve reads (offline, detached) is not counted in the
//! intersections: its copies are out of reach, and a pool of one live member should
//! not lose `sha256` because a second member is switched off for the night. The
//! moment it comes back, the intersection shrinks and the next store construction
//! says so.
//!
//! The synthesis is a pure function of facts the store already holds, so it is a
//! table in a test rather than a promise in a comment.

use s3drive_core::{ChecksumAlgorithm, WriteCondition};
use s3drive_pool::MemberId;
use s3drive_storage::{Capabilities, ConditionalWriteSupport};

use crate::MemberStore;

/// One member as the capability question sees it.
///
/// Facts, not handles: a `MemberStore` cannot be built without a real adapter, and a
/// table test has no business owning one. The three that matter are the two axes that
/// decide whether the member may take a new object or serve a read, and what its
/// adapter says it can do.
#[derive(Debug, Clone, Copy)]
pub struct MemberFacts<'a> {
    id: &'a MemberId,
    write_eligible: bool,
    readable: bool,
    capabilities: &'a Capabilities,
}

impl<'a> MemberFacts<'a> {
    /// The facts of one pool member, as the store holds it right now.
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

/// What a store over this member set may claim — see the module docs for the table
/// this implements.
///
/// Pure and total: every combination of facts has an answer, including an empty pool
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
        // the store's copy is a read and a write: no member is ever asked to copy
        // server-side, so no member's ability to is promised upward
        copy: false,
        range_reads,
    }
}

/// One answer from many members: present if anybody has it, absent only if everybody
/// was measured without it, unknown when nobody confirmed and somebody (or nobody) is
/// unprobed.
///
/// "Nobody eligible" lands in `Unknown` on purpose: a pool where no member may take a
/// new object cannot promise a guarded write, and claiming `Unavailable` would say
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

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn id(raw: &str) -> MemberId {
        MemberId::new(raw).unwrap()
    }

    /// A member whose adapter confirmed everything: the shape a probed endpoint has.
    fn confirmed() -> Capabilities {
        Capabilities {
            conditional_writes: ConditionalWriteSupport::Confirmed,
            conditional_complete: ConditionalWriteSupport::Confirmed,
            multipart: true,
            checksums: vec![ChecksumAlgorithm::Sha256],
            path_style: false,
            versioning: false,
            copy: true,
            range_reads: true,
        }
    }

    /// The member that accepts `If-None-Match` and ignores it.
    fn ignores_conditions() -> Capabilities {
        Capabilities {
            conditional_writes: ConditionalWriteSupport::Unavailable,
            conditional_complete: ConditionalWriteSupport::Unavailable,
            ..confirmed()
        }
    }

    fn unprobed() -> Capabilities {
        Capabilities {
            conditional_writes: ConditionalWriteSupport::Unknown,
            conditional_complete: ConditionalWriteSupport::Unknown,
            ..confirmed()
        }
    }

    struct Case {
        what: &'static str,
        // (member id, write-eligible, readable, capabilities)
        members: Vec<(&'static str, bool, bool, Capabilities)>,
        writes: ConditionalWriteSupport,
        complete: ConditionalWriteSupport,
        multipart: bool,
        checksums: Vec<ChecksumAlgorithm>,
        copy: bool,
        range_reads: bool,
    }

    /// The table the module docs claim. Every row states the promise, not the members:
    /// the point of the capability rule is that a pool can answer `confirmed` while
    /// holding a member that ignores conditions, and cannot answer it when nobody who
    /// takes writes honours them.
    #[test]
    fn the_capability_table() {
        let cases = vec![
            Case {
                what: "one probed member",
                members: vec![("aws", true, true, confirmed())],
                writes: ConditionalWriteSupport::Confirmed,
                complete: ConditionalWriteSupport::Confirmed,
                multipart: true,
                checksums: vec![ChecksumAlgorithm::Sha256],
                copy: false,
                range_reads: true,
            },
            Case {
                what: "a member that ignores conditions does not weaken the pool, because \
                       placement never routes a conditional write to it",
                members: vec![
                    ("r2", true, true, confirmed()),
                    ("b2", true, true, ignores_conditions()),
                ],
                writes: ConditionalWriteSupport::Confirmed,
                complete: ConditionalWriteSupport::Confirmed,
                multipart: true,
                checksums: vec![ChecksumAlgorithm::Sha256],
                copy: false,
                range_reads: true,
            },
            Case {
                what: "an unprobed member next to a confirmed one is still a confirmed pool",
                members: vec![
                    ("r2", true, true, confirmed()),
                    ("new", true, true, unprobed()),
                ],
                writes: ConditionalWriteSupport::Confirmed,
                complete: ConditionalWriteSupport::Confirmed,
                multipart: true,
                checksums: vec![ChecksumAlgorithm::Sha256],
                copy: false,
                range_reads: true,
            },
            Case {
                what: "nobody confirmed and somebody unprobed: unknown, never confirmed",
                members: vec![
                    ("b2", true, true, ignores_conditions()),
                    ("new", true, true, unprobed()),
                ],
                writes: ConditionalWriteSupport::Unknown,
                complete: ConditionalWriteSupport::Unknown,
                multipart: true,
                checksums: vec![ChecksumAlgorithm::Sha256],
                copy: false,
                range_reads: true,
            },
            Case {
                what: "every eligible member measured without conditions",
                members: vec![
                    ("b2", true, true, ignores_conditions()),
                    ("b2-eu", true, true, ignores_conditions()),
                ],
                writes: ConditionalWriteSupport::Unavailable,
                complete: ConditionalWriteSupport::Unavailable,
                multipart: true,
                checksums: vec![ChecksumAlgorithm::Sha256],
                copy: false,
                range_reads: true,
            },
            Case {
                what: "a confirmed member that may take no new object promises nothing: \
                       nobody can route a write to it",
                members: vec![("full", false, true, confirmed())],
                writes: ConditionalWriteSupport::Unknown,
                complete: ConditionalWriteSupport::Unknown,
                multipart: false,
                checksums: vec![ChecksumAlgorithm::Sha256],
                copy: false,
                range_reads: true,
            },
            Case {
                what: "an empty pool promises nothing",
                members: vec![],
                writes: ConditionalWriteSupport::Unknown,
                complete: ConditionalWriteSupport::Unknown,
                multipart: false,
                checksums: vec![],
                copy: false,
                range_reads: false,
            },
            Case {
                what: "one eligible member without multipart is enough, one with it is not \
                       needed twice",
                members: vec![
                    ("big", true, true, confirmed()),
                    (
                        "small",
                        true,
                        true,
                        Capabilities {
                            multipart: false,
                            ..confirmed()
                        },
                    ),
                ],
                writes: ConditionalWriteSupport::Confirmed,
                complete: ConditionalWriteSupport::Confirmed,
                multipart: true,
                checksums: vec![ChecksumAlgorithm::Sha256],
                copy: false,
                range_reads: true,
            },
            Case {
                what: "nobody can multipart",
                members: vec![(
                    "small",
                    true,
                    true,
                    Capabilities {
                        multipart: false,
                        ..confirmed()
                    },
                )],
                writes: ConditionalWriteSupport::Confirmed,
                complete: ConditionalWriteSupport::Confirmed,
                multipart: false,
                checksums: vec![ChecksumAlgorithm::Sha256],
                copy: false,
                range_reads: true,
            },
            Case {
                what: "checksums are intersected across readable members",
                members: vec![
                    (
                        "aws",
                        true,
                        true,
                        Capabilities {
                            checksums: vec![ChecksumAlgorithm::Sha256, ChecksumAlgorithm::Crc32c],
                            ..confirmed()
                        },
                    ),
                    (
                        "minio",
                        true,
                        true,
                        Capabilities {
                            checksums: vec![ChecksumAlgorithm::Crc32c, ChecksumAlgorithm::Md5],
                            ..confirmed()
                        },
                    ),
                ],
                writes: ConditionalWriteSupport::Confirmed,
                complete: ConditionalWriteSupport::Confirmed,
                multipart: true,
                checksums: vec![ChecksumAlgorithm::Crc32c],
                copy: false,
                range_reads: true,
            },
            Case {
                what: "a member with no checksums at all takes the intersection to nothing",
                members: vec![
                    ("aws", true, true, confirmed()),
                    (
                        "plain",
                        true,
                        true,
                        Capabilities {
                            checksums: vec![],
                            ..confirmed()
                        },
                    ),
                ],
                writes: ConditionalWriteSupport::Confirmed,
                complete: ConditionalWriteSupport::Confirmed,
                multipart: true,
                checksums: vec![],
                copy: false,
                range_reads: true,
            },
            Case {
                what: "a member that cannot serve a read does not shrink the intersection: \
                       its copies are out of reach anyway",
                members: vec![
                    ("aws", true, true, confirmed()),
                    (
                        "offline",
                        true,
                        false,
                        Capabilities {
                            checksums: vec![],
                            ..confirmed()
                        },
                    ),
                ],
                writes: ConditionalWriteSupport::Confirmed,
                complete: ConditionalWriteSupport::Confirmed,
                multipart: true,
                checksums: vec![ChecksumAlgorithm::Sha256],
                copy: false,
                range_reads: true,
            },
            Case {
                what: "a pool of copy-capable members still claims no server-side copy: the \
                       store's own copy is a read and a write",
                members: vec![
                    ("aws", true, true, confirmed()),
                    (
                        "minio",
                        true,
                        true,
                        Capabilities {
                            copy: false,
                            ..confirmed()
                        },
                    ),
                ],
                writes: ConditionalWriteSupport::Confirmed,
                complete: ConditionalWriteSupport::Confirmed,
                multipart: true,
                checksums: vec![ChecksumAlgorithm::Sha256],
                copy: false,
                range_reads: true,
            },
            Case {
                what: "ranged reads are only claimed when every readable member has them",
                members: vec![(
                    "odd",
                    true,
                    true,
                    Capabilities {
                        range_reads: false,
                        ..confirmed()
                    },
                )],
                writes: ConditionalWriteSupport::Confirmed,
                complete: ConditionalWriteSupport::Confirmed,
                multipart: true,
                checksums: vec![ChecksumAlgorithm::Sha256],
                copy: false,
                range_reads: false,
            },
            Case {
                what: "a complete that ignores conditions is not inherited from a put that \
                       honours them",
                members: vec![(
                    "half",
                    true,
                    true,
                    Capabilities {
                        conditional_writes: ConditionalWriteSupport::Confirmed,
                        conditional_complete: ConditionalWriteSupport::Unavailable,
                        ..confirmed()
                    },
                )],
                writes: ConditionalWriteSupport::Confirmed,
                complete: ConditionalWriteSupport::Unavailable,
                multipart: true,
                checksums: vec![ChecksumAlgorithm::Sha256],
                copy: false,
                range_reads: true,
            },
            Case {
                what: "an unprobed complete inherits the put answer",
                members: vec![(
                    "inherits",
                    true,
                    true,
                    Capabilities {
                        conditional_writes: ConditionalWriteSupport::Confirmed,
                        conditional_complete: ConditionalWriteSupport::Unknown,
                        ..confirmed()
                    },
                )],
                writes: ConditionalWriteSupport::Confirmed,
                complete: ConditionalWriteSupport::Confirmed,
                multipart: true,
                checksums: vec![ChecksumAlgorithm::Sha256],
                copy: false,
                range_reads: true,
            },
            Case {
                what: "versioning and path style are never claimed for a pool, whatever the \
                       members say",
                members: vec![(
                    "versioned",
                    true,
                    true,
                    Capabilities {
                        versioning: true,
                        path_style: true,
                        ..confirmed()
                    },
                )],
                writes: ConditionalWriteSupport::Confirmed,
                complete: ConditionalWriteSupport::Confirmed,
                multipart: true,
                checksums: vec![ChecksumAlgorithm::Sha256],
                copy: false,
                range_reads: true,
            },
        ];

        for case in cases {
            let ids: Vec<MemberId> = case.members.iter().map(|(raw, ..)| id(raw)).collect();
            let facts: Vec<MemberFacts<'_>> = case
                .members
                .iter()
                .zip(&ids)
                .map(|((_, eligible, readable, capabilities), id)| {
                    MemberFacts::new(id, *eligible, *readable, capabilities)
                })
                .collect();
            let capabilities = synthesise(&facts);

            assert_eq!(
                capabilities.conditional_writes, case.writes,
                "{}: conditional_writes",
                case.what
            );
            assert_eq!(
                capabilities.conditional_complete, case.complete,
                "{}: conditional_complete",
                case.what
            );
            assert_eq!(
                capabilities.multipart, case.multipart,
                "{}: multipart",
                case.what
            );
            assert_eq!(
                capabilities.checksums, case.checksums,
                "{}: checksums",
                case.what
            );
            assert_eq!(capabilities.copy, case.copy, "{}: copy", case.what);
            assert_eq!(
                capabilities.range_reads, case.range_reads,
                "{}: range_reads",
                case.what
            );
            assert!(!capabilities.versioning, "{}: versioning", case.what);
            assert!(!capabilities.path_style, "{}: path_style", case.what);
        }
    }
}
