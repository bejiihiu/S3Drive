//! The capability table: every row states the promise, not the members.
//!
//! The point of the rule is that a pool can answer `confirmed` while holding a member
//! that ignores conditions, and cannot answer it when nobody who takes pieces honours
//! them. The table is the whole contract of `synthesise`.

use s3drive_core::ChecksumAlgorithm;
use s3drive_fleet::{MemberFacts, synthesise};
use s3drive_pool::MemberId;
use s3drive_storage::{Capabilities, ConditionalWriteSupport};

mod support;

fn id(raw: &str) -> MemberId {
    support::id(raw)
}

fn confirmed() -> Capabilities {
    support::confirmed()
}

fn ignores_conditions() -> Capabilities {
    support::ignores_conditions()
}

fn unprobed() -> Capabilities {
    support::unprobed()
}

struct Case {
    what: &'static str,
    // (member id, write-eligible, readable, capabilities)
    members: Vec<(&'static str, bool, bool, Capabilities)>,
    writes: ConditionalWriteSupport,
    complete: ConditionalWriteSupport,
    multipart: bool,
    checksums: Vec<ChecksumAlgorithm>,
    range_reads: bool,
}

fn run(case: &Case) {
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
    assert!(!capabilities.copy, "{}: copy", case.what);
    assert_eq!(
        capabilities.range_reads, case.range_reads,
        "{}: range_reads",
        case.what
    );
    assert!(!capabilities.versioning, "{}: versioning", case.what);
    assert!(!capabilities.path_style, "{}: path_style", case.what);
}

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
            range_reads: true,
        },
        Case {
            what: "a confirmed member that may take no new piece promises nothing: \
                   nobody can route a write to it",
            members: vec![("full", false, true, confirmed())],
            writes: ConditionalWriteSupport::Unknown,
            complete: ConditionalWriteSupport::Unknown,
            multipart: false,
            checksums: vec![ChecksumAlgorithm::Sha256],
            range_reads: true,
        },
        Case {
            what: "an empty pool promises nothing",
            members: vec![],
            writes: ConditionalWriteSupport::Unknown,
            complete: ConditionalWriteSupport::Unknown,
            multipart: false,
            checksums: vec![],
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
            range_reads: true,
        },
        Case {
            what: "a pool of copy-capable members still claims no server-side copy",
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
            range_reads: true,
        },
    ];

    for case in &cases {
        run(case);
    }
}
