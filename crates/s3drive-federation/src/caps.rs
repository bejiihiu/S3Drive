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
//! | `copy` | true only when every readable member can copy server-side; the store's `copy` still works otherwise, by moving bytes, which is a different price rather than a different result |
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
