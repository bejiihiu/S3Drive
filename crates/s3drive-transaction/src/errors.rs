//! Everything the control plane can refuse, and the short safe spelling a
//! hostile value gets in a message.

use s3drive_manifest::ManifestError;
use s3drive_storage::StorageError;

/// Shorthand for the fallible control-plane operations.
pub type Result<T> = std::result::Result<T, ControlError>;

/// Why a control-plane call stopped.
#[derive(Debug, thiserror::Error)]
pub enum ControlError {
    /// The control member's bucket refused, was unreachable, or cancelled a
    /// call in flight.
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// A manifest or head record did not parse or validate as one.
    #[error(transparent)]
    Manifest(#[from] ManifestError),
    /// The caller's token was cancelled before the call reached the member.
    #[error("operation cancelled")]
    Cancelled,
    /// A conditional write was refused and reading the object back did not
    /// resolve it as our own lost answer, or a precondition such as
    /// "generation must follow the current one" did not hold.
    #[error("precondition failed for {key}: {reason}")]
    PreconditionFailed {
        /// The object key the write targeted.
        key: String,
        /// What the object looked like instead.
        reason: String,
    },
    /// A `CreateNew` object already exists and holds something else.
    #[error("object already holds different contents: {key}")]
    AlreadyExists {
        /// The object key that is taken.
        key: String,
    },
    /// A journal record at this seq already exists with a different MAC: two
    /// writers are forking one chain.
    #[error("control record already exists with different contents (forked chain): {key}")]
    RecordExists {
        /// The record key that is taken.
        key: String,
    },
    /// An object that should be there is not.
    #[error("object not found: {key}")]
    NotFound {
        /// The object key that is missing.
        key: String,
    },
    /// A manifest key already holds a different manifest.
    #[error("manifest collision at {key}: the key already holds different bytes")]
    ManifestCollision {
        /// The manifest key that is taken.
        key: String,
    },
    /// A chained record does not verify under the chain key, names another
    /// seq than its key, or breaks the link to its predecessor.
    #[error(
        "control record {seq} does not verify: it or its predecessor was edited, removed or \
         reordered by something that does not hold the chain key"
    )]
    ChainBroken {
        /// The seq of the record that failed.
        seq: u64,
    },
    /// A record, head or snapshot that belongs to another pool epoch.
    #[error("control object belongs to epoch {found:?}, not {expected:?} (seq {seq})")]
    StaleEpoch {
        /// The record's seq; `0` when the object has no seq of its own (a file
        /// snapshot record).
        seq: u64,
        /// The epoch this control plane belongs to.
        expected: String,
        /// The epoch the object carries.
        found: String,
    },
    /// An object parsed but does not hold together: a sha256 that does not
    /// match, a body that names another key, a digest that is not hex.
    #[error("{what} is corrupt: {reason}")]
    Corrupt {
        /// What was being read or checked.
        what: String,
        /// What exactly does not add up.
        reason: String,
    },
    /// An object is bigger than the cap for its kind. Checked before parsing.
    #[error("{what} is {bytes} bytes, over the {limit}-byte limit")]
    TooLarge {
        /// What hit the cap.
        what: &'static str,
        /// Size that was found or offered.
        bytes: usize,
        /// The cap.
        limit: usize,
    },
    /// A key piece from the caller (prefix, epoch, id) is not one this plane
    /// can build a safe object key from.
    #[error("invalid {what} {value:?}: {reason}")]
    InvalidKey {
        /// Which piece of the key was refused.
        what: &'static str,
        /// A short preview of the bad value.
        value: String,
        /// Why it was refused.
        reason: &'static str,
    },
    /// A record names a format version newer than this build reads.
    #[error("format {found} is newer than the supported format {supported}")]
    FormatTooNew {
        /// Version found in the record.
        found: u32,
        /// Highest version this build knows.
        supported: u32,
    },
    /// The old whole-object snapshot is still in the bucket and this build
    /// cannot restore from it.
    #[error(
        "the bucket holds a legacy whole-object snapshot; this build cannot restore it — \
         migrate the pool first"
    )]
    LegacySnapshotUnsupported,
    /// A listing would walk more pages (or keys) than the plane allows, or a
    /// lister repeats its continuation token forever.
    #[error("the listing needs more than {limit} page(s) or key(s); refusing to keep asking")]
    ListingUnbounded {
        /// The bound that was hit.
        limit: usize,
    },
    /// A key under a control prefix that is not an object this plane writes.
    #[error("{key} under the control prefix is not a control object this build writes")]
    UnexpectedKey {
        /// The key, shortened for a log line.
        key: String,
    },
}

/// A short, safe-to-print preview of a hostile string: at most 72 characters,
/// control characters escaped, never the whole value.
pub(crate) fn preview(value: &str) -> String {
    let mut out = String::new();
    for character in value.chars() {
        let escaped = character.escape_default().to_string();
        if out.len() + escaped.len() > 72 {
            out.push('…');
            break;
        }
        out.push_str(&escaped);
    }
    out
}
