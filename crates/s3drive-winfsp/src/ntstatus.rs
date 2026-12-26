//! Engine errors onto NTSTATUS, and the adapter's own failures onto NTSTATUS.
//!
//! one table, no wildcard arms. every error enum this module matches on is
//! defined in another crate of this workspace, so a new variant there breaks
//! the build here instead of turning into a mystery status at run time. that is
//! the whole point: the mapping is the contract, and the compiler enforces it.
//!
//! two rules that come out of the research work and are easy to forget:
//!
//! - status constants are taken from the `windows` crate, never typed as hex.
//!   a hand-typed code once surfaced as `os error -2147483645` instead of
//!   end-of-file.
//! - nothing here goes through `winfsp::FspError::IO`. that conversion panics
//!   on an `io::ErrorKind` the crate does not know, and a panic in a callback
//!   reaches the application as `STATUS_NONCONTINUABLE_EXCEPTION`.

use s3drive_cache::CacheError;
use s3drive_core::CoreError;
use s3drive_fs::FsError;
use s3drive_metadata::MetadataError;
use s3drive_namespace::{EntryState, IndexError, MappingError, ValidationError};
use s3drive_storage::StorageError;
use windows::Win32::Foundation::{
    NTSTATUS, STATUS_ACCESS_DENIED, STATUS_CANCELLED, STATUS_CRC_ERROR, STATUS_DELETE_PENDING,
    STATUS_DIRECTORY_NOT_EMPTY, STATUS_DISK_FULL, STATUS_FILE_IS_A_DIRECTORY,
    STATUS_FILE_LOCK_CONFLICT, STATUS_FILE_TOO_LARGE, STATUS_INSUFFICIENT_RESOURCES,
    STATUS_INTERNAL_ERROR, STATUS_INVALID_HANDLE, STATUS_INVALID_PARAMETER, STATUS_IO_DEVICE_ERROR,
    STATUS_IO_TIMEOUT, STATUS_MEDIA_WRITE_PROTECTED, STATUS_NOT_A_DIRECTORY, STATUS_NOT_SUPPORTED,
    STATUS_OBJECT_NAME_COLLISION, STATUS_OBJECT_NAME_INVALID, STATUS_OBJECT_NAME_NOT_FOUND,
    STATUS_OBJECT_PATH_NOT_FOUND, STATUS_UNEXPECTED_NETWORK_ERROR,
};

/// Something the adapter itself decided, as opposed to something the engine
/// reported. kept apart from [`FsError`] so "we refused" and "the store broke"
/// cannot be confused in a trace.
#[derive(Debug, thiserror::Error)]
pub enum AdapterError {
    /// The call ran out of its per-operation deadline before the work finished.
    ///
    /// the work is left to finish on its own; the callback owning no kernel
    /// buffer any more, dropping the reply is safe.
    #[error("{operation} exceeded its deadline")]
    Deadline {
        /// Operation that timed out, for the trace.
        operation: &'static str,
    },
    /// The dispatcher went away while the call was in flight, or the mount is
    /// shutting down.
    #[error("the volume is shutting down")]
    ShuttingDown,
    /// The adapter does not do this. today that is every callback whose stream
    /// has not filled its body in yet, and permanently the features this
    /// volume declares unsupported (streams, reparse points, attributes).
    #[error("not supported by this adapter: {what}")]
    Unsupported {
        /// Callback or feature that refused, for the trace.
        what: &'static str,
    },
}

/// The status an application sees for an engine failure.
pub fn status_for(error: &FsError) -> NTSTATUS {
    match error {
        FsError::Index(error) => index_status(error),
        FsError::Metadata(error) => metadata_status(error),
        FsError::Storage(error) => storage_status(error),
        FsError::Cache(error) => cache_status(error),
        FsError::Core(error) => core_status(error),
        FsError::Io(error) => io_status(error),
        FsError::Staging { source, .. } => io_status(source),
        // the local copy lost bytes under us: the data on this disk is
        // damaged, and windows has a status that says exactly that
        FsError::StagingCorrupt { .. } => STATUS_CRC_ERROR,
        // configuration the engine cannot work with is a capability gap, not a
        // bug: the volume keeps working for everything else
        FsError::InvalidConfig(_) | FsError::Unsupported(_) => STATUS_NOT_SUPPORTED,
        FsError::NotAFile { .. } => STATUS_FILE_IS_A_DIRECTORY,
        FsError::NotADirectory { .. } => STATUS_NOT_A_DIRECTORY,
        // the name is on its way out: windows refuses a new handle with this
        // status and keeps the handles that already have the file
        FsError::DeletePending { .. } => STATUS_DELETE_PENDING,
        // the index says the file is there, the bucket disagrees: an open must
        // not turn a vanished object into an empty file
        FsError::NotFound { .. } => STATUS_OBJECT_NAME_NOT_FOUND,
        FsError::HandleClosed => STATUS_INVALID_HANDLE,
        FsError::NotWritable { .. } => STATUS_ACCESS_DENIED,
        FsError::WriteOverflow { .. } => STATUS_INVALID_PARAMETER,
        FsError::Conflict { .. } => STATUS_FILE_LOCK_CONFLICT,
        // the conflict copy itself could not be written: whatever the cause,
        // the local bytes are still in staging and the commit did not land
        FsError::ConflictArea(_) => STATUS_IO_DEVICE_ERROR,
        FsError::ConditionalWritesUnavailable { .. } => STATUS_MEDIA_WRITE_PROTECTED,
        // the endpoint has nowhere to put an object this size: windows has a
        // status for exactly that, and an app can act on it (split, or skip)
        FsError::MultipartUnavailable { .. } => STATUS_FILE_TOO_LARGE,
        // the file is bigger than the part numbering can carry: same answer,
        // same reason to an application (the volume has a size limit it named)
        FsError::TooManyParts { .. } => STATUS_FILE_TOO_LARGE,
        FsError::Cancelled => STATUS_CANCELLED,
        // the engine's own store deadline expired; the adapter's backstop uses
        // the same status, so it does not matter which layer gave up
        FsError::Timeout { .. } => STATUS_IO_TIMEOUT,
    }
}

/// The status an application sees for something the adapter decided.
pub fn status_for_adapter(error: &AdapterError) -> NTSTATUS {
    match error {
        AdapterError::Deadline { .. } => STATUS_IO_TIMEOUT,
        AdapterError::ShuttingDown => STATUS_CANCELLED,
        AdapterError::Unsupported { .. } => STATUS_NOT_SUPPORTED,
    }
}

fn index_status(error: &IndexError) -> NTSTATUS {
    match error {
        IndexError::Validation(error) => validation_status(error),
        IndexError::Mapping(error) => mapping_status(error),
        IndexError::EntryNotFound { .. } | IndexError::ParentNotFound { .. } => {
            STATUS_OBJECT_NAME_NOT_FOUND
        }
        // a miss on the last segment is "no such file"; a miss in the middle is
        // "no such directory". Windows apps branch on the difference
        // (`CreateFile` vs `CreateDirectory` error text), so the path is walked
        // once more here rather than flattened to one status.
        IndexError::NotFound { path, segment } => {
            if path.rsplit('/').next() == Some(segment.as_str()) {
                STATUS_OBJECT_NAME_NOT_FOUND
            } else {
                STATUS_OBJECT_PATH_NOT_FOUND
            }
        }
        IndexError::AlreadyExists { .. } | IndexError::CaseCollision { .. } => {
            STATUS_OBJECT_NAME_COLLISION
        }
        IndexError::NotDirectory { .. } => STATUS_NOT_A_DIRECTORY,
        IndexError::DirectoryNotEmpty { .. } => STATUS_DIRECTORY_NOT_EMPTY,
        IndexError::InvalidState { state, .. } => match state {
            EntryState::DeletePending => STATUS_DELETE_PENDING,
            // any other wrong-state is our own sequencing bug, not the caller's
            EntryState::Active => STATUS_INVALID_PARAMETER,
        },
        IndexError::CannotModifyRoot { .. } => STATUS_ACCESS_DENIED,
        IndexError::CyclicMove { .. } => STATUS_INVALID_PARAMETER,
    }
}

fn validation_status(error: &ValidationError) -> NTSTATUS {
    match error {
        ValidationError::InvalidCharacter { .. }
        | ValidationError::ControlCharacter { .. }
        | ValidationError::TrailingCharacter { .. }
        | ValidationError::ReservedDeviceName { .. }
        | ValidationError::EmptySegment
        | ValidationError::DotSegment { .. }
        | ValidationError::ParentTraversal { .. }
        | ValidationError::SegmentTooLong { .. }
        | ValidationError::PathTooLong { .. }
        | ValidationError::AbsolutePath { .. }
        | ValidationError::EmptyPath => STATUS_OBJECT_NAME_INVALID,
    }
}

fn mapping_status(error: &MappingError) -> NTSTATUS {
    match error {
        MappingError::Validation(error) => validation_status(error),
        MappingError::KeyTooLong { .. }
        | MappingError::EmptyKey
        | MappingError::InvalidServiceKey { .. } => STATUS_OBJECT_NAME_INVALID,
        // these four mean "that key is not yours to touch": a plain key in a
        // managed bucket, a service key presented as a user path, a user path
        // squatting on the service prefix
        MappingError::ReservedServicePath { .. }
        | MappingError::KeyOutsidePrefix { .. }
        | MappingError::NotManagedKey { .. }
        | MappingError::ServiceKey { .. } => STATUS_ACCESS_DENIED,
    }
}

fn storage_status(error: &StorageError) -> NTSTATUS {
    match error {
        StorageError::Cancelled => STATUS_CANCELLED,
        StorageError::NotFound { .. } => STATUS_OBJECT_NAME_NOT_FOUND,
        // the engine normally turns these into `FsError::Conflict` before the
        // adapter sees them; the same status keeps both paths honest
        StorageError::PreconditionFailed | StorageError::ConditionalConflict => {
            STATUS_FILE_LOCK_CONFLICT
        }
        // the bytes arrived and did not match their checksum: a corrupt
        // transfer, not a corrupt file
        StorageError::ChecksumMismatch { .. } => STATUS_CRC_ERROR,
        StorageError::InvalidRequest(_) | StorageError::NoSuchUpload(_) => STATUS_INVALID_PARAMETER,
        // the member is full: windows' own disk-full path, which an application
        // can act on (trim, split, or skip the file)
        StorageError::InsufficientCapacity { .. } => STATUS_DISK_FULL,
        // a member is unreachable: the caller retries against another copy or a
        // different member, so to the application the remote side is momentarily
        // missing rather than the request being wrong
        StorageError::Unavailable { .. } => STATUS_UNEXPECTED_NETWORK_ERROR,
        // `is_retryable` is exactly "the provider said back off": throttling,
        // slow down, service unavailable. the ones that are not are real
        // failures of the round trip.
        StorageError::Provider { .. } => {
            if error.is_retryable() {
                STATUS_INSUFFICIENT_RESOURCES
            } else {
                STATUS_UNEXPECTED_NETWORK_ERROR
            }
        }
    }
}

fn cache_status(error: &CacheError) -> NTSTATUS {
    match error {
        CacheError::Cancelled => STATUS_CANCELLED,
        // offline is not a broken disk: the block was simply never downloaded
        CacheError::OfflineMiss { .. } => STATUS_UNEXPECTED_NETWORK_ERROR,
        CacheError::InvalidConfig(_)
        | CacheError::BlockTooLarge { .. }
        | CacheError::InvalidRequest(_)
        | CacheError::InvalidFetchSize { .. }
        | CacheError::Fetch(_)
        | CacheError::Core(_)
        | CacheError::Internal(_)
        | CacheError::Io(_) => STATUS_IO_DEVICE_ERROR,
    }
}

fn metadata_status(error: &MetadataError) -> NTSTATUS {
    match error {
        MetadataError::Index(error) => index_status(error),
        // the local index is unreadable or was written by a newer build: the
        // volume cannot trust it, so it fails like a device error
        MetadataError::Sqlite(_)
        | MetadataError::Json(_)
        | MetadataError::SchemaTooNew { .. }
        | MetadataError::SchemaTooOld { .. }
        | MetadataError::ModeMismatch { .. }
        | MetadataError::MissingMigration { .. }
        | MetadataError::CorruptRow { .. } => STATUS_IO_DEVICE_ERROR,
        // these are our own invariants, not the caller's doing
        MetadataError::JournalNotFound { .. }
        | MetadataError::InvalidTransition { .. }
        | MetadataError::WrongOpType { .. }
        | MetadataError::StagingNotFound { .. }
        | MetadataError::InvalidStagingPath { .. } => STATUS_INTERNAL_ERROR,
        // a caller asked to set a time the store cannot hold, or to adopt an
        // explicit key in a mode that has no explicit keys
        MetadataError::TimestampOutOfRange { .. } | MetadataError::AdoptRequiresManaged => {
            STATUS_INVALID_PARAMETER
        }
    }
}

fn core_status(error: &CoreError) -> NTSTATUS {
    match error {
        CoreError::EmptyObjectKey
        | CoreError::ObjectKeyContainsNul
        | CoreError::AbsoluteObjectKey(_)
        | CoreError::InvalidObjectKeySegment(_)
        | CoreError::InvalidEtag(_)
        | CoreError::InvalidVersionId(_)
        | CoreError::InvalidUploadId(_)
        | CoreError::InvalidPartNumber(_)
        | CoreError::InvalidByteRange(_)
        | CoreError::MissingEtagForMatch
        | CoreError::InvalidChecksum(_)
        | CoreError::ChecksumShape { .. }
        | CoreError::EmptyCompletedParts
        | CoreError::UnorderedCompletedParts(_) => STATUS_INVALID_PARAMETER,
    }
}

fn io_status(error: &std::io::Error) -> NTSTATUS {
    if error.kind() == std::io::ErrorKind::StorageFull {
        STATUS_DISK_FULL
    } else {
        STATUS_IO_DEVICE_ERROR
    }
}

/// Wrap a status as the error the winfsp traits expect.
#[cfg(feature = "winfsp-host")]
#[must_use]
pub fn fsp(status: NTSTATUS) -> winfsp::FspError {
    winfsp::FspError::NTSTATUS(status.0)
}

/// The status for an engine failure, as a winfsp error.
#[cfg(feature = "winfsp-host")]
#[must_use]
pub fn fsp_from_fs(error: &FsError) -> winfsp::FspError {
    fsp(status_for(error))
}

/// The typed refusal for a callback that is not implemented (yet, or at all).
#[cfg(feature = "winfsp-host")]
#[must_use]
pub fn unsupported(what: &'static str) -> winfsp::FspError {
    tracing::debug!(callback = what, "adapter refused an unsupported call");
    fsp(status_for_adapter(&AdapterError::Unsupported { what }))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use std::path::PathBuf;

    use s3drive_namespace::EntryId;
    use windows::Win32::Foundation::{
        STATUS_ACCESS_DENIED as DENIED, STATUS_OBJECT_NAME_NOT_FOUND as NAME_NOT_FOUND,
    };

    use super::*;

    /// Every arm below is a row of the table in the adapter plan. There is no
    /// wildcard in the mapping, so a new variant anywhere in the error graph
    /// fails the build here rather than falling through to a default status.
    /// Add a row to the plan before you add an arm.
    fn entry() -> EntryId {
        EntryId::root()
    }

    fn io(kind: std::io::ErrorKind) -> std::io::Error {
        std::io::Error::new(kind, "test")
    }

    #[test]
    fn engine_errors_map_to_their_status() {
        assert_eq!(
            status_for(&FsError::Index(IndexError::EntryNotFound { id: entry() })),
            NAME_NOT_FOUND
        );
        assert_eq!(
            status_for(&FsError::Index(IndexError::ParentNotFound { id: entry() })),
            NAME_NOT_FOUND
        );
        assert_eq!(status_for(&FsError::HandleClosed), STATUS_INVALID_HANDLE);
        assert_eq!(
            status_for(&FsError::NotAFile { id: entry() }),
            STATUS_FILE_IS_A_DIRECTORY
        );
        assert_eq!(
            status_for(&FsError::NotADirectory { id: entry() }),
            STATUS_NOT_A_DIRECTORY
        );
        assert_eq!(
            status_for(&FsError::NotWritable { id: entry() }),
            STATUS_ACCESS_DENIED
        );
        assert_eq!(
            status_for(&FsError::WriteOverflow { offset: 1, len: 2 }),
            STATUS_INVALID_PARAMETER
        );
        assert_eq!(
            status_for(&FsError::ConditionalWritesUnavailable {
                operation: "commit"
            }),
            STATUS_MEDIA_WRITE_PROTECTED
        );
        assert_eq!(status_for(&FsError::Cancelled), STATUS_CANCELLED);
        assert_eq!(
            status_for(&FsError::Timeout {
                operation: "put",
                limit: std::time::Duration::from_secs(30),
            }),
            STATUS_IO_TIMEOUT
        );
        assert_eq!(
            status_for(&FsError::Unsupported("reparse".to_owned())),
            STATUS_NOT_SUPPORTED
        );
        assert_eq!(
            status_for(&FsError::InvalidConfig("bad".to_owned())),
            STATUS_NOT_SUPPORTED
        );
    }

    #[test]
    fn conflict_keeps_its_own_status() {
        let conflict = FsError::Conflict {
            entry: entry(),
            base: s3drive_namespace::Revision::none(),
            copies: None,
        };
        assert_eq!(status_for(&conflict), STATUS_FILE_LOCK_CONFLICT);
    }

    #[test]
    fn local_io_failures_split_on_disk_full() {
        assert_eq!(
            status_for(&FsError::Io(io(std::io::ErrorKind::StorageFull))),
            STATUS_DISK_FULL
        );
        assert_eq!(
            status_for(&FsError::Io(io(std::io::ErrorKind::NotFound))),
            STATUS_IO_DEVICE_ERROR
        );
        assert_eq!(
            status_for(&FsError::Staging {
                path: PathBuf::from("staging/1"),
                source: io(std::io::ErrorKind::StorageFull),
            }),
            STATUS_DISK_FULL
        );
        assert_eq!(
            status_for(&FsError::Staging {
                path: PathBuf::from("staging/1"),
                source: io(std::io::ErrorKind::PermissionDenied),
            }),
            STATUS_IO_DEVICE_ERROR
        );
    }

    #[test]
    fn a_damaged_staging_file_is_a_crc_error() {
        assert_eq!(
            status_for(&FsError::StagingCorrupt {
                path: PathBuf::from("staging/1"),
                expected: 64,
                actual: 0,
            }),
            STATUS_CRC_ERROR
        );
    }

    #[test]
    fn a_miss_on_the_last_segment_is_a_file_miss() {
        let last = FsError::Index(IndexError::NotFound {
            path: "docs/readme.md".to_owned(),
            segment: "readme.md".to_owned(),
        });
        assert_eq!(status_for(&last), STATUS_OBJECT_NAME_NOT_FOUND);
        let middle = FsError::Index(IndexError::NotFound {
            path: "docs/readme.md".to_owned(),
            segment: "docs".to_owned(),
        });
        assert_eq!(status_for(&middle), STATUS_OBJECT_PATH_NOT_FOUND);
    }

    #[test]
    fn namespace_collisions_and_shapes() {
        assert_eq!(
            status_for(&FsError::Index(IndexError::AlreadyExists {
                name: "a".to_owned(),
                existing_id: entry(),
            })),
            STATUS_OBJECT_NAME_COLLISION
        );
        assert_eq!(
            status_for(&FsError::Index(IndexError::CaseCollision {
                name: "a".to_owned(),
                existing_name: "A".to_owned(),
                existing_id: entry(),
            })),
            STATUS_OBJECT_NAME_COLLISION
        );
        assert_eq!(
            status_for(&FsError::Index(IndexError::DirectoryNotEmpty {
                id: entry()
            })),
            STATUS_DIRECTORY_NOT_EMPTY
        );
        assert_eq!(
            status_for(&FsError::Index(IndexError::NotDirectory { id: entry() })),
            STATUS_NOT_A_DIRECTORY
        );
        assert_eq!(
            status_for(&FsError::Index(IndexError::CannotModifyRoot {
                id: entry()
            })),
            DENIED
        );
        assert_eq!(
            status_for(&FsError::Index(IndexError::CyclicMove {
                id: entry(),
                new_parent_id: entry(),
            })),
            STATUS_INVALID_PARAMETER
        );
    }

    #[test]
    fn delete_pending_is_not_a_plain_invalid_state() {
        let pending = FsError::Index(IndexError::InvalidState {
            id: entry(),
            state: EntryState::DeletePending,
            expected: "active".to_owned(),
        });
        assert_eq!(status_for(&pending), STATUS_DELETE_PENDING);
        let active = FsError::Index(IndexError::InvalidState {
            id: entry(),
            state: EntryState::Active,
            expected: "delete-pending".to_owned(),
        });
        assert_eq!(status_for(&active), STATUS_INVALID_PARAMETER);
    }

    #[test]
    fn every_validation_shape_is_an_invalid_name() {
        let shapes = [
            ValidationError::EmptySegment,
            ValidationError::DotSegment {
                segment: ".".to_owned(),
            },
            ValidationError::ParentTraversal {
                segment: "..".to_owned(),
            },
            ValidationError::InvalidCharacter {
                segment: "a?".to_owned(),
                character: '?',
            },
            ValidationError::ControlCharacter {
                segment: "a".to_owned(),
                codepoint: 1,
            },
            ValidationError::TrailingCharacter {
                segment: "a.".to_owned(),
                character: '.',
            },
            ValidationError::ReservedDeviceName {
                segment: "CON".to_owned(),
            },
            ValidationError::SegmentTooLong { len: 256, max: 255 },
            ValidationError::PathTooLong {
                len: 32_768,
                max: 32_767,
            },
            ValidationError::AbsolutePath {
                path: "C:/a".to_owned(),
            },
            ValidationError::EmptyPath,
        ];
        for shape in shapes {
            assert_eq!(
                status_for(&FsError::Index(IndexError::Validation(shape.clone()))),
                STATUS_OBJECT_NAME_INVALID,
                "{shape}"
            );
        }
    }

    #[test]
    fn mapping_errors_split_on_who_owns_the_key() {
        let name_shapes = [
            MappingError::KeyTooLong {
                len: 1025,
                max: 1024,
            },
            MappingError::EmptyKey,
            MappingError::InvalidServiceKey {
                key: "x".to_owned(),
                reason: "shape".to_owned(),
            },
        ];
        for shape in name_shapes {
            assert_eq!(
                status_for(&FsError::Index(IndexError::Mapping(shape.clone()))),
                STATUS_OBJECT_NAME_INVALID,
                "{shape}"
            );
        }
        let access_shapes = [
            MappingError::ReservedServicePath {
                path: ".s3drive/x".to_owned(),
                service_prefix: ".s3drive/".to_owned(),
            },
            MappingError::KeyOutsidePrefix {
                key: "other/x".to_owned(),
                prefix: "workspace/".to_owned(),
            },
            MappingError::NotManagedKey {
                key: "plain.txt".to_owned(),
                service_prefix: ".s3drive/".to_owned(),
            },
            MappingError::ServiceKey {
                key: ".s3drive/entry/1".to_owned(),
            },
        ];
        for shape in access_shapes {
            assert_eq!(
                status_for(&FsError::Index(IndexError::Mapping(shape.clone()))),
                STATUS_ACCESS_DENIED,
                "{shape}"
            );
        }
    }

    #[test]
    fn storage_errors_classify_by_retryability() {
        assert_eq!(
            status_for(&FsError::Storage(StorageError::Cancelled)),
            STATUS_CANCELLED
        );
        assert_eq!(
            status_for(&FsError::Storage(StorageError::PreconditionFailed)),
            STATUS_FILE_LOCK_CONFLICT
        );
        assert_eq!(
            status_for(&FsError::Storage(StorageError::ConditionalConflict)),
            STATUS_FILE_LOCK_CONFLICT
        );
        assert_eq!(
            status_for(&FsError::Storage(StorageError::ChecksumMismatch {
                expected: "a".to_owned(),
                actual: "b".to_owned(),
            })),
            STATUS_CRC_ERROR
        );
        assert_eq!(
            status_for(&FsError::Storage(StorageError::InvalidRequest(
                "bad".to_owned()
            ))),
            STATUS_INVALID_PARAMETER
        );
        assert_eq!(
            status_for(&FsError::Storage(StorageError::NoSuchUpload(
                "gone".to_owned()
            ))),
            STATUS_INVALID_PARAMETER
        );
        assert_eq!(
            status_for(&FsError::Storage(StorageError::InsufficientCapacity {
                member: "r2-eu".to_owned(),
                needed: 10,
                free: 4,
            })),
            STATUS_DISK_FULL
        );
        assert_eq!(
            status_for(&FsError::Storage(StorageError::Unavailable {
                member: "b2-us".to_owned(),
                reason: "connect timeout".to_owned(),
            })),
            STATUS_UNEXPECTED_NETWORK_ERROR
        );
        assert_eq!(
            status_for(&FsError::Storage(StorageError::provider(
                Some("SlowDown".to_owned()),
                "slow"
            ))),
            STATUS_INSUFFICIENT_RESOURCES
        );
        assert_eq!(
            status_for(&FsError::Storage(StorageError::provider(
                Some("AccessDenied".to_owned()),
                "denied"
            ))),
            STATUS_UNEXPECTED_NETWORK_ERROR
        );
        assert_eq!(
            status_for(&FsError::Storage(StorageError::provider(None, "mystery"))),
            STATUS_UNEXPECTED_NETWORK_ERROR
        );
    }

    #[test]
    fn cache_and_metadata_failures_are_device_errors() {
        assert_eq!(
            status_for(&FsError::Cache(CacheError::Cancelled)),
            STATUS_CANCELLED
        );
        assert_eq!(
            status_for(&FsError::Cache(CacheError::InvalidRequest("x".to_owned()))),
            STATUS_IO_DEVICE_ERROR
        );
        assert_eq!(
            status_for(&FsError::Metadata(MetadataError::InvalidTransition {
                id: uuid::Uuid::nil(),
                from: s3drive_metadata::JournalState::Pending,
                to: s3drive_metadata::JournalState::Committed,
            })),
            STATUS_INTERNAL_ERROR
        );
        assert_eq!(
            status_for(&FsError::Metadata(MetadataError::SchemaTooNew {
                found: 4,
                supported: 3,
            })),
            STATUS_IO_DEVICE_ERROR
        );
        assert_eq!(
            status_for(&FsError::Metadata(MetadataError::MissingMigration {
                version: 3,
                steps: 2,
                supported: 3,
            })),
            STATUS_IO_DEVICE_ERROR,
            "a build whose migration table is short cannot trust the index either"
        );
        assert_eq!(
            status_for(&FsError::Metadata(MetadataError::TimestampOutOfRange {
                value: std::time::UNIX_EPOCH,
            })),
            STATUS_INVALID_PARAMETER
        );
    }

    #[test]
    fn core_value_errors_are_invalid_parameters() {
        assert_eq!(
            status_for(&FsError::Core(CoreError::EmptyObjectKey)),
            STATUS_INVALID_PARAMETER
        );
        assert_eq!(
            status_for(&FsError::Core(CoreError::InvalidPartNumber(0))),
            STATUS_INVALID_PARAMETER
        );
    }

    #[test]
    fn adapter_decisions_are_typed() {
        assert_eq!(
            status_for_adapter(&AdapterError::Deadline { operation: "read" }),
            STATUS_IO_TIMEOUT
        );
        assert_eq!(
            status_for_adapter(&AdapterError::ShuttingDown),
            STATUS_CANCELLED
        );
        assert_eq!(
            status_for_adapter(&AdapterError::Unsupported { what: "open" }),
            STATUS_NOT_SUPPORTED
        );
    }
}
