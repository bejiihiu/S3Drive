//! Request/outcome types for the multipart lifecycle.
//!
//! Note there is deliberately no condition on create: providers evaluate
//! conditional writes on complete, and a condition sent only at create time
//! provides no create-only semantics. The condition lives on
//! [`CompleteMultipartRequest`].

use bytes::Bytes;
use s3drive_core::{
    Checksum, ChecksumAlgorithm, CompletedPart, ObjectKey, PartInfo, PartNumber, UploadId,
    WriteCondition, validate_completed_parts,
};

use crate::error::StorageError;

/// Create a multipart upload for `key`.
#[derive(Debug, Clone)]
pub struct CreateMultipartRequest {
    pub key: ObjectKey,
    /// Algorithm the provider should use for the composite checksum.
    pub checksum_algorithm: Option<ChecksumAlgorithm>,
}

impl CreateMultipartRequest {
    pub fn new(key: ObjectKey) -> Self {
        Self {
            key,
            checksum_algorithm: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct CreateMultipartOutcome {
    pub upload_id: UploadId,
}

/// Upload one part. `data` is one part buffer, charged against the caller's
/// byte budget before this is called -- part sizes are bounded by config.
#[derive(Debug, Clone)]
pub struct UploadPartRequest {
    pub key: ObjectKey,
    pub upload_id: UploadId,
    pub part_number: PartNumber,
    pub data: Bytes,
    /// Checksum sent with the part; the provider verifies it (`BadDigest`
    /// on mismatch surfaces as a provider error).
    pub checksum: Option<Checksum>,
}

impl UploadPartRequest {
    pub fn new(key: ObjectKey, upload_id: UploadId, part_number: PartNumber, data: Bytes) -> Self {
        Self {
            key,
            upload_id,
            part_number,
            data,
            checksum: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct UploadPartOutcome {
    pub etag: s3drive_core::Etag,
    pub checksum: Option<Checksum>,
}

/// Complete a multipart upload. The write condition is evaluated here, so a
/// create-only multipart file is `condition: CreateNew` on this call.
#[derive(Debug, Clone)]
pub struct CompleteMultipartRequest {
    pub key: ObjectKey,
    pub upload_id: UploadId,
    pub parts: Vec<CompletedPart>,
    pub condition: WriteCondition,
    pub checksum: Option<Checksum>,
}

impl CompleteMultipartRequest {
    pub fn new(key: ObjectKey, upload_id: UploadId, parts: Vec<CompletedPart>) -> Self {
        Self {
            key,
            upload_id,
            parts,
            condition: WriteCondition::Unconditional,
            checksum: None,
        }
    }

    pub fn validate(&self) -> Result<(), StorageError> {
        validate_completed_parts(&self.parts)
            .map_err(|e| StorageError::InvalidRequest(e.to_string()))
    }
}

#[derive(Debug, Clone)]
pub struct CompleteMultipartOutcome {
    pub revision: s3drive_core::Revision,
    /// Total object size when the provider reports it.
    pub size: Option<u64>,
    pub checksum: Option<Checksum>,
}

/// Abort an in-progress multipart upload.
#[derive(Debug, Clone)]
pub struct AbortMultipartRequest {
    pub key: ObjectKey,
    pub upload_id: UploadId,
}

/// Maximum parts returned by one list-parts page (provider limit).
pub const MAX_LIST_PARTS: u32 = 1_000;

#[derive(Debug, Clone)]
pub struct ListPartsRequest {
    pub key: ObjectKey,
    pub upload_id: UploadId,
    pub max_parts: u32,
    pub part_number_marker: Option<PartNumber>,
}

impl ListPartsRequest {
    pub fn new(key: ObjectKey, upload_id: UploadId) -> Self {
        Self {
            key,
            upload_id,
            max_parts: MAX_LIST_PARTS,
            part_number_marker: None,
        }
    }

    pub fn validate(&self) -> Result<(), StorageError> {
        if self.max_parts == 0 || self.max_parts > MAX_LIST_PARTS {
            return Err(StorageError::InvalidRequest(format!(
                "max_parts {} is outside 1..={MAX_LIST_PARTS}",
                self.max_parts
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct ListPartsOutcome {
    pub parts: Vec<PartInfo>,
    pub is_truncated: bool,
    pub next_part_number_marker: Option<PartNumber>,
}

/// Maximum multipart uploads returned by one list-uploads page (provider limit).
pub const MAX_LIST_UPLOADS: u32 = 1_000;

/// List the in-progress multipart uploads in the bucket, one page at a time.
///
/// This request type was added after the trait first froze: the lifecycle
/// (create -> parts -> complete/abort) needs a way to rediscover uploads
/// abandoned by a crashed writer, which `list_parts` cannot do (it needs an
/// upload id already). It is the minimal addition that makes the lifecycle
/// operable; see the default `list_uploads` impl on the trait for why
/// existing implementors keep working.
#[derive(Debug, Clone)]
pub struct ListUploadsRequest {
    pub prefix: Option<String>,
    pub delimiter: Option<String>,
    pub max_uploads: u32,
    pub key_marker: Option<String>,
    pub upload_id_marker: Option<String>,
}

impl Default for ListUploadsRequest {
    fn default() -> Self {
        Self {
            prefix: None,
            delimiter: None,
            max_uploads: MAX_LIST_UPLOADS,
            key_marker: None,
            upload_id_marker: None,
        }
    }
}

impl ListUploadsRequest {
    /// Whole-bucket listing, first page.
    pub fn new() -> Self {
        Self::default()
    }

    pub fn validate(&self) -> Result<(), StorageError> {
        if self.max_uploads == 0 || self.max_uploads > MAX_LIST_UPLOADS {
            return Err(StorageError::InvalidRequest(format!(
                "max_uploads {} is outside 1..={MAX_LIST_UPLOADS}",
                self.max_uploads
            )));
        }
        Ok(())
    }
}

/// One in-progress upload as reported by a list-uploads page.
/// `initiated` is the provider's own timestamp rendering (RFC 3339 when the
/// provider gives one); callers that need upload age compare it against
/// their own clock policy, the core types intentionally have no clock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedUpload {
    pub key: ObjectKey,
    pub upload_id: UploadId,
    pub initiated: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ListUploadsOutcome {
    pub uploads: Vec<ListedUpload>,
    pub common_prefixes: Vec<String>,
    pub is_truncated: bool,
    pub next_key_marker: Option<String>,
    pub next_upload_id_marker: Option<String>,
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use s3drive_core::{Etag, ObjectKey};

    fn key() -> ObjectKey {
        ObjectKey::new("big.bin").unwrap()
    }

    fn upload() -> UploadId {
        UploadId::new("upload-1").unwrap()
    }

    fn completed(n: u32) -> CompletedPart {
        CompletedPart::new(
            PartNumber::new(n).unwrap(),
            Etag::new(format!("\"e{n}\"")).unwrap(),
        )
    }

    #[test]
    fn complete_request_validates_part_order() {
        let ok = CompleteMultipartRequest::new(key(), upload(), vec![completed(1), completed(2)]);
        assert!(ok.validate().is_ok());
        let empty = CompleteMultipartRequest::new(key(), upload(), vec![]);
        assert!(matches!(
            empty.validate(),
            Err(StorageError::InvalidRequest(_))
        ));
        let unordered =
            CompleteMultipartRequest::new(key(), upload(), vec![completed(2), completed(1)]);
        assert!(unordered.validate().is_err());
    }

    #[test]
    fn list_parts_request_validates_page_size() {
        assert!(ListPartsRequest::new(key(), upload()).validate().is_ok());
        let mut bad = ListPartsRequest::new(key(), upload());
        bad.max_parts = 0;
        assert!(bad.validate().is_err());
        bad.max_parts = MAX_LIST_PARTS + 1;
        assert!(bad.validate().is_err());
    }

    #[test]
    fn list_uploads_request_validates_page_size() {
        assert!(ListUploadsRequest::default().validate().is_ok());
        let zero = ListUploadsRequest {
            max_uploads: 0,
            ..ListUploadsRequest::default()
        };
        assert!(zero.validate().is_err());
        let over = ListUploadsRequest {
            max_uploads: MAX_LIST_UPLOADS + 1,
            ..ListUploadsRequest::default()
        };
        assert!(over.validate().is_err());
    }

    #[test]
    fn create_request_carries_no_condition_by_design() {
        let create = CreateMultipartRequest::new(key());
        assert!(create.checksum_algorithm.is_none());
        let part = UploadPartRequest::new(
            key(),
            upload(),
            PartNumber::new(1).unwrap(),
            Bytes::from_static(b"data"),
        );
        assert!(part.checksum.is_none() && part.data.len() == 4);
    }
}
