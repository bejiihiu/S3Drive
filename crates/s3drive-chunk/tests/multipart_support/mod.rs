//! Helpers shared by the multipart integration tests.

#![allow(clippy::unwrap_used, clippy::expect_used, dead_code)]

use bytes::Bytes;
use s3drive_core::{
    Checksum, ChecksumAlgorithm, CompletedPart, Etag, PartNumber, UploadId, WriteCondition,
};
use s3drive_storage::{
    AbortMultipartRequest, CompleteMultipartOutcome, CompleteMultipartRequest,
    CreateMultipartRequest, ObjectStore, UploadPartOutcome, UploadPartRequest,
};
use sha2::{Digest as _, Sha256};
use tokio_util::sync::CancellationToken;

use super::store_support::{StoreFixture, storage_key};

pub fn sha256_checksum(data: &[u8]) -> Checksum {
    let digest: [u8; 32] = Sha256::digest(data).into();
    Checksum::from_digest(ChecksumAlgorithm::Sha256, &digest).unwrap()
}

/// The composite checksum the fs commit computes: SHA-256 over the raw
/// digests of the parts, base64.
pub fn composite_checksum(parts: &[&[u8]]) -> Checksum {
    let mut hasher = Sha256::new();
    for part in parts {
        let digest: [u8; 32] = Sha256::digest(part).into();
        hasher.update(digest);
    }
    let value = s3drive_utils::base64_encode(&hasher.finalize());
    Checksum::new(ChecksumAlgorithm::Sha256, value).unwrap()
}

pub async fn create_upload(fixture: &StoreFixture, key: &str) -> UploadId {
    create_with_algorithm(fixture, key, Some(ChecksumAlgorithm::Sha256))
        .await
        .unwrap()
        .upload_id
}

pub async fn create_with_algorithm(
    fixture: &StoreFixture,
    key: &str,
    algorithm: Option<ChecksumAlgorithm>,
) -> Result<s3drive_storage::CreateMultipartOutcome, s3drive_storage::StorageError> {
    let mut request = CreateMultipartRequest::new(storage_key(key));
    request.checksum_algorithm = algorithm;
    fixture
        .store
        .create_multipart(request, CancellationToken::new())
        .await
}

pub async fn upload_part_raw(
    fixture: &StoreFixture,
    key: &str,
    upload_id: &UploadId,
    number: u32,
    data: impl Into<Bytes>,
    with_checksum: bool,
) -> Result<UploadPartOutcome, s3drive_storage::StorageError> {
    let data: Bytes = data.into();
    let mut request = UploadPartRequest::new(
        storage_key(key),
        upload_id.clone(),
        PartNumber::new(number).unwrap(),
        data.clone(),
    );
    if with_checksum {
        request.checksum = Some(sha256_checksum(&data));
    }
    fixture
        .store
        .upload_part(request, CancellationToken::new())
        .await
}

pub async fn upload_part(
    fixture: &StoreFixture,
    key: &str,
    upload_id: &UploadId,
    number: u32,
    data: impl Into<Bytes>,
) -> UploadPartOutcome {
    upload_part_raw(fixture, key, upload_id, number, data, true)
        .await
        .unwrap()
}

pub fn completed(parts: &[(u32, &str)]) -> Vec<CompletedPart> {
    parts
        .iter()
        .map(|(number, etag)| {
            CompletedPart::new(PartNumber::new(*number).unwrap(), Etag::new(*etag).unwrap())
        })
        .collect()
}

pub async fn complete_raw(
    fixture: &StoreFixture,
    key: &str,
    upload_id: &UploadId,
    parts: Vec<CompletedPart>,
    condition: WriteCondition,
    checksum: Option<Checksum>,
) -> Result<CompleteMultipartOutcome, s3drive_storage::StorageError> {
    let mut request = CompleteMultipartRequest::new(storage_key(key), upload_id.clone(), parts);
    request.condition = condition;
    request.checksum = checksum;
    fixture
        .store
        .complete_multipart(request, CancellationToken::new())
        .await
}

pub async fn complete_etags(
    fixture: &StoreFixture,
    key: &str,
    upload_id: &UploadId,
    etags: &[(u32, String)],
    condition: WriteCondition,
    checksum: Option<Checksum>,
) -> Result<CompleteMultipartOutcome, s3drive_storage::StorageError> {
    let refs: Vec<(u32, &str)> = etags
        .iter()
        .map(|(number, etag)| (*number, etag.as_str()))
        .collect();
    complete_raw(
        fixture,
        key,
        upload_id,
        completed(&refs),
        condition,
        checksum,
    )
    .await
}

pub async fn abort(
    fixture: &StoreFixture,
    key: &str,
    upload_id: &UploadId,
) -> Result<(), s3drive_storage::StorageError> {
    fixture
        .store
        .abort_multipart(
            AbortMultipartRequest {
                key: storage_key(key),
                upload_id: upload_id.clone(),
            },
            CancellationToken::new(),
        )
        .await
}

pub fn upload_id_from(raw: &str) -> UploadId {
    UploadId::new(raw.to_owned()).unwrap()
}
