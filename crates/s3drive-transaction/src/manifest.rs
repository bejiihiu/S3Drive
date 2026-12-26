//! Manifest generations on the control member: immutable CBOR, created
//! `CreateNew`, verified by SHA-256 on every read.

use bytes::Bytes;
use s3drive_core::WriteCondition;
use s3drive_manifest::{FileRef, Manifest};
use tokio_util::sync::CancellationToken;

use crate::control::{ChunkControlPlane, ensure, is_condition_failure};
use crate::errors::{ControlError, Result, preview};
use crate::validate::{is_lower_hex64, sha256_hex};

impl ChunkControlPlane {
    /// Store one immutable manifest generation and return its SHA-256 hex.
    ///
    /// The bytes are decoded and validated first (canonical CBOR, the key's
    /// file ref and generation), so what lands in the bucket is always a
    /// manifest this build can read back. The write is `CreateNew`: if the
    /// key already holds the same bytes the write is an idempotent adopt (a
    /// retry whose answer was lost), and different bytes there are
    /// [`ControlError::ManifestCollision`].
    ///
    /// # Errors
    ///
    /// [`ControlError::TooLarge`] over the manifest cap, the manifest's own
    /// validation errors ([`ControlError::Manifest`]), [`ControlError::Corrupt`]
    /// when the manifest names another file/generation than the key,
    /// [`ControlError::ManifestCollision`] for different bytes at the key,
    /// [`ControlError::Cancelled`], and storage failures.
    pub async fn put_manifest(
        &self,
        bytes: &[u8],
        file_ref: &FileRef,
        generation: u64,
        cancel: CancellationToken,
    ) -> Result<String> {
        ensure(&cancel)?;
        let key = self.manifest_key(file_ref, generation);
        if bytes.len() > self.max_manifest_bytes {
            return Err(ControlError::TooLarge {
                what: "manifest",
                bytes: bytes.len(),
                limit: self.max_manifest_bytes,
            });
        }
        let manifest = Manifest::decode(bytes, self.max_manifest_bytes)?;
        if manifest.file_ref != *file_ref || manifest.generation != generation {
            return Err(ControlError::Corrupt {
                what: format!("manifest {key}"),
                reason: format!(
                    "the manifest names file {} generation {}, not {} generation {generation}",
                    manifest.file_ref, manifest.generation, file_ref
                ),
            });
        }
        let sha = sha256_hex(bytes);
        match self
            .put_conditional(
                &key,
                Bytes::copy_from_slice(bytes),
                WriteCondition::CreateNew,
                &cancel,
            )
            .await
        {
            Ok(_) => Ok(sha),
            Err(error) if is_condition_failure(&error) => {
                match self
                    .read_capped(&key, "manifest", self.max_manifest_bytes, &cancel)
                    .await?
                {
                    Some((existing, _)) if sha256_hex(&existing) == sha => Ok(sha),
                    Some(_) => Err(ControlError::ManifestCollision { key }),
                    None => Err(ControlError::PreconditionFailed {
                        key,
                        reason: "the manifest key vanished after the create-new write was refused"
                            .to_owned(),
                    }),
                }
            }
            Err(error) => Err(error),
        }
    }

    /// Fetch one manifest generation, verify its SHA-256 and decode it.
    ///
    /// # Errors
    ///
    /// [`ControlError::NotFound`] when the key is absent, [`ControlError::TooLarge`]
    /// over the manifest cap, [`ControlError::Corrupt`] when the bytes do not
    /// hash to `expected_sha` or name another file/generation,
    /// [`ControlError::Manifest`] for a decode refusal, [`ControlError::Cancelled`],
    /// and storage failures.
    pub async fn get_manifest(
        &self,
        file_ref: &FileRef,
        generation: u64,
        expected_sha: &str,
        cancel: CancellationToken,
    ) -> Result<Manifest> {
        let result = self
            .read_manifest(file_ref, generation, expected_sha, cancel)
            .await;
        match &result {
            Ok(_) => crate::observe::manifest_fetched(),
            Err(ControlError::Cancelled) => {}
            Err(_) => crate::observe::manifest_failed(),
        }
        result
    }

    async fn read_manifest(
        &self,
        file_ref: &FileRef,
        generation: u64,
        expected_sha: &str,
        cancel: CancellationToken,
    ) -> Result<Manifest> {
        ensure(&cancel)?;
        let key = self.manifest_key(file_ref, generation);
        let Some((bytes, _)) = self
            .read_capped(&key, "manifest", self.max_manifest_bytes, &cancel)
            .await?
        else {
            return Err(ControlError::NotFound { key });
        };
        if !is_lower_hex64(expected_sha) {
            return Err(ControlError::Corrupt {
                what: format!("manifest {key}"),
                reason: format!(
                    "expected sha256 is not 64 lowercase hex: {:?}",
                    preview(expected_sha)
                ),
            });
        }
        let actual = sha256_hex(&bytes);
        if actual != expected_sha {
            return Err(ControlError::Corrupt {
                what: format!("manifest {key}"),
                reason: format!("sha256 is {actual}, expected {expected_sha}"),
            });
        }
        let manifest = Manifest::decode(&bytes, self.max_manifest_bytes)?;
        if manifest.file_ref != *file_ref || manifest.generation != generation {
            return Err(ControlError::Corrupt {
                what: format!("manifest {key}"),
                reason: format!(
                    "the manifest names file {} generation {}, not {} generation {generation}",
                    manifest.file_ref, manifest.generation, file_ref
                ),
            });
        }
        Ok(manifest)
    }
}
