//! The multipart lifecycle of one member, plus `list_uploads`.
//!
//! A member's upload ids are its own: they carry its name, so a federation test
//! can prove that resuming a 40 GB upload on a *different* member is not an
//! upload resume at all -- it is `NoSuchUpload` and a restart.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use bytes::Bytes;
use s3drive_core::{Etag, ObjectKey, PartInfo, PartNumber, UploadId};
use s3drive_storage::{
    AbortMultipartRequest, CompleteMultipartOutcome, CompleteMultipartRequest,
    CreateMultipartOutcome, CreateMultipartRequest, ListPartsOutcome, ListPartsRequest,
    ListUploadsOutcome, ListUploadsRequest, ListedUpload, StorageError, UploadPartOutcome,
    UploadPartRequest,
};

use super::super::Fault;
use super::super::faults;
use super::super::timeline::Method;
use super::state::{StoredObject, StoredPart, StoredUpload};
use super::{FakeMember, Ticket, own_checksum, revision_of};

type StoreResult<T> = Result<T, StorageError>;

impl FakeMember {
    pub(super) fn op_create_multipart(
        &self,
        request: CreateMultipartRequest,
    ) -> StoreResult<CreateMultipartOutcome> {
        let (ticket, rejected) = self.begin(Method::CreateMultipart, Some(&request.key), 0);
        let outcome = match rejected {
            Some(error) => Err(error),
            None => self.start_upload(request),
        };
        self.close(&ticket, 0, outcome.as_ref().err());
        outcome
    }

    pub(super) fn op_upload_part(
        &self,
        request: UploadPartRequest,
    ) -> StoreResult<UploadPartOutcome> {
        let offered = request.data.len() as u64;
        let key = request.key.clone();
        let (ticket, rejected) = self.begin(Method::UploadPart, Some(&key), offered);
        let outcome = match rejected {
            Some(error) => Err(error),
            None => self.store_part(&ticket, request),
        };
        self.close(&ticket, 0, outcome.as_ref().err());
        outcome
    }

    pub(super) fn op_complete_multipart(
        &self,
        request: CompleteMultipartRequest,
    ) -> StoreResult<CompleteMultipartOutcome> {
        let key = request.key.clone();
        let (ticket, rejected) = self.begin(Method::CompleteMultipart, Some(&key), 0);
        let outcome = match rejected {
            Some(error) => Err(error),
            None => self.assemble(&ticket, request),
        };
        self.close(&ticket, 0, outcome.as_ref().err());
        outcome
    }

    pub(super) fn op_abort_multipart(&self, request: AbortMultipartRequest) -> StoreResult<()> {
        let key = request.key.clone();
        let (ticket, rejected) = self.begin(Method::AbortMultipart, Some(&key), 0);
        let outcome = match rejected {
            Some(error) => Err(error),
            None => self.discard_upload(request),
        };
        self.close(&ticket, 0, outcome.as_ref().err());
        outcome
    }

    pub(super) fn op_list_parts(&self, request: ListPartsRequest) -> StoreResult<ListPartsOutcome> {
        let key = request.key.clone();
        let (ticket, rejected) = self.begin(Method::ListParts, Some(&key), 0);
        let outcome = match rejected {
            Some(error) => Err(error),
            None => self.parts_page(request),
        };
        self.close(&ticket, 0, outcome.as_ref().err());
        outcome
    }

    pub(super) fn op_list_uploads(
        &self,
        request: ListUploadsRequest,
    ) -> StoreResult<ListUploadsOutcome> {
        let (ticket, rejected) = self.begin(Method::ListUploads, None, 0);
        let outcome = match rejected {
            Some(error) => Err(error),
            None => self.uploads_page(request),
        };
        self.close(&ticket, 0, outcome.as_ref().err());
        outcome
    }

    fn start_upload(&self, request: CreateMultipartRequest) -> StoreResult<CreateMultipartOutcome> {
        if !self.profile.multipart_supported() {
            return Err(faults::not_implemented(self.id(), "create_multipart"));
        }
        let mut state = self.state.lock().unwrap();
        let n = state.next_upload;
        state.next_upload += 1;
        // a member-scoped id: another member would not recognise it
        let upload_id = UploadId::new(format!("{}-u{n}", super::sanitize(self.id()))).unwrap();
        state.uploads.insert(
            upload_id.as_str().to_owned(),
            StoredUpload {
                key: request.key.as_str().to_owned(),
                parts: std::collections::BTreeMap::new(),
            },
        );
        Ok(CreateMultipartOutcome { upload_id })
    }

    fn store_part(
        &self,
        _ticket: &Ticket,
        request: UploadPartRequest,
    ) -> StoreResult<UploadPartOutcome> {
        let limit = self.limits().max_parts;
        if request.part_number.get() > limit {
            return Err(faults::too_many_parts(
                self.id(),
                limit,
                request.part_number.get(),
            ));
        }
        let mut state = self.state.lock().unwrap();
        if !state.uploads.contains_key(request.upload_id.as_str()) {
            return Err(StorageError::NoSuchUpload(
                request.upload_id.as_str().to_owned(),
            ));
        }
        // a part's checksum describes the part's body, and is checked like a put's
        let checksum = self.landed_checksum(request.checksum.as_ref(), &request.data)?;
        let etag = state.next_etag(self.id());
        let upload = state.uploads.get_mut(request.upload_id.as_str()).unwrap();
        upload.parts.insert(
            request.part_number.get(),
            StoredPart {
                data: request.data,
                etag: etag.clone(),
                checksum: checksum.clone(),
            },
        );
        Ok(UploadPartOutcome {
            etag: Etag::new(etag).unwrap(),
            checksum,
        })
    }

    fn assemble(
        &self,
        ticket: &Ticket,
        request: CompleteMultipartRequest,
    ) -> StoreResult<CompleteMultipartOutcome> {
        let live = self.live();
        if live.complete_conflicts || ticket.fault == Some(Fault::CompleteConflicts) {
            return Err(StorageError::ConditionalConflict);
        }
        if ticket.fault == Some(Fault::CompletePreconditionFails) {
            return Err(StorageError::PreconditionFailed);
        }
        request.validate()?;
        let mut state = self.state.lock().unwrap();
        if self.honours_conditional_complete()
            && !state.condition_ok(request.key.as_str(), &request.condition)
        {
            return Err(StorageError::PreconditionFailed);
        }
        let assembled = {
            let Some(upload) = state.uploads.get(request.upload_id.as_str()) else {
                return Err(StorageError::NoSuchUpload(
                    request.upload_id.as_str().to_owned(),
                ));
            };
            let mut data = Vec::new();
            for part in &request.parts {
                let Some(stored) = upload.parts.get(&part.part_number.get()) else {
                    return Err(StorageError::InvalidRequest(format!(
                        "part {} was never uploaded",
                        part.part_number
                    )));
                };
                data.extend_from_slice(&stored.data);
            }
            data
        };
        let size = assembled.len() as u64;
        self.check_object_ceiling(size)?;
        self.check_capacity(&request.key, size, &state)?;
        let etag = state.next_etag(self.id());
        let modified_ms = self.clock.now_ms();
        state.uploads.remove(request.upload_id.as_str());
        // the assembled object's own digest, which this member answers on a read. A
        // checksum supplied on the complete is *not* compared: what a caller means by
        // one there is a composite of the part digests, and modelling that belongs to
        // the store under test, not to the member it talks to (see `FaultStore`)
        let checksum = own_checksum(&assembled).ok();
        state.objects.insert(
            request.key.as_str().to_owned(),
            StoredObject {
                data: Bytes::from(assembled),
                etag: etag.clone(),
                modified_ms,
                checksum: checksum.clone(),
            },
        );
        Ok(CompleteMultipartOutcome {
            revision: revision_of(&etag),
            size: Some(size),
            checksum,
        })
    }

    fn discard_upload(&self, request: AbortMultipartRequest) -> StoreResult<()> {
        let mut state = self.state.lock().unwrap();
        if state.uploads.remove(request.upload_id.as_str()).is_none() {
            return Err(StorageError::NoSuchUpload(
                request.upload_id.as_str().to_owned(),
            ));
        }
        Ok(())
    }

    fn parts_page(&self, request: ListPartsRequest) -> StoreResult<ListPartsOutcome> {
        request.validate()?;
        let state = self.state.lock().unwrap();
        let Some(upload) = state.uploads.get(request.upload_id.as_str()) else {
            return Err(StorageError::NoSuchUpload(
                request.upload_id.as_str().to_owned(),
            ));
        };
        let mut parts: Vec<PartInfo> = upload
            .parts
            .iter()
            .filter(|(number, _)| {
                request
                    .part_number_marker
                    .is_none_or(|marker| **number > marker.get())
            })
            .map(|(number, part)| PartInfo {
                part_number: PartNumber::new(*number).unwrap(),
                etag: Etag::new(part.etag.clone()).ok(),
                size: part.data.len() as u64,
                checksum: part.checksum.clone(),
            })
            .collect();
        let cap = request.max_parts.min(self.limits().max_parts) as usize;
        let is_truncated = parts.len() > cap;
        let next = if is_truncated {
            parts.get(cap - 1).map(|part| part.part_number)
        } else {
            None
        };
        parts.truncate(cap);
        Ok(ListPartsOutcome {
            parts,
            is_truncated,
            next_part_number_marker: next,
        })
    }

    fn uploads_page(&self, request: ListUploadsRequest) -> StoreResult<ListUploadsOutcome> {
        request.validate()?;
        let state = self.state.lock().unwrap();
        let mut uploads: Vec<ListedUpload> = state
            .uploads
            .iter()
            .filter(|(_, upload)| {
                request
                    .prefix
                    .as_deref()
                    .is_none_or(|prefix| upload.key.starts_with(prefix))
            })
            .map(|(id, upload)| ListedUpload {
                key: ObjectKey::new(upload.key.clone()).unwrap(),
                upload_id: UploadId::new(id.clone()).unwrap(),
                // undated on purpose: an upload this member cannot date is one
                // no sweep is allowed to abort
                initiated: None,
            })
            .collect();
        let cap = request.max_uploads as usize;
        let is_truncated = uploads.len() > cap;
        let next = if is_truncated {
            uploads.get(cap - 1).map(|upload| {
                (
                    upload.key.as_str().to_owned(),
                    upload.upload_id.as_str().to_owned(),
                )
            })
        } else {
            None
        };
        uploads.truncate(cap);
        Ok(ListUploadsOutcome {
            uploads,
            common_prefixes: Vec::new(),
            is_truncated,
            next_key_marker: next.as_ref().map(|(key, _)| key.clone()),
            next_upload_id_marker: next.map(|(_, id)| id),
        })
    }
}
