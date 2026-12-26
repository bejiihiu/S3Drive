//! The `ObjectStore` surface of one member: the single-object operations plus
//! the thin wrappers that hand the multipart lifecycle to [`super::multipart`].

#![allow(clippy::unwrap_used, clippy::expect_used)]

use bytes::Bytes;
use s3drive_core::ObjectKey;
use s3drive_storage::{
    BoxFuture, Capabilities, CompleteMultipartOutcome, CompleteMultipartRequest,
    ConditionalWriteSupport, CopyOutcome, CopyRequest, CreateMultipartOutcome,
    CreateMultipartRequest, DeleteRequest, GetRangeOutcome, GetRangeRequest, HeadRequest,
    ListPageOutcome, ListRequest, ObjectStore, PutOutcome, PutRequest, StorageError,
};
use tokio_util::sync::CancellationToken;

use super::super::Fault;
use super::super::faults::{self, LiveFaults};
use super::super::timeline::Method;
use super::state::{Ghost, StoredObject};
use super::{FakeMember, Ticket, metadata_of, not_found, revision_of};

type StoreResult<T> = Result<T, StorageError>;

impl ObjectStore for FakeMember {
    fn capabilities(&self) -> &Capabilities {
        &self.caps
    }

    fn conditional_delete(&self) -> ConditionalWriteSupport {
        if self.profile.honours_conditional_delete() {
            ConditionalWriteSupport::Confirmed
        } else {
            ConditionalWriteSupport::Unavailable
        }
    }

    fn get_range<'a>(
        &'a self,
        request: GetRangeRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<GetRangeOutcome>> {
        Box::pin(async move {
            let key = request.key.clone();
            let (ticket, rejected) = self.begin(Method::GetRange, Some(&key), 0);
            let outcome = match rejected {
                Some(error) => Err(error),
                None => self.read_range(&ticket, request),
            };
            let out = outcome.as_ref().map_or(0, |o| o.data.len() as u64);
            self.close(&ticket, out, outcome.as_ref().err());
            outcome
        })
    }

    fn put<'a>(
        &'a self,
        request: PutRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<PutOutcome>> {
        Box::pin(async move {
            let offered = request.data.len() as u64;
            let key = request.key.clone();
            let (ticket, rejected) = self.begin(Method::Put, Some(&key), offered);
            let outcome = match rejected {
                Some(error) => Err(error),
                None => self.write_put(&ticket, request),
            };
            self.close(&ticket, 0, outcome.as_ref().err());
            outcome
        })
    }

    fn head<'a>(
        &'a self,
        request: HeadRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<s3drive_core::ObjectMetadata>> {
        Box::pin(async move {
            let key = request.key.clone();
            let (ticket, rejected) = self.begin(Method::Head, Some(&key), 0);
            let outcome = match rejected {
                Some(error) => Err(error),
                None => self.read_head(&ticket, request),
            };
            self.close(&ticket, 0, outcome.as_ref().err());
            outcome
        })
    }

    fn list_page<'a>(
        &'a self,
        request: ListRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<ListPageOutcome>> {
        Box::pin(async move {
            let (ticket, rejected) = self.begin(Method::ListPage, None, 0);
            let outcome = match rejected {
                Some(error) => Err(error),
                None => self.read_page(&ticket, request),
            };
            self.close(&ticket, 0, outcome.as_ref().err());
            outcome
        })
    }

    fn delete<'a>(
        &'a self,
        request: DeleteRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async move {
            let key = request.key.clone();
            let (ticket, rejected) = self.begin(Method::Delete, Some(&key), 0);
            let outcome = match rejected {
                Some(error) => Err(error),
                None => self.remove(&ticket, request),
            };
            self.close(&ticket, 0, outcome.as_ref().err());
            outcome
        })
    }

    fn copy<'a>(
        &'a self,
        request: CopyRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<CopyOutcome>> {
        Box::pin(async move {
            let destination = request.destination.clone();
            let (ticket, rejected) = self.begin(Method::Copy, Some(&destination), 0);
            let outcome = match rejected {
                Some(error) => Err(error),
                None => self.server_copy(&ticket, request),
            };
            self.close(&ticket, 0, outcome.as_ref().err());
            outcome
        })
    }

    fn create_multipart<'a>(
        &'a self,
        request: CreateMultipartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<CreateMultipartOutcome>> {
        Box::pin(async move { self.op_create_multipart(request) })
    }

    fn upload_part<'a>(
        &'a self,
        request: s3drive_storage::UploadPartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<s3drive_storage::UploadPartOutcome>> {
        Box::pin(async move { self.op_upload_part(request) })
    }

    fn complete_multipart<'a>(
        &'a self,
        request: CompleteMultipartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<CompleteMultipartOutcome>> {
        Box::pin(async move { self.op_complete_multipart(request) })
    }

    fn abort_multipart<'a>(
        &'a self,
        request: s3drive_storage::AbortMultipartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async move { self.op_abort_multipart(request) })
    }

    fn list_parts<'a>(
        &'a self,
        request: s3drive_storage::ListPartsRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<s3drive_storage::ListPartsOutcome>> {
        Box::pin(async move { self.op_list_parts(request) })
    }

    fn list_uploads<'a>(
        &'a self,
        request: s3drive_storage::ListUploadsRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<s3drive_storage::ListUploadsOutcome>> {
        Box::pin(async move { self.op_list_uploads(request) })
    }
}

impl FakeMember {
    fn read_range(
        &self,
        ticket: &Ticket,
        request: GetRangeRequest,
    ) -> StoreResult<GetRangeOutcome> {
        if matches!(ticket.fault, Some(Fault::Vanish)) {
            self.state
                .lock()
                .unwrap()
                .objects
                .remove(request.key.as_str());
            return Err(not_found(&request.key));
        }
        let live = self.live();
        let state = self.state.lock().unwrap();
        let Some(object) = state.objects.get(request.key.as_str()) else {
            return Err(not_found(&request.key));
        };
        if let Some(if_match) = &request.condition.if_match
            && object.etag != if_match.as_str()
        {
            return Err(StorageError::PreconditionFailed);
        }
        let len = object.data.len() as u64;
        let start = request.range.start().min(len);
        let end = request
            .range
            .end_inclusive()
            .map_or(len.saturating_sub(1), |end| end.min(len.saturating_sub(1)));
        let mut data = if start >= len || end < start {
            Bytes::new()
        } else {
            object.data.slice(start as usize..=end as usize)
        };
        if !data.is_empty() && (live.short_reads || ticket.fault == Some(Fault::ShortRange)) {
            // the status line promised the range, the body stopped one byte
            // short
            data = data.slice(..data.len() - 1);
        }
        if !data.is_empty() && (live.corrupt_reads || ticket.fault == Some(Fault::CorruptRange)) {
            data = corrupt(data);
        }
        Ok(GetRangeOutcome {
            data,
            revision: revision_of(&object.etag),
            total_size: Some(len),
            // a member answers the digest it holds, the way a provider answers
            // `x-amz-checksum-sha256` on a GET: the verification path needs it
            checksum: object.checksum.clone(),
        })
    }

    fn write_put(&self, ticket: &Ticket, request: PutRequest) -> StoreResult<PutOutcome> {
        let size = request.data.len() as u64;
        self.check_object_ceiling(size)?;
        // before anything is stored: a checksum that does not describe this body is
        // the provider's `BadDigest`, and a real endpoint stores nothing
        let checksum = self.landed_checksum(request.checksum.as_ref(), &request.data)?;
        let live = self.live();
        let mut state = self.state.lock().unwrap();
        if self.honours_conditional_writes()
            && !state.condition_ok(request.key.as_str(), &request.condition)
        {
            return Err(StorageError::PreconditionFailed);
        }
        self.check_capacity(&request.key, size, &state)?;
        let etag = state.next_etag(self.id());
        let modified_ms = self.clock.now_ms();
        state.objects.insert(
            request.key.as_str().to_owned(),
            StoredObject {
                data: request.data,
                etag: etag.clone(),
                modified_ms,
                checksum: checksum.clone(),
            },
        );
        if live.lose_put_response || ticket.fault == Some(Fault::PutLandsThenLosesResponse) {
            return Err(faults::lost_response(self.id(), "put"));
        }
        Ok(PutOutcome {
            key: request.key,
            revision: revision_of(&etag),
            size,
            checksum,
        })
    }

    fn read_head(
        &self,
        ticket: &Ticket,
        request: HeadRequest,
    ) -> StoreResult<s3drive_core::ObjectMetadata> {
        if matches!(ticket.fault, Some(Fault::Vanish)) {
            self.state
                .lock()
                .unwrap()
                .objects
                .remove(request.key.as_str());
            return Err(not_found(&request.key));
        }
        let live = self.live();
        let skew = read_skew(ticket, live);
        let lie = read_size_lie(ticket, live);
        let mut state = self.state.lock().unwrap();
        if let Some(object) = state.objects.get(request.key.as_str()) {
            if let Some(if_match) = &request.condition.if_match
                && object.etag != if_match.as_str()
            {
                return Err(StorageError::PreconditionFailed);
            }
            return Ok(metadata_of(
                &request.key,
                lie_size(object.data.len() as u64, lie),
                &object.etag,
                shift(object.modified_ms, skew),
                object.checksum.clone(),
            ));
        }
        // a delete this member has not finished propagating: the next
        // `heads_left` heads still see the object
        let mut served = None;
        let mut drop_ghost = false;
        if let Some(ghost) = state.ghosts.get_mut(request.key.as_str()) {
            if ghost.heads_left > 0 {
                ghost.heads_left -= 1;
                drop_ghost = ghost.heads_left == 0;
                served = Some(metadata_of(
                    &request.key,
                    ghost.size,
                    &ghost.etag,
                    shift(ghost.modified_ms, skew),
                    None,
                ));
            } else {
                drop_ghost = true;
            }
        }
        if drop_ghost {
            state.ghosts.remove(request.key.as_str());
        }
        served.map_or_else(|| Err(not_found(&request.key)), Ok)
    }

    fn read_page(&self, ticket: &Ticket, request: ListRequest) -> StoreResult<ListPageOutcome> {
        request.validate()?;
        let live = self.live();
        let equivalence = read_skew(ticket, live);
        let cap = request.max_keys.min(self.limits().list_page_cap).max(1) as usize;
        let prefix = request.prefix.clone();
        let after = request.continuation_token.clone();
        let state = self.state.lock().unwrap();
        let candidates: Vec<String> = state
            .objects
            .keys()
            .filter(|key| key.starts_with(prefix.as_str()))
            .filter(|key| after.as_deref().is_none_or(|marker| key.as_str() > marker))
            .cloned()
            .collect();

        let mut entries = Vec::new();
        let mut common = Vec::new();
        let mut last_processed = after;
        let mut emitted = 0_usize;
        let mut is_truncated = false;
        for key in candidates {
            if emitted >= cap {
                is_truncated = true;
                break;
            }
            let Some(object) = state.objects.get(&key) else {
                continue;
            };
            if let Some(delimiter) = request.delimiter.as_deref() {
                let rest = &key[prefix.len()..];
                if let Some(position) = rest.find(delimiter) {
                    let collapsed = format!("{}{}", prefix, &rest[..position + delimiter.len()]);
                    if !common.iter().any(|seen| seen == &collapsed) {
                        common.push(collapsed);
                        emitted += 1;
                    }
                    last_processed = Some(key);
                    continue;
                }
            }
            let object_key = ObjectKey::new(key.clone()).unwrap();
            entries.push(metadata_of(
                &object_key,
                object.data.len() as u64,
                &object.etag,
                shift(object.modified_ms, equivalence),
                // a listing is not a read: no digest rides along
                None,
            ));
            emitted += 1;
            last_processed = Some(key);
        }

        let mut next = if is_truncated { last_processed } else { None };
        if live.repeat_list_token || ticket.fault == Some(Fault::RepeatListToken) {
            // the listing that never ends: always "more", always the same
            // marker, whatever the caller does
            is_truncated = true;
            next = Some("repeat-token".to_owned());
        }
        Ok(ListPageOutcome {
            entries,
            common_prefixes: common,
            next_continuation_token: next,
            is_truncated,
        })
    }

    fn remove(&self, ticket: &Ticket, request: DeleteRequest) -> StoreResult<()> {
        let live = self.live();
        let window = match ticket.fault {
            Some(Fault::StaleHeadAfterDelete { heads }) => Some(heads),
            _ => live.stale_head_after_delete,
        };
        let mut state = self.state.lock().unwrap();
        let Some(object) = state.objects.get(request.key.as_str()).cloned() else {
            // an S3 delete of a key that is not there is a success, not a 404
            return Ok(());
        };
        if let Some(if_match) = &request.condition.if_match
            && self.profile.honours_conditional_delete()
            && object.etag != if_match.as_str()
        {
            return Err(StorageError::PreconditionFailed);
        }
        state.objects.remove(request.key.as_str());
        if let Some(heads) = window {
            state.ghosts.insert(
                request.key.as_str().to_owned(),
                Ghost {
                    size: object.data.len() as u64,
                    etag: object.etag,
                    modified_ms: object.modified_ms,
                    heads_left: heads,
                },
            );
        }
        Ok(())
    }

    fn server_copy(&self, _ticket: &Ticket, request: CopyRequest) -> StoreResult<CopyOutcome> {
        if !self.profile.copy_supported() {
            return Err(faults::not_implemented(self.id(), "copy"));
        }
        let mut state = self.state.lock().unwrap();
        let source = state
            .objects
            .get(request.source.as_str())
            .cloned()
            .ok_or_else(|| not_found(&request.source))?;
        if let Some(if_match) = &request.source_condition.if_match
            && source.etag != if_match.as_str()
        {
            return Err(StorageError::PreconditionFailed);
        }
        self.check_object_ceiling(source.data.len() as u64)?;
        if self.honours_conditional_writes()
            && !state.condition_ok(request.destination.as_str(), &request.condition)
        {
            return Err(StorageError::PreconditionFailed);
        }
        self.check_capacity(&request.destination, source.data.len() as u64, &state)?;
        let etag = state.next_etag(self.id());
        let modified_ms = self.clock.now_ms();
        state.objects.insert(
            request.destination.as_str().to_owned(),
            StoredObject {
                data: source.data,
                etag: etag.clone(),
                modified_ms,
                // a server-side copy keeps the bytes, so it keeps their digest
                checksum: source.checksum,
            },
        );
        Ok(CopyOutcome {
            key: request.destination,
            revision: revision_of(&etag),
        })
    }
}

/// How far the member's clock claims to be from the fleet's, on this answer.
fn read_skew(ticket: &Ticket, live: LiveFaults) -> i64 {
    match ticket.fault {
        Some(Fault::ClockSkew { millis }) => millis,
        _ => live.clock_skew_ms,
    }
}

/// How far the member's `head` claims the size is from the truth, on this answer.
fn read_size_lie(ticket: &Ticket, live: LiveFaults) -> i64 {
    match ticket.fault {
        Some(Fault::LyingHead { delta }) => delta,
        _ => live.head_size_delta,
    }
}

fn lie_size(size: u64, delta: i64) -> u64 {
    (size as i64 + delta).max(0) as u64
}

fn shift(millis: u64, skew: i64) -> u64 {
    (millis as i64 + skew).max(0) as u64
}

fn corrupt(data: Bytes) -> Bytes {
    let mut bytes = data.to_vec();
    if let Some(first) = bytes.first_mut() {
        *first ^= 0xFF;
    }
    Bytes::from(bytes)
}
