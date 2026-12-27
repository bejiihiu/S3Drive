//! `PrefixedStore`: every object key is prefixed on the way down and stripped on
//! the way back, while conditions, etags, checksums, upload ids, continuation
//! tokens and the provider's own errors pass through untouched.

#![allow(dead_code, clippy::unwrap_used, clippy::expect_used)]

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use bytes::Bytes;
use s3drive_core::{
    ByteRange, Checksum, ChecksumAlgorithm, CompletedPart, Etag, ObjectKey, ObjectMetadata,
    PartInfo, PartNumber, ReadCondition, Revision, UploadId, WriteCondition,
};
use s3drive_storage::{
    AbortMultipartRequest, BoxFuture, Capabilities, CompleteMultipartOutcome,
    CompleteMultipartRequest, ConditionalWriteSupport, CopyOutcome, CopyRequest,
    CreateMultipartOutcome, CreateMultipartRequest, DeleteRequest, GetRangeOutcome,
    GetRangeRequest, HeadRequest, ListPageOutcome, ListPartsOutcome, ListPartsRequest, ListRequest,
    ListUploadsOutcome, ListUploadsRequest, ListedUpload, ObjectStore, PrefixedStore, PutOutcome,
    PutRequest, StorageError, UploadPartOutcome, UploadPartRequest,
};
use tokio_util::sync::CancellationToken;

fn block_on<F: Future>(future: F) -> F::Output {
    struct ThreadWaker(std::thread::Thread);
    impl Wake for ThreadWaker {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = Waker::from(Arc::new(ThreadWaker(std::thread::current())));
    let mut context = Context::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    loop {
        match future.as_mut().poll(&mut context) {
            Poll::Ready(output) => return output,
            Poll::Pending => std::thread::park(),
        }
    }
}

fn key(raw: &str) -> ObjectKey {
    ObjectKey::new(raw).unwrap()
}

fn etag_of(raw: &str) -> Etag {
    Etag::new(raw).unwrap()
}

fn token() -> CancellationToken {
    CancellationToken::new()
}

fn sha256(tag: u8) -> Checksum {
    Checksum::from_digest(ChecksumAlgorithm::Sha256, &[tag; 32]).unwrap()
}

#[derive(Debug, Clone)]
enum Event {
    Put {
        key: String,
        condition: WriteCondition,
        checksum: Option<Checksum>,
    },
    Get {
        key: String,
        condition: ReadCondition,
        expected: Option<Checksum>,
    },
    Head {
        key: String,
        condition: ReadCondition,
    },
    Delete {
        key: String,
        condition: ReadCondition,
    },
    Copy {
        source: String,
        destination: String,
        source_condition: ReadCondition,
        condition: WriteCondition,
    },
    List(ListRequest),
    Create {
        key: String,
    },
    UploadPart {
        key: String,
        upload_id: String,
    },
    Complete {
        key: String,
        upload_id: String,
        condition: WriteCondition,
        checksum: Option<Checksum>,
    },
    Abort {
        key: String,
        upload_id: String,
    },
    ListParts {
        key: String,
        upload_id: String,
    },
    ListUploads(ListUploadsRequest),
}

#[derive(Debug, Clone, Copy)]
enum FailKind {
    Unavailable,
    Provider,
}

impl FailKind {
    fn error(self) -> StorageError {
        match self {
            Self::Unavailable => StorageError::Unavailable {
                member: "mem".to_owned(),
                reason: "offline".to_owned(),
            },
            Self::Provider => StorageError::provider(Some("SlowDown".to_owned()), "slow down"),
        }
    }
}

struct Stored {
    data: Vec<u8>,
    etag: String,
    checksum: Option<Checksum>,
}

struct StoredPart {
    data: Vec<u8>,
    etag: String,
    checksum: Option<Checksum>,
}

struct StoredUpload {
    key: String,
    initiated: String,
    parts: BTreeMap<u32, StoredPart>,
}

struct Fake {
    objects: Mutex<BTreeMap<String, Stored>>,
    uploads: Mutex<BTreeMap<String, StoredUpload>>,
    next: AtomicU64,
    capabilities: Capabilities,
    conditional_delete: ConditionalWriteSupport,
    events: Mutex<Vec<Event>>,
    scripted_page: Mutex<Option<ListPageOutcome>>,
    fail: Mutex<Option<FailKind>>,
}

impl Fake {
    fn new(prefix: &str) -> Arc<Self> {
        let _ = prefix;
        Arc::new(Self {
            objects: Mutex::new(BTreeMap::new()),
            uploads: Mutex::new(BTreeMap::new()),
            next: AtomicU64::new(1),
            capabilities: Capabilities {
                conditional_writes: ConditionalWriteSupport::Confirmed,
                conditional_complete: ConditionalWriteSupport::Confirmed,
                multipart: true,
                checksums: vec![ChecksumAlgorithm::Sha256],
                path_style: false,
                versioning: false,
                copy: true,
                range_reads: true,
            },
            conditional_delete: ConditionalWriteSupport::Confirmed,
            events: Mutex::new(Vec::new()),
            scripted_page: Mutex::new(None),
            fail: Mutex::new(None),
        })
    }

    fn next_etag(&self) -> String {
        let n = self.next.fetch_add(1, Ordering::SeqCst);
        format!("\"e{n}\"")
    }

    fn record(&self, event: Event) {
        self.events.lock().unwrap().push(event);
    }

    fn events(&self) -> Vec<Event> {
        self.events.lock().unwrap().clone()
    }

    fn seed(&self, raw: &str, data: &[u8]) -> String {
        let etag = self.next_etag();
        self.objects.lock().unwrap().insert(
            raw.to_owned(),
            Stored {
                data: data.to_vec(),
                etag: etag.clone(),
                checksum: None,
            },
        );
        etag
    }

    fn raw_keys(&self) -> Vec<String> {
        self.objects.lock().unwrap().keys().cloned().collect()
    }

    fn script_page(&self, page: ListPageOutcome) {
        *self.scripted_page.lock().unwrap() = Some(page);
    }

    fn fail(&self, kind: Option<FailKind>) {
        *self.fail.lock().unwrap() = kind;
    }

    fn guard(&self, cancel: &CancellationToken) -> Result<(), StorageError> {
        if cancel.is_cancelled() {
            return Err(StorageError::Cancelled);
        }
        if let Some(kind) = *self.fail.lock().unwrap() {
            return Err(kind.error());
        }
        Ok(())
    }
}

fn check_read(condition: &ReadCondition, current: &str) -> Result<(), StorageError> {
    if let Some(expected) = &condition.if_match
        && expected.as_str() != current
    {
        return Err(StorageError::PreconditionFailed);
    }
    if let Some(expected) = &condition.if_none_match
        && expected.as_str() == current
    {
        return Err(StorageError::PreconditionFailed);
    }
    Ok(())
}

fn check_write(condition: &WriteCondition, current: Option<&str>) -> Result<(), StorageError> {
    match condition {
        WriteCondition::Unconditional => Ok(()),
        WriteCondition::CreateNew => match current {
            Some(_) => Err(StorageError::PreconditionFailed),
            None => Ok(()),
        },
        WriteCondition::MatchEtag(expected) => match current {
            Some(current) if current == expected.as_str() => Ok(()),
            _ => Err(StorageError::PreconditionFailed),
        },
        WriteCondition::MatchRevision(revision) => match (&revision.etag, current) {
            (Some(expected), Some(current)) if current == expected.as_str() => Ok(()),
            _ => Err(StorageError::PreconditionFailed),
        },
    }
}

impl ObjectStore for Fake {
    fn capabilities(&self) -> &Capabilities {
        &self.capabilities
    }

    fn conditional_delete(&self) -> ConditionalWriteSupport {
        self.conditional_delete
    }

    fn get_range<'a>(
        &'a self,
        request: GetRangeRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<GetRangeOutcome, StorageError>> {
        self.record(Event::Get {
            key: request.key.as_str().to_owned(),
            condition: request.condition.clone(),
            expected: request.expected_checksum.clone(),
        });
        Box::pin(async move {
            self.guard(&cancel)?;
            let objects = self.objects.lock().unwrap();
            let Some(object) = objects.get(request.key.as_str()) else {
                return Err(StorageError::NotFound { key: request.key });
            };
            check_read(&request.condition, &object.etag)?;
            let start = (request.range.start() as usize).min(object.data.len());
            let end = request
                .range
                .len()
                .map(|len| (start + len as usize).min(object.data.len()))
                .unwrap_or(object.data.len());
            Ok(GetRangeOutcome {
                data: Bytes::copy_from_slice(&object.data[start..end]),
                revision: Revision::from_etag(etag_of(&object.etag)),
                total_size: Some(object.data.len() as u64),
                checksum: object.checksum.clone(),
            })
        })
    }

    fn put<'a>(
        &'a self,
        request: PutRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<PutOutcome, StorageError>> {
        self.record(Event::Put {
            key: request.key.as_str().to_owned(),
            condition: request.condition.clone(),
            checksum: request.checksum.clone(),
        });
        Box::pin(async move {
            self.guard(&cancel)?;
            let mut objects = self.objects.lock().unwrap();
            let current = objects.get(request.key.as_str()).map(|o| o.etag.clone());
            check_write(&request.condition, current.as_deref())?;
            let etag = self.next_etag();
            let size = request.data.len() as u64;
            objects.insert(
                request.key.as_str().to_owned(),
                Stored {
                    data: request.data.to_vec(),
                    etag: etag.clone(),
                    checksum: request.checksum.clone(),
                },
            );
            Ok(PutOutcome {
                key: request.key,
                revision: Revision::from_etag(etag_of(&etag)),
                size,
                checksum: request.checksum,
            })
        })
    }

    fn head<'a>(
        &'a self,
        request: HeadRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ObjectMetadata, StorageError>> {
        self.record(Event::Head {
            key: request.key.as_str().to_owned(),
            condition: request.condition.clone(),
        });
        Box::pin(async move {
            self.guard(&cancel)?;
            let objects = self.objects.lock().unwrap();
            let Some(object) = objects.get(request.key.as_str()) else {
                return Err(StorageError::NotFound { key: request.key });
            };
            check_read(&request.condition, &object.etag)?;
            let mut meta = ObjectMetadata::new(
                request.key,
                object.data.len() as u64,
                Revision::from_etag(etag_of(&object.etag)),
            );
            meta.checksum = object.checksum.clone();
            Ok(meta)
        })
    }

    fn list_page<'a>(
        &'a self,
        request: ListRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPageOutcome, StorageError>> {
        self.record(Event::List(request.clone()));
        Box::pin(async move {
            self.guard(&cancel)?;
            if let Some(page) = self.scripted_page.lock().unwrap().take() {
                return Ok(page);
            }
            let objects = self.objects.lock().unwrap();
            let prefix = &request.prefix;
            let mut items: Vec<(String, Option<ObjectMetadata>, Option<String>)> = Vec::new();
            let mut groups: BTreeSet<String> = BTreeSet::new();
            for (raw, object) in objects.iter() {
                if !raw.starts_with(prefix.as_str()) {
                    continue;
                }
                let rest = &raw[prefix.len()..];
                if let Some(delimiter) = &request.delimiter
                    && let Some(at) = rest.find(delimiter.as_str())
                {
                    let collapsed = format!("{prefix}{}", &rest[..at + delimiter.len()]);
                    groups.insert(collapsed);
                    continue;
                }
                let metadata = ObjectMetadata::new(
                    key(raw),
                    object.data.len() as u64,
                    Revision::from_etag(etag_of(&object.etag)),
                );
                items.push((raw.clone(), Some(metadata), None));
            }
            for group in groups {
                items.push((group.clone(), None, Some(group)));
            }
            items.sort_by(|a, b| a.0.cmp(&b.0));
            if let Some(after) = &request.continuation_token {
                items.retain(|(sort, _, _)| sort > after);
            }
            let truncated = items.len() > request.max_keys as usize;
            items.truncate(request.max_keys as usize);
            let next = truncated
                .then(|| items.last().map(|(sort, _, _)| sort.clone()))
                .flatten();
            let mut entries = Vec::new();
            let mut common_prefixes = Vec::new();
            for (_, metadata, common) in items {
                if let Some(metadata) = metadata {
                    entries.push(metadata);
                }
                if let Some(common) = common {
                    common_prefixes.push(common);
                }
            }
            Ok(ListPageOutcome {
                entries,
                common_prefixes,
                next_continuation_token: next,
                is_truncated: truncated,
            })
        })
    }

    fn delete<'a>(
        &'a self,
        request: DeleteRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        self.record(Event::Delete {
            key: request.key.as_str().to_owned(),
            condition: request.condition.clone(),
        });
        Box::pin(async move {
            self.guard(&cancel)?;
            let mut objects = self.objects.lock().unwrap();
            let Some(object) = objects.get(request.key.as_str()) else {
                return Err(StorageError::NotFound { key: request.key });
            };
            check_read(&request.condition, &object.etag)?;
            objects.remove(request.key.as_str());
            Ok(())
        })
    }

    fn copy<'a>(
        &'a self,
        request: CopyRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CopyOutcome, StorageError>> {
        self.record(Event::Copy {
            source: request.source.as_str().to_owned(),
            destination: request.destination.as_str().to_owned(),
            source_condition: request.source_condition.clone(),
            condition: request.condition.clone(),
        });
        Box::pin(async move {
            self.guard(&cancel)?;
            let mut objects = self.objects.lock().unwrap();
            let Some(source) = objects.get(request.source.as_str()) else {
                return Err(StorageError::NotFound {
                    key: request.source,
                });
            };
            check_read(&request.source_condition, &source.etag)?;
            let current = objects
                .get(request.destination.as_str())
                .map(|o| o.etag.clone());
            check_write(&request.condition, current.as_deref())?;
            let data = source.data.clone();
            let checksum = source.checksum.clone();
            let etag = self.next_etag();
            objects.insert(
                request.destination.as_str().to_owned(),
                Stored {
                    data,
                    etag: etag.clone(),
                    checksum,
                },
            );
            Ok(CopyOutcome {
                key: request.destination,
                revision: Revision::from_etag(etag_of(&etag)),
            })
        })
    }

    fn create_multipart<'a>(
        &'a self,
        request: CreateMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CreateMultipartOutcome, StorageError>> {
        self.record(Event::Create {
            key: request.key.as_str().to_owned(),
        });
        Box::pin(async move {
            self.guard(&cancel)?;
            let id = format!("upload-{}", self.next.fetch_add(1, Ordering::SeqCst));
            self.uploads.lock().unwrap().insert(
                id.clone(),
                StoredUpload {
                    key: request.key.as_str().to_owned(),
                    initiated: "2026-01-01T00:00:00Z".to_owned(),
                    parts: BTreeMap::new(),
                },
            );
            Ok(CreateMultipartOutcome {
                upload_id: UploadId::new(id).unwrap(),
            })
        })
    }

    fn upload_part<'a>(
        &'a self,
        request: UploadPartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<UploadPartOutcome, StorageError>> {
        self.record(Event::UploadPart {
            key: request.key.as_str().to_owned(),
            upload_id: request.upload_id.as_str().to_owned(),
        });
        Box::pin(async move {
            self.guard(&cancel)?;
            let mut uploads = self.uploads.lock().unwrap();
            let Some(upload) = uploads.get_mut(request.upload_id.as_str()) else {
                return Err(StorageError::NoSuchUpload(
                    request.upload_id.as_str().to_owned(),
                ));
            };
            if upload.key != request.key.as_str() {
                return Err(StorageError::InvalidRequest(
                    "upload key does not match the request key".to_owned(),
                ));
            }
            let etag = format!("\"p{}\"", request.part_number.get());
            upload.parts.insert(
                request.part_number.get(),
                StoredPart {
                    data: request.data.to_vec(),
                    etag: etag.clone(),
                    checksum: request.checksum.clone(),
                },
            );
            Ok(UploadPartOutcome {
                etag: etag_of(&etag),
                checksum: request.checksum,
            })
        })
    }

    fn complete_multipart<'a>(
        &'a self,
        request: CompleteMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CompleteMultipartOutcome, StorageError>> {
        self.record(Event::Complete {
            key: request.key.as_str().to_owned(),
            upload_id: request.upload_id.as_str().to_owned(),
            condition: request.condition.clone(),
            checksum: request.checksum.clone(),
        });
        Box::pin(async move {
            self.guard(&cancel)?;
            let upload = {
                let mut uploads = self.uploads.lock().unwrap();
                let Some(upload) = uploads.get(request.upload_id.as_str()) else {
                    return Err(StorageError::NoSuchUpload(
                        request.upload_id.as_str().to_owned(),
                    ));
                };
                if upload.key != request.key.as_str() {
                    return Err(StorageError::InvalidRequest(
                        "upload key does not match the request key".to_owned(),
                    ));
                }
                uploads.remove(request.upload_id.as_str()).unwrap()
            };
            let mut data = Vec::new();
            for part in &request.parts {
                let Some(stored) = upload.parts.get(&part.part_number.get()) else {
                    return Err(StorageError::InvalidRequest(
                        "complete names a missing part".to_owned(),
                    ));
                };
                if stored.etag != part.etag.as_str() {
                    return Err(StorageError::InvalidRequest(
                        "complete names a part with a different etag".to_owned(),
                    ));
                }
                data.extend_from_slice(&stored.data);
            }
            let mut objects = self.objects.lock().unwrap();
            let current = objects.get(request.key.as_str()).map(|o| o.etag.clone());
            check_write(&request.condition, current.as_deref())?;
            let etag = self.next_etag();
            let size = data.len() as u64;
            objects.insert(
                request.key.as_str().to_owned(),
                Stored {
                    data,
                    etag: etag.clone(),
                    checksum: request.checksum.clone(),
                },
            );
            Ok(CompleteMultipartOutcome {
                revision: Revision::from_etag(etag_of(&etag)),
                size: Some(size),
                checksum: request.checksum,
            })
        })
    }

    fn abort_multipart<'a>(
        &'a self,
        request: AbortMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        self.record(Event::Abort {
            key: request.key.as_str().to_owned(),
            upload_id: request.upload_id.as_str().to_owned(),
        });
        Box::pin(async move {
            self.guard(&cancel)?;
            let mut uploads = self.uploads.lock().unwrap();
            let Some(upload) = uploads.get(request.upload_id.as_str()) else {
                return Err(StorageError::NoSuchUpload(
                    request.upload_id.as_str().to_owned(),
                ));
            };
            if upload.key != request.key.as_str() {
                return Err(StorageError::InvalidRequest(
                    "upload key does not match the request key".to_owned(),
                ));
            }
            uploads.remove(request.upload_id.as_str());
            Ok(())
        })
    }

    fn list_parts<'a>(
        &'a self,
        request: ListPartsRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPartsOutcome, StorageError>> {
        self.record(Event::ListParts {
            key: request.key.as_str().to_owned(),
            upload_id: request.upload_id.as_str().to_owned(),
        });
        Box::pin(async move {
            self.guard(&cancel)?;
            let uploads = self.uploads.lock().unwrap();
            let Some(upload) = uploads.get(request.upload_id.as_str()) else {
                return Err(StorageError::NoSuchUpload(
                    request.upload_id.as_str().to_owned(),
                ));
            };
            if upload.key != request.key.as_str() {
                return Err(StorageError::InvalidRequest(
                    "upload key does not match the request key".to_owned(),
                ));
            }
            let parts: Vec<PartInfo> = upload
                .parts
                .iter()
                .filter(|(number, _)| {
                    request
                        .part_number_marker
                        .is_none_or(|marker| **number > marker.get())
                })
                .take(request.max_parts as usize)
                .map(|(number, part)| PartInfo {
                    part_number: PartNumber::new(*number).unwrap(),
                    etag: Some(etag_of(&part.etag)),
                    size: part.data.len() as u64,
                    checksum: part.checksum.clone(),
                })
                .collect();
            let remaining = upload.parts.len() > parts.len();
            Ok(ListPartsOutcome {
                next_part_number_marker: remaining
                    .then(|| parts.last().map(|part| part.part_number))
                    .flatten(),
                is_truncated: remaining,
                parts,
            })
        })
    }

    fn list_uploads<'a>(
        &'a self,
        request: ListUploadsRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListUploadsOutcome, StorageError>> {
        self.record(Event::ListUploads(request.clone()));
        Box::pin(async move {
            self.guard(&cancel)?;
            let uploads = self.uploads.lock().unwrap();
            let prefix = request.prefix.clone().unwrap_or_default();
            let mut all: Vec<(String, String, String)> = uploads
                .iter()
                .filter(|(_, upload)| upload.key.starts_with(prefix.as_str()))
                .map(|(id, upload)| (upload.key.clone(), id.clone(), upload.initiated.clone()))
                .collect();
            all.sort();
            if let Some(delimiter) = &request.delimiter {
                let mut groups = BTreeSet::new();
                for (raw, _, _) in &all {
                    let rest = &raw[prefix.len()..];
                    if let Some(at) = rest.find(delimiter.as_str()) {
                        groups.insert(format!("{prefix}{}", &rest[..at + delimiter.len()]));
                    }
                }
                return Ok(ListUploadsOutcome {
                    uploads: Vec::new(),
                    common_prefixes: groups.into_iter().collect(),
                    is_truncated: false,
                    next_key_marker: None,
                    next_upload_id_marker: None,
                });
            }
            all.retain(
                |(raw, id, _)| match (&request.key_marker, &request.upload_id_marker) {
                    (Some(marker), Some(upload_marker)) => {
                        raw > marker || (raw == marker && id > upload_marker)
                    }
                    (Some(marker), None) => raw > marker,
                    _ => true,
                },
            );
            let truncated = all.len() > request.max_uploads as usize;
            all.truncate(request.max_uploads as usize);
            let uploads: Vec<ListedUpload> = all
                .iter()
                .map(|(raw, id, initiated)| ListedUpload {
                    key: key(raw),
                    upload_id: UploadId::new(id.clone()).unwrap(),
                    initiated: Some(initiated.clone()),
                })
                .collect();
            let last = all.last();
            Ok(ListUploadsOutcome {
                uploads,
                common_prefixes: Vec::new(),
                is_truncated: truncated,
                next_key_marker: truncated
                    .then(|| last.map(|(raw, _, _)| raw.clone()))
                    .flatten(),
                next_upload_id_marker: truncated
                    .then(|| last.map(|(_, id, _)| id.clone()))
                    .flatten(),
            })
        })
    }
}

fn put(key: &str) -> PutRequest {
    PutRequest::new(key_of(key), Bytes::from_static(b"data"))
}

fn key_of(raw: &str) -> ObjectKey {
    key(raw)
}

fn wrapped(fake: &Arc<Fake>, prefix: &str) -> PrefixedStore {
    PrefixedStore::new(Arc::clone(fake) as Arc<dyn ObjectStore>, prefix)
}

#[test]
fn an_empty_prefix_is_a_pass_through() {
    let fake = Fake::new("");
    let store = wrapped(&fake, "");
    assert_eq!(store.prefix(), "");
    let outcome = block_on(store.put(put("s3drive/chunks/r/aa/x"), token())).unwrap();
    assert_eq!(outcome.key.as_str(), "s3drive/chunks/r/aa/x");
    assert_eq!(fake.raw_keys(), ["s3drive/chunks/r/aa/x"]);
    let meta =
        block_on(store.head(HeadRequest::new(key("s3drive/chunks/r/aa/x")), token())).unwrap();
    assert_eq!(meta.key.as_str(), "s3drive/chunks/r/aa/x");
    assert_eq!(store.capabilities(), &fake.capabilities);
    assert_eq!(
        store.conditional_delete(),
        ConditionalWriteSupport::Confirmed
    );
    // a trailing slash on an otherwise empty prefix is not a silent root alias
    let slashes = wrapped(&fake, "/");
    let error = block_on(slashes.put(put("k"), token())).unwrap_err();
    assert!(matches!(error, StorageError::InvalidRequest(_)));
}

#[test]
fn keys_are_prefixed_on_the_wire_and_stripped_on_the_way_back() {
    let fake = Fake::new("data/m0/");
    let store = wrapped(&fake, "data/m0/");
    assert_eq!(store.prefix(), "data/m0/");
    let bare = PrefixedStore::new(Arc::clone(&fake) as Arc<dyn ObjectStore>, "data/m0");
    assert_eq!(
        bare.prefix(),
        "data/m0/",
        "a trailing slash is normalized in"
    );

    let pool_key = "s3drive/chunks/r/aa/x";
    let checksum = sha256(7);
    let mut request = put(pool_key);
    request.condition = WriteCondition::CreateNew;
    request.checksum = Some(checksum.clone());
    let outcome = block_on(store.put(request, token())).unwrap();
    assert_eq!(outcome.key.as_str(), pool_key);
    assert_eq!(
        outcome.checksum,
        Some(checksum.clone()),
        "the checksum is not distorted"
    );
    assert_eq!(fake.raw_keys(), ["data/m0/s3drive/chunks/r/aa/x"]);
    let events = fake.events();
    let Event::Put {
        key: sent,
        condition,
        checksum: sent_checksum,
    } = &events[0]
    else {
        panic!("expected a put event, got {:?}", events[0]);
    };
    assert_eq!(sent, "data/m0/s3drive/chunks/r/aa/x");
    assert_eq!(condition, &WriteCondition::CreateNew);
    assert_eq!(sent_checksum, &Some(checksum.clone()));

    // conditions still gate the physical object the same way
    let mut again = put(pool_key);
    again.condition = WriteCondition::CreateNew;
    assert!(matches!(
        block_on(store.put(again, token())),
        Err(StorageError::PreconditionFailed)
    ));

    let meta = block_on(store.head(HeadRequest::new(key(pool_key)), token())).unwrap();
    assert_eq!(meta.key.as_str(), pool_key);
    assert_eq!(meta.checksum, Some(checksum.clone()));
    let wrong_etag = etag_of("\"nope\"");
    let failed = block_on(store.head(
        HeadRequest {
            key: key(pool_key),
            condition: ReadCondition::new(Some(wrong_etag), None),
        },
        token(),
    ));
    assert!(matches!(failed, Err(StorageError::PreconditionFailed)));

    let range = block_on(store.get_range(
        GetRangeRequest {
            key: key(pool_key),
            range: ByteRange::open_ended(0),
            condition: ReadCondition::unconditional(),
            expected_checksum: Some(checksum.clone()),
        },
        token(),
    ))
    .unwrap();
    assert_eq!(&range.data[..], b"data");
    let events = fake.events();
    let Event::Get {
        key: sent,
        expected,
        ..
    } = events.last().unwrap()
    else {
        panic!("expected a get event");
    };
    assert_eq!(sent, "data/m0/s3drive/chunks/r/aa/x");
    assert_eq!(expected, &Some(checksum.clone()));

    let missing = block_on(store.head(HeadRequest::new(key("absent")), token()));
    match missing {
        Err(StorageError::NotFound { key }) => {
            assert_eq!(key.as_str(), "absent", "NotFound names the pool key");
        }
        other => panic!("expected NotFound, got {other:?}"),
    }

    let current_etag = meta.revision.etag.clone().unwrap();
    let stale = block_on(store.delete(
        DeleteRequest {
            key: key(pool_key),
            condition: ReadCondition::new(Some(etag_of("\"stale\"")), None),
        },
        token(),
    ));
    assert!(matches!(stale, Err(StorageError::PreconditionFailed)));
    block_on(store.delete(
        DeleteRequest {
            key: key(pool_key),
            condition: ReadCondition::new(Some(current_etag), None),
        },
        token(),
    ))
    .unwrap();
    assert!(fake.raw_keys().is_empty());
}

#[test]
fn copy_prefixes_source_and_destination_and_strips_the_outcome() {
    let fake = Fake::new("data/m0/");
    let store = wrapped(&fake, "data/m0/");
    let source_etag = fake.seed("data/m0/src", b"hello");
    let outcome = block_on(store.copy(
        CopyRequest {
            source: key("src"),
            destination: key("dst"),
            source_condition: ReadCondition::new(Some(etag_of(&source_etag)), None),
            condition: WriteCondition::CreateNew,
        },
        token(),
    ))
    .unwrap();
    assert_eq!(outcome.key.as_str(), "dst");
    assert_eq!(fake.raw_keys(), ["data/m0/dst", "data/m0/src"]);
    let events = fake.events();
    let Event::Copy {
        source,
        destination,
        source_condition,
        condition,
    } = &events[0]
    else {
        panic!("expected a copy event");
    };
    assert_eq!(source, "data/m0/src");
    assert_eq!(destination, "data/m0/dst");
    assert_eq!(
        source_condition,
        &ReadCondition::new(Some(etag_of(&source_etag)), None)
    );
    assert_eq!(condition, &WriteCondition::CreateNew);
}

#[test]
fn list_page_is_bounded_to_the_member_prefix_and_returns_pool_keys() {
    let fake = Fake::new("data/m0/");
    let store = wrapped(&fake, "data/m0/");
    fake.seed("data/m0/a.txt", b"a");
    fake.seed("data/m0/sub/b.txt", b"bb");
    fake.seed("data/m0/sub/c.txt", b"ccc");
    fake.seed("data/other/z.txt", b"zzz");
    fake.seed("root.txt", b"r");

    let all = block_on(store.list_page(ListRequest::new(""), token())).unwrap();
    let keys: Vec<&str> = all.entries.iter().map(|m| m.key.as_str()).collect();
    assert_eq!(keys, ["a.txt", "sub/b.txt", "sub/c.txt"]);

    let sub = block_on(store.list_page(ListRequest::new("sub/"), token())).unwrap();
    let keys: Vec<&str> = sub.entries.iter().map(|m| m.key.as_str()).collect();
    assert_eq!(keys, ["sub/b.txt", "sub/c.txt"]);

    let raw = block_on(store.list_page(ListRequest::new("sub"), token())).unwrap();
    assert_eq!(
        raw.entries.len(),
        2,
        "prefix without a slash is a raw prefix"
    );

    let mut grouped = ListRequest::new("");
    grouped.delimiter = Some("/".to_owned());
    let page = block_on(store.list_page(grouped.clone(), token())).unwrap();
    assert_eq!(
        page.entries
            .iter()
            .map(|m| m.key.as_str())
            .collect::<Vec<_>>(),
        ["a.txt"]
    );
    assert_eq!(page.common_prefixes, ["sub/"]);

    // pagination: max_keys preserved, provider token passed through untouched
    let mut first = ListRequest::new("");
    first.max_keys = 1;
    let page1 = block_on(store.list_page(first.clone(), token())).unwrap();
    assert_eq!(page1.entries.len(), 1);
    assert_eq!(page1.entries[0].key.as_str(), "a.txt");
    assert!(page1.is_truncated);
    let token1 = page1.next_continuation_token.clone().unwrap();
    assert_eq!(
        token1, "data/m0/a.txt",
        "the continuation token is the provider's own physical token, not stripped"
    );
    let mut second = first;
    second.continuation_token = Some(token1);
    let page2 = block_on(store.list_page(second, token())).unwrap();
    assert_eq!(
        page2
            .entries
            .iter()
            .map(|m| m.key.as_str())
            .collect::<Vec<_>>(),
        ["sub/b.txt"]
    );
    let events = fake.events();
    let Event::List(sent) = &events[0] else {
        panic!("expected list event");
    };
    assert_eq!(
        sent.prefix, "data/m0/",
        "the member prefix is the list scope"
    );
    let Event::List(sent) = events.last().unwrap() else {
        panic!("expected list event");
    };
    assert_eq!(sent.prefix, "data/m0/");
    assert_eq!(sent.max_keys, 1);
    assert_eq!(sent.continuation_token.as_deref(), Some("data/m0/a.txt"));

    // a hostile/adapter page with a foreign key is filtered, never leaked; an
    // otherwise empty page keeps the provider token as it is
    let foreign_meta = ObjectMetadata::new(
        key("data/other/leak"),
        1,
        Revision::from_etag(etag_of("\"x\"")),
    );
    fake.script_page(ListPageOutcome {
        entries: vec![foreign_meta],
        common_prefixes: vec!["data/other/".to_owned()],
        next_continuation_token: Some("data/other/leak".to_owned()),
        is_truncated: true,
    });
    let page = block_on(store.list_page(ListRequest::new(""), token())).unwrap();
    assert!(page.entries.is_empty());
    assert!(page.common_prefixes.is_empty());
    assert_eq!(
        page.next_continuation_token.as_deref(),
        Some("data/other/leak")
    );
    assert!(page.is_truncated);

    // original request validation still runs before the prefix rewrite
    let bad = ListRequest::new("/leading");
    assert!(matches!(
        block_on(store.list_page(bad, token())),
        Err(StorageError::InvalidRequest(_))
    ));
}

#[test]
fn multipart_keys_are_prefixed_and_upload_ids_stay_transparent() {
    let fake = Fake::new("data/m0/");
    let store = wrapped(&fake, "data/m0/");
    let upload =
        block_on(store.create_multipart(CreateMultipartRequest::new(key("big.bin")), token()))
            .unwrap();
    let upload_id = upload.upload_id.clone();
    assert_eq!(
        fake.uploads.lock().unwrap()[upload_id.as_str()].key,
        "data/m0/big.bin"
    );

    let part1 = block_on(store.upload_part(
        UploadPartRequest::new(
            key("big.bin"),
            upload_id.clone(),
            PartNumber::new(1).unwrap(),
            Bytes::from_static(b"hello "),
        ),
        token(),
    ))
    .unwrap();
    let part2 = block_on(store.upload_part(
        UploadPartRequest::new(
            key("big.bin"),
            upload_id.clone(),
            PartNumber::new(2).unwrap(),
            Bytes::from_static(b"world"),
        ),
        token(),
    ))
    .unwrap();
    let listed = block_on(store.list_parts(
        ListPartsRequest::new(key("big.bin"), upload_id.clone()),
        token(),
    ))
    .unwrap();
    assert_eq!(listed.parts.len(), 2);
    assert_eq!(listed.parts[0].part_number.get(), 1);

    let completed = block_on(
        store.complete_multipart(
            CompleteMultipartRequest::new(
                key("big.bin"),
                upload_id.clone(),
                vec![
                    CompletedPart::new(PartNumber::new(1).unwrap(), part1.etag.clone()),
                    CompletedPart::new(PartNumber::new(2).unwrap(), part2.etag.clone()),
                ],
            )
            .with_condition(WriteCondition::CreateNew),
            token(),
        ),
    )
    .unwrap();
    assert_eq!(completed.size, Some(11));
    assert_eq!(fake.raw_keys(), ["data/m0/big.bin"]);
    assert!(fake.uploads.lock().unwrap().is_empty());

    let events = fake.events();
    assert!(matches!(
        &events[0],
        Event::Create { key } if key == "data/m0/big.bin"
    ));
    assert!(matches!(
        &events[1],
        Event::UploadPart { key, upload_id: id } if key == "data/m0/big.bin" && id == upload_id.as_str()
    ));
    assert!(matches!(
        &events[3],
        Event::ListParts { key, upload_id: id } if key == "data/m0/big.bin" && id == upload_id.as_str()
    ));
    assert!(matches!(
        &events[4],
        Event::Complete { key, upload_id: id, condition, .. }
            if key == "data/m0/big.bin" && id == upload_id.as_str() && *condition == WriteCondition::CreateNew
    ));

    // abort takes the prefixed key and the same upload id; an unknown upload
    // keeps its own typed error
    let second =
        block_on(store.create_multipart(CreateMultipartRequest::new(key("gone.bin")), token()))
            .unwrap();
    block_on(store.abort_multipart(
        AbortMultipartRequest {
            key: key("gone.bin"),
            upload_id: second.upload_id.clone(),
        },
        token(),
    ))
    .unwrap();
    assert!(fake.uploads.lock().unwrap().is_empty());
    let error = block_on(store.abort_multipart(
        AbortMultipartRequest {
            key: key("gone.bin"),
            upload_id: second.upload_id,
        },
        token(),
    ))
    .unwrap_err();
    assert!(matches!(error, StorageError::NoSuchUpload(_)));
}

#[test]
fn list_uploads_maps_prefix_and_markers_and_strips_keys() {
    let fake = Fake::new("data/m0/");
    let store = wrapped(&fake, "data/m0/");
    for name in ["a/one", "b/two"] {
        let upload =
            block_on(store.create_multipart(CreateMultipartRequest::new(key(name)), token()))
                .unwrap();
        let _ = upload;
    }
    // an upload another member owns in the same bucket is invisible here
    let foreign =
        block_on(fake.create_multipart(CreateMultipartRequest::new(key("data/other/x")), token()))
            .unwrap();
    assert_eq!(foreign.upload_id.as_str(), "upload-3");

    let listed = block_on(store.list_uploads(ListUploadsRequest::default(), token())).unwrap();
    let keys: Vec<&str> = listed.uploads.iter().map(|u| u.key.as_str()).collect();
    assert_eq!(keys, ["a/one", "b/two"]);
    assert_eq!(
        listed.uploads[0].initiated.as_deref(),
        Some("2026-01-01T00:00:00Z")
    );
    let events = fake.events();
    let Event::ListUploads(sent) = events.last().unwrap() else {
        panic!("expected list_uploads event");
    };
    assert_eq!(sent.prefix.as_deref(), Some("data/m0/"));

    let scoped = ListUploadsRequest {
        prefix: Some("a/".to_owned()),
        ..ListUploadsRequest::default()
    };
    let listed = block_on(store.list_uploads(scoped, token())).unwrap();
    assert_eq!(
        listed
            .uploads
            .iter()
            .map(|u| u.key.as_str())
            .collect::<Vec<_>>(),
        ["a/one"]
    );
    let events = fake.events();
    let Event::ListUploads(sent) = events.last().unwrap() else {
        panic!("expected list_uploads event");
    };
    assert_eq!(sent.prefix.as_deref(), Some("data/m0/a/"));

    let grouped = ListUploadsRequest {
        delimiter: Some("/".to_owned()),
        ..ListUploadsRequest::default()
    };
    let listed = block_on(store.list_uploads(grouped, token())).unwrap();
    assert!(listed.uploads.is_empty());
    assert_eq!(listed.common_prefixes, ["a/", "b/"]);

    // pagination: physical next_key_marker is stripped, pool marker is
    // re-prefixed on the next request, upload_id_marker passes untouched
    let mut page_request = ListUploadsRequest {
        max_uploads: 1,
        ..ListUploadsRequest::default()
    };
    let first = block_on(store.list_uploads(page_request.clone(), token())).unwrap();
    assert!(first.is_truncated);
    assert_eq!(
        first.next_key_marker.as_deref(),
        Some("a/one"),
        "markers are pool-relative like the keys"
    );
    let upload_marker = first.next_upload_id_marker.clone().unwrap();
    page_request.key_marker = first.next_key_marker.clone();
    page_request.upload_id_marker = Some(upload_marker.clone());
    let second = block_on(store.list_uploads(page_request, token())).unwrap();
    assert_eq!(
        second
            .uploads
            .iter()
            .map(|u| u.key.as_str())
            .collect::<Vec<_>>(),
        ["b/two"]
    );
    let events = fake.events();
    let Event::ListUploads(sent) = events.last().unwrap() else {
        panic!("expected list_uploads event");
    };
    assert_eq!(sent.prefix.as_deref(), Some("data/m0/"));
    assert_eq!(sent.key_marker.as_deref(), Some("data/m0/a/one"));
    assert_eq!(
        sent.upload_id_marker.as_deref(),
        Some(upload_marker.as_str())
    );

    // the foreign upload is still untouched on the raw bucket
    assert_eq!(fake.uploads.lock().unwrap()["upload-3"].key, "data/other/x");
}

#[test]
fn capabilities_conditional_delete_and_errors_pass_through() {
    let fake = Fake::new("data/m0/");
    let store = wrapped(&fake, "data/m0/");
    assert_eq!(store.capabilities(), &fake.capabilities);
    assert_eq!(
        store.conditional_delete(),
        ConditionalWriteSupport::Confirmed
    );

    fake.fail(Some(FailKind::Unavailable));
    let error = block_on(store.put(put("x"), token())).unwrap_err();
    assert!(matches!(error, StorageError::Unavailable { member, .. } if member == "mem"));

    fake.fail(Some(FailKind::Provider));
    let error = block_on(store.head(HeadRequest::new(key("x")), token())).unwrap_err();
    match error {
        StorageError::Provider { code, message } => {
            assert_eq!(code.as_deref(), Some("SlowDown"));
            assert_eq!(message, "slow down");
        }
        other => panic!("expected Provider, got {other:?}"),
    }

    fake.fail(None);
    let cancelled = token();
    cancelled.cancel();
    let error = block_on(store.get_range(
        GetRangeRequest::new(key("x"), ByteRange::open_ended(0)),
        cancelled,
    ))
    .unwrap_err();
    assert!(matches!(error, StorageError::Cancelled));
}

#[test]
fn unicode_long_keys_and_invalid_prefixes_are_handled_without_truncation() {
    let fake = Fake::new("数据/🚀/");
    let store = wrapped(&fake, "数据/🚀/");
    let unicode_key = "файл/😀.bin";
    let outcome = block_on(store.put(put(unicode_key), token())).unwrap();
    assert_eq!(outcome.key.as_str(), unicode_key);
    assert_eq!(fake.raw_keys(), [format!("数据/🚀/{unicode_key}")]);
    let meta = block_on(store.head(HeadRequest::new(key(unicode_key)), token())).unwrap();
    assert_eq!(meta.key.as_str(), unicode_key);

    // invalid prefixes fail typed on use, never panic and never mangle a key
    for bad in ["/abs/", "bad\\prefix/", "a//b/"] {
        let store = wrapped(&fake, bad);
        let error = block_on(store.put(put("k"), token())).unwrap_err();
        assert!(
            matches!(error, StorageError::InvalidRequest(_)),
            "prefix {bad:?} should be refused, got {error:?}"
        );
    }
}

/// S3 caps an object key at 1024 UTF-8 bytes. `prefix + key` over the limit is
/// refused as a typed `InvalidRequest` before the adapter is called, for every
/// key-taking method; exactly 1024 bytes goes through.
#[test]
fn keys_over_the_s3_1024_byte_limit_are_refused_before_the_adapter() {
    let fake = Fake::new("data/m0/");
    let store = wrapped(&fake, "data/m0/");
    let room = 1024 - "data/m0/".len();

    let at_limit = "x".repeat(room);
    let outcome = block_on(store.put(put(&at_limit), token())).unwrap();
    assert_eq!(outcome.key.as_str(), at_limit);
    assert!(fake.raw_keys().contains(&format!("data/m0/{at_limit}")));

    let over_limit = "x".repeat(room + 1);
    let events_before = fake.events().len();
    let error = block_on(store.put(put(&over_limit), token())).unwrap_err();
    assert!(
        matches!(error, StorageError::InvalidRequest(_)),
        "{error:?}"
    );
    assert!(error.to_string().contains("1024"), "{error}");
    assert_eq!(
        fake.events().len(),
        events_before,
        "an oversized key never reaches the adapter"
    );

    // a pass-through store has the same ceiling
    let pass = wrapped(&fake, "");
    let ok_key = "y".repeat(1024);
    block_on(pass.put(put(&ok_key), token())).unwrap();
    let too_big = "y".repeat(1025);
    let events_before = fake.events().len();
    let refused = [
        block_on(store.get_range(
            GetRangeRequest::new(key_of(&over_limit), ByteRange::open_ended(0)),
            token(),
        ))
        .unwrap_err(),
        block_on(store.head(HeadRequest::new(key_of(&over_limit)), token())).unwrap_err(),
        block_on(store.delete(
            DeleteRequest {
                key: key_of(&over_limit),
                condition: ReadCondition::unconditional(),
            },
            token(),
        ))
        .unwrap_err(),
        block_on(store.copy(
            CopyRequest {
                source: key_of(&over_limit),
                destination: key("dst"),
                source_condition: ReadCondition::unconditional(),
                condition: WriteCondition::CreateNew,
            },
            token(),
        ))
        .unwrap_err(),
        block_on(store.copy(
            CopyRequest {
                source: key("src"),
                destination: key_of(&over_limit),
                source_condition: ReadCondition::unconditional(),
                condition: WriteCondition::CreateNew,
            },
            token(),
        ))
        .unwrap_err(),
        block_on(store.create_multipart(CreateMultipartRequest::new(key_of(&over_limit)), token()))
            .unwrap_err(),
        block_on(pass.put(put(&too_big), token())).unwrap_err(),
        block_on(pass.head(HeadRequest::new(key_of(&too_big)), token())).unwrap_err(),
        block_on(pass.get_range(
            GetRangeRequest::new(key_of(&too_big), ByteRange::open_ended(0)),
            token(),
        ))
        .unwrap_err(),
        block_on(pass.create_multipart(CreateMultipartRequest::new(key_of(&too_big)), token()))
            .unwrap_err(),
        block_on(store.list_page(ListRequest::new(format!("x{}", "x".repeat(room))), token()))
            .unwrap_err(),
        block_on(pass.list_page(ListRequest::new(too_big.clone()), token())).unwrap_err(),
        block_on(pass.list_uploads(
            ListUploadsRequest {
                prefix: Some(too_big.clone()),
                ..ListUploadsRequest::default()
            },
            token(),
        ))
        .unwrap_err(),
        block_on(pass.list_uploads(
            ListUploadsRequest {
                key_marker: Some(too_big.clone()),
                ..ListUploadsRequest::default()
            },
            token(),
        ))
        .unwrap_err(),
    ];
    for error in refused {
        assert!(
            matches!(error, StorageError::InvalidRequest(_)),
            "expected InvalidRequest, got {error:?}"
        );
    }
    assert_eq!(
        fake.events().len(),
        events_before,
        "no oversized request reached the adapter"
    );
}

trait WithCondition {
    fn with_condition(self, condition: WriteCondition) -> Self;
}

impl WithCondition for CompleteMultipartRequest {
    fn with_condition(mut self, condition: WriteCondition) -> Self {
        self.condition = condition;
        self
    }
}
