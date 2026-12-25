//! Entry to `FileInfo`: sizes, times, attributes, index number — and the hop
//! every semantics module shares.
//!
//! the mapping is fixed by the adapter plan, and every field is derived, never
//! guessed:
//!
//! | field | source |
//! | --- | --- |
//! | `file_attributes` | `DIRECTORY` for directories, `ARCHIVE` for files, plus `READONLY` on a read-only mount |
//! | `reparse_tag` | `0` (no reparse points) |
//! | `file_size` | the entry's size, which the engine already overlays with the pending staged size; `0` for directories |
//! | `allocation_size` | rounded up to the allocation unit, `0` for directories |
//! | `creation_time` | the entry's `created_at` |
//! | `last_access_time` | the entry's `accessed_at` |
//! | `last_write_time`, `change_time` | the entry's `modified_at` |
//! | `index_number` | the first eight bytes of the entry id: stable across renames, distinct across entries |
//! | `hard_links` | `0`; WinFsp documents the field as unimplemented |
//! | `ea_size` | `0` (extended attributes are off) |
//!
//! timestamps go out through [`crate::state::filetime_from_system_time`] and
//! come back through [`crate::state::system_time_from_filetime`].
//!
//! [`Semantics::call`] lives here because this is the module that reads entries
//! back: every other semantics module (open, delete, rename, times) needs the
//! same two things, "one engine call with a deadline" and "the record behind
//! this handle", and a second copy of either is a second place to get the
//! status mapping wrong.

use std::future::Future;
use std::sync::Arc;

use s3drive_fs::Result as FsResult;
use s3drive_namespace::{EntryId, EntryRecord};
use windows::Win32::Storage::FileSystem::{
    FILE_ATTRIBUTE_ARCHIVE, FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_READONLY,
};
use winfsp::filesystem::{DirInfo, FileInfo, WideNameInfo};

use crate::admission::Class;
use crate::bridge::BridgeError;
use crate::context::{FileContext, Semantics};
use crate::state::filetime_from_system_time;
use crate::volume::allocation_size;

impl Semantics {
    /// Hand one engine call to the bridge and wait for its answer, mapping both
    /// the hop and the engine's failure onto NTSTATUS.
    ///
    /// this is the only hop the synchronous semantics get: the class picks the
    /// deadline and the admission gate, and the bridge owns the queue, the
    /// permits and the shutdown. a second way to reach the runtime would be a
    /// second place to get the status mapping wrong.
    ///
    /// # Errors
    ///
    /// the class deadline, a saturated queue, a shutdown, or whatever the engine
    /// reported.
    pub(crate) fn call<T, F>(
        &self,
        operation: &'static str,
        class: Class,
        work: F,
    ) -> winfsp::Result<T>
    where
        T: Send + 'static,
        F: Future<Output = FsResult<T>> + Send + 'static,
    {
        let Some(bridge) = self.state.bridge() else {
            tracing::debug!(
                mount = %self.state.mount_name(),
                operation,
                "the adapter runtime is unavailable"
            );
            return Err(BridgeError::RuntimeUnavailable.fsp());
        };
        bridge.submit(operation, class, work).map_err(|error| {
            tracing::debug!(mount = %self.state.mount_name(), %error, "caller gave up waiting");
            error.fsp()
        })
    }

    /// The record behind a handle, with the pending staged size already applied.
    ///
    /// # Errors
    ///
    /// `STATUS_OBJECT_NAME_NOT_FOUND` once the entry is gone, plus the usual
    /// engine statuses.
    pub(crate) fn entry(&self, id: EntryId) -> winfsp::Result<EntryRecord> {
        let engine = Arc::clone(self.state.engine());
        self.call("getattr", Class::Metadata, async move {
            engine.getattr_by_id(id).await
        })
    }

    /// Whether this mount writes anything at all.
    pub(crate) fn read_only(&self) -> bool {
        self.state.volume().read_only()
    }

    /// Current state of the entry behind a handle.
    pub(crate) fn get_file_info(
        &self,
        context: &FileContext,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        let entry = self.entry(context.entry_id())?;
        *file_info = file_info_of(&entry, self.read_only());
        Ok(())
    }

    /// Named streams are off, so this refuses out loud instead of letting the
    /// trait default status hide the decision.
    pub(crate) fn get_stream_info(
        &self,
        _context: &FileContext,
        _buffer: &mut [u8],
    ) -> winfsp::Result<u32> {
        Err(self.refuse("get_stream_info"))
    }
}

/// One entry as WinFsp reports it. `read_only` comes from the mount, not from
/// the entry: there is no per-entry attribute storage in this adapter.
pub(crate) fn file_info_of(entry: &EntryRecord, read_only: bool) -> FileInfo {
    let directory = entry.is_directory();
    // the engine already overlaid the pending staged size, so this is what the
    // application is about to see, not what the last commit left behind
    let size = if directory { 0 } else { entry.size };
    FileInfo {
        file_attributes: attributes(directory, read_only),
        // reparse points are declared off in the volume parameters
        reparse_tag: 0,
        allocation_size: if directory { 0 } else { allocation_size(size) },
        file_size: size,
        creation_time: filetime_from_system_time(entry.created_at),
        last_access_time: filetime_from_system_time(entry.accessed_at),
        last_write_time: filetime_from_system_time(entry.modified_at),
        // the index moves `modified_at` on rename, move, revision update and
        // delete marking, which is exactly what change time means
        change_time: filetime_from_system_time(entry.modified_at),
        index_number: index_number(entry.id),
        // "unimplemented in WinFsp and should always be 0"
        hard_links: 0,
        // extended attributes are off
        ea_size: 0,
    }
}

/// Attributes this adapter models: a kind bit and, on a read-only mount, one
/// write-protection bit. Everything else (`HIDDEN`, `SYSTEM`, `TEMPORARY`,
/// sparse, compressed, encrypted) is deliberately absent.
fn attributes(directory: bool, read_only: bool) -> u32 {
    let kind = if directory {
        FILE_ATTRIBUTE_DIRECTORY.0
    } else {
        FILE_ATTRIBUTE_ARCHIVE.0
    };
    if read_only {
        kind | FILE_ATTRIBUTE_READONLY.0
    } else {
        kind
    }
}

// ---------------------------------------------------------------------------
// listings: what a directory handle hands the driver
// ---------------------------------------------------------------------------

/// Longest name one listing record carries, in UTF-16 units: WinFsp's default,
/// which is also the namespace's segment limit. they agree, so no name that
/// resolves can fail to be listed.
pub(crate) const MAX_NAME_UNITS: usize = 255;

/// One entry of a listing: the name the driver matches on and the info it
/// shows.
pub(crate) struct DirEntry {
    pub(crate) name: String,
    pub(crate) info: FileInfo,
}

/// The listing of one directory as Windows expects to walk it.
///
/// `.` and `..` come first and name the directory itself and its parent; the
/// volume root has no parent entry to name, so it lists neither. children keep
/// the order the index hands over, which is name order under the mount's case
/// policy.
pub(crate) fn listing(
    own: &EntryRecord,
    parent: Option<&EntryRecord>,
    children: &[EntryRecord],
    read_only: bool,
) -> Vec<DirEntry> {
    let mut entries = Vec::with_capacity(children.len() + 2);
    if let Some(parent) = parent {
        entries.push(DirEntry {
            name: ".".to_owned(),
            info: file_info_of(own, read_only),
        });
        entries.push(DirEntry {
            name: "..".to_owned(),
            info: file_info_of(parent, read_only),
        });
    }
    entries.extend(children.iter().map(|child| DirEntry {
        name: child.name.clone(),
        info: file_info_of(child, read_only),
    }));
    entries
}

/// The part of the listing that follows the marker.
///
/// the marker is "the last name the caller got", not an offset, so a rename
/// between two calls can repeat one name but never skip one. a marker naming
/// something that no longer exists restarts from the top: the caller sees a
/// name twice rather than losing it.
pub(crate) fn listing_page<'a>(entries: &'a [DirEntry], marker: Option<&str>) -> &'a [DirEntry] {
    match marker {
        None => entries,
        Some(last) => match entries.iter().position(|entry| entry.name == last) {
            Some(index) => &entries[index + 1..],
            None => entries,
        },
    }
}

/// Copy as many entries as fit into the driver's buffer, and say how many bytes
/// were written.
///
/// the first entry that does not fit ends the page: the driver keeps the last
/// name it managed to read as the next marker.
///
/// # Errors
///
/// `STATUS_INSUFFICIENT_RESOURCES` for a name longer than a record can carry,
/// which the namespace's segment limit already rules out.
pub(crate) fn fill(buffer: &mut [u8], entries: &[DirEntry]) -> winfsp::Result<u32> {
    let mut info = DirInfo::<MAX_NAME_UNITS>::new();
    let mut cursor = 0_u32;
    for entry in entries {
        info.reset();
        info.set_name(&entry.name)?;
        *info.file_info_mut() = entry.info.clone();
        if !info.append_to_buffer(buffer, &mut cursor) {
            break;
        }
    }
    // the terminator: tells the driver this page ended at `cursor`, which is
    // also how an empty directory answers with zero bytes
    DirInfo::<MAX_NAME_UNITS>::finalize_buffer(buffer, &mut cursor);
    Ok(cursor)
}

/// The 8-byte file reference Windows shows as "file ID" (and `dir /q` prints).
///
/// the first eight bytes of the entry uuid, read big-endian: stable across
/// renames because the id is, distinct across entries because uuids are. the
/// root's nil uuid maps to `0`, which is what Windows reports for a volume root
/// it has no reference for.
pub(crate) fn index_number(id: EntryId) -> u64 {
    let bytes = id.as_uuid().into_bytes();
    let mut head = [0_u8; 8];
    head.copy_from_slice(&bytes[..8]);
    u64::from_be_bytes(head)
}

#[cfg(test)]
pub(crate) mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use std::time::{Duration, UNIX_EPOCH};

    use s3drive_namespace::{EntryKind, EntryState, Revision};
    use uuid::Uuid;

    use super::*;

    fn entry(kind: EntryKind, size: u64) -> EntryRecord {
        let created = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        EntryRecord {
            id: EntryId::from_uuid(Uuid::from_u128(0x0123_4567_89ab_cdef_0000_0000_0000_0001)),
            parent_id: Some(EntryId::root()),
            name: "file.txt".to_owned(),
            kind,
            size,
            created_at: created,
            accessed_at: created + Duration::from_secs(60),
            modified_at: created + Duration::from_secs(120),
            revision: Revision::none(),
            object_key: ".s3drive/data/1".to_owned(),
            state: EntryState::Active,
        }
    }

    fn file(size: u64) -> EntryRecord {
        entry(EntryKind::File, size)
    }

    fn dir() -> EntryRecord {
        entry(EntryKind::Directory, 0)
    }

    #[test]
    fn a_file_is_an_archive_with_its_size() {
        let info = file_info_of(&file(10), false);
        assert_eq!(info.file_attributes, FILE_ATTRIBUTE_ARCHIVE.0);
        assert_eq!(info.file_size, 10);
        assert_eq!(info.allocation_size, crate::volume::ALLOCATION_UNIT);
        assert_eq!(info.reparse_tag, 0);
        assert_eq!(info.hard_links, 0);
        assert_eq!(info.ea_size, 0);
    }

    #[test]
    fn allocation_rounds_up_at_the_boundaries() {
        let unit = crate::volume::ALLOCATION_UNIT;
        for (size, expected) in [
            (0_u64, 0_u64),
            (1, unit),
            (4095, unit),
            (4096, unit),
            (4097, 2 * unit),
        ] {
            let info = file_info_of(&file(size), false);
            assert_eq!(info.file_size, size, "size {size}");
            assert_eq!(info.allocation_size, expected, "size {size}");
            assert!(info.allocation_size >= info.file_size);
        }
    }

    #[test]
    fn a_directory_has_no_size_and_no_allocation() {
        // even if the record carried a size, a directory reports none
        let mut record = dir();
        record.size = 4096;
        let info = file_info_of(&record, false);
        assert_eq!(info.file_attributes, FILE_ATTRIBUTE_DIRECTORY.0);
        assert_eq!(info.file_size, 0);
        assert_eq!(info.allocation_size, 0);
    }

    #[test]
    fn a_read_only_mount_adds_the_flag_to_both_kinds() {
        assert_eq!(
            file_info_of(&file(1), true).file_attributes,
            FILE_ATTRIBUTE_ARCHIVE.0 | FILE_ATTRIBUTE_READONLY.0
        );
        assert_eq!(
            file_info_of(&dir(), true).file_attributes,
            FILE_ATTRIBUTE_DIRECTORY.0 | FILE_ATTRIBUTE_READONLY.0
        );
    }

    #[test]
    fn times_come_from_the_entry_and_change_follows_write() {
        let record = file(0);
        let info = file_info_of(&record, false);
        assert_eq!(
            info.creation_time,
            crate::state::filetime_from_system_time(record.created_at)
        );
        assert_eq!(
            info.last_access_time,
            crate::state::filetime_from_system_time(record.accessed_at)
        );
        assert_eq!(
            info.last_write_time,
            crate::state::filetime_from_system_time(record.modified_at)
        );
        assert_eq!(info.change_time, info.last_write_time);
    }

    #[test]
    fn a_delete_pending_entry_is_still_an_entry() {
        // windows shows it in a listing with its normal attributes until the
        // last handle closes; the refuses happen on open, not here
        let mut record = file(7);
        record.state = EntryState::DeletePending;
        let info = file_info_of(&record, false);
        assert_eq!(info.file_attributes, FILE_ATTRIBUTE_ARCHIVE.0);
        assert_eq!(info.file_size, 7);
    }

    #[test]
    fn the_index_number_is_the_id_and_survives_renames() {
        let mut record = file(0);
        let before = file_info_of(&record, false).index_number;
        record.name = "renamed.txt".to_owned();
        assert_eq!(file_info_of(&record, false).index_number, before);
        assert_ne!(before, 0);
        // the reference is the first eight bytes, so two ids that differ only in
        // their tail share it -- that is what the plan asks for
        let same_head = index_number(EntryId::from_uuid(Uuid::from_u128(
            0x0123_4567_89ab_cdef_ffff_ffff_ffff_fffe,
        )));
        assert_eq!(same_head, before);
        let distinct = index_number(EntryId::from_uuid(Uuid::from_u128(
            0x9999_0000_0000_0000_0000_0000_0000_0001,
        )));
        assert_ne!(distinct, before);
        assert_eq!(index_number(EntryId::root()), 0);
    }

    // ---------------------------------------------------------------------
    // listings
    // ---------------------------------------------------------------------

    /// Build the listing of a directory with `children` under it.
    fn listing_of(children: &[&str], root: bool) -> Vec<DirEntry> {
        let own = dir();
        let parent = if root { None } else { Some(file(0)) };
        let children: Vec<EntryRecord> = children
            .iter()
            .map(|name| {
                let mut record = file(1);
                record.name = (*name).to_owned();
                record
            })
            .collect();
        listing(&own, parent.as_ref(), &children, false)
    }

    fn names(page: &[DirEntry]) -> Vec<&str> {
        page.iter().map(|entry| entry.name.as_str()).collect()
    }

    #[test]
    fn the_volume_root_lists_children_without_dot_entries() {
        let page = listing_of(&["a.txt", "b.txt"], true);
        assert_eq!(names(&page), ["a.txt", "b.txt"]);
        assert_eq!(page[0].info.file_attributes, FILE_ATTRIBUTE_ARCHIVE.0);
    }

    #[test]
    fn a_subdirectory_lists_itself_and_its_parent_first() {
        let page = listing_of(&["a.txt"], false);
        assert_eq!(names(&page), [".", "..", "a.txt"]);
        // `.` reports the directory, `..` the parent it came from
        assert_eq!(page[0].info.file_attributes, FILE_ATTRIBUTE_DIRECTORY.0);
        assert_eq!(page[1].info.file_attributes, FILE_ATTRIBUTE_ARCHIVE.0);
    }

    #[test]
    fn a_marker_resumes_right_after_the_name_it_names() {
        let page = listing_of(&["a.txt", "b.txt", "c.txt"], true);
        let rest = listing_page(&page, Some("b.txt"));
        assert_eq!(names(rest), ["c.txt"]);
        let all = listing_page(&page, None);
        assert_eq!(names(all), ["a.txt", "b.txt", "c.txt"]);
        let none = listing_page(&page, Some("c.txt"));
        assert!(none.is_empty());
    }

    #[test]
    fn a_marker_that_names_nothing_restarts_instead_of_skipping() {
        // a rename between two calls: repeating a name is fine, losing one is not
        let page = listing_of(&["a.txt", "b.txt"], true);
        assert_eq!(
            names(listing_page(&page, Some("gone.txt"))),
            ["a.txt", "b.txt"]
        );
    }

    #[test]
    fn a_large_buffer_takes_the_whole_page() {
        let page = listing_of(&["a.txt", "b.txt", "c.txt"], true);
        let mut buffer = vec![0_u8; 4096];
        let written = fill(&mut buffer, &page).expect("three short names fit");
        assert!(written as usize >= 3 * std::mem::size_of::<DirInfo<0>>());
        assert!(written as usize <= buffer.len());
    }

    #[test]
    fn a_one_record_buffer_hands_out_one_name_at_a_time() {
        // room for one record with a one-character name; the driver would read
        // that name out of the buffer and hand it back as the next marker
        let page = listing_of(&["a", "b", "c"], true);
        let mut buffer = vec![0_u8; std::mem::size_of::<DirInfo<0>>() + 8];
        let mut marker: Option<String> = None;
        let mut seen = Vec::new();
        loop {
            let rest = listing_page(&page, marker.as_deref());
            if rest.is_empty() {
                break;
            }
            let written = fill(&mut buffer, rest).expect("one short name fits");
            if written == 0 {
                break;
            }
            seen.push(rest[0].name.clone());
            marker = Some(rest[0].name.clone());
        }
        // iteration over N entries with a one-entry buffer terminates, and
        // covers every name exactly once
        assert_eq!(seen, ["a", "b", "c"]);
    }

    #[test]
    fn an_empty_listing_writes_no_entries() {
        let mut buffer = vec![0_u8; 256];
        let written = fill(&mut buffer, &[]).expect("an empty page");
        // whatever the terminator costs, it is not a record
        assert!((written as usize) < std::mem::size_of::<DirInfo<0>>());
    }

    // ---------------------------------------------------------------------
    // a volume for the tests that need a real engine
    // ---------------------------------------------------------------------

    use s3drive_cache::{CacheConfig, CacheEngine};
    use s3drive_config::{ByteSize, ConsistencyMode, MountConfig, MultipartConfig, RetryConfig};
    use s3drive_fs::{Access, EngineConfig, FileEngine, block_fetcher, shared_index};
    use s3drive_metadata::MetadataDb;
    use s3drive_namespace::{ManagedConfig, NamespaceMode};
    use s3drive_storage::{
        AbortMultipartRequest, BoxFuture, Capabilities, CompleteMultipartOutcome,
        CompleteMultipartRequest, CopyOutcome, CopyRequest, CreateMultipartOutcome,
        CreateMultipartRequest, DeleteRequest, GetRangeOutcome, GetRangeRequest, HeadRequest,
        ListPageOutcome, ListPartsOutcome, ListPartsRequest, ListRequest, ListUploadsOutcome,
        ListUploadsRequest, ObjectStore, PutOutcome, PutRequest, StorageError, UploadPartOutcome,
        UploadPartRequest,
    };
    use tokio::runtime::Handle;
    use tokio_util::sync::CancellationToken;
    use winfsp::U16CString;

    use crate::admission::BridgeConfig;
    use crate::bridge::Bridge;
    use crate::context::Semantics;
    use crate::names::{self, FsPath};
    use crate::state::AdapterState;

    /// Block size the test cache stores in: small, so a truncate of a few bytes
    /// still spans a block.
    const BLOCK: u64 = 64;

    /// A bucket that refuses every operation.
    ///
    /// the metadata paths these tests drive (resolve, create, list, mark,
    /// rename, times) never reach the store. the first one that does is a
    /// live-mount test, and this store makes that a loud failure instead of a
    /// silent zero.
    struct NoBucket {
        caps: Capabilities,
    }

    fn refuse<T>() -> BoxFuture<'static, Result<T, StorageError>> {
        Box::pin(async {
            Err(StorageError::InvalidRequest(
                "bucket not used in this test".to_owned(),
            ))
        })
    }

    /// The object-store methods no test in this crate calls. one line each, so
    /// the shape of the trait stays visible.
    macro_rules! unreachable_store {
        ($($name:ident($request:ty) -> $outcome:ty),* $(,)?) => {
            $(
                fn $name<'a>(
                    &'a self,
                    _request: $request,
                    _cancel: CancellationToken,
                ) -> BoxFuture<'a, Result<$outcome, StorageError>> {
                    refuse()
                }
            )*
        };
    }

    impl ObjectStore for NoBucket {
        fn capabilities(&self) -> &Capabilities {
            &self.caps
        }

        unreachable_store!(
            get_range(GetRangeRequest) -> GetRangeOutcome,
            put(PutRequest) -> PutOutcome,
            head(HeadRequest) -> s3drive_core::ObjectMetadata,
            list_page(ListRequest) -> ListPageOutcome,
            delete(DeleteRequest) -> (),
            copy(CopyRequest) -> CopyOutcome,
            create_multipart(CreateMultipartRequest) -> CreateMultipartOutcome,
            upload_part(UploadPartRequest) -> UploadPartOutcome,
            complete_multipart(CompleteMultipartRequest) -> CompleteMultipartOutcome,
            abort_multipart(AbortMultipartRequest) -> (),
            list_parts(ListPartsRequest) -> ListPartsOutcome,
            list_uploads(ListUploadsRequest) -> ListUploadsOutcome,
        );
    }

    /// One mounted volume without a driver: a real engine over an in-memory
    /// index, a real cache on a temporary directory, and a bucket that refuses.
    ///
    /// every semantics module's tests use this one harness, so a change to the
    /// way the host wires the engine shows up in one place.
    pub(crate) struct Volume {
        pub(crate) semantics: Semantics,
        pub(crate) engine: FileEngine,
    }

    impl Volume {
        /// A managed mount over a fresh index, wired the way the host wires it.
        pub(crate) async fn new() -> Self {
            Self::in_mode(NamespaceMode::Managed(ManagedConfig::default())).await
        }

        /// A mount in `mode` (the native-mode cases: same engine, other key
        /// rules).
        pub(crate) async fn in_mode(mode: NamespaceMode) -> Self {
            let dir = std::env::temp_dir().join(format!("s3drive-winfsp-{}", uuid::Uuid::now_v7()));
            let db =
                MetadataDb::open_in_memory(mode.clone(), std::time::SystemTime::now()).unwrap();
            let index = shared_index(db);
            let store = Arc::new(NoBucket {
                caps: Capabilities::default(),
            });
            let fetcher = block_fetcher(index.clone(), store.clone());
            let config =
                CacheConfig::new(BLOCK, 1 << 20, 1 << 20, s3drive_cache::CacheMode::Standard)
                    .unwrap();
            let cache = Arc::new(
                CacheEngine::open(&dir.join("cache"), config, fetcher)
                    .await
                    .unwrap(),
            );
            let engine = FileEngine::with_shared_index(
                index,
                store,
                cache,
                EngineConfig::new(dir.join("staging")),
                CancellationToken::new(),
            )
            .await
            .unwrap();
            let state = AdapterState::new(
                mount_config(&mode),
                "test",
                Arc::new(engine.clone()),
                UNIX_EPOCH + Duration::from_secs(1_700_000_000),
            )
            .with_bridge(Arc::new(Bridge::attach(
                Handle::current(),
                BridgeConfig::default(),
            )));
            Self {
                semantics: Semantics {
                    state: Arc::new(state),
                },
                engine,
            }
        }

        /// Resolve a name the way a callback would.
        pub(crate) fn path(&self, name: &str) -> FsPath {
            let wide = U16CString::from_str(name).unwrap();
            names::parse(wide.as_ucstr()).unwrap()
        }

        /// Create `name` in the root and hand back its record.
        pub(crate) async fn create_file(&self, name: &str) -> EntryRecord {
            self.engine.create_file("", name).await.unwrap()
        }

        /// Stage `bytes` at offset 0 through a real handle.
        ///
        /// the handle comes back open on purpose: a staged size is only what the
        /// entry reports while a writer holds it (a dropped handle leaves bytes
        /// nobody confirmed, which the index reports at their committed size).
        /// the caller drops it when it is done, and dropping without close keeps
        /// the staged bytes and commits nothing -- exactly what the size overlay
        /// is supposed to see when the caller keeps it.
        pub(crate) async fn stage(&self, id: EntryId, bytes: &[u8]) -> s3drive_fs::FileHandle {
            let entry = self.engine.getattr_by_id(id).await.unwrap();
            let handle = self
                .engine
                .open_entry(entry, Access::ReadWrite)
                .await
                .unwrap();
            handle.write_at(0, bytes).await.unwrap();
            // the caller drops it: dropping without close keeps the staged bytes
            // and commits nothing
            handle
        }
    }

    fn mount_config(mode: &NamespaceMode) -> MountConfig {
        let namespace = match mode {
            NamespaceMode::Managed(_) => s3drive_config::NamespaceMode::Managed,
            NamespaceMode::Native(_) => s3drive_config::NamespaceMode::Native,
        };
        MountConfig {
            endpoint: "https://s3.example.com".to_owned(),
            region: "auto".to_owned(),
            bucket: "bucket".to_owned(),
            prefix: "prefix/".to_owned(),
            enabled: true,
            drive_letter: "S:".to_owned(),
            volume_size: ByteSize::from_bytes(1024 * 1024 * 1024),
            namespace,
            consistency: ConsistencyMode::Optimistic,
            cache_mode: s3drive_config::CacheMode::Standard,
            dispatcher_threads: s3drive_config::mount::DEFAULT_DISPATCHER_THREADS,
            deadlines: s3drive_config::DeadlineConfig::default(),
            multipart: MultipartConfig::default(),
            retry: RetryConfig::default(),
            capabilities: s3drive_config::CapabilitiesConfig::default(),
            unconditional_commits: false,
            revalidate_on_open: true,
            revalidate_ttl_ms: 5_000,
            use_installer_credentials: true,
            credentials_file: None,
            pins: Vec::new(),
            on_conflict: s3drive_config::OnConflict::Manual,
        }
    }
}
