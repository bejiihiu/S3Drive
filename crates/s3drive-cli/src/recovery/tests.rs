#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use s3drive_core::{ObjectKey, UploadId};
use s3drive_metadata::{
    JournalOpType, JournalOperation, JournalState, JournalStore, NamespaceStore, StagingStore,
};
use s3drive_namespace::{EntryId, NamespaceMode, Revision};
use s3drive_storage::{
    AbortMultipartRequest, BoxFuture, Capabilities, CompleteMultipartOutcome,
    CompleteMultipartRequest, CopyOutcome, CopyRequest, CreateMultipartOutcome,
    CreateMultipartRequest, DeleteRequest, GetRangeOutcome, GetRangeRequest, HeadRequest,
    ListPageOutcome, ListPartsOutcome, ListPartsRequest, ListRequest, ListUploadsOutcome,
    ListUploadsRequest, ListedUpload, ObjectMetadata, PutOutcome, PutRequest, StorageError,
    UploadPartOutcome, UploadPartRequest,
};

use super::*;

/// A fresh index and staging root per test.
struct Sandbox {
    root: PathBuf,
}

impl Sandbox {
    fn new(tag: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let root = std::env::temp_dir().join(format!(
            "s3drive-cli-recovery-{tag}-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(root.join("staging")).unwrap();
        Self { root }
    }

    fn staging(&self) -> PathBuf {
        self.root.join("staging")
    }

    fn db(&self) -> MetadataDb {
        MetadataDb::open(
            &self.root.join("index.db"),
            NamespaceMode::Managed(Default::default()),
            SystemTime::now(),
        )
        .unwrap()
    }

    /// A staging file of `len` bytes, planted at `name`.
    fn plant(&self, name: &str, len: usize) -> PathBuf {
        let path = self.staging().join(name);
        std::fs::write(&path, vec![7u8; len]).unwrap();
        path
    }
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

/// Backdate a file: the sweep only looks at leftovers older than its grace,
/// and a test does not wait an hour for one that is.
fn age(path: &Path, by: Duration) {
    let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    file.set_modified(SystemTime::now() - by).unwrap();
}

fn an_hour() -> Duration {
    Duration::from_secs(60 * 60)
}

fn put_file(db: &mut MetadataDb, name: &str, now: SystemTime) -> EntryId {
    let root = db.root_id();
    db.create_file(root, name, 0, Revision::none(), now)
        .unwrap()
        .id
}

/// A journal row in `state`, stamped `ago` ago so the pass's freshness
/// guard treats it as wreckage rather than as somebody's live writer.
fn journal_in(
    db: &mut MetadataDb,
    entry: EntryId,
    state: JournalState,
    staging: Option<&Path>,
    ago: Duration,
) -> JournalOperation {
    let then = SystemTime::now() - ago;
    let mut op = db
        .begin_journal(
            entry,
            JournalOpType::Put,
            Revision::none(),
            staging.map(Path::to_path_buf),
            then,
        )
        .unwrap();
    for next in [
        JournalState::Staged,
        JournalState::Uploading,
        JournalState::Committed,
    ] {
        if op.state == state {
            break;
        }
        op = db.transition_journal(op.id, next, then).unwrap();
    }
    assert_eq!(op.state, state, "the fixture asked for {state:?}");
    op
}

fn upload(key: &str, id: &str, initiated: Option<&str>) -> ListedUpload {
    ListedUpload {
        key: ObjectKey::new(key).unwrap(),
        upload_id: UploadId::new(id).unwrap(),
        initiated: initiated.map(str::to_owned),
    }
}

const ANCIENT: Option<&str> = Some("2020-01-01T00:00:00Z");

/// The bucket side of a mount-time pass, reduced to the calls it makes.
/// Anything else is a test bug, not a provider quirk.
struct Bucket {
    uploads: Mutex<Vec<ListedUpload>>,
    aborted: Mutex<Vec<String>>,
    capabilities: Capabilities,
    /// Refuse every call, the way an endpoint with no credentials does.
    broken: bool,
}

impl Bucket {
    fn new(uploads: Vec<ListedUpload>) -> Arc<Self> {
        Arc::new(Self {
            uploads: Mutex::new(uploads),
            aborted: Mutex::new(Vec::new()),
            capabilities: Capabilities::default(),
            broken: false,
        })
    }

    fn broken() -> Arc<Self> {
        Arc::new(Self {
            uploads: Mutex::new(Vec::new()),
            aborted: Mutex::new(Vec::new()),
            capabilities: Capabilities::default(),
            broken: true,
        })
    }

    fn aborted(&self) -> Vec<String> {
        self.aborted.lock().unwrap().clone()
    }
}

macro_rules! outside_a_pass {
    ($name:ident, $request:ty, $outcome:ty) => {
        fn $name<'a>(
            &'a self,
            _request: $request,
            _cancel: CancellationToken,
        ) -> BoxFuture<'a, Result<$outcome, StorageError>> {
            Box::pin(async { unreachable!("the mount-time pass does not call this") })
        }
    };
}

impl ObjectStore for Bucket {
    fn capabilities(&self) -> &Capabilities {
        &self.capabilities
    }

    outside_a_pass!(get_range, GetRangeRequest, GetRangeOutcome);
    outside_a_pass!(put, PutRequest, PutOutcome);
    outside_a_pass!(head, HeadRequest, ObjectMetadata);
    outside_a_pass!(list_page, ListRequest, ListPageOutcome);
    outside_a_pass!(delete, DeleteRequest, ());
    outside_a_pass!(copy, CopyRequest, CopyOutcome);
    outside_a_pass!(
        create_multipart,
        CreateMultipartRequest,
        CreateMultipartOutcome
    );
    outside_a_pass!(upload_part, UploadPartRequest, UploadPartOutcome);
    outside_a_pass!(
        complete_multipart,
        CompleteMultipartRequest,
        CompleteMultipartOutcome
    );
    outside_a_pass!(list_parts, ListPartsRequest, ListPartsOutcome);

    fn list_uploads<'a>(
        &'a self,
        _request: ListUploadsRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListUploadsOutcome, StorageError>> {
        let uploads = self.uploads.lock().unwrap().clone();
        let broken = self.broken;
        Box::pin(async move {
            if broken {
                return Err(StorageError::provider(
                    Some("SdkCredentialsNotLoaded".to_owned()),
                    "the credential provider was not enabled: no credentials found in chain",
                ));
            }
            Ok(ListUploadsOutcome {
                uploads,
                ..ListUploadsOutcome::default()
            })
        })
    }

    fn abort_multipart<'a>(
        &'a self,
        request: AbortMultipartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        self.aborted
            .lock()
            .unwrap()
            .push(request.upload_id.as_str().to_owned());
        Box::pin(async { Ok(()) })
    }
}

fn settle_now(
    db: &mut MetadataDb,
    store: Option<&dyn ObjectStore>,
    staging: &Path,
    recovery: Recovery,
) -> StartupReport {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime
        .block_on(settle(
            db,
            store,
            staging,
            recovery,
            SystemTime::now(),
            &CancellationToken::new(),
        ))
        .unwrap()
}

/// Every state a crash can leave in the journal, one operation each:
/// pending (nothing staged), staged (bytes gone), uploading (bytes still
/// owed, plus an aged multipart upload in the bucket) and committed (the
/// bucket has the bytes, only the cleanup died).
fn a_crash(sandbox: &Sandbox, db: &mut MetadataDb) -> JournalOperation {
    let now = SystemTime::now();
    let pending = put_file(db, "pending.bin", now);
    journal_in(
        db,
        pending,
        JournalState::Pending,
        None,
        Duration::from_secs(600),
    );

    let staged = put_file(db, "staged.bin", now);
    journal_in(
        db,
        staged,
        JournalState::Staged,
        Some(&sandbox.staging().join("staged.bin")),
        Duration::from_secs(540),
    );

    let uploading = put_file(db, "uploading.bin", now);
    let owed = sandbox.plant("uploading.bin", 4096);
    let row = db
        .register_staging(&owed, Some(uploading), 4096, now)
        .unwrap();
    assert!(row.dirty, "a fresh registration is dirty by definition");
    let op = journal_in(
        db,
        uploading,
        JournalState::Uploading,
        Some(&owed),
        Duration::from_secs(480),
    );

    let committed = put_file(db, "committed.bin", now);
    let settled = sandbox.plant("committed.bin", 512);
    db.register_staging(&settled, Some(committed), 512, now)
        .unwrap();
    journal_in(
        db,
        committed,
        JournalState::Committed,
        Some(&settled),
        Duration::from_secs(420),
    );
    op
}

/// The report names every state, and the bucket half really aborted the
/// upload nobody will finish.
#[test]
fn every_state_a_crash_leaves_is_named_in_the_report() {
    let sandbox = Sandbox::new("states");
    let mut db = sandbox.db();
    let uploading = a_crash(&sandbox, &mut db);
    // one upload past its grace (aborted) and one the provider never dated
    // (kept: an upload we cannot date is not an upload we get to abort)
    let bucket = Bucket::new(vec![
        upload(&uploading.object_key, "upload-old", ANCIENT),
        upload(&uploading.object_key, "upload-undated", None),
    ]);

    let report = settle_now(
        &mut db,
        Some(&*bucket as &dyn ObjectStore),
        &sandbox.staging(),
        Recovery::On { sweep: false },
    );

    assert_eq!(bucket.aborted(), vec!["upload-old".to_owned()]);
    assert_eq!(
        report.render(),
        "recovery: 5 recovered, 0 failed, 1 skipped\norphans: none\n",
        "the aged upload is one of the five, the undated one is the skip"
    );
    let journal = report
        .journal()
        .unwrap()
        .actions()
        .iter()
        .map(action_name)
        .collect::<Vec<_>>();
    assert_eq!(
        journal,
        vec![
            "abandoned pending",
            "discarded staged",
            "aborted stale upload",
            "retained undated upload",
            "resumed upload",
            "cleaned committed",
        ],
        "oldest first, and nothing left behind"
    );
    assert!(
        db.list_pending_journal().unwrap().len() == 1,
        "the resumed put is the only work still owed"
    );
}

/// Nothing to do is an answer, not silence.
#[test]
fn a_clean_mount_says_there_was_nothing_to_settle() {
    let sandbox = Sandbox::new("clean");
    let mut db = sandbox.db();
    let bucket = Bucket::new(vec![]);
    let report = settle_now(
        &mut db,
        Some(&*bucket as &dyn ObjectStore),
        &sandbox.staging(),
        Recovery::On { sweep: false },
    );
    assert_eq!(
        report.render(),
        "recovery: 0 recovered, 0 failed, 0 skipped\norphans: none\n"
    );
    assert!(report.journal().unwrap().is_clean());
}

/// `--no-recover` really means nothing is touched, and says so.
#[test]
fn skipping_recovery_leaves_the_journal_and_the_staging_root_alone() {
    let sandbox = Sandbox::new("skip");
    let mut db = sandbox.db();
    let entry = put_file(&mut db, "kept.bin", SystemTime::now());
    journal_in(
        &mut db,
        entry,
        JournalState::Staged,
        None,
        Duration::from_secs(600),
    );
    let kept = sandbox.plant("kept.bin", 16);

    let bucket = Bucket::new(vec![]);
    let report = settle_now(
        &mut db,
        Some(&*bucket as &dyn ObjectStore),
        &sandbox.staging(),
        Recovery::Off,
    );

    assert!(report.journal().is_none());
    assert!(report.orphans().is_none());
    assert_eq!(db.list_pending_journal().unwrap().len(), 1);
    assert!(kept.exists(), "no pass ran, so no file moved");
    assert!(bucket.aborted().is_empty());
    let text = report.render();
    assert!(text.contains("--no-recover"), "{text}");
    assert!(text.contains("sizes may be stale"), "{text}");
}

/// A dry run counts and touches nothing; the leftovers are all older than
/// the grace, so the difference between the cases is the flag alone.
#[test]
fn a_dry_run_counts_the_orphans_and_removes_nothing() {
    let sandbox = Sandbox::new("dry-run");
    let mut db = sandbox.db();
    let (unowned, finished) = a_sweepable_staging_root(&sandbox, &mut db);
    let bucket = Bucket::new(vec![]);

    let report = settle_now(
        &mut db,
        Some(&*bucket as &dyn ObjectStore),
        &sandbox.staging(),
        Recovery::On { sweep: false },
    );

    assert!(unowned.exists());
    assert!(finished.exists());
    assert_eq!(report.orphans().unwrap().orphans().len(), 2);
    assert!(report.orphans().unwrap().removed().is_empty());
    assert_eq!(
        report.render(),
        "recovery: 0 recovered, 0 failed, 0 skipped\n\
             orphans: 2 files (2.0 KiB) (dry run; pass `s3drive mount --sweep` to remove them)\n"
    );
}

/// `--sweep` removes what nothing owns and leaves what is still owed or in
/// use exactly where it is.
#[test]
fn the_sweep_removes_orphans_and_leaves_dirty_and_pinned_alone() {
    let sandbox = Sandbox::new("sweep");
    let mut db = sandbox.db();
    let (unowned, finished) = a_sweepable_staging_root(&sandbox, &mut db);
    let bucket = Bucket::new(vec![]);

    let report = settle_now(
        &mut db,
        Some(&*bucket as &dyn ObjectStore),
        &sandbox.staging(),
        Recovery::On { sweep: true },
    );

    assert!(!unowned.exists(), "nobody claimed these bytes");
    assert!(!finished.exists(), "the upload finished; the row was stale");
    assert!(
        sandbox.staging().join("owed.bin").exists(),
        "dirty bytes are the only copy"
    );
    assert!(
        sandbox.staging().join("busy.bin").exists(),
        "a pinned file is in use"
    );
    assert_eq!(report.orphans().unwrap().removed().len(), 2);
    assert_eq!(
        report.render(),
        "recovery: 0 recovered, 0 failed, 0 skipped\norphans: removed 2 files (2.0 KiB)\n"
    );
}

/// Two orphans (nothing registered, and registered-but-finished) plus two
/// files the sweep must keep (dirty, pinned), all past the hour grace.
fn a_sweepable_staging_root(sandbox: &Sandbox, db: &mut MetadataDb) -> (PathBuf, PathBuf) {
    let now = SystemTime::now();
    let unowned = sandbox.plant("unowned.bin", 1024);
    let finished = sandbox.plant("finished.bin", 1024);
    let owed = sandbox.plant("owed.bin", 1024);
    let busy = sandbox.plant("busy.bin", 1024);
    let entry = put_file(db, "finished.bin", now);
    db.register_staging(&finished, Some(entry), 1024, now)
        .unwrap();
    db.mark_staging_clean(&finished, now).unwrap();
    db.register_staging(&owed, Some(entry), 1024, now).unwrap();
    db.register_staging(&busy, Some(entry), 1024, now).unwrap();
    db.mark_staging_clean(&busy, now).unwrap();
    db.pin_staging(&busy, now).unwrap();
    for path in [&unowned, &finished, &owed, &busy] {
        age(path, an_hour() + Duration::from_secs(60));
    }
    (unowned, finished)
}

/// A bucket that does not answer costs the upload half of the sweep and
/// nothing else: the volume still has to come up, and the local leftovers
/// are still worth counting.
#[test]
fn a_bucket_that_does_not_answer_still_settles_and_counts_the_local_work() {
    let sandbox = Sandbox::new("offline");
    let mut db = sandbox.db();
    let (unowned, _finished) = a_sweepable_staging_root(&sandbox, &mut db);
    let bucket = Bucket::broken();

    let report = settle_now(
        &mut db,
        Some(&*bucket as &dyn ObjectStore),
        &sandbox.staging(),
        Recovery::On { sweep: false },
    );

    assert_eq!(
        report.render(),
        "recovery: 0 recovered, 0 failed, 0 skipped\n\
             orphans: 2 files (2.0 KiB) (dry run; pass `s3drive mount --sweep` to remove them), \
             uploads not checked (the bucket did not answer)\n"
    );
    assert!(unowned.exists(), "a dry run never removes");
}

/// An upload nobody owns is the other kind of orphan; the sweep aborts it
/// only when it was told to.
#[test]
fn an_upload_nothing_owns_is_reported_then_aborted() {
    let key = "managed/objects/deadbeef";
    let bucket = Bucket::new(vec![upload(key, "upload-1", ANCIENT)]);

    let sandbox = Sandbox::new("upload-dry");
    let mut db = sandbox.db();
    let report = settle_now(
        &mut db,
        Some(&*bucket as &dyn ObjectStore),
        &sandbox.staging(),
        Recovery::On { sweep: false },
    );
    assert_eq!(
        report.render(),
        "recovery: 0 recovered, 0 failed, 0 skipped\n\
             orphans: 1 multipart upload (dry run; pass `s3drive mount --sweep` to remove them)\n"
    );
    assert!(bucket.aborted().is_empty());

    let sandbox = Sandbox::new("upload-sweep");
    let mut db = sandbox.db();
    let report = settle_now(
        &mut db,
        Some(&*bucket as &dyn ObjectStore),
        &sandbox.staging(),
        Recovery::On { sweep: true },
    );
    assert_eq!(bucket.aborted(), vec!["upload-1".to_owned()]);
    assert_eq!(
        report.render(),
        "recovery: 0 recovered, 0 failed, 0 skipped\n\
             orphans: removed 1 multipart upload\n"
    );
}

/// An upload a live operation still owns is not an orphan, whatever the
/// sweep thinks it saw.
#[test]
fn an_upload_an_open_operation_owns_is_left_alone() {
    let sandbox = Sandbox::new("upload-owned");
    let mut db = sandbox.db();
    let entry = put_file(&mut db, "busy.bin", SystemTime::now());
    let op = journal_in(
        &mut db,
        entry,
        JournalState::Uploading,
        None,
        Duration::from_secs(30),
    );
    let bucket = Bucket::new(vec![upload(&op.object_key, "upload-live", ANCIENT)]);

    let report = settle_now(
        &mut db,
        Some(&*bucket as &dyn ObjectStore),
        &sandbox.staging(),
        Recovery::On { sweep: true },
    );
    assert_eq!(
        report.render(),
        "recovery: 0 recovered, 0 failed, 0 skipped\norphans: none\n",
        "the pass is too young to settle the op, so the key still has an owner"
    );
    assert!(bucket.aborted().is_empty());
}

fn action_name(action: &RecoveryAction) -> &'static str {
    match action {
        RecoveryAction::AbandonedPending { .. } => "abandoned pending",
        RecoveryAction::ResumedUpload { .. } => "resumed upload",
        RecoveryAction::DiscardedStaged { .. } => "discarded staged",
        RecoveryAction::CleanedCommitted { .. } => "cleaned committed",
        RecoveryAction::AbortedStaleUpload { .. } => "aborted stale upload",
        RecoveryAction::RetainedFreshUpload { .. } => "retained fresh upload",
        RecoveryAction::RetainedUndatedUpload { .. } => "retained undated upload",
    }
}

#[test]
fn the_flags_fold_into_one_value() {
    assert_eq!(
        Recovery::from_flags(false, false),
        Recovery::On { sweep: false }
    );
    assert_eq!(
        Recovery::from_flags(false, true),
        Recovery::On { sweep: true }
    );
    assert_eq!(Recovery::from_flags(true, false), Recovery::Off);
    assert!(Recovery::default().settles());
    assert!(Recovery::from_flags(false, true).sweeps());
    assert!(!Recovery::Off.settles());
    assert!(!Recovery::Off.sweeps());
}

#[test]
fn plural_spells_counts_the_way_a_person_reads_them() {
    assert_eq!(plural(1, "file", "files"), "1 file");
    assert_eq!(plural(0, "file", "files"), "0 files");
    assert_eq!(plural(2, "file", "files"), "2 files");
}
