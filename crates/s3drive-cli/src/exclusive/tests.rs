#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use s3drive_storage::BoxFuture;

use super::bucket::{LockIo, Present};
use super::*;

/// One object, two conditional verbs that behave the way the provider
/// contract says, and a switch for the one race a single-threaded test
/// cannot otherwise reach.
#[derive(Default)]
struct Fake {
    object: Mutex<Option<(Etag, Vec<u8>)>>,
    seq: AtomicU32,
    /// make `read` answer "nobody there" but `create` answer "precondition
    /// failed", i.e. somebody took it in between
    race: AtomicBool,
    /// a record another mount writes between our read and our write: `read`
    /// hands back the old object and installs this one behind it
    in_between: Mutex<Option<Vec<u8>>>,
    /// make `remove` fail the way a bucket that will not take the delete does
    refuses_remove: AtomicBool,
}

impl Fake {
    fn store(&self, body: &[u8]) -> Etag {
        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        let etag = Etag::new(format!("\"{seq}\"")).unwrap();
        *self.object.lock().unwrap() = Some((etag.clone(), body.to_vec()));
        etag
    }

    fn body(&self) -> Option<Vec<u8>> {
        self.object
            .lock()
            .unwrap()
            .as_ref()
            .map(|(_, body)| body.clone())
    }

    fn record(&self) -> Option<Record> {
        self.body().and_then(|body| Record::parse(&body))
    }
}

impl LockIo for Fake {
    fn read<'a>(
        &'a self,
        _key: &'a ObjectKey,
    ) -> BoxFuture<'a, Result<Option<Present>, StorageError>> {
        Box::pin(async move {
            if self.race.load(Ordering::Relaxed) {
                return Ok(None);
            }
            let present = self
                .object
                .lock()
                .unwrap()
                .as_ref()
                .map(|(etag, body)| Present {
                    etag: etag.clone(),
                    body: body.clone(),
                });
            // the window a real bucket has and a single-threaded test does
            // not: another mount writes after we read
            let in_between = self.in_between.lock().unwrap().take();
            if let Some(body) = in_between {
                self.store(&body);
            }
            Ok(present)
        })
    }

    fn create<'a>(
        &'a self,
        _key: &'a ObjectKey,
        body: Vec<u8>,
    ) -> BoxFuture<'a, Result<Etag, StorageError>> {
        Box::pin(async move {
            if self.object.lock().unwrap().is_some() || self.race.load(Ordering::Relaxed) {
                return Err(StorageError::PreconditionFailed);
            }
            Ok(self.store(&body))
        })
    }

    fn replace<'a>(
        &'a self,
        _key: &'a ObjectKey,
        body: Vec<u8>,
        base: Etag,
    ) -> BoxFuture<'a, Result<Etag, StorageError>> {
        Box::pin(async move {
            let current = self
                .object
                .lock()
                .unwrap()
                .as_ref()
                .map(|(etag, _)| etag.clone());
            if current.as_ref() != Some(&base) {
                return Err(StorageError::PreconditionFailed);
            }
            Ok(self.store(&body))
        })
    }

    fn remove<'a>(
        &'a self,
        _key: &'a ObjectKey,
        base: Etag,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move {
            if self.refuses_remove.load(Ordering::Relaxed) {
                return Err(StorageError::provider(
                    None,
                    "the bucket refused the delete",
                ));
            }
            let mut slot = self.object.lock().unwrap();
            let Some((etag, _)) = slot.as_ref() else {
                return Err(StorageError::NotFound {
                    key: ObjectKey::new("lock").unwrap(),
                });
            };
            if *etag != base {
                return Err(StorageError::PreconditionFailed);
            }
            *slot = None;
            Ok(())
        })
    }
}

fn key() -> ObjectKey {
    lock_key("workspace").unwrap()
}

fn owner(now: SystemTime) -> Record {
    Record::new("production", "WS-01", 4242, now)
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// The whole point: the second mount is turned away, and told where to look.
#[test]
fn a_live_lock_turns_the_second_mount_away() {
    let now = SystemTime::now();
    let fake = Arc::new(Fake::default());
    let rt = runtime();

    let first = rt
        .block_on(take(fake.clone(), key(), owner(now), now))
        .unwrap();
    assert!(first.stale.is_none(), "a free namespace is not a take-over");

    let error = rt
        .block_on(take(fake.clone(), key(), owner(now), now))
        .unwrap_err();
    let text = error.to_string();
    assert!(matches!(error, LockError::Busy { .. }), "{error:?}");
    assert!(text.contains("production"), "who holds it: {text}");
    assert!(text.contains("WS-01"), "which machine: {text}");
    assert!(text.contains("already locked"), "{text}");
    assert!(
        text.contains(LOCK_TAIL),
        "how to clear it is in the message: {text}"
    );
}

/// A clean unmount gives the namespace back, and the next mount takes it
/// without a word.
#[test]
fn a_release_removes_the_lock_for_the_next_mount() {
    let now = SystemTime::now();
    let fake = Arc::new(Fake::default());
    let rt = runtime();

    let first = rt
        .block_on(take(fake.clone(), key(), owner(now), now))
        .unwrap();
    assert!(fake.record().is_some());

    assert_eq!(
        rt.block_on(first.lock.release()).unwrap(),
        Released::Removed
    );
    assert!(fake.record().is_none(), "the object is gone");

    let second = rt
        .block_on(take(fake.clone(), key(), owner(now), now))
        .unwrap();
    assert!(second.stale.is_none());
}

/// A lock a killed mount left behind stops blocking once it is past the
/// TTL -- and the newcomer says out loud what it just stepped over.
#[test]
fn a_lock_past_its_ttl_is_taken_over_with_a_warning() {
    let now = SystemTime::now();
    let fake = Arc::new(Fake::default());
    let dead = Record::new(
        "archive",
        "OLD-BOX",
        7,
        now - LOCK_TTL - Duration::from_secs(60),
    );
    fake.store(&dead.to_json().unwrap());
    let rt = runtime();

    let taken = rt
        .block_on(take(fake.clone(), key(), owner(now), now))
        .unwrap();
    let stale = taken.stale.as_deref().expect("a take-over is worth a line");
    assert!(stale.contains("archive"), "{stale}");
    assert!(stale.contains("OLD-BOX"), "{stale}");
    assert!(stale.contains("two exclusive mounts"), "{stale}");
    assert_eq!(
        fake.record().unwrap().mount,
        "production",
        "the record now names this mount"
    );
}

/// A takeover that loses is a refusal, not a second winner: two mounts
/// arriving at one dead lock at the same moment.
#[test]
fn a_takeover_that_loses_the_race_takes_nothing() {
    let now = SystemTime::now();
    let fake = Arc::new(Fake::default());
    let dead = Record::new(
        "archive",
        "OLD-BOX",
        7,
        now - LOCK_TTL - Duration::from_secs(1),
    );
    fake.store(&dead.to_json().unwrap());
    // another mount takes the dead lock over between our read and our write
    *fake.in_between.lock().unwrap() =
        Some(Record::new("other", "OTHER-BOX", 1, now).to_json().unwrap());

    let runtime = runtime();
    let error = runtime
        .block_on(take(fake.clone(), key(), owner(now), now))
        .unwrap_err();
    let text = error.to_string();
    assert!(matches!(error, LockError::Raced { .. }), "{error:?}");
    assert!(text.contains("other"), "the winner is named: {text}");
    assert_eq!(
        fake.record().unwrap().mount,
        "other",
        "the record is the other mount's, untouched"
    );
}

/// A lost create says who won, so "run it again" is not the only sentence.
#[test]
fn a_lost_create_race_names_the_winner() {
    let now = SystemTime::now();
    let fake = Arc::new(Fake::default());
    fake.store(&owner(now).to_json().unwrap());
    fake.race.store(true, Ordering::Relaxed);

    let runtime = runtime();
    let error = runtime
        .block_on(take(fake.clone(), key(), owner(now), now))
        .unwrap_err();
    let text = error.to_string();
    assert!(matches!(error, LockError::Raced { .. }), "{error:?}");
    assert!(text.contains("run the mount again"), "{text}");
}

/// The object is there and it is not ours: refuse rather than assume.
#[test]
fn an_unreadable_object_is_refused_instead_of_ignored() {
    let now = SystemTime::now();
    let fake = Arc::new(Fake::default());
    fake.store(b"this is not a lock record");

    let runtime = runtime();
    let error = runtime
        .block_on(take(fake.clone(), key(), owner(now), now))
        .unwrap_err();
    assert!(matches!(error, LockError::Unreadable { .. }), "{error:?}");
    assert!(error.to_string().contains("Delete it"), "{error}");
}

/// A record stamped in the future is a clock, not a live mount: the
/// namespace must not stay locked until wall-clock catches up.
#[test]
fn a_future_stamp_does_not_lock_the_namespace_forever() {
    let now = SystemTime::now();
    let fake = Arc::new(Fake::default());
    let ahead = Record::new("archive", "FAST-CLOCK", 7, now + Duration::from_secs(3_600));
    fake.store(&ahead.to_json().unwrap());

    let runtime = runtime();
    let taken = runtime
        .block_on(take(fake.clone(), key(), owner(now), now))
        .unwrap();
    let stale = taken
        .stale
        .as_deref()
        .expect("stepping over a stamp is news");
    assert!(stale.contains("clock is ahead"), "{stale}");
}

/// A release carries the revision we wrote: if the lock changed hands, the
/// delete does nothing instead of taking somebody's lock away.
#[test]
fn a_release_after_a_takeover_removes_nothing() {
    let now = SystemTime::now();
    let fake = Arc::new(Fake::default());
    let rt = runtime();
    let first = rt
        .block_on(take(fake.clone(), key(), owner(now), now))
        .unwrap();

    let other = Record::new("other", "OTHER-BOX", 1, now);
    fake.store(&other.to_json().unwrap());

    assert_eq!(
        rt.block_on(first.lock.release()).unwrap(),
        Released::ChangedHands
    );
    assert_eq!(fake.record().unwrap().mount, "other");
}

/// Releasing a lock somebody already removed is not a failure: the namespace
/// is free either way.
#[test]
fn a_release_of_an_object_that_is_already_gone_is_clean() {
    let now = SystemTime::now();
    let fake = Arc::new(Fake::default());
    let rt = runtime();
    let first = rt
        .block_on(take(fake.clone(), key(), owner(now), now))
        .unwrap();
    *fake.object.lock().unwrap() = None;
    assert_eq!(
        rt.block_on(first.lock.release()).unwrap(),
        Released::Removed
    );
}

#[test]
fn a_release_note_says_nothing_when_the_namespace_is_free() {
    let key = key();
    assert!(release_note(&key, Ok(Released::Removed)).is_none());

    let changed = release_note(&key, Ok(Released::ChangedHands)).expect("a note is owed");
    assert!(changed.contains("changed hands"), "{changed}");
    assert!(changed.contains(LOCK_TAIL), "{changed}");

    let failed = release_note(&key, Err(StorageError::PreconditionFailed)).expect("a note is owed");
    assert!(failed.starts_with("warning:"), "{failed}");
    assert!(failed.contains("Delete it in the bucket"), "{failed}");
}

/// A mount that took the lock and then failed below it has to give the
/// namespace back -- and a bucket that will not take the delete must not turn
/// that into a silent line: the object keeps the namespace locked until its
/// TTL runs out, so the operator hears it on the failure path too, in the same
/// words the unmount path uses.
#[test]
fn a_mount_that_fails_after_taking_the_lock_gives_it_back_loudly() {
    let now = SystemTime::now();
    let fake = Arc::new(Fake::default());
    let rt = runtime();

    let taken = rt
        .block_on(take(fake.clone(), key(), owner(now), now))
        .unwrap();
    assert!(
        rt.block_on(give_back(Some(taken))).is_none(),
        "a release that worked needs no sentence"
    );
    assert!(fake.record().is_none(), "the namespace is free again");

    // the same path with a bucket that refuses the delete
    let taken = rt
        .block_on(take(fake.clone(), key(), owner(now), now))
        .unwrap();
    fake.refuses_remove.store(true, Ordering::Relaxed);
    let note = rt
        .block_on(give_back(Some(taken)))
        .expect("a lock that stays behind is news");
    assert!(note.starts_with("warning:"), "{note}");
    assert!(note.contains(LOCK_TAIL), "{note}");
    assert!(fake.record().is_some(), "the object is still in the bucket");

    // an optimistic mount holds nothing, so there is nothing to give back
    assert!(rt.block_on(give_back(None)).is_none());
}

/// The key is the namespace's, not the mount's: same bucket, same prefix,
/// same lock -- whatever the tables are called.
#[test]
fn the_lock_key_is_one_per_prefix() {
    assert_eq!(
        lock_key("workspace").unwrap().as_str(),
        "workspace/.s3drive/locks/exclusive.json"
    );
    assert_eq!(
        lock_key("workspace/").unwrap().as_str(),
        "workspace/.s3drive/locks/exclusive.json"
    );
    assert_eq!(
        lock_key("a/b").unwrap().as_str(),
        "a/b/.s3drive/locks/exclusive.json"
    );
    assert_eq!(
        lock_key("").unwrap().as_str(),
        ".s3drive/locks/exclusive.json"
    );
    assert_eq!(
        lock_key("/").unwrap().as_str(),
        ".s3drive/locks/exclusive.json"
    );
}

/// A document that does not ask for exclusivity makes no request at all.
#[test]
fn only_an_exclusive_mount_looks_for_the_lock() {
    let config = s3drive_config::Config::from_toml_str(
        "[mounts.work]\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\n\
         namespace = \"native\"\n",
    )
    .unwrap();
    let mount = config.mounts["work"].clone();
    assert_eq!(mount.consistency, ConsistencyMode::Optimistic);

    // the store is never touched: the decide happens before any I/O, so a
    // bogus endpoint is fine here
    let store: Arc<dyn ObjectStore> = Arc::new(
        s3drive_provider_s3::S3StoreConfig::new("b")
            .with_region("auto")
            .with_endpoint_url("https://s3.example.com")
            .build()
            .unwrap(),
    );
    let taken = runtime().block_on(take_for("work", &mount, store)).unwrap();
    assert!(taken.is_none());
}

#[test]
fn ages_are_read_in_seconds_minutes_hours_and_days() {
    assert_eq!(human(Duration::from_secs(12)), "12 s");
    assert_eq!(human(Duration::from_secs(600)), "10 min");
    assert_eq!(human(Duration::from_secs(5 * 3_600)), "5 h");
    assert_eq!(human(Duration::from_secs(3 * 86_400)), "3 d");
}

#[test]
fn a_record_round_trips_and_ages() {
    let now = SystemTime::now();
    let record = owner(now);
    let parsed = Record::parse(&record.to_json().unwrap()).unwrap();
    assert_eq!(parsed, record);
    assert_eq!(record.ttl_secs, LOCK_TTL.as_secs());

    assert_eq!(
        record.age(now + Duration::from_secs(60)),
        Age::Fresh(Duration::from_secs(60))
    );
    assert_eq!(
        record.age(now + LOCK_TTL + Duration::from_secs(1)),
        Age::Past(LOCK_TTL + Duration::from_secs(1))
    );
    assert_eq!(record.age(now - Duration::from_secs(1)), Age::Ahead);
    // a body that is not ours is not a record
    assert!(Record::parse(b"{}").is_none());
}
