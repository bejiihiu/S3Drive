//! The exclusive-writer lock: one object in the bucket that says who may write.
//!
//! `consistency = "exclusive"` promises one writer at a time on a namespace.
//! The promise only means something if the second mount can find out that the
//! first one is there, so a mount takes a lock object under
//! `<prefix>/.s3drive/locks/` with a conditional create (`If-None-Match: *`):
//! exactly one of two racing mounts wins, and the loser is told who holds it
//! instead of mounting next to it.
//!
//! There is no heartbeat, by the resource budget: `taken_at` is the only
//! evidence a lock carries, and a record older than [`LOCK_TTL`] is treated as
//! a mount that died. A clean unmount removes the lock, so that rule is about
//! kills and power cuts, not about every session.
//!
//! What this does not do, on purpose:
//!
//! - it does not make another mount read-only. A mount whose document says
//!   `optimistic` never looks for the lock, so the guarantee binds the mounts
//!   that ask for it (the same document deployed on two machines);
//! - it does not renew itself while mounted, so a session longer than
//!   [`LOCK_TTL`] can be joined by a second exclusive mount -- which is why the
//!   take-over is loud and names the holder.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use s3drive_config::{ConsistencyMode, MountConfig};
use s3drive_core::{Etag, ObjectKey};
use s3drive_storage::{ObjectStore, StorageError};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use crate::error::CliError;

mod bucket;

use bucket::{BucketLock, LockIo};

/// Where the lock lives under a mount's prefix.
///
/// One object per namespace: a namespace is a bucket plus a prefix, so the key
/// carries no mount name. Two machines set up against the same prefix have to
/// collide even though their tables are usually named differently -- the name
/// of whoever holds the lock is inside the record, not in the key.
pub const LOCK_TAIL: &str = ".s3drive/locks/exclusive.json";

/// How long a lock may stand before a second mount treats it as abandoned.
///
/// A day, matching the upload grace the recovery pass uses for the same
/// question ("nobody has touched this in a day, it is a leftover"). There is no
/// timer behind it: the lock is written once, so a shorter TTL would let a
/// second mount join a session that is merely idle.
pub const LOCK_TTL: Duration = Duration::from_secs(24 * 60 * 60);

/// What a lock object holds. Read by a person staring at the bucket as much as
/// by the next mount, which is why the numbers are plain seconds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    /// The `[mounts.<name>]` table that took it.
    pub mount: String,
    /// The machine that took it (`COMPUTERNAME`).
    pub host: String,
    /// The process holding the volume.
    pub pid: u32,
    /// When it was taken, in seconds since the unix epoch.
    pub taken_at: u64,
    /// What the taker considered abandoned. Informational: the check below uses
    /// this build's [`LOCK_TTL`], so an old record cannot make itself eternal
    /// by claiming a longer one.
    pub ttl_secs: u64,
}

impl Record {
    /// The record this process writes for `mount`.
    pub fn new(mount: &str, host: &str, pid: u32, now: SystemTime) -> Self {
        Self {
            mount: mount.to_owned(),
            host: host.to_owned(),
            pid,
            taken_at: unix_secs(now),
            ttl_secs: LOCK_TTL.as_secs(),
        }
    }

    fn to_json(&self) -> Result<Vec<u8>, serde_json::Error> {
        serde_json::to_vec(self)
    }

    /// `None` when the object is not a record this build understands.
    fn parse(body: &[u8]) -> Option<Self> {
        serde_json::from_slice(body).ok()
    }

    /// How the lock stands next to `now`.
    fn age(&self, now: SystemTime) -> Age {
        let now = unix_secs(now);
        if self.taken_at > now {
            return Age::Ahead;
        }
        let age = Duration::from_secs(now - self.taken_at);
        if age >= LOCK_TTL {
            Age::Past(age)
        } else {
            Age::Fresh(age)
        }
    }
}

fn unix_secs(now: SystemTime) -> u64 {
    now.duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
}

/// How old a lock record is, and whether it still counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Age {
    /// Younger than the TTL: presumed to be a live mount.
    Fresh(Duration),
    /// Past the TTL: presumed to be a mount that died.
    Past(Duration),
    /// Stamped in the future -- a clock that ran ahead and came back. It cannot
    /// be a live mount's recent touch, and treating it as fresh would keep the
    /// namespace locked until wall-clock caught up, so it counts as abandoned
    /// (the same call the journal makes about a future-stamped operation).
    Ahead,
}

impl Age {
    fn abandoned(self) -> bool {
        !matches!(self, Self::Fresh(_))
    }

    /// The phrase after "taken": this string ends up in both the refusal and
    /// the take-over warning.
    fn describe(self) -> String {
        match self {
            Self::Fresh(age) => format!("{} ago", human(age)),
            Self::Past(age) => format!(
                "{} ago, which is past the {} TTL",
                human(age),
                human(LOCK_TTL)
            ),
            Self::Ahead => "in the future, so the holder's clock is ahead".to_owned(),
        }
    }
}

/// A duration as a person would say it. Whoever reads the refusal is looking at
/// a bucket object, not at a stopwatch.
fn human(age: Duration) -> String {
    let secs = age.as_secs();
    match secs {
        0..=90 => format!("{secs} s"),
        91..=5_400 => format!("{} min", secs / 60),
        5_401..=129_600 => format!("{} h", secs / 3_600),
        _ => format!("{} d", secs / 86_400),
    }
}

/// A lock this process holds.
///
/// Dropping it removes nothing: a delete is I/O and belongs to the unmount
/// path, so [`MountLock::release`] is the only way out. A guard that cleaned up
/// on drop would either block in a destructor or spawn work nobody waits for.
pub struct MountLock {
    io: Arc<dyn LockIo>,
    key: ObjectKey,
    etag: Etag,
}

impl std::fmt::Debug for MountLock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // the io handle is a bucket, not something worth printing
        f.debug_struct("MountLock")
            .field("key", &self.key)
            .finish_non_exhaustive()
    }
}

impl MountLock {
    /// The object this mount holds.
    pub fn key(&self) -> &ObjectKey {
        &self.key
    }

    /// Remove our lock, and only ours: the delete carries the revision we
    /// wrote, so a lock that changed hands stays where it is.
    pub async fn release(self) -> Result<Released, StorageError> {
        match self.io.remove(&self.key, self.etag).await {
            Ok(()) => Ok(Released::Removed),
            Err(StorageError::NotFound { .. }) => Ok(Released::Removed),
            Err(StorageError::PreconditionFailed) => Ok(Released::ChangedHands),
            Err(error) => Err(error),
        }
    }
}

/// What a release did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Released {
    /// Our object is gone (it was there, or somebody already removed it).
    Removed,
    /// Somebody else holds the lock now, so nothing of theirs was removed.
    ChangedHands,
}

/// What to tell the operator after a release attempt, or `None` when the
/// namespace is simply free again.
///
/// The wording lives here, where a test can read it: the unmount path that
/// prints this is compiled only with the WinFsp host linked in, and a sentence
/// nobody can run is a sentence that rots.
pub fn release_note(key: &ObjectKey, outcome: Result<Released, StorageError>) -> Option<String> {
    match outcome {
        Ok(Released::Removed) => None,
        Ok(Released::ChangedHands) => Some(format!(
            "note: the exclusive lock {key} changed hands before this unmount, so nothing was \
             removed"
        )),
        Err(error) => Some(format!(
            "warning: the exclusive lock {key} was not released: {error}. Delete it in the bucket \
             before the next exclusive mount, or wait for it to expire"
        )),
    }
}

/// Give the lock back on a path that is not an unmount: a mount that failed
/// after taking it. Returns the sentence the operator is owed, or `None` when
/// there is nothing to say (no lock was taken, or the namespace is free again).
///
/// Same sentence as the unmount path on purpose -- "the lock did not come off"
/// means the same thing whichever way the mount ended -- and callable without
/// the WinFsp host, so the failure path has a test in every build.
pub async fn give_back(taken: Option<Taken>) -> Option<String> {
    let taken = taken?;
    let key = taken.lock.key().clone();
    let outcome = taken.lock.release().await;
    release_note(&key, outcome)
}

/// What a successful take gave us.
#[derive(Debug)]
pub struct Taken {
    /// The lock to hold for the life of the mount.
    pub lock: MountLock,
    /// Set when a lock past its TTL was taken over. The caller prints it: two
    /// writers on one namespace is news, not a detail.
    pub stale: Option<String>,
}

/// Why no lock was taken.
#[derive(Debug, thiserror::Error)]
pub enum LockError {
    /// A live lock is there and it is not ours.
    #[error(
        "the namespace is already locked by mount {mount:?} on host {host:?}, taken {age}. \
         One exclusive writer at a time: unmount it there, or delete {key} in the bucket if \
         that machine is gone"
    )]
    Busy {
        /// The lock object.
        key: String,
        /// The holder's mount name.
        mount: String,
        /// The holder's machine.
        host: String,
        /// How old it is, in words.
        age: String,
    },

    /// Two mounts started at the same moment and this one lost.
    #[error(
        "another mount took the exclusive lock {key} while this one was starting ({holder}); \
         run the mount again"
    )]
    Raced {
        /// The lock object.
        key: String,
        /// Who won, when the record could be read back.
        holder: String,
    },

    /// The object is there but is not a record this build understands.
    #[error(
        "{key} exists in the bucket but does not hold a lock record this build \
         understands. Delete it if no other mount is running: an exclusive volume will not \
         start while it is there"
    )]
    Unreadable {
        /// The lock object.
        key: String,
    },

    /// The record could not be serialized (never true for this shape, kept so
    /// the failure is not a panic if the record grows).
    #[error("the lock record could not be written: {0}")]
    Encode(#[source] serde_json::Error),

    /// The bucket refused the read or the write.
    #[error("the exclusive lock could not be read or written: {0}")]
    Store(#[source] StorageError),
}

/// Take the lock a mount's document asks for, if it asks for one.
///
/// `Ok(None)` is the ordinary case: an optimistic or read-only mount wants no
/// lock and makes no request.
///
/// # Errors
///
/// [`LockError`] wrapped with the mount's table name: a live holder, a lost
/// race, an unreadable object, or a bucket that refused the call. An exclusive
/// mount that cannot take its lock does not mount -- a lock nobody checked is
/// the silent lie this knob used to be.
pub async fn take_for(
    name: &str,
    mount: &MountConfig,
    store: Arc<dyn ObjectStore>,
) -> Result<Option<Taken>, CliError> {
    if mount.consistency != ConsistencyMode::Exclusive {
        return Ok(None);
    }
    take_at(&format!("mounts.{name}"), &mount.prefix, store).await
}

/// The same lock, for a volume whose namespace is not a `[mounts.<name>]`
/// table.
///
/// A pool locks its own root: `prefix` is empty there, so the key is the
/// `.s3drive/locks/exclusive.json` the pool reserves for control objects, which
/// its placement rules route to the control member. The caller decides whether
/// it wants a lock at all (a read-only pool mount does not) and passes the name
/// the refusal should use.
///
/// # Errors
///
/// [`LockError`] with `label` in front: a live holder, a lost race, an
/// unreadable object, or a bucket that refused the call.
pub async fn take_at(
    label: &str,
    prefix: &str,
    store: Arc<dyn ObjectStore>,
) -> Result<Option<Taken>, CliError> {
    let key = lock_key(prefix)?;
    let now = SystemTime::now();
    let owner = Record::new(label, &host_name(), std::process::id(), now);
    let io: Arc<dyn LockIo> = Arc::new(BucketLock {
        store,
        // the engine's token is tripped by unmount, and the lock is released
        // after that: its calls carry a token of their own
        cancel: CancellationToken::new(),
    });
    take(io, key, owner, now)
        .await
        .map(Some)
        .map_err(|error| CliError::message(format!("{label}: {error}")))
}

/// `<prefix>/.s3drive/locks/exclusive.json`, or the same tail at the bucket
/// root when the mount has no prefix.
fn lock_key(prefix: &str) -> Result<ObjectKey, CliError> {
    let prefix = prefix.trim_end_matches('/');
    let raw = if prefix.is_empty() {
        LOCK_TAIL.to_owned()
    } else {
        format!("{prefix}/{LOCK_TAIL}")
    };
    ObjectKey::new(raw).map_err(|error| {
        CliError::message(format!(
            "the exclusive lock key cannot be built from this prefix: {error}"
        ))
    })
}

/// `COMPUTERNAME` is Windows' own answer; a machine that cannot say its name is
/// still worth a lock, just a less helpful one.
fn host_name() -> String {
    std::env::var("COMPUTERNAME")
        .ok()
        .map(|host| host.trim().to_owned())
        .filter(|host| !host.is_empty())
        .unwrap_or_else(|| "an unnamed host".to_owned())
}

/// The decision: read, then create or take over, then either way say who has
/// it when the answer is no.
async fn take(
    io: Arc<dyn LockIo>,
    key: ObjectKey,
    owner: Record,
    now: SystemTime,
) -> Result<Taken, LockError> {
    let body = owner.to_json().map_err(LockError::Encode)?;
    match io.read(&key).await.map_err(LockError::Store)? {
        // the common case: nobody holds the namespace
        None => match io.create(&key, body).await {
            Ok(etag) => Ok(Taken {
                lock: MountLock { io, key, etag },
                stale: None,
            }),
            Err(error) if is_conflict(&error) => Err(race(io.as_ref(), &key).await),
            Err(error) => Err(LockError::Store(error)),
        },
        Some(present) => {
            let Some(existing) = Record::parse(&present.body) else {
                return Err(LockError::Unreadable {
                    key: key.to_string(),
                });
            };
            let age = existing.age(now);
            if !age.abandoned() {
                return Err(LockError::Busy {
                    key: key.to_string(),
                    mount: existing.mount,
                    host: existing.host,
                    age: age.describe(),
                });
            }
            // the holder is presumed gone, but the take-over is still
            // conditional: two mounts arriving at a dead lock together must
            // not both win
            match io.replace(&key, body, present.etag).await {
                Ok(etag) => {
                    let stale = stale_notice(&key, &existing, age);
                    Ok(Taken {
                        lock: MountLock { io, key, etag },
                        stale: Some(stale),
                    })
                }
                Err(error) if is_conflict(&error) => Err(race(io.as_ref(), &key).await),
                Err(error) => Err(LockError::Store(error)),
            }
        }
    }
}

/// A conditional create or an `If-Match` write that lost says one thing: the
/// object moved under us.
fn is_conflict(error: &StorageError) -> bool {
    matches!(
        error,
        StorageError::PreconditionFailed | StorageError::ConditionalConflict
    )
}

/// The sentence a take-over owes the operator.
fn stale_notice(key: &ObjectKey, previous: &Record, age: Age) -> String {
    format!(
        "  warning: the exclusive lock {key} was left by mount \"{}\" on host \"{}\", taken {}; \
         taking it over.\n           If that machine is still mounted, unmount it: two exclusive \
         mounts on one namespace can now write.\n",
        previous.mount,
        previous.host,
        age.describe()
    )
}

/// Lost the race to a mount that arrived at the same moment. Reading the object
/// back is best effort: naming the winner is nicer than "somebody else", and a
/// failure to name them is not worth a second error.
async fn race(io: &dyn LockIo, key: &ObjectKey) -> LockError {
    let holder = match io.read(key).await {
        Ok(Some(present)) => Record::parse(&present.body).map_or_else(
            || "the record could not be read back".to_owned(),
            |record| format!("mount \"{}\" on host \"{}\"", record.mount, record.host),
        ),
        _ => "the record could not be read back".to_owned(),
    };
    LockError::Raced {
        key: key.to_string(),
        holder,
    }
}

#[cfg(test)]
mod tests;
