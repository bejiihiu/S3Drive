//! Host lifecycle: build, mount, start, unmount.
//!
//! the shape the spike proved on a live mount: a `FileSystemHost` built with
//! `new_with_options_async` (the async vtable is what makes read/write/listing
//! return `STATUS_PENDING`), mounted on a drive letter, and started with an
//! *explicit* thread count. the crate's default count was never isolated -- an
//! idle spike process held 23 threads -- and an unexplained thread count in
//! idle is not a number to ship blind, so the count comes from
//! `[mounts.<name>] dispatcher_threads`.
//!
//! shutdown order is: mount point away, bridge tripped, admitted work drained,
//! engine token tripped, dispatcher stopped. the framework drains its own async
//! tasks through a condvar barrier when the host drops, so anything that can
//! wait forever -- an operation with no deadline -- hangs unmount rather than
//! failing it. that is why the bridge counts what it admitted and the drain
//! below has a budget: a volume that refuses to go quiet is reported, not
//! waited on.
//!
//! `dispatcher_stopped` is the framework telling us the dispatcher is gone, and
//! `normally` is false when the driver was unloaded or something else went
//! wrong. the callback must not call `FspFileSystemStopServiceIfNecessary`; the
//! driver does that itself after we return.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use s3drive_config::{MountConfig, NamespaceMode};
use s3drive_fs::FileEngine;
use tokio_util::sync::CancellationToken;
use winfsp::host::{DebugMode, FileSystemHost, FileSystemParams, FineGuard, VolumeParams};

use crate::context::{AdapterContext, MountState};
use crate::state::{AdapterLimits, AdapterState};
use crate::volume::VolumeNumbers;

/// Ceiling on how long unmount waits for the store before reporting a volume
/// that would not go quiet. a legitimate multipart commit on a slow link is
/// the worst case, and the commit deadline already covers it.
pub const DEFAULT_DRAIN_BUDGET: Duration = Duration::from_secs(310);

/// What went wrong bringing a volume up.
///
/// every variant names the step and the thing the user can act on: a missing
/// runtime, a letter somebody else holds, a dispatcher that refused to start.
/// the detail is a string rather than the WinFsp error type on purpose -- the
/// bindings bring their own `windows-core`, and a mount error is a message for
/// a person plus a code for a bug report, not a chain into somebody else's
/// error crate.
#[derive(Debug, thiserror::Error)]
pub enum MountError {
    /// The WinFsp runtime is not installed, or its DLL cannot be loaded.
    #[error(
        "the WinFsp runtime could not be loaded ({status:#010x}); install WinFsp 2.2 \
         and try again: {detail}"
    )]
    RuntimeUnavailable {
        /// The failing status, kept as a number for a bug report.
        status: i32,
        /// What the failing call said.
        detail: String,
    },

    /// The runtime loaded but the host was not created.
    #[error("the WinFsp host was not created: {detail}")]
    Host {
        /// What the failing call said.
        detail: String,
    },

    /// The drive letter did not take the volume: it is in use, or the account
    /// is not allowed to mount one.
    #[error(
        "the volume could not be mounted on {letter}: {detail} \
         (is the drive letter in use, or is this account not allowed to mount?)"
    )]
    Mount {
        /// The letter the mount was asked for.
        letter: String,
        /// What the failing call said.
        detail: String,
    },

    /// The dispatcher did not start. the mount point is already released by
    /// the time this is returned.
    #[error("the dispatcher did not start on {letter}: {detail}")]
    Start {
        /// The letter the mount was asked for.
        letter: String,
        /// What the failing call said.
        detail: String,
    },

    /// The adapter's own runtime refused to start, so no callback could run.
    #[error("the adapter runtime could not be started: {detail}")]
    Runtime {
        /// What the runtime said.
        detail: String,
    },
}

/// WinFsp's errors print their variant and nothing else, so the code has to be
/// asked for separately and the detail keeps the variant name.
fn runtime_unavailable(source: winfsp::FspError) -> MountError {
    MountError::RuntimeUnavailable {
        status: source.to_ntstatus(),
        detail: format!("{source:?}"),
    }
}

/// Everything one mount needs, in one value.
///
/// the request carries what the adapter advertises rather than the document it
/// came from: a pool has no `[mounts.<name>]` table, and inventing an endpoint
/// and a bucket for it would put a fiction into logs and support bundles.
pub struct MountRequest {
    /// `[mounts.<name>]`, or the pool name, as the volume is called.
    pub mount_name: String,
    /// The drive letter this volume takes, normalized (`s:` -> `S:`).
    pub letter: String,
    /// Managed or native: the only namespace fact a callback reads.
    pub namespace: NamespaceMode,
    /// Where total and free come from: the document, or a pool's ledger.
    pub numbers: VolumeNumbers,
    /// The engine this volume drives.
    pub engine: Arc<FileEngine>,
    /// Concurrency, thread count and per-class deadlines.
    pub limits: AdapterLimits,
    /// The root entry's creation time: the volume date Windows shows is a real
    /// value, not a magic constant.
    pub root_created: SystemTime,
    /// The engine's cancellation token. tripped when the volume goes down, so
    /// store calls that are still running stop at their next checkpoint.
    pub cancel: CancellationToken,
    /// How long unmount waits for admitted work to finish.
    pub drain_budget: Duration,
}

impl MountRequest {
    /// The defaults: configured limits, a fresh token, the standard drain
    /// budget.
    #[must_use]
    pub fn new(
        mount_name: impl Into<String>,
        config: MountConfig,
        engine: Arc<FileEngine>,
    ) -> Self {
        let limits = AdapterLimits::defaults_for(&config);
        Self {
            letter: config.normalized_drive_letter(),
            namespace: config.namespace,
            numbers: VolumeNumbers::Fixed(config.shape()),
            mount_name: mount_name.into(),
            engine,
            limits,
            root_created: SystemTime::now(),
            cancel: CancellationToken::new(),
            drain_budget: DEFAULT_DRAIN_BUDGET,
        }
    }

    /// The drive letter this mount will take, normalized (`s:` -> `S:`).
    #[must_use]
    pub fn drive_letter(&self) -> &str {
        &self.letter
    }
}

/// What an unmount did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UnmountOutcome {
    /// False when the drain budget ran out with work still inside the store.
    /// the volume is unmounted either way; what is left is an operation that
    /// finishes into a reply nobody reads.
    pub drained: bool,
    /// True when the volume was already down and this call changed nothing.
    pub already_unmounted: bool,
}

/// A mounted volume, and the only thing that can take it down again.
///
/// dropping it unmounts, so a panic or an early return cannot leave a drive
/// letter behind; call [`MountedVolume::unmount`] when the outcome matters.
pub struct MountedVolume {
    /// The WinFsp initialization token. keeping it is the contract: the
    /// runtime must stay loaded for as long as a volume exists.
    _init: winfsp::FspInit,
    host: Option<FileSystemHost<AdapterContext, FineGuard>>,
    state: Arc<AdapterState>,
    letter: String,
    cancel: CancellationToken,
    drain_budget: Duration,
}

impl MountedVolume {
    /// Build the host, mount it and start the dispatcher.
    ///
    /// # Errors
    ///
    /// [`MountError`] naming the step that failed: the runtime is missing, the
    /// host was not created, the letter is taken, the dispatcher refused to
    /// start, or the adapter runtime itself did not start. a volume that failed
    /// anywhere after `mount` is unmounted before the error comes back.
    pub fn mount(request: MountRequest) -> Result<Self, MountError> {
        let init = winfsp::winfsp_init().map_err(runtime_unavailable)?;

        let letter = request.drive_letter().to_owned();
        let threads = request.limits.dispatcher_threads().max(1);
        let drain_budget = request.drain_budget;
        let state = Arc::new(AdapterState::with_numbers(
            request.namespace,
            request.numbers,
            request.mount_name,
            request.engine,
            request.root_created,
            request.limits,
        ));

        // build the adapter runtime before the driver can call anything: a
        // runtime that refuses to start is a mount failure the user sees now,
        // not an io timeout on the first read.
        if state.bridge().is_none() {
            return Err(MountError::Runtime {
                detail: "tokio refused to start the adapter worker threads".to_owned(),
            });
        }

        let mut volume_params = VolumeParams::new();
        state.volume().apply(&mut volume_params);
        let params = FileSystemParams {
            // single-name lookups cost one index read instead of a page walk
            use_dir_info_by_name: true,
            volume_params,
            debug_mode: DebugMode::none(),
        };
        let mut host = FileSystemHost::<AdapterContext, FineGuard>::new_with_options_async(
            params,
            AdapterContext::new(Arc::clone(&state)),
        )
        .map_err(|source| MountError::Host {
            detail: source.to_string(),
        })?;

        host.mount(letter.as_str())
            .map_err(|source| MountError::Mount {
                letter: letter.clone(),
                detail: source.to_string(),
            })?;

        if let Err(source) = host.start_with_threads(threads) {
            // a mount point without a dispatcher is a drive letter that hangs
            // on first touch: take it away before reporting
            host.unmount();
            return Err(MountError::Start {
                letter,
                detail: source.to_string(),
            });
        }

        tracing::info!(
            mount = %state.mount_name(),
            letter = %letter,
            threads,
            admission = state.limits().max_concurrent_requests(),
            "volume mounted"
        );

        Ok(Self {
            _init: init,
            host: Some(host),
            state,
            letter,
            cancel: request.cancel,
            drain_budget,
        })
    }

    /// The drive letter the volume took.
    #[must_use]
    pub fn letter(&self) -> &str {
        &self.letter
    }

    /// The shared per-mount state.
    #[must_use]
    pub fn state(&self) -> &Arc<AdapterState> {
        &self.state
    }

    /// The signal that fires when this volume's dispatcher dies abnormally.
    ///
    /// The process that owns the volume waits on it next to the unmount event:
    /// a mount whose driver was unloaded takes its letter down and exits 1
    /// instead of sitting there looking alive.
    #[must_use]
    pub fn dispatcher(&self) -> crate::state::DispatcherGone {
        self.state.dispatcher().clone()
    }

    /// True while the volume is up. false after [`MountedVolume::unmount`],
    /// including after a second one.
    #[must_use]
    pub fn is_mounted(&self) -> bool {
        self.host.is_some()
    }

    /// Take the volume down.
    ///
    /// idempotent: a second call reports `already_unmounted` and does nothing.
    /// nothing here waits without a budget, so an operation that will not
    /// finish cannot hang the unmount.
    pub fn unmount(&mut self) -> UnmountOutcome {
        let Some(mut host) = self.host.take() else {
            return UnmountOutcome {
                drained: true,
                already_unmounted: true,
            };
        };
        tracing::info!(mount = %self.state.mount_name(), letter = %self.letter, "unmounting");

        // the mount point goes first: applications lose the drive immediately,
        // and the driver stops handing us new requests
        host.unmount();
        // then the bridge: parked callers are released and anything arriving
        // now is refused instead of queueing behind a volume that is leaving
        self.state.shutdown();
        // work that was already admitted keeps running -- a write is never cut
        // in half -- so wait for it, bounded
        let drained = self
            .state
            .bridge()
            .is_none_or(|bridge| bridge.wait_idle(self.drain_budget));
        // nothing new may start inside the engine either
        self.cancel.cancel();
        host.stop();
        // dropping the host drains the framework's own async tasks: this is the
        // barrier that makes "no callback is in scope" true
        drop(host);

        if !drained {
            tracing::warn!(
                mount = %self.state.mount_name(),
                letter = %self.letter,
                "unmounted with work still inside the store; it will finish and drop its reply"
            );
        }
        UnmountOutcome {
            drained,
            already_unmounted: false,
        }
    }
}

impl Drop for MountedVolume {
    fn drop(&mut self) {
        let _ = self.unmount();
    }
}

impl MountState {
    /// The dispatcher has stopped. trip shutdown; the engine's token is
    /// permanent, so a remount builds a new engine rather than reusing this one.
    ///
    /// An *abnormal* stop also trips the volume's [`DispatcherGone`]: this
    /// callback is the only notice the process gets, and a mount whose driver
    /// vanished must end instead of parking on an unmount event that nobody
    /// will trip. A normal stop is a volume going down on purpose — an unmount
    /// or an interrupt already said so.
    pub(crate) fn dispatcher_stopped(&self, normally: bool) {
        if normally {
            tracing::info!(mount = %self.state().mount_name(), "dispatcher stopped");
        } else {
            tracing::warn!(
                mount = %self.state().mount_name(),
                "dispatcher stopped abnormally: the driver was unloaded or the volume failed"
            );
            self.state().dispatcher().trip();
        }
        // whatever the reason, the volume is going away: release everyone
        // parked on a reply and refuse what comes after
        self.state().shutdown();
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn a_busy_letter_and_a_missing_runtime_say_what_is_wrong() {
        let busy = MountError::Mount {
            letter: "S:".to_owned(),
            detail: "the drive is in use".to_owned(),
        };
        let text = busy.to_string();
        assert!(text.contains("S:"), "{text}");
        assert!(text.contains("in use"), "{text}");

        let missing = MountError::RuntimeUnavailable {
            status: 0xC000_00E9u32 as i32,
            detail: "WIN32(2)".to_owned(),
        };
        let text = missing.to_string();
        assert!(text.contains("WinFsp"), "{text}");
        assert!(text.contains("0xc00000e9"), "{text}");
    }
}
