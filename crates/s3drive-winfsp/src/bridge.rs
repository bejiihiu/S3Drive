//! The dispatcher-to-runtime bridge, and `spawn_task`.
//!
//! shape, from the spike that proved it on a live mount:
//!
//! - a bounded `mpsc` queue of requests, capacity fixed at configuration time;
//! - one receiver task that takes a request and spawns the work, so a slow
//!   request never blocks the queue behind it;
//! - a reply channel per request, whose receiver is the dispatcher thread;
//! - a shutdown signal that closes the queue and trips the engine's token.
//!
//! three rules keep it from deadlocking:
//!
//! 1. no `block_on` anywhere. the synchronous side only ever parks on a
//!    channel, and the spike's log shows the hop actually happening
//!    (dispatcher thread -> runtime worker -> reply);
//! 2. never send a request from inside the runtime. the receive loop only calls
//!    the engine, never the bridge, or a task waiting for work would occupy the
//!    worker the work needs;
//! 3. every hop carries a deadline, and the dispatcher waits with
//!    `recv_timeout`. on expiry the callback returns `STATUS_IO_TIMEOUT` and
//!    the task finishes into a dropped reply, which is safe because the
//!    synchronous callbacks own no kernel buffer beyond the call.
//!
//! `spawn_task` is the async side: the framework hands it the read, write and
//! listing futures, and it hands them to the same runtime.
//!
//! the concurrency budget (permits, queue capacity, per-class deadlines) lives
//! in [`crate::admission`]; this module is only the hop.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use s3drive_fs::FsError;
use tokio::runtime::{Handle, Runtime};
use tokio::sync::{OwnedSemaphorePermit, mpsc};
use tokio_util::sync::CancellationToken;
use windows::Win32::Foundation::{NTSTATUS, STATUS_IO_TIMEOUT};

use crate::admission::{Admission, BridgeConfig, Class};
use crate::context::Io;
use crate::ntstatus::{AdapterError, fsp, status_for, status_for_adapter};

/// Releases one parked caller when the bridge goes down.
type Waiter = (u64, Box<dyn Fn() + Send>);
/// Everything currently parked on a reply.
type Waiters<'a> = MutexGuard<'a, Vec<Waiter>>;

/// What went wrong on the hop, as opposed to inside the engine.
#[derive(Debug, thiserror::Error)]
pub enum BridgeError {
    /// The caller's deadline expired. the work is left to finish on its own.
    #[error("{operation} exceeded the adapter deadline")]
    Deadline {
        /// Operation that ran out of time, for the trace.
        operation: &'static str,
    },
    /// The queue had no room, so the request was never admitted.
    #[error("the request queue is full and {operation} was refused")]
    Saturated {
        /// Operation that found no room, for the trace.
        operation: &'static str,
    },
    /// The volume is going away: either the queue closed or the caller was
    /// released by a shutdown.
    #[error("the volume is shutting down")]
    ShuttingDown,
    /// The adapter never managed to start its runtime, so nothing can run.
    #[error("the adapter runtime is unavailable")]
    RuntimeUnavailable,
    /// The engine answered with a failure.
    #[error(transparent)]
    Engine(#[from] FsError),
}

impl BridgeError {
    /// The status an application sees.
    pub(crate) fn status(&self) -> NTSTATUS {
        match self {
            Self::Deadline { operation } => {
                status_for_adapter(&AdapterError::Deadline { operation })
            }
            // a full queue is "come back later", and the deadline is what the
            // caller was already waiting on
            Self::Saturated { .. } => STATUS_IO_TIMEOUT,
            Self::ShuttingDown => status_for_adapter(&AdapterError::ShuttingDown),
            Self::RuntimeUnavailable => status_for_adapter(&AdapterError::Unsupported {
                what: "the adapter runtime is unavailable",
            }),
            Self::Engine(error) => status_for(error),
        }
    }

    /// The same status, as the error the winfsp traits expect.
    pub(crate) fn fsp(&self) -> winfsp::FspError {
        fsp(self.status())
    }
}

/// One request waiting for a permit, with the deadline its caller gave it.
struct Job {
    deadline: Instant,
    work: Pin<Box<dyn Future<Output = ()> + Send>>,
}

/// The dispatcher-to-runtime hop of one mounted volume.
///
/// hand out `Arc`s of it, never clones: the struct owns the runtime it built,
/// and a bridge attached to somebody else's runtime (tests) owns nothing.
pub struct Bridge {
    runtime: Option<Runtime>,
    handle: Handle,
    queue: mpsc::Sender<Job>,
    admission: Arc<Admission>,
    shutdown: CancellationToken,
    /// Callers parked on a reply, so shutdown can release them instead of
    /// letting each one sit until its own deadline.
    waiters: Mutex<Vec<Waiter>>,
    next_waiter: AtomicU64,
}

impl Bridge {
    /// Build the runtime this mount will use, and start the receive loop.
    ///
    /// # Errors
    ///
    /// the runtime refuses to start (no threads, no host timers).
    pub fn start(config: BridgeConfig) -> std::io::Result<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(config.worker_threads.max(1))
            .thread_name("s3drive-adapter")
            .enable_all()
            .build()?;
        let mut bridge = Self::attach(runtime.handle().clone(), config);
        bridge.runtime = Some(runtime);
        Ok(bridge)
    }

    /// The channels, the admission gate and the receive loop, over a runtime
    /// somebody else owns and drives.
    pub(crate) fn attach(handle: Handle, config: BridgeConfig) -> Self {
        let admission = Arc::new(Admission::new(config.admission_limit));
        let (queue, incoming) = mpsc::channel(config.queue_capacity.max(1));
        let shutdown = CancellationToken::new();
        let loop_handle = handle.clone();
        let loop_admission = Arc::clone(&admission);
        let loop_shutdown = shutdown.clone();
        handle.spawn(drain(incoming, loop_admission, loop_shutdown, loop_handle));
        Self {
            runtime: None,
            handle,
            queue,
            admission,
            shutdown,
            waiters: Mutex::new(Vec::new()),
            next_waiter: AtomicU64::new(1),
        }
    }

    /// How many operations this bridge lets into the store together.
    #[must_use]
    pub fn admission_limit(&self) -> usize {
        self.admission.limit()
    }

    /// Run `future` on the runtime and park this thread until it answers.
    ///
    /// the caller must be a WinFsp dispatcher thread, never a runtime worker:
    /// a task that parks waiting for work that needs a worker is the
    /// self-starvation the deadline only papers over.
    ///
    /// # Errors
    ///
    /// [`BridgeError::Deadline`] when the class deadline passes,
    /// [`BridgeError::Saturated`] when the queue is full,
    /// [`BridgeError::ShuttingDown`] when the volume is going away, or the
    /// engine's own failure.
    pub fn submit<T, F>(
        &self,
        operation: &'static str,
        class: Class,
        work: F,
    ) -> Result<T, BridgeError>
    where
        T: Send + 'static,
        F: Future<Output = Result<T, FsError>> + Send + 'static,
    {
        self.submit_within(operation, class.deadline(), work)
    }

    /// [`Bridge::submit`] with an explicit budget. the tests need a deadline
    /// short enough to watch expire, and io needs a class it did not define.
    ///
    /// # Errors
    ///
    /// as [`Bridge::submit`].
    pub(crate) fn submit_within<T, F>(
        &self,
        operation: &'static str,
        limit: Duration,
        work: F,
    ) -> Result<T, BridgeError>
    where
        T: Send + 'static,
        F: Future<Output = Result<T, FsError>> + Send + 'static,
    {
        if self.shutdown.is_cancelled() {
            return Err(BridgeError::ShuttingDown);
        }
        if Handle::try_current().is_ok() {
            tracing::debug!(
                operation,
                "bridge submit from a runtime thread; only the deadline stands between this and self-starvation"
            );
        }
        let deadline = deadline_from(limit);
        let (reply, answers) = std::sync::mpsc::channel();
        let kick = reply.clone();
        let waiter = self.next_waiter.fetch_add(1, Ordering::Relaxed);
        self.waiters().push((
            waiter,
            Box::new(move || {
                let _ = kick.send(Err(BridgeError::ShuttingDown));
            }),
        ));

        let job = Job {
            deadline,
            work: Box::pin(async move {
                // a dropped receiver means the caller gave up: that is the
                // timeout path, and it is fine
                let _ = reply.send(work.await.map_err(BridgeError::from));
            }),
        };
        let queued = match self.queue.try_send(job) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Full(_)) => Err(BridgeError::Saturated { operation }),
            Err(mpsc::error::TrySendError::Closed(_)) => Err(BridgeError::ShuttingDown),
        };
        let outcome = match queued {
            Ok(()) => wait_for(&answers, deadline, operation),
            Err(error) => Err(error),
        };
        self.waiters().retain(|(id, _)| *id != waiter);
        outcome
    }

    /// Take an admission permit on the async path.
    ///
    /// the async vtable already runs on the runtime, so it does not hop; it
    /// still has to earn a permit before touching the store, and a caller that
    /// waits past its deadline gets a timeout instead of a longer wait.
    ///
    /// # Errors
    ///
    /// [`BridgeError::Deadline`] when the gate stays closed for the whole
    /// budget, [`BridgeError::ShuttingDown`] when the volume is going away.
    pub(crate) async fn admit(&self, limit: Duration) -> Result<OwnedSemaphorePermit, BridgeError> {
        if self.shutdown.is_cancelled() {
            return Err(BridgeError::ShuttingDown);
        }
        self.admission.acquire(limit).await
    }

    /// Hand a task to the runtime and forget about it.
    ///
    /// this is `spawn_task`'s body and the close path: whatever the future
    /// completes (an IRP, a handle release) is the future's business, and
    /// nobody waits on the join handle.
    pub fn spawn<F>(&self, future: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        drop(self.handle.spawn(future));
    }

    /// Close the queue and release every caller still parked on it.
    ///
    /// work that already started keeps running: a write is never cut in half,
    /// and its reply goes to a receiver that no longer cares.
    pub fn shutdown(&self) {
        self.shutdown.cancel();
        let waiters = std::mem::take(&mut *self.waiters());
        for (_, kick) in waiters {
            kick();
        }
    }

    fn waiters(&self) -> Waiters<'_> {
        self.waiters
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl Drop for Bridge {
    fn drop(&mut self) {
        self.shutdown.cancel();
        if let Some(runtime) = self.runtime.take() {
            // dropping a runtime from a runtime worker panics, and the last
            // reference can well be dropped by a task that finished after the
            // mount went away
            runtime.shutdown_background();
        }
    }
}

impl Io {
    /// Hand an async operation to the adapter's runtime.
    ///
    /// the host is built with this runtime, so a mounted volume always has one;
    /// without it there is no executor to complete the IRP and the operation
    /// would hang, which is why the failure is logged at error level.
    pub(crate) fn spawn_task(&self, future: impl Future<Output = ()> + Send + 'static) {
        match self.state.bridge() {
            Some(bridge) => bridge.spawn(future),
            None => tracing::error!(
                mount = %self.state.mount_name(),
                "spawn_task without an adapter runtime; the operation never completes"
            ),
        }
    }
}

/// The receive loop: one request in, one task out.
async fn drain(
    mut incoming: mpsc::Receiver<Job>,
    admission: Arc<Admission>,
    shutdown: CancellationToken,
    handle: Handle,
) {
    loop {
        let job = tokio::select! {
            biased;
            () = shutdown.cancelled() => break,
            job = incoming.recv() => match job {
                Some(job) => job,
                None => break,
            },
        };
        // the caller may have given up while this waited in the queue; the
        // store does not need to be touched for a reply nobody reads
        if Instant::now() >= job.deadline {
            continue;
        }
        let Some(permit) = admission.hold(&shutdown).await else {
            break;
        };
        if Instant::now() >= job.deadline {
            drop(permit);
            continue;
        }
        handle.spawn(async move {
            let _permit = permit;
            job.work.await;
        });
    }
}

fn wait_for<T>(
    answers: &std::sync::mpsc::Receiver<Result<T, BridgeError>>,
    deadline: Instant,
    operation: &'static str,
) -> Result<T, BridgeError> {
    let budget = deadline.saturating_duration_since(Instant::now());
    match answers.recv_timeout(budget) {
        Ok(outcome) => outcome,
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => Err(BridgeError::Deadline { operation }),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => Err(BridgeError::ShuttingDown),
    }
}

fn deadline_from(limit: Duration) -> Instant {
    Instant::now()
        .checked_add(limit)
        .unwrap_or_else(Instant::now)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use std::sync::atomic::{AtomicBool, AtomicUsize};
    use std::thread;

    use super::*;

    /// A runtime the test drives by hand: `current_thread` has no scheduler of
    /// its own, so one parked thread `block_on`s a sleep and that is enough to
    /// run the loop and every task it spawns.
    fn current_thread() -> Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    /// Bounded wait on an observable flag, no `sleep`-then-assert.
    fn wait_until(what: &str, mut ready: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if ready() {
                return;
            }
            thread::sleep(Duration::from_millis(5));
        }
        panic!("timed out waiting for {what}");
    }

    #[test]
    fn a_request_comes_back_with_its_answer_from_the_runtime() {
        let runtime = current_thread();
        let bridge = Bridge::attach(runtime.handle().clone(), BridgeConfig::default());
        let caller = thread::current().id();
        thread::scope(|scope| {
            scope.spawn(|| {
                runtime.block_on(async { tokio::time::sleep(Duration::from_secs(1)).await })
            });
            let value = bridge
                .submit_within("answer", Duration::from_secs(5), async move {
                    // the hop really happened: this is not the caller's thread
                    assert_ne!(thread::current().id(), caller);
                    Ok(41 + 1)
                })
                .unwrap();
            assert_eq!(value, 42);
        });
    }

    #[test]
    fn an_expired_deadline_returns_and_the_work_still_finishes() {
        let runtime = current_thread();
        let bridge = Bridge::attach(runtime.handle().clone(), BridgeConfig::default());
        let finished = Arc::new(AtomicBool::new(false));
        let ran = Arc::clone(&finished);
        thread::scope(|scope| {
            scope.spawn(|| {
                runtime.block_on(async { tokio::time::sleep(Duration::from_secs(2)).await })
            });
            let started = Instant::now();
            let outcome = bridge.submit_within("slow", Duration::from_millis(20), async move {
                tokio::time::sleep(Duration::from_millis(150)).await;
                ran.store(true, Ordering::SeqCst);
                Ok(())
            });
            assert!(matches!(outcome, Err(BridgeError::Deadline { .. })));
            assert!(
                started.elapsed() < Duration::from_millis(140),
                "the caller waited for the work instead of for its deadline"
            );
            // the work is never cut in half; its reply goes nowhere
            wait_until("the abandoned task to finish", || {
                finished.load(Ordering::SeqCst)
            });
        });
    }

    #[test]
    fn shutdown_releases_a_caller_that_is_still_waiting() {
        let runtime = current_thread();
        let bridge = Bridge::attach(runtime.handle().clone(), BridgeConfig::default());
        let running = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&running);
        thread::scope(|scope| {
            scope.spawn(|| {
                runtime.block_on(async { tokio::time::sleep(Duration::from_secs(1)).await })
            });
            let waiter = scope.spawn(|| {
                bridge.submit_within("long", Duration::from_secs(30), async move {
                    flag.store(true, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_secs(30)).await;
                    Ok(())
                })
            });
            wait_until("the request to start running", || {
                running.load(Ordering::SeqCst)
            });
            let started = Instant::now();
            bridge.shutdown();
            let outcome = waiter.join().unwrap();
            assert!(matches!(outcome, Err(BridgeError::ShuttingDown)));
            assert!(
                started.elapsed() < Duration::from_secs(1),
                "shutdown did not release the parked caller"
            );
            // and nothing new sneaks in behind it
            assert!(matches!(
                bridge.submit_within("after", Duration::from_secs(1), async { Ok(()) }),
                Err(BridgeError::ShuttingDown)
            ));
        });
    }

    #[test]
    fn a_bridge_nobody_drives_answers_at_the_deadline_instead_of_hanging() {
        let runtime = current_thread();
        let bridge = Bridge::attach(runtime.handle().clone(), BridgeConfig::default());
        // no pump at all: the loop never runs, and the deadline is the only
        // thing between the caller and a hung thread
        let outcome =
            bridge.submit_within("nobody-home", Duration::from_millis(10), async { Ok(1) });
        assert!(matches!(outcome, Err(BridgeError::Deadline { .. })));
    }

    #[test]
    fn a_job_that_waited_past_its_deadline_never_reaches_the_store() {
        let runtime = current_thread();
        let bridge = Bridge::attach(
            runtime.handle().clone(),
            BridgeConfig::default().with_admission_limit(1),
        );
        let touched = Arc::new(AtomicUsize::new(0));
        thread::scope(|scope| {
            scope.spawn(|| {
                runtime.block_on(async { tokio::time::sleep(Duration::from_secs(1)).await })
            });
            let holder = Arc::clone(&touched);
            // take the only permit and sit on it
            let first = scope.spawn(|| {
                bridge.submit_within("holder", Duration::from_secs(5), async move {
                    holder.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(120)).await;
                    Ok(())
                })
            });
            wait_until("the holder to run", || touched.load(Ordering::SeqCst) == 1);
            let started = Instant::now();
            let late_flag = Arc::clone(&touched);
            let late = bridge.submit_within("late", Duration::from_millis(10), async move {
                late_flag.fetch_add(1, Ordering::SeqCst);
                Ok(())
            });
            assert!(matches!(late, Err(BridgeError::Deadline { .. })));
            assert!(started.elapsed() < Duration::from_millis(100));
            assert!(first.join().unwrap().is_ok());
            // the late request was dropped in the queue, it never ran
            assert_eq!(touched.load(Ordering::SeqCst), 1);
        });
    }
}
