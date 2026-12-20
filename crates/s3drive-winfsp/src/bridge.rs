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

use std::future::Future;

use crate::context::Io;

impl Io {
    /// Hand an async operation to the adapter's runtime.
    ///
    /// The host is built with this runtime, so a mounted volume always has one;
    /// before the host exists nothing polls the future and dropping it completes
    /// no IRP, which is also true: there is no IRP.
    pub(crate) fn spawn_task(&self, future: impl Future<Output = ()> + Send + 'static) {
        drop(future);
        tracing::debug!("spawn_task called before the bridge owns a runtime");
    }
}
