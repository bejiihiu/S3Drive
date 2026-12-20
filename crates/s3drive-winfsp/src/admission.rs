//! Admission control: how many operations may touch the store at once.
//!
//! three separate ceilings, and none of them is optional:
//!
//! - the driver's queue: `irp_capacity` on the volume bounds what WinFsp may
//!   hand us at all;
//! - the adapter's semaphore: sized from the global `max_concurrent_requests`
//!   configuration, bounding how many operations may be inside the store
//!   together;
//! - the runtime's worker count: fixed and explicit, never "one" and never
//!   "however many cores there are right now".
//!
//! the offered load is bounded because there is no `tokio::spawn` per request
//! without a permit: when the semaphore is empty the caller waits, and a caller
//! that waits past its deadline gets `STATUS_IO_TIMEOUT`. backpressure is
//! returned as a status, never absorbed as memory growth.
//!
//! the honest caveat: the engine calls sqlite synchronously inside async
//! functions, so a slow index operation occupies a worker for its duration. that
//! is why the worker count is a small fixed number with the semaphore in front
//! of it, and why a saturated runtime turns into a timeout at the deadline
//! instead of an invisible hang.
