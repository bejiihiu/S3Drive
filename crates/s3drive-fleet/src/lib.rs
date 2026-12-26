//! One pool's member transports and what we know about them.
//!
//! A pool volume does not talk to members through a catalog or a placement engine: that
//! is the chunk store's job. What it needs underneath is the fleet — one
//! [`ObjectStore`](s3drive_storage::ObjectStore) per configured member, what each
//! adapter says it can do, the observed health and lifecycle of each member, the pinned
//! control member, and a live reload that swaps the member set without a remount.
//!
//! This crate owns no rows and no routing. It is the transport layer: give it
//! [`MemberStore`]s (built from a pool description and real adapters), ask it for a
//! member or for the synth­esised capabilities, feed it what calls observed. A reload
//! is all-or-nothing: the new member set, pool description and epoch appear together
//! behind one pointer swap, and a refused document leaves the old one untouched.
//!
//! Health is [`HealthTracker`]'s sample-based EWMA plus the runtime facts of
//! [`MemberRuntime`], never a timer: the caller passes [`HealthOutcome`]s and reads a
//! [`MemberHealth`]. Lifecycle only moves through
//! [`MemberStore::advance_lifecycle`], which delegates to the legal-transition table in
//! `s3drive-pool`.
//!
//! Capabilities are a routing promise, not a wish: see [`synthesise`] and its module
//! docs for the per-field rule.

#![warn(missing_docs)]

mod caps;
mod fleet;
mod health;
mod member;
mod reload;

pub use caps::{MemberFacts, synthesise};
pub use fleet::{Fleet, FleetBuilder, FleetError};
pub use health::FailureKind;
pub use member::MemberStore;
pub use reload::{FleetDocument, PoolReloader, RELOAD_EVERY_MS, ReloadError, ReloadReport};
pub use s3drive_pool::{
    ErrorKind, HealthConfig, HealthConfigError, HealthOutcome, HealthTracker, LifecycleError,
    MemberHealth, MemberLifecycle, MemberRuntime,
};
