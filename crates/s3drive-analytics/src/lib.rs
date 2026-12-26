//! Usage history and modelled cost for a storage pool.
//!
//! One responsibility: **read-only accounting over what the pool catalog already
//! recorded**. This crate opens no bucket, starts no timer, calls no provider and
//! writes only the per-member daily samples its own rollups take
//! (`physical_sampled`, `logical_bytes`, `files`). Everything else it answers
//! from the catalog tables, and every number it prints says where it came from.
//!
//! ## The honesty table is a type
//!
//! The table of "which figure may be added to which" is [`Figure`], not
//! prose. A figure carries its [`FigureSource`] and its measurement time, and the
//! only way to combine two of them is [`Figure::checked_add`], which refuses every
//! pair the table refuses:
//!
//! | figure | source | may be added to |
//! |---|---|---|
//! | logical usage (Σ `chunk_files.size`, live) | [`FigureSource::Catalog`] | itself |
//! | physical usage (piece bytes of the reachable chunks) | [`FigureSource::Indexed`] | itself, [`FigureSource::Reserved`] |
//! | a provider's own figure for the bucket | [`FigureSource::Reported`] | itself, and only across members |
//! | reserved bytes (reservations + unfinished uploads) | [`FigureSource::Reserved`] | [`FigureSource::Indexed`] |
//! | a configured capacity limit | [`FigureSource::Configured`] | itself |
//! | the local cache's accounting | [`FigureSource::Local`] | itself |
//!
//! There is deliberately no `Add` for [`Figure`]: `indexed + reported` does not
//! compile, so the mistake the table exists to prevent cannot be typed.
//!
//! ```compile_fail
//! use s3drive_analytics::{Figure, FigureSource};
//!
//! let used = Figure::new(10, FigureSource::Indexed, 0);
//! let billed = Figure::new(40, FigureSource::Reported, 0);
//! let _ = used + billed; // no Add: use Figure::checked_add, which refuses this pair
//! ```
//!
//! And the refusal, at runtime, names both sides rather than returning a number:
//!
//! ```
//! use s3drive_analytics::{Figure, FigureSource};
//!
//! let used = Figure::new(10, FigureSource::Indexed, 1_700_000_000_000);
//! let reserved = Figure::new(5, FigureSource::Reserved, 1_700_000_000_000);
//! let claimed = used.checked_add(reserved).expect("our own numbers add up");
//! assert_eq!(claimed.value, 15);
//!
//! let reported = Figure::new(40, FigureSource::Reported, 1_700_000_000_000);
//! let refused = claimed.checked_add(reported).expect_err("reported is not ours");
//! assert!(refused.to_string().contains("different questions"));
//! ```
//!
//! ## Cost is a model, not a bill
//!
//! [`CostModel`] is the operator's own `[pool.members.cost]` numbers applied to
//! our counters. Nothing here fetches a price page, reads a provider's invoice or
//! claims to know what a month will cost. A member with no stated price contributes
//! no number at all (`None`, never zero), and a pool whose prices are in two
//! currencies refuses to add them up ([`AnalyticsError::MixedCurrencies`]).
//!
//! ## What this crate does not know
//!
//! - **The capacity mode.** It lives in the configuration document, not in the
//!   catalog, so the usable-bytes allocation is the caller's (`pool capacity`
//!   knows the mode and the declared domains).
//! - **The cache.** Cached bytes are a per-mount number the cache crate owns; the
//!   caller passes it in as [`FigureSource::Local`], and it is never added to
//!   anything.
//!
//! ## Nothing here runs by itself
//!
//! [`chunk_rollup`], [`chunk_view`], [`chunk_history`] and [`prune`] are calls.
//! There is no daemon, no interval and no background thread: a `pool analytics`
//! invocation or an explicit maintenance pass decides when a day is sampled and
//! when old rows go.
//!
//! ## The chunk model is the only report
//!
//! The chunk tables are answered by [`chunk_view`], [`chunk_rollup`] and
//! [`chunk_history`], with the pending-work helpers [`chunk_gc_candidates`],
//! [`chunk_generations`] and [`chunk_open_transactions`] for `pool status`:
//! logical from live `chunk_files`, unique/physical from distinct reachable
//! chunks (live generations and active snapshots) through `s3drive_capacity`'s
//! one formula, pieces from the reachable `chunk_pieces` rows, and day traffic
//! from `counters_daily.files` and the traffic columns.

#![warn(missing_docs)]

mod chunk;
mod cost;
mod day;
mod error;
mod figure;
mod retention;
mod traffic;

pub use chunk::{
    ChunkAnalytics, ChunkDailyRow, ChunkDaySummary, ChunkGcSummary, ChunkMemberDay,
    chunk_gc_candidates, chunk_generations, chunk_history, chunk_open_transactions, chunk_rollup,
    chunk_view,
};
pub use cost::CostModel;
pub use day::{Day, MILLIS_PER_DAY};
pub use error::AnalyticsError;
pub use figure::{Figure, FigureSource, Money};
pub use retention::{DEFAULT_ANALYTICS_DAYS, prune};
pub use traffic::Traffic;
