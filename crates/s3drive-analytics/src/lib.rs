//! Usage history and modelled cost for a storage pool.
//!
//! One responsibility: **read-only accounting over what the pool catalog already
//! recorded**. This crate opens no bucket, starts no timer, calls no provider and
//! writes exactly one thing — the daily `physical_sampled` figure it samples
//! itself. Everything else it answers from `objects`, `locations`, `multipart`,
//! `journal`, `capacity` and `counters_daily`, and every number it prints says
//! where it came from.
//!
//! ## The honesty table is a type
//!
//! The design's table of "which figure may be added to which" is [`Figure`], not
//! prose. A figure carries its [`FigureSource`] and its measurement time, and the
//! only way to combine two of them is [`Figure::checked_add`], which refuses every
//! pair the table refuses:
//!
//! | figure | source | may be added to |
//! |---|---|---|
//! | logical usage (Σ `objects.size`, live) | [`FigureSource::Catalog`] | itself |
//! | physical usage (Σ `locations.member_size`) | [`FigureSource::Indexed`] | itself, [`FigureSource::Reserved`] |
//! | a provider's own figure for the bucket | [`FigureSource::Reported`] | itself, and only across members |
//! | reserved bytes (reservations + unfinished parts) | [`FigureSource::Reserved`] | [`FigureSource::Indexed`] |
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
//!   catalog, so [`PoolAnalytics::available`] is the quota-mode arithmetic over the
//!   configured per-member limits. A `provider` or `virtual` pool has to be asked
//!   through `pool capacity`, which knows the mode.
//! - **Yesterday's logical usage.** `counters_daily` stores the physical sample and
//!   the traffic counters; a past day's logical byte count and object count are not
//!   in the catalog, so the history table shows what was stored and the *current*
//!   logical figure comes from the live catalog.
//! - **The cache.** Cached bytes are a per-mount number the cache crate owns; the
//!   caller passes it in as [`FigureSource::Local`], and it is never added to
//!   anything.
//!
//! ## Nothing here runs by itself
//!
//! [`rollup`], [`view`] and [`prune`] are calls. There is no daemon, no interval and
//! no background thread: a `pool analytics` invocation or an explicit maintenance
//! pass decides when a day is sampled and when old rows go.

#![warn(missing_docs)]

mod cost;
mod day;
mod error;
mod figure;
mod read;
mod retention;
mod rollup;
mod traffic;
mod view;

pub use cost::CostModel;
pub use day::{Day, MILLIS_PER_DAY};
pub use error::AnalyticsError;
pub use figure::{Figure, FigureSource, Money};
pub use retention::{DEFAULT_ANALYTICS_DAYS, prune};
pub use rollup::{DailyRow, MemberDay, rollup};
pub use traffic::Traffic;
pub use view::{DaySummary, PoolAnalytics, ViewRequest, view};
