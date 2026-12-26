//! Choosing a member: the hard filters, the integer score, the seven strategies
//! and the directory rules.
//!
//! `s3drive-pool` owns the vocabulary and the policy document; this crate is the
//! one implementation of its [`Placement`](s3drive_pool::Placement) and
//! [`PiecePlacement`](s3drive_pool::PiecePlacement) traits. The decision is a
//! pure function of the request, the candidate list and the engine's own
//! configuration (policy, reserved prefix, control member, epoch): no clock, no
//! I/O, no database, no RNG, no counter behind an atomic. The same three inputs
//! give the same member twice, on this host and on any other.
//!
//! The piece chooser (`choose_piece`) shares the filters, score, strategies and
//! tie-breaks with the object chooser; its spread key is the derived chunk key
//! (so EC shards spread differently) and its domain guard refuses a candidate
//! whose failure domain is in `exclude_domains` as `Filter::DomainExcluded`.
//!
//! # The order of operations
//!
//! 1. **Resolve the rule.** A path under the pool's reserved prefix
//!    answers [`RuleRef::Reserved`](s3drive_pool::RuleRef::Reserved) and goes to
//!    the pinned control member; otherwise the longest matching rule wins, the
//!    policy default applies when no rule matches, and a request with no path
//!    answers `RuleRef::Default` with the strategy the caller resolved.
//! 2. **Hard filters.** Never scored: a member that fails one is not a
//!    worse choice, it is not a choice. Every filter that fired is reported, so
//!    "nothing fits" says which thing was wrong with how many members.
//! 3. **Score the survivors** in integers and take the highest; ties go
//!    to more free space, then to the lower measured latency, then to the lower
//!    member id.
//!
//! # Integer arithmetic only
//!
//! Every norm is an integer in `0..=1_000_000` ([`SCORE_SCALE`] is one millionth,
//! the scale every norm is expressed in) and a score is the weighted sum of norms
//! whose coefficients add up to 1000, so a score is an integer in
//! `0..=1000 * SCORE_SCALE` plus at most 128 from the spread jitter. No float
//! appears anywhere: a float comparison is not reproducible across machines and
//! would make "the same inputs give the same member" a hope rather than a fact.
//!
//! # Spread is a hash, not a die
//!
//! Two strategies need to spread work rather than to prefer a member:
//! [`Balanced`](s3drive_pool::Strategy::Balanced) when the members are equally
//! good, and [`RoundRobin`](s3drive_pool::Strategy::RoundRobin) always. Both
//! derive it from `blake3(key ‖ epoch)` — see [`spread_hash`] — instead of a
//! counter or an RNG.
//! The consequences are the point: a retried decision lands on the same member,
//! a replayed decision on another host lands on the same member, and nothing has
//! to be remembered between calls. `balanced` mixes its hash in as a jitter of at
//! most 128 score units, which is smaller than the smallest difference one unit of
//! any norm can make — so it settles near-exact ties and can never overrule a
//! recorded preference.
//!
//! # The seven strategies
//!
//! | strategy | promise |
//! |---|---|
//! | [`Balanced`](s3drive_pool::Strategy::Balanced) (default) | spread by free space, avoid slow members, prefer less loaded |
//! | [`Weighted`](s3drive_pool::Strategy::Weighted) | a member with weight 2 gets roughly twice the bytes |
//! | [`LeastUsed`](s3drive_pool::Strategy::LeastUsed) | new bytes go to the member with the most headroom proportionally |
//! | [`RoundRobin`](s3drive_pool::Strategy::RoundRobin) | strict rotation across eligible members |
//! | [`CostAware`](s3drive_pool::Strategy::CostAware) | the cheapest stated price wins; a member that states none is skipped, and if nobody states one the call is `CostDataMissing` |
//! | [`LatencyAware`](s3drive_pool::Strategy::LatencyAware) | the fastest measured member wins; an unmeasured member is neutral, not guessed fast |
//! | [`Affinity`](s3drive_pool::Strategy::Affinity) | this directory lives on that member — and nothing else, or the mask says why it could not |
//!
//! Two of the seven need a fact the caller supplies: a price, or a measured
//! latency. A pool whose document asks for one of them and has no such fact refuses
//! to load (`s3drive-pool`), because a strategy that silently becomes another
//! strategy is a lie about what it does. Nothing in the product measures latency
//! yet, so `latency-aware` is refused everywhere today; this crate still scores it
//! correctly for a caller that has the samples.
//!
//! # What this crate deliberately does not do
//!
//! - **An overwrite is not a placement decision.** The store answers one
//!   with `PlacementDecision::in_place`. If an overwrite request is handed here
//!   anyway, the answer is the one member that already holds a copy of the
//!   object; two such members are refused (an empty mask, which the pool crate
//!   documents as "a caller bug, not a full pool") rather than guessed between,
//!   because the wrong guess forks the file.
//! - **The member ceilings are the caller's arithmetic.** `max_object_bytes`
//!   arrives already folded from multipart support, the part ceiling and the
//!   member's declared maximum, so "the object is over the ceiling",
//!   "multipart is required but unsupported" and "the part limit is exceeded"
//!   are one number and one filter name here rather than three vocabularies for
//!   the same fact.
//! - **Latency has no producer yet.** The candidate carries an EWMA field and
//!   nothing in the product fills it, so `latency-aware` is a strategy this crate
//!   can score but no pool can honestly ask for.
//! - **Capacity is the ledger's answer.** `free` arrives as the admission budget
//!   (limits, reservations and the reserve floor already applied by
//!   `s3drive-capacity`), so no second copy of that formula lives here.
//!
//! ```
//! use s3drive_pool::{
//!     MemberHealth, MemberId, MemberLifecycle, ConditionalWriteSupport, Placement,
//!     PlacementCandidate, PlacementPolicy, PlacementRequest, Strategy,
//! };
//! use s3drive_placement::PlacementEngine;
//! use s3drive_core::ObjectKey;
//!
//! let engine = PlacementEngine::new(PlacementPolicy::new(Strategy::Balanced)).expect("policy");
//! let key = ObjectKey::new("objects/018f0a").expect("key");
//! let request = PlacementRequest::new_object(&key, 1024);
//! let members = [
//!     PlacementCandidate {
//!         id: MemberId::new("aws").expect("id"),
//!         health: MemberHealth::Healthy,
//!         lifecycle: MemberLifecycle::Attached,
//!         free: 2_000,
//!         total: Some(10_000),
//!         weight: 1,
//!         latency_ema_micros: None,
//!         cost_micros_per_gib_month: None,
//!         max_object_bytes: u64::MAX,
//!         multipart: true,
//!         conditional_writes: ConditionalWriteSupport::Confirmed,
//!         current_copies: 0,
//!     },
//!     PlacementCandidate {
//!         id: MemberId::new("r2").expect("id"),
//!         health: MemberHealth::Healthy,
//!         lifecycle: MemberLifecycle::Attached,
//!         free: 9_000,
//!         total: Some(10_000),
//!         weight: 1,
//!         latency_ema_micros: None,
//!         cost_micros_per_gib_month: None,
//!         max_object_bytes: u64::MAX,
//!         multipart: true,
//!         conditional_writes: ConditionalWriteSupport::Confirmed,
//!         current_copies: 0,
//!     },
//! ];
//!
//! let decision = engine.choose(&request, &members).expect("a member fits");
//! assert_eq!(decision.member.as_str(), "r2"); // nine times the headroom wins
//! assert_eq!(decision.candidates, 2);
//! ```

#![warn(missing_docs)]

mod engine;
mod filter;
mod piece;
mod score;
mod spread;

#[cfg(test)]
mod tests_support;

pub use engine::PlacementEngine;
pub use filter::{FilterReport, apply_filters, apply_piece_filters};
pub use score::SCORE_SCALE;
pub use spread::spread_hash;
