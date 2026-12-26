//! Running a list of moves (and drops) and saying what happened to each one.
//!
//! One place executes moves for every verb that needs bytes to travel: `rebalance`
//! moves an over-full member's objects and deletes its redundant copies, `repair`
//! writes a copy of an object that lost one, `drain` empties a member on its way
//! out. The difference between them is a [`MoveKind`] and where the requests came
//! from, and nothing else, because a mover that sent a repair down a second code
//! path would be a second place the "source goes only after the destination is
//! proven" rule could be broken. Drops ride the same throttle and the same
//! operation budget, and never spend the byte budget.
//!
//! ## What a run promises
//!
//! - **the byte and operation budgets stop it clean**: a run that has spent its
//!   budget stops before the next move starts and says what is left, so the next
//!   invocation continues from the catalog rather than from memory;
//! - **no blind retry**: a move that fails is reported and the run carries on to
//!   the next object. A `VersionMoved` is not a failure of the object but of the
//!   plan -- the file was overwritten while the bytes were in flight -- so it is
//!   reported as "re-plan" and the next plan picks the object up;
//! - **every line is one object**: a key, what happened, and what it cost, handed
//!   to the caller as it happens so a long run does not look dead.

use std::collections::BTreeSet;

use s3drive_rebalancer::{
    DropOutcome, DropRequest, MoveError, MoveKind, MoveOutcome, MoveRequest, Throttle,
    ThrottleConfig, execute_drop, execute_move,
};
use tokio_util::sync::CancellationToken;

use super::store::Store;
use crate::error::CliError;

/// How one run is bounded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Budget {
    /// The largest number of operations this run may start.
    pub max_moves: usize,
    /// The largest number of bytes this run may move.
    pub max_bytes: u64,
}

impl Default for Budget {
    fn default() -> Self {
        // the rebalancer's documented run budgets: 1000 operations, 50 GiB
        Self {
            max_moves: s3drive_rebalancer::DEFAULT_MAX_MOVES,
            max_bytes: s3drive_rebalancer::DEFAULT_MAX_BYTES,
        }
    }
}

/// What one run did, in counters a report can print.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct TransferReport {
    /// moves that finished (the source is gone, or the copy is in place).
    pub done: u64,
    /// moves that failed; each has a line saying why.
    pub failed: u64,
    /// objects whose revision moved under the run: the next plan owns them.
    pub replan: u64,
    /// requests that were not started because a budget ran out.
    pub left: u64,
    /// bytes read off the members (source reads and read-backs).
    pub bytes_read: u64,
    /// bytes handed to a destination member.
    pub bytes_written: u64,
    /// member calls this run made.
    pub requests: u64,
    /// drops that finished (the copy is gone, or its row was already gone).
    pub drops_done: u64,
    /// drops that failed or were refused; each has a line saying why.
    pub drops_failed: u64,
    /// drops not started because the operation budget ran out.
    pub drops_left: u64,
    /// bytes freed by drops this run.
    pub bytes_freed: u64,
    /// member calls drops this run made (one delete each).
    pub drop_requests: u64,
    /// members that refused or did not answer during the run.
    pub degraded: BTreeSet<String>,
    /// why the run stopped early, when it did.
    pub stopped: Option<String>,
}

impl TransferReport {
    /// The closing line: what moved, what it cost, and what is left.
    pub(crate) fn summary(&self, kind: MoveKind) -> String {
        let verb = match kind {
            MoveKind::Move => "move",
            MoveKind::Replicate => "copy",
        };
        let attempted = self.done + self.failed + self.replan;
        let mut out = format!(
            "summary:  {attempted} {verb}(s) attempted: {} done, {} failed, {} for the next plan; \
             {} left unstarted\n",
            self.done, self.failed, self.replan, self.left
        );
        out.push_str(&format!(
            "          bytes read {}, written {}, {} request(s)\n",
            crate::cache::human_bytes(self.bytes_read),
            crate::cache::human_bytes(self.bytes_written),
            self.requests
        ));
        if let Some(reason) = &self.stopped {
            out.push_str(&format!("          stopped: {reason}\n"));
        }
        if self.degraded.is_empty() {
            out.push_str("          no member degraded during this run\n");
        } else {
            out.push_str(&format!(
                "          degraded during this run: {}\n",
                self.degraded.iter().cloned().collect::<Vec<_>>().join(", ")
            ));
        }
        out
    }

    /// The drops' own counters: what was freed and what it cost, never mixed with
    /// the moves' byte counters.
    pub(crate) fn drops_summary(&self) -> String {
        let attempted = self.drops_done + self.drops_failed;
        let mut out = format!(
            "drops:    {attempted} drop(s) attempted: {} done, {} failed, {} left unstarted; \
             bytes freed {}, {} request(s)\n",
            self.drops_done,
            self.drops_failed,
            self.drops_left,
            crate::cache::human_bytes(self.bytes_freed),
            self.drop_requests
        );
        if let Some(reason) = &self.stopped {
            out.push_str(&format!("          stopped: {reason}\n"));
        }
        out
    }
}

/// Execute `requests` one at a time, paced by the byte throttle.
///
/// `progress` is called with every line as it happens: a run over a large pool
/// must not look dead for ten minutes. The same lines are in the report, so a
/// test can assert on them without a terminal.
///
/// # Errors
///
/// a throttle that cannot be built from its config. Everything a *move* can refuse
/// is reported in the [`TransferReport`] instead: one bad object must not throw
/// away the work the others did.
pub(crate) async fn run(
    store: &Store,
    requests: &[MoveRequest],
    kind: MoveKind,
    budget: Budget,
    progress: &dyn Fn(&str),
) -> Result<TransferReport, CliError> {
    run_with_drops(store, requests, &[], kind, budget, progress).await
}

/// Execute drops, then moves, under one throttle and one operation budget.
///
/// Drops go first: the plan prefers them over moves because not writing a byte is
/// cheaper than moving one, and a drop spends the operation budget (`--max-moves`)
/// but never the byte budget (`--max-bytes`). One throttle paces both, so the two
/// halves of a run cannot each think they own the whole budget.
///
/// # Errors
///
/// a throttle that cannot be built from its config; one drop or move that refuses
/// is reported in the [`TransferReport`] and the run carries on.
pub(crate) async fn run_with_drops(
    store: &Store,
    requests: &[MoveRequest],
    drops: &[DropRequest],
    kind: MoveKind,
    budget: Budget,
    progress: &dyn Fn(&str),
) -> Result<TransferReport, CliError> {
    let mut report = TransferReport::default();
    let cancel = CancellationToken::new();
    let op_cap = u64::try_from(budget.max_moves).unwrap_or(u64::MAX);
    let throttle =
        Throttle::new(ThrottleConfig::default().with_max_ops(op_cap)).map_err(|error| {
            CliError::message(format!("the move throttle could not be built: {error}"))
        })?;

    // drops first: they cost a request, not a byte of the byte budget
    for (index, drop) in drops.iter().enumerate() {
        if ops_used(&report) >= op_cap {
            report.drops_left = u64::try_from(drops.len() - index).unwrap_or(u64::MAX);
            report.stopped = Some("the operation budget for this run is spent".to_owned());
            break;
        }
        let line = match execute_drop(store.mover(), drop, &throttle, &cancel).await {
            Ok(outcome) => {
                report.drops_done += 1;
                report.bytes_freed = report.bytes_freed.saturating_add(outcome.bytes_freed);
                report.drop_requests = report.drop_requests.saturating_add(outcome.requests);
                dropped(&outcome, drop)
            }
            Err(error) => {
                report.drops_failed += 1;
                report.degraded.insert(drop.member.as_str().to_owned());
                format!(
                    "failed:   {:?} (drop from {}): {error}",
                    drop.key, drop.member
                )
            }
        };
        progress(&format!("{line}\n"));
    }

    let mut spent = 0u64;
    for (index, request) in requests.iter().enumerate() {
        if ops_used(&report) >= op_cap {
            report.left = u64::try_from(requests.len() - index).unwrap_or(u64::MAX);
            report.stopped = Some("the operation budget for this run is spent".to_owned());
            break;
        }
        if spent.saturating_add(request.bytes) > budget.max_bytes {
            report.left = u64::try_from(requests.len() - index).unwrap_or(u64::MAX);
            report.stopped = Some(format!(
                "the byte budget for this run is spent ({} of {})",
                crate::cache::human_bytes(spent),
                crate::cache::human_bytes(budget.max_bytes)
            ));
            break;
        }

        let line = match execute_move(store.mover(), request, kind, &throttle, &cancel).await {
            Ok(outcome) => {
                spent = spent.saturating_add(outcome.bytes);
                report.done += 1;
                count(&mut report, &outcome);
                landed(&outcome, request, kind)
            }
            Err(MoveError::VersionMoved {
                key,
                expected,
                found,
            }) => {
                report.replan += 1;
                let line = format!(
                    "re-plan:  {key:?} is at revision {found} (the plan saw {expected}); the move \
                     is left for the next plan"
                );
                // the object moved under the plan, so no byte changed hands
                spent = spent.saturating_add(request.bytes);
                line
            }
            Err(error) => {
                report.failed += 1;
                report.degraded.insert(request.from.as_str().to_owned());
                if error_names_member(&error) {
                    report.degraded.insert(request.to.as_str().to_owned());
                }
                format!("failed:   {:?}: {error}", request.key)
            }
        };
        progress(&format!("{line}\n"));
    }
    Ok(report)
}

/// How many operations the run has spent so far: a drop and a move each cost one.
fn ops_used(report: &TransferReport) -> u64 {
    report.drops_done + report.drops_failed + report.done + report.failed + report.replan
}

/// One finished drop, as a line.
fn dropped(outcome: &DropOutcome, request: &DropRequest) -> String {
    if outcome.removed {
        format!(
            "dropped  {size} {key:?} from {member} (copy deleted, row removed, {n} request(s))",
            size = crate::cache::human_bytes(outcome.bytes_freed),
            key = request.key,
            member = outcome.member,
            n = outcome.requests,
        )
    } else {
        format!(
            "nothing  {key:?} on {member}: no such copy is recorded any more (nothing to do)",
            key = request.key,
            member = request.member,
        )
    }
}

fn count(report: &mut TransferReport, outcome: &MoveOutcome) {
    report.bytes_read = report.bytes_read.saturating_add(outcome.bytes_read);
    report.bytes_written = report.bytes_written.saturating_add(outcome.bytes_written);
    report.requests = report.requests.saturating_add(outcome.requests);
}

/// One finished move, as a line.
fn landed(outcome: &MoveOutcome, request: &MoveRequest, kind: MoveKind) -> String {
    let verb = match kind {
        MoveKind::Move => "moved",
        MoveKind::Replicate => "copied",
    };
    let verified = match outcome.verified {
        s3drive_rebalancer::Verification::ProviderChecksum => "checksum",
        s3drive_rebalancer::Verification::Reread { .. } => "read-back",
        s3drive_rebalancer::Verification::Recorded => "recording",
    };
    let ends = match kind {
        MoveKind::Move => "source removed",
        MoveKind::Replicate => "both copies kept",
    };
    let resumed = if outcome.resumed { ", resumed" } else { "" };
    let mut line = format!(
        "{verb} {size} {key:?} {from} -> {to} ({ends}, {verified}{resumed})",
        size = crate::cache::human_bytes(outcome.bytes),
        key = request.key,
        from = request.from,
        to = request.to,
    );
    if let Some(leftover) = &outcome.leftover {
        line.push_str(&format!("; source kept: {leftover}"));
    }
    line
}

/// Did the refusal come from the destination member rather than the source?
///
/// Only used to name the members a report should call degraded, so a wrong answer
/// costs a line in a summary, not a decision.
fn error_names_member(error: &MoveError) -> bool {
    !matches!(
        error,
        MoveError::DestinationIsSource { .. }
            | MoveError::InvalidKey { .. }
            | MoveError::TooLarge { .. }
            | MoveError::WindowNotAdmissible { .. }
            | MoveError::Cancelled
    )
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    /// The summary counts what the run attempted, not what the plan wanted: an
    /// object the next plan owns is neither done nor failed.
    #[test]
    fn the_summary_separates_done_failed_and_replanned() {
        let report = TransferReport {
            done: 2,
            failed: 1,
            replan: 1,
            left: 3,
            bytes_read: 64,
            bytes_written: 32,
            requests: 9,
            degraded: BTreeSet::from(["r2".to_owned()]),
            stopped: Some("the byte budget for this run is spent (64 B of 64 B)".to_owned()),
            ..TransferReport::default()
        };
        let text = report.summary(MoveKind::Move);
        assert!(text.contains("4 move(s) attempted"), "{text}");
        assert!(
            text.contains("2 done, 1 failed, 1 for the next plan"),
            "{text}"
        );
        assert!(text.contains("3 left unstarted"), "{text}");
        assert!(
            text.contains("bytes read 64 B, written 32 B, 9 request(s)"),
            "{text}"
        );
        assert!(text.contains("degraded during this run: r2"), "{text}");
        assert!(text.contains("stopped: the byte budget"), "{text}");
    }

    /// A run with nothing wrong says so instead of printing an empty list.
    #[test]
    fn a_clean_run_says_no_member_degraded() {
        let report = TransferReport::default();
        assert_eq!((report.failed, &report.stopped), (0, &None));
        let text = report.summary(MoveKind::Replicate);
        assert!(text.contains("0 copy(s) attempted"), "{text}");
        assert!(text.contains("no member degraded"), "{text}");
    }

    /// Drops report their own counters: bytes freed and requests, never mixed with
    /// the moves' read and written bytes.
    #[test]
    fn the_drop_summary_counts_bytes_freed_and_requests() {
        let report = TransferReport {
            drops_done: 2,
            drops_failed: 1,
            drops_left: 1,
            bytes_freed: 48,
            drop_requests: 3,
            ..TransferReport::default()
        };
        let text = report.drops_summary();
        assert!(text.contains("3 drop(s) attempted"), "{text}");
        assert!(
            text.contains("2 done, 1 failed, 1 left unstarted"),
            "{text}"
        );
        assert!(text.contains("bytes freed 48 B, 3 request(s)"), "{text}");
    }
}
