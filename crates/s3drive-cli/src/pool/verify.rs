//! `s3drive pool verify`: ask the members what they really hold.
//!
//! `pool import` walks a member and feeds the catalog; this is the other
//! direction, and the only way to find out that the two have drifted apart. It is
//! the federation crate's `verify_member`, which writes nothing at all — not a
//! location state, not a timestamp — so it is safe to run against a mounted pool.
//!
//! Four verdicts, and what each one means:
//!
//! | verdict | what the member said |
//! |---|---|
//! | `missing` | 404: the copy the catalog points at is not there |
//! | `differs` | the object is there, at another size or another etag — and with `--deep`, at other bytes than the recorded digest |
//! | `unreachable` | the call was not an answer: a timeout, a broken endpoint, a 5xx |
//! | `foreign` | the member holds a key the catalog does not know (a full pass only) |
//!
//! The default scope is the full pass, because it is the only one that answers
//! "does this member still hold what the catalog thinks". `--sample N` is cheaper and
//! says so; its sample is drawn by one stated rule with a fixed seed, so an unchanged
//! catalog always yields the same objects.
//!
//! The default depth is metadata: size and etag. `--deep` reads every copy whole and
//! compares the digest the catalog recorded — the only check that speaks about content,
//! and the only depth a detach may rest on. It costs one full read per copy, so it is
//! opt-in, and a copy the catalog has no digest for is printed as such rather than
//! counted as verified.

use s3drive_federation::import::{VerifyDepth, VerifyReport, VerifyScope, verify_member};
use s3drive_pool::MemberLifecycle;
use serde::Serialize;
use tokio_util::sync::CancellationToken;

use super::command::VerifyArgs;
use super::store::{Adapters, Store};
use super::{Context, Report, load_document, pool_of, shown};
use crate::error::{CliError, Outcome};

/// `pool verify <name>`.
pub(crate) fn run(
    context: &Context,
    args: &VerifyArgs,
    adapters: &dyn Adapters,
) -> Result<Report, CliError> {
    let config = load_document(context)?;
    pool_of(&config, context, Some(&args.name))?;
    let store = match Store::open(context, &config, adapters) {
        Ok(store) => store,
        Err(error) => return error.into_report(),
    };
    let facts = store.facts()?;
    let states = store.states(&facts)?;

    let targets = targets(&store, &states, args)?;
    let scope = match args.sample {
        Some(sample) => VerifyScope::Sample(sample),
        // `--full` is the documented default; the flag is accepted so a script can
        // state what it means instead of relying on that
        None => VerifyScope::Full,
    };
    let depth = if args.deep {
        VerifyDepth::Bytes
    } else {
        VerifyDepth::Metadata
    };

    let mut text = format!(
        "pool:     {} ({} member(s) to check)\ncatalog:  {}\n",
        store.config().name,
        targets.len(),
        shown(store.path())
    );
    let mut reports = Vec::with_capacity(targets.len());
    let runtime = super::runtime()?;
    let mut skipped = 0u64;
    for id in &targets {
        if states
            .get(id)
            .is_some_and(|state| state.lifecycle == MemberLifecycle::Detached)
        {
            text.push_str(&format!(
                "{id}: detached: it left the pool, so there is nothing of ours to check\n"
            ));
            skipped += 1;
            continue;
        }
        let member = super::rebalance::member_id(id)?;
        let report = match runtime.block_on(verify_member(
            store.federation(),
            &member,
            scope,
            depth,
            CancellationToken::new(),
        )) {
            Ok(report) => report,
            Err(error) => return Err(unreachable(id, error)),
        };
        text.push_str(&section(&report));
        reports.push(Reported::of(&report));
    }

    if reports.is_empty() && skipped == 0 {
        return Err(CliError::message(format!(
            "the pool {:?} has no members to check",
            store.config().name
        )));
    }
    let dirty = reports.iter().any(|report| !report.clean) || targets.is_empty();
    if args.json {
        let document = Document {
            schema: super::STATUS_SCHEMA,
            pool: store.config().name.clone(),
            catalog: shown(store.path()),
            reports,
        };
        return Ok(Report::done(super::json(&document)?));
    }
    let outcome = if dirty {
        Outcome::new(crate::EXIT_FAILURE)
    } else {
        Outcome::DONE
    };
    Ok(Report { text, outcome })
}

/// Which members the command checks.
fn targets(
    store: &Store,
    states: &std::collections::BTreeMap<String, super::store::MemberState>,
    args: &VerifyArgs,
) -> Result<Vec<String>, CliError> {
    match &args.member {
        Some(id) => {
            // the document is the answer to "who exists": a name it does not hold
            // is a typo, not an empty member
            store.spec(id)?;
            Ok(vec![id.clone()])
        }
        None => Ok(store
            .pool()
            .members
            .iter()
            .map(|spec| spec.id.as_str().to_owned())
            .filter(|id| {
                !states
                    .get(id)
                    .is_some_and(|state| state.lifecycle == MemberLifecycle::Detached)
            })
            .collect()),
    }
}

/// A member-side failure that has its own exit code.
///
/// A member the command could not reach is exit 21 — "a member the command needed
/// did not answer" — and everything else is the plain failure, because it is either
/// the document's fault or the catalog's own refusal.
fn unreachable(member: &str, error: s3drive_federation::import::ImportError) -> CliError {
    match &error {
        s3drive_federation::import::ImportError::Storage(
            s3drive_storage::StorageError::Unavailable { .. }
            | s3drive_storage::StorageError::Provider { .. },
        ) => CliError::Pool(super::PoolError::MemberUnreachable(format!(
            "member {member:?} did not answer: {error}"
        ))),
        other => CliError::message(other.to_string()),
    }
}

/// One member's verdicts, as a person reads them.
fn section(report: &VerifyReport) -> String {
    let scope = match report.scope {
        VerifyScope::Full => "full (every copy and the member's own bucket)".to_owned(),
        VerifyScope::Sample(_) => "a sample: it cannot back a detach, whatever it finds".to_owned(),
    };
    let mut out = format!(
        "member:   {}\n  scope:  {scope}\n  copies: {} held by the catalog, {} checked\n",
        report.member, report.copies, report.checked
    );
    out.push_str(&format!("  content: {}\n", content_line(report)));
    out.push_str(&format!(
        "  verdicts: ok {}, missing {}, differs {}, unreachable {}, foreign {}\n",
        report.ok, report.missing, report.differs, report.unreachable, report.foreign
    ));
    for finding in &report.findings {
        out.push_str(&format!(
            "  {:<12} {:?}: {}\n",
            finding.kind.as_str(),
            finding.key,
            finding.detail
        ));
    }
    if let Some(stopped) = &report.stopped {
        out.push_str(&format!("  stopped: {stopped}\n"));
    }
    if report.detach_ready() {
        out.push_str(
            "  detach: a full pass found nothing, compared every copy the catalog records a digest \
             for and walked the whole bucket, so this member may be detached\n",
        );
    } else if report.is_clean() {
        out.push_str(
            "  detach: nothing was found, but this pass cannot back a detach: it was a sample or it \
             did not read the content (`--deep`)\n",
        );
    }
    out
}

/// What the pass compared, in one line: bytes where it could, and what it could not.
fn content_line(report: &VerifyReport) -> String {
    if !report.content {
        return "not read (size and etag only, which is not content; `--deep` reads it)".to_owned();
    }
    let mut line = format!(
        "{} copy(ies) read whole and matched the catalog's digest",
        report.compared
    );
    if report.unverifiable > 0 {
        line.push_str(&format!(
            "; {} have no recorded digest (a multipart object or an import), so only their size \
             and etag were compared",
            report.unverifiable
        ));
    }
    line
}

/// One member's report, in the JSON document.
#[derive(Debug, Clone, Serialize)]
struct Reported {
    /// the member that was asked.
    member: String,
    /// `full` or `sample`.
    scope: String,
    /// how many copies the sample was drawn from.
    sample: Option<u32>,
    /// copies the catalog holds on the member.
    copies: u64,
    /// copies actually asked about.
    checked: u64,
    /// copies the member confirmed at the catalog's size and etag.
    ok: u64,
    /// copies read whole whose bytes matched the catalog's digest.
    compared: u64,
    /// copies the catalog has no digest for, so only size and etag were compared.
    unverifiable: u64,
    /// did the pass read the copies' bytes?
    content: bool,
    /// copies the member said were gone.
    missing: u64,
    /// copies that are not the recorded ones.
    differs: u64,
    /// copies no call answered about.
    unreachable: u64,
    /// keys the catalog does not know.
    foreign: u64,
    /// whether the member's bucket was walked.
    foreign_scanned: bool,
    /// listing pages read during the walk.
    pages: u64,
    /// why the pass stopped early.
    stopped: Option<String>,
    /// may a detach rest on this pass?
    detach_ready: bool,
    /// did the pass find nothing?
    clean: bool,
    /// the findings, capped per kind by the crate.
    findings: Vec<Finding>,
}

/// One finding, in the JSON document.
#[derive(Debug, Clone, Serialize)]
struct Finding {
    /// the pool key.
    key: String,
    /// `missing`, `differs`, `unreachable` or `foreign`.
    kind: String,
    /// one line in the member's or the catalog's own words.
    detail: String,
}

impl Reported {
    fn of(report: &VerifyReport) -> Self {
        Self {
            member: report.member.as_str().to_owned(),
            scope: match report.scope {
                VerifyScope::Full => "full".to_owned(),
                VerifyScope::Sample(_) => "sample".to_owned(),
            },
            sample: match report.scope {
                VerifyScope::Sample(n) => Some(n),
                VerifyScope::Full => None,
            },
            copies: report.copies,
            checked: report.checked,
            ok: report.ok,
            compared: report.compared,
            unverifiable: report.unverifiable,
            content: report.content,
            missing: report.missing,
            differs: report.differs,
            unreachable: report.unreachable,
            foreign: report.foreign,
            foreign_scanned: report.foreign_scanned,
            pages: report.pages,
            stopped: report.stopped.clone(),
            detach_ready: report.detach_ready(),
            clean: report.is_clean(),
            findings: report
                .findings
                .iter()
                .map(|finding| Finding {
                    key: finding.key.clone(),
                    kind: finding.kind.as_str().to_owned(),
                    detail: finding.detail.clone(),
                })
                .collect(),
        }
    }
}

/// The JSON document `pool verify --json` prints.
#[derive(Debug, Clone, Serialize)]
struct Document {
    /// version of this schema.
    schema: u32,
    /// the pool.
    pool: String,
    /// the catalog that was read.
    catalog: String,
    /// one report per member asked.
    reports: Vec<Reported>,
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    /// The JSON shape is what a script branches on: the four verdicts are counts,
    /// the findings list the first of each kind, and a sample never backs a detach.
    #[test]
    fn a_report_serializes_with_the_four_verdicts() {
        let report = VerifyReport {
            member: s3drive_pool::MemberId::new("aws").unwrap(),
            scope: VerifyScope::Sample(5),
            copies: 10,
            checked: 5,
            ok: 4,
            compared: 0,
            unverifiable: 0,
            content: false,
            missing: 1,
            differs: 0,
            unreachable: 0,
            foreign: 0,
            findings: Vec::new(),
            foreign_scanned: false,
            pages: 0,
            stopped: None,
        };
        let reported = Reported::of(&report);
        let json = serde_json::to_value(&reported).unwrap();
        assert_eq!(json["member"], "aws");
        assert_eq!(json["scope"], "sample");
        assert_eq!(json["sample"], 5);
        assert_eq!(json["missing"], 1);
        assert_eq!(json["detach_ready"], false, "a sample never backs a detach");
        assert_eq!(json["clean"], false);
    }
}
