//! `s3drive pool import`: take an existing bucket into the pool.
//!
//! The pass itself is the federation crate's `import_member`: it scans one member,
//! classifies every key against the catalog, and — under `CreateNew` on every write
//! — either creates the row, skips it as already present, or resolves it as a
//! conflict by the chosen policy. A re-run is idempotent and reports a delta of zero,
//! which is what makes `--dry-run` trustworthy: it is the same pass with the writes
//! turned off.
//!
//! ## The document edit
//!
//! An import changes what the member *is*: a `managed` member whose prefix turns out
//! to hold somebody else's keys becomes an `import` member once those keys are adopted
//! (the design's §10.1 table). That is a document edit like any other, so it is
//! printed as a one-line diff and only written with `--write-config` — a command that
//! silently rewrote the operator's document because a bucket was not empty would be
//! the worst kind of helpful.
//!
//! ## What the report does not say
//!
//! Not "imported safely": a member's keys are pool-owned after an adopt, and an
//! external rename of one of them will show up as a missing object. The closing line
//! says that in words, because it is the cost of not copying the bytes.
//!
//! ## Where the imported keys are, and where they are not
//!
//! This pass writes the pool catalog. A pool mount lists its tree from its own
//! index (`mounts/<pool>/index.db`), where every file is a pool data key
//! (`<prefix>/data/<entry id>`) — and the keys an import writes are the member's
//! own names (`photos/a.jpg`, `foreign/r2/photos/a.jpg`). No pass in this build
//! rebuilds a pool's index from its catalog, so a mounted volume will not list what
//! this pass just adopted, and the report says that instead of implying otherwise.
//! The sink counts rows per shape so the two numbers cannot be confused.

use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use s3drive_config::Config;
use s3drive_federation::import::{
    ConflictDeposit, ConflictPolicy, ImportError, ImportOptions, ImportReport, ImportSink,
    ImportedEntry, REPORTED_EXAMPLES, import_member,
};
use s3drive_namespace::EntryId;
use s3drive_pool::MemberMode;
use s3drive_storage::StorageError;
use tokio_util::sync::CancellationToken;

use super::command::ImportArgs;
use super::error::PoolError;
use super::store::{Adapters, Store};
use super::{Context, Report, document, load_document, pool_of, shown};
use crate::error::CliError;

/// `pool import <pool> <member>`.
pub(crate) fn run(
    context: &Context,
    args: &ImportArgs,
    adapters: &dyn Adapters,
) -> Result<Report, CliError> {
    let config = load_document(context)?;
    pool_of(&config, context, Some(&args.pool))?;
    let store = match Store::open(context, &config, adapters) {
        Ok(store) => store,
        Err(error) => return error.into_report(),
    };
    let mode = args.policy.parse::<Policy>().map_err(CliError::message)?;
    let member = store.spec(&args.member)?;
    let member_mode = member.mode;
    // `--copy` on an attach member is a request the mode cannot honour (attach
    // mirrors a tree where it lies), and saying so beats pretending
    let copy_ignored = args.copy && member_mode == MemberMode::Attach;

    let options = options(args, mode.policy(), context.now_ms)?;
    let runtime = super::runtime()?;
    let sink = VolumeSink::new();
    let report = runtime
        .block_on(import_member(
            store.federation(),
            &options,
            &sink,
            CancellationToken::new(),
        ))
        .map_err(refusal)?;

    let mut text = header(&store, args);
    text.push_str(&body(&report, args));
    text.push_str(&volume(&sink, &report));
    if copy_ignored {
        text.push_str(
            "note:     --copy does not apply to an attach member: attach mirrors the bucket where it \
             lies, and nothing was copied\n",
        );
    }

    let new_mode = changed_mode(member_mode, args.adopt);
    if new_mode == member_mode {
        return Ok(Report::done(text));
    }
    text.push_str(&mode_diff(
        &args.member,
        member_mode,
        new_mode,
        args.write_config,
    ));
    if !args.write_config {
        text.push_str(
            "note:     the document was not edited; run the same command with --write-config to \
             record the member's new mode\n",
        );
        return Ok(Report::done(text));
    }
    // only a pass that actually read the member may change what it is described as:
    // a dry run that wrote the document would be a dry run that changed the pool
    if args.dry_run {
        text.push_str(
            "note:     a dry run does not edit the document even with --write-config: the member's \
             mode describes what its keys are, and this run only looked at them\n",
        );
        return Ok(Report::done(text));
    }
    text.push_str(&write_mode(
        context,
        &config,
        &args.pool,
        &args.member,
        new_mode,
    )?);
    Ok(Report::done(text))
}

/// What a mounted volume will do with the keys a pass wrote, counted instead of
/// assumed.
///
/// The pass fills the pool catalog; a pool mount lists its tree from its own index,
/// where a file is `<data prefix><entry id>`. So a key can be in the catalog and not
/// be a file the volume shows, and this sink keeps the two counts apart. It never
/// claims more than it counted.
struct VolumeSink {
    /// `<service>/data/`: the shape a mounted volume can address.
    data_prefix: String,
    /// Keys the catalog now holds (one per `imported`).
    announced: AtomicU64,
    /// Of those, the ones whose key a mount could address at all.
    addressable: AtomicU64,
    /// Losing copies handed to the conflict area.
    conflicts: AtomicU64,
    /// The first few keys that keep their member name, for the report.
    examples: Mutex<Vec<String>>,
    /// What the sink could not do, as it said it.
    failures: Mutex<String>,
}

impl VolumeSink {
    fn new() -> Self {
        let data_prefix = crate::engine::pool::pool_namespace()
            .map(|namespace| namespace.data_prefix())
            .unwrap_or_default();
        Self {
            data_prefix,
            announced: AtomicU64::new(0),
            addressable: AtomicU64::new(0),
            conflicts: AtomicU64::new(0),
            examples: Mutex::new(Vec::new()),
            failures: Mutex::new(String::new()),
        }
    }

    /// Could a mounted volume address this key, whatever its index holds?
    fn addressable(&self, key: &str) -> bool {
        key.strip_prefix(self.data_prefix.as_str())
            .and_then(|id| id.parse::<EntryId>().ok())
            .is_some()
    }

    fn note_failure(&self, message: String) {
        if let Ok(mut slot) = self.failures.lock() {
            if !slot.is_empty() {
                slot.push_str("; ");
            }
            slot.push_str(&message);
        }
    }
}

impl ImportSink for VolumeSink {
    fn imported(&self, entry: &ImportedEntry<'_>) -> Result<(), String> {
        self.announced.fetch_add(1, Ordering::Relaxed);
        if self.addressable(entry.key) {
            self.addressable.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }
        if let Ok(mut examples) = self.examples.lock()
            && examples.len() < REPORTED_EXAMPLES
        {
            examples.push(short(entry.key));
        }
        Ok(())
    }

    fn conflicted(&self, _deposit: &ConflictDeposit<'_>) -> Result<(), String> {
        // the conflict area belongs to a mount this command does not open: the bytes
        // are already read by the pass and there is nowhere here to put them, which is
        // counted rather than dropped in silence
        self.conflicts.fetch_add(1, Ordering::Relaxed);
        self.note_failure(
            "a losing copy reached the conflict area, and this command has no mount to hand it \
             to; nothing was deposited"
                .to_owned(),
        );
        Ok(())
    }
}

/// The paragraph that keeps the catalog count from reading as a volume count.
///
/// A dry run writes no row, so the sink sees nothing; the keys a pass *would* create
/// keep their member names in the same way, and the line says so in the conditional.
fn volume(sink: &VolumeSink, report: &ImportReport) -> String {
    let mut announced = sink.announced.load(Ordering::Relaxed);
    if announced == 0 && report.dry_run {
        announced = report.created;
    }
    let addressable = sink.addressable.load(Ordering::Relaxed);
    if announced == 0 {
        return String::new();
    }
    let mut out = String::new();
    if addressable < announced {
        out.push_str(&format!(
            "volume:   {} of {} key(s) this pass {} will appear in S:\\ -- a pool mount lists its \
             own index, where a file is a pool data key, and these keys keep their member names\n",
            addressable,
            announced,
            if report.dry_run {
                "would put in the catalog"
            } else {
                "put in the catalog"
            }
        ));
        if let Ok(examples) = sink.examples.lock()
            && !examples.is_empty()
        {
            out.push_str(&format!("  for instance: {}\n", examples.join(", ")));
        }
        out.push_str(
            "  what to run: nothing in this build makes them appear -- a pool's index is not \
             rebuilt from the pool catalog, so an imported key is reachable through `pool verify`, \
             `pool repair` and `pool rebalance`, not through the volume\n",
        );
    }
    let conflicts = sink.conflicts.load(Ordering::Relaxed);
    if conflicts > 0 {
        out.push_str(&format!(
            "  {} losing copy/copies were not deposited: this command has no conflict area to \
             write them to\n",
            conflicts
        ));
    }
    if let Ok(failures) = sink.failures.lock()
        && !failures.is_empty()
    {
        out.push_str(&format!("warning:  {failures}\n"));
    }
    out
}

/// A member's key, safe for a report line: control characters escaped, long values cut.
fn short(value: &str) -> String {
    const LIMIT: usize = 120;
    let mut out = String::with_capacity(value.len() + 2);
    for (index, c) in value.chars().enumerate() {
        if index == LIMIT {
            out.push('…');
            break;
        }
        if c.is_control() {
            out.extend(c.escape_debug());
        } else {
            out.push(c);
        }
    }
    out
}

/// The policy as the command line spells it.
#[derive(Debug)]
struct Policy(ConflictPolicy);

impl std::str::FromStr for Policy {
    type Err = String;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw {
            "namespace" => Ok(Self(ConflictPolicy::Namespace)),
            "rename" => Ok(Self(ConflictPolicy::Rename)),
            "conflict-area" => Ok(Self(ConflictPolicy::ConflictArea)),
            other => Err(format!(
                "{other:?} is not a conflict policy; use namespace, rename or conflict-area"
            )),
        }
    }
}

impl Policy {
    fn policy(&self) -> ConflictPolicy {
        self.0
    }
}

/// The pass's knobs, from the flags and the document.
fn options(
    args: &ImportArgs,
    policy: ConflictPolicy,
    now_ms: u64,
) -> Result<ImportOptions, CliError> {
    let member = super::rebalance::member_id(&args.member)?;
    let mut options = ImportOptions::new(member, now_ms).with_policy(policy);
    if args.adopt {
        options = options.adopting_foreign();
    }
    if args.copy {
        options = options.with_copy();
    }
    if args.dry_run {
        options = options.dry_run();
    }
    Ok(options)
}

fn header(store: &Store, args: &ImportArgs) -> String {
    format!(
        "pool:     {}\nmember:   {}{}\ncatalog:  {}\n",
        store.config().name,
        args.member,
        if args.dry_run {
            " (dry run: nothing is written)"
        } else {
            ""
        },
        shown(store.path())
    )
}

/// Everything the pass found, in the order a person would ask.
fn body(report: &ImportReport, args: &ImportArgs) -> String {
    let mut out = format!(
        "mode:     {}{}\n",
        report.mode,
        match (args.adopt, args.copy) {
            (true, false) => " with --adopt: the keys are adopted where they lie",
            (true, true) => " with --copy: the bytes are copied into the pool's own key",
            (false, _) => "",
        }
    );
    out.push_str(&format!(
        "scan:     {} page(s), {} key(s); {} under the pool's own prefix (not imported)\n",
        report.pages, report.scanned, report.own
    ));
    out.push_str(&format!(
        "objects:  {} {}; {} already there (the delta of a re-run)\n",
        report.created,
        if report.dry_run {
            "would be created"
        } else {
            "created"
        },
        report.skipped
    ));
    out.push_str(&format!(
        "conflicts: {} found; the policy is {}\n",
        report.conflicts_total, args.policy
    ));
    for conflict in &report.conflicts {
        out.push_str(&format!(
            "  {:?} held by {}{}\n",
            conflict.key,
            conflict
                .held_by
                .as_deref()
                .unwrap_or("nobody the catalog knows"),
            match &conflict.resolved {
                Some(resolved) => format!(" -> {resolved:?} ({})", conflict.policy),
                None => format!(" ({})", conflict.detail),
            }
        ));
    }
    if report.conflicts_total > report.conflicts.len() as u64 {
        out.push_str(&format!(
            "  ... and {} more conflict(s)\n",
            report.conflicts_total - report.conflicts.len() as u64
        ));
    }
    if report.refused_total > 0 {
        out.push_str(&format!(
            "refused:  {} key(s) the pool cannot take; the rest of the page was imported\n",
            report.refused_total
        ));
        for refused in &report.refused {
            out.push_str(&format!("  {:?}: {}\n", refused.key, refused.reason));
        }
    }
    if report.copied_bytes > 0 {
        out.push_str(&format!(
            "copied:   {}\n",
            crate::cache::human_bytes(report.copied_bytes)
        ));
    }
    if report.leftovers > 0 {
        out.push_str(&format!(
            "left:     {} copied source(s) the member did not give up; the next pass sees them as \
             a conflict\n",
            report.leftovers
        ));
    }
    for warning in &report.warnings {
        out.push_str(&format!("warning:  {warning}\n"));
    }
    for failure in &report.sink_failures {
        out.push_str(&format!(
            "warning:  not announced to the namespace: {failure}\n"
        ));
    }
    if report.truncated {
        out.push_str(
            "note:     the scan stopped at the page budget with keys still unread; run the command \
             again and it continues from where the catalog stands\n",
        );
    }
    if report.dry_run && report.conflicts_total > 0 {
        out.push_str(&format!(
            "note:     {} conflict(s) would be resolved by the policy above; nothing was written\n",
            report.conflicts_total
        ));
    }
    out.push_str(
        "cost:     an adopted key is pool-owned now: an external rename of it will show up as a \
         missing object\n",
    );
    out
}

/// The mode a successful adopt would leave the member in.
fn changed_mode(current: MemberMode, adopt: bool) -> MemberMode {
    match current {
        // a managed member whose prefix is not empty becomes an import member: its
        // keys are pool-owned after the pass
        MemberMode::Managed if adopt => MemberMode::Import,
        other => other,
    }
}

fn mode_diff(member: &str, from: MemberMode, to: MemberMode, written: bool) -> String {
    format!(
        "document: pool.members.{member}.mode: \"{from}\" -> \"{to}\" ({})\n",
        if written {
            "writing it"
        } else {
            "not written: pass --write-config"
        }
    )
}

/// Write the new mode into the document, the way every other pool edit does:
/// validate the table, validate the whole document, render, splice, `.bak`, rename.
fn write_mode(
    context: &Context,
    config: &Config,
    pool_name: &str,
    member: &str,
    mode: MemberMode,
) -> Result<String, CliError> {
    let mut pool = pool_of(config, context, Some(pool_name))?;
    let Some(entry) = pool.members.iter_mut().find(|entry| entry.id == member) else {
        return Err(CliError::message(format!(
            "the pool {pool_name:?} names no member {member:?}"
        )));
    };
    entry.mode = mode;
    pool.validate()
        .map_err(|error| CliError::Pool(PoolError::Document(error.to_string())))?;
    let mut candidate = config.clone();
    candidate.pool = Some(pool.clone());
    candidate
        .validate()
        .map_err(|error| CliError::Pool(PoolError::Document(error.to_string())))?;

    let original = std::fs::read_to_string(&context.config_path)?;
    let edited = document::apply(&original, &pool)
        .map_err(|error| CliError::Pool(PoolError::Document(error.to_string())))?;
    let mut text = String::from("\n");
    text.push_str(&document::commit(context, &original, &edited)?);
    Ok(text)
}

/// A member-side failure that has its own exit code.
///
/// A member the pass could not reach at all is exit 21 — the code for "a member the
/// command needed did not answer" — and everything else is the plain failure,
/// because it is either the document's fault or the member's own answer.
fn refusal(error: ImportError) -> CliError {
    match &error {
        ImportError::Storage(StorageError::Unavailable { .. })
        | ImportError::Storage(StorageError::Provider { .. }) => {
            CliError::Pool(PoolError::MemberUnreachable(format!(
                "a member did not answer during the import: {error}"
            )))
        }
        _ => CliError::message(error.to_string()),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    /// An adopt is what turns a managed member into an import member; nothing else
    /// changes the document.
    #[test]
    fn only_an_adopt_moves_a_members_mode() {
        assert_eq!(
            changed_mode(MemberMode::Managed, true),
            MemberMode::Import,
            "an adopted foreign prefix is pool-owned now"
        );
        assert_eq!(
            changed_mode(MemberMode::Managed, false),
            MemberMode::Managed
        );
        assert_eq!(changed_mode(MemberMode::Attach, true), MemberMode::Attach);
        assert_eq!(changed_mode(MemberMode::Import, true), MemberMode::Import);
    }

    /// The three policies are the crate's three, and a fourth word is refused by
    /// name.
    #[test]
    fn the_policy_names_are_the_crates_names() {
        for (raw, expected) in [
            ("namespace", ConflictPolicy::Namespace),
            ("rename", ConflictPolicy::Rename),
            ("conflict-area", ConflictPolicy::ConflictArea),
        ] {
            assert_eq!(raw.parse::<Policy>().unwrap().policy(), expected);
        }
        let error = "overwrite".parse::<Policy>().unwrap_err();
        assert!(
            error.contains("namespace, rename or conflict-area"),
            "{error}"
        );
    }

    /// The diff line names the key a person edits, in both states.
    #[test]
    fn the_document_diff_names_the_key_and_both_values() {
        let line = mode_diff("r2", MemberMode::Managed, MemberMode::Import, false);
        assert!(
            line.contains("pool.members.r2.mode: \"managed\" -> \"import\""),
            "{line}"
        );
        assert!(line.contains("pass --write-config"), "{line}");
    }
}
