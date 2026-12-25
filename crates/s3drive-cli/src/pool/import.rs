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
//! ## Where the imported keys appear
//!
//! The pass fills the pool catalog, and the sink binds every key it adopted
//! into the volume's own index (`mounts/<pool>/index.db`) at the key's logical
//! path — so a mount lists the file at `S:\foreign\r2\…` (or `S:\photos\…`)
//! without moving a byte. A key the index cannot take (a path already bound to
//! something else, a name Windows cannot represent, a key under the managed
//! service prefix) is counted and reported, never renamed or overwritten. A
//! running mount lists a new entry on its next lookup; `s3drive pool
//! rebuild-index` adopts what the catalog already holds.

use std::path::PathBuf;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use s3drive_catalog::{AdoptResult, CatalogObject, adopt_object};
use s3drive_config::Config;
use s3drive_federation::import::{
    ConflictDeposit, ConflictPolicy, ImportError, ImportOptions, ImportReport, ImportSink,
    ImportedEntry, REPORTED_EXAMPLES, import_member,
};
use s3drive_metadata::MetadataDb;
use s3drive_namespace::NamespaceMode;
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
    let layout = crate::engine::Layout::under(context.data_dir.clone());
    let mode = NamespaceMode::Managed(crate::engine::pool::pool_namespace()?);
    let now = SystemTime::UNIX_EPOCH + Duration::from_millis(context.now_ms);
    let sink = VolumeSink::new(
        store.config().name.clone(),
        layout.index(&store.config().name),
        mode,
        now,
    );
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

/// The volume's index as this pass sees it: opened on the first adopted key, or
/// remembered as the one reason it could not open.
enum IndexState {
    Closed,
    Ready(MetadataDb),
    Failed(String),
}

/// What the pass bound into the volume's index, counted instead of assumed.
///
/// The pass fills the pool catalog; a pool mount lists its tree from its own
/// index (`mounts/<pool>/index.db`), where an imported key has no entry unless
/// this sink binds one. It counts what actually landed and every reason a key
/// did not, and it never claims more than it counted.
struct VolumeSink {
    /// The pool's name, for the command line the report suggests.
    pool: String,
    /// `mounts/<pool>/index.db` — the index a pool mount lists.
    index_path: PathBuf,
    /// The managed namespace the pool mount uses.
    mode: NamespaceMode,
    /// The instant entries are stamped with (the command's own clock).
    now: SystemTime,
    index: Mutex<IndexState>,
    /// Keys the catalog now holds (one per `imported`).
    announced: AtomicU64,
    /// Of those, keys the volume's index now binds to that exact key.
    appeared: AtomicU64,
    /// Paths the index already holds for another key.
    index_conflicts: AtomicU64,
    /// Keys under the managed service prefix (the pool's own layout).
    service: AtomicU64,
    /// Keys Windows (or the key rules) cannot represent.
    unsafe_names: AtomicU64,
    /// Keys the index could not be asked about (open failed or a write errored).
    index_failures: AtomicU64,
    /// The first index error, verbatim.
    index_error: Mutex<String>,
    /// The first few keys that did not appear, for the report.
    examples: Mutex<Vec<String>>,
    /// Losing copies handed to the conflict area.
    deposits_skipped: AtomicU64,
    /// What the sink could not do, as it said it.
    failures: Mutex<String>,
}

impl VolumeSink {
    fn new(pool: String, index_path: PathBuf, mode: NamespaceMode, now: SystemTime) -> Self {
        Self {
            pool,
            index_path,
            mode,
            now,
            index: Mutex::new(IndexState::Closed),
            announced: AtomicU64::new(0),
            appeared: AtomicU64::new(0),
            index_conflicts: AtomicU64::new(0),
            service: AtomicU64::new(0),
            unsafe_names: AtomicU64::new(0),
            index_failures: AtomicU64::new(0),
            index_error: Mutex::new(String::new()),
            examples: Mutex::new(Vec::new()),
            deposits_skipped: AtomicU64::new(0),
            failures: Mutex::new(String::new()),
        }
    }

    fn note_failure(&self, message: String) {
        if let Ok(mut slot) = self.failures.lock() {
            if !slot.is_empty() {
                slot.push_str("; ");
            }
            slot.push_str(&message);
        }
    }

    fn note_example(&self, key: &str) {
        if let Ok(mut examples) = self.examples.lock()
            && examples.len() < REPORTED_EXAMPLES
        {
            examples.push(short(key));
        }
    }

    fn note_index_error(&self, message: &str) {
        if let Ok(mut slot) = self.index_error.lock()
            && slot.is_empty()
        {
            *slot = message.to_owned();
        }
    }

    /// Bind one imported key into the volume's index, opening the index on the
    /// first key. A key the index cannot take is counted, never invented.
    fn bind(&self, entry: &ImportedEntry<'_>) {
        let object = CatalogObject {
            key: entry.key,
            size: entry.size,
            version: entry.version,
            created_at_ms: entry.modified_at_ms,
            modified_at_ms: entry.modified_at_ms,
        };
        let mut guard = self
            .index
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if matches!(*guard, IndexState::Closed) {
            let prepared = match self.index_path.parent() {
                Some(parent) => std::fs::create_dir_all(parent).map_err(|error| error.to_string()),
                None => Ok(()),
            };
            let opened = prepared.and_then(|()| {
                MetadataDb::open(&self.index_path, self.mode.clone(), self.now)
                    .map_err(|error| error.to_string())
            });
            *guard = match opened {
                Ok(db) => IndexState::Ready(db),
                Err(message) => IndexState::Failed(message),
            };
        }
        let outcome = match &mut *guard {
            IndexState::Ready(db) => Some(adopt_object(db, &self.mode, &object, self.now)),
            IndexState::Failed(message) => {
                self.note_index_error(message);
                None
            }
            IndexState::Closed => None,
        };
        match outcome {
            Some(Ok(outcome)) => match outcome.result {
                AdoptResult::Adopted | AdoptResult::Known => {
                    self.appeared.fetch_add(1, Ordering::Relaxed);
                }
                AdoptResult::Service => {
                    self.service.fetch_add(1, Ordering::Relaxed);
                    self.note_example(entry.key);
                }
                AdoptResult::Unsafe { .. } => {
                    self.unsafe_names.fetch_add(1, Ordering::Relaxed);
                    self.note_example(entry.key);
                }
                AdoptResult::Conflict { .. } => {
                    self.index_conflicts.fetch_add(1, Ordering::Relaxed);
                    self.note_example(entry.key);
                }
            },
            Some(Err(error)) => {
                self.note_index_error(&error.to_string());
                self.index_failures.fetch_add(1, Ordering::Relaxed);
            }
            None => {
                self.index_failures.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

impl ImportSink for VolumeSink {
    fn imported(&self, entry: &ImportedEntry<'_>) -> Result<(), String> {
        self.announced.fetch_add(1, Ordering::Relaxed);
        self.bind(entry);
        Ok(())
    }

    fn conflicted(&self, _deposit: &ConflictDeposit<'_>) -> Result<(), String> {
        // the conflict area belongs to a mount this command does not open: the bytes
        // are already read by the pass and there is nowhere here to put them, which is
        // counted rather than dropped in silence
        self.deposits_skipped.fetch_add(1, Ordering::Relaxed);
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
/// A dry run writes no row and no entry, so it says what a real run would do
/// without claiming a number it never checked; a real run reports how many of
/// the keys it put in the catalog the volume's index now binds, and every
/// reason the rest did not appear.
fn volume(sink: &VolumeSink, report: &ImportReport) -> String {
    let mut announced = sink.announced.load(Ordering::Relaxed);
    if announced == 0 && report.dry_run {
        announced = report.created;
    }
    if announced == 0 {
        return String::new();
    }
    let mut out = String::new();
    if report.dry_run {
        out.push_str(&format!(
            "volume:   a dry run writes no index; the {} key(s) it would put in the catalog become \
             volume files when a real run (or `s3drive pool rebuild-index {}`) binds them to the \
             volume's index -- a path the index already holds or a name Windows cannot represent \
             is reported there, never renamed or replaced\n",
            announced, sink.pool,
        ));
    } else {
        let appeared = sink.appeared.load(Ordering::Relaxed);
        let index_conflicts = sink.index_conflicts.load(Ordering::Relaxed);
        let service = sink.service.load(Ordering::Relaxed);
        let unsafe_names = sink.unsafe_names.load(Ordering::Relaxed);
        let index_failures = sink.index_failures.load(Ordering::Relaxed);
        let missing = announced.saturating_sub(appeared);
        if missing == 0 {
            out.push_str(&format!(
                "volume:   {appeared} of {announced} key(s) this pass put in the catalog are now \
                 bound in the volume's index and appear in S:\\ at their key's path (a running \
                 mount lists them on its next lookup)\n"
            ));
        } else {
            out.push_str(&format!(
                "volume:   {appeared} of {announced} key(s) this pass put in the catalog are bound \
                 in the volume's index and appear in S:\\; {missing} could not be bound:\n"
            ));
            if index_conflicts > 0 {
                out.push_str(&format!(
                    "  {index_conflicts} path(s) the index already holds for another key (never \
                     replaced)\n"
                ));
            }
            if unsafe_names > 0 {
                out.push_str(&format!(
                    "  {unsafe_names} key(s) the volume cannot name (not an S3 key or not a \
                     Windows path)\n"
                ));
            }
            if service > 0 {
                out.push_str(&format!(
                    "  {service} key(s) under the pool's own service prefix (not user files)\n"
                ));
            }
            if index_failures > 0 {
                out.push_str(&format!(
                    "  {index_failures} key(s) the volume index could not take\n"
                ));
            }
            if let Ok(examples) = sink.examples.lock()
                && !examples.is_empty()
            {
                out.push_str(&format!("  for instance: {}\n", examples.join(", ")));
            }
            out.push_str(&format!(
                "  what to run: `s3drive pool rebuild-index {}` retries from the catalog; a \
                 conflicting path keeps the binding the index already has (rename or delete that \
                 file in the volume first), and a key the volume cannot name stays in the catalog \
                 for `pool verify`, `pool repair` and `pool rebalance`\n",
                sink.pool
            ));
        }
    }
    if let Ok(error) = sink.index_error.lock()
        && !error.is_empty()
    {
        out.push_str(&format!("warning:  the volume index: {error}\n"));
    }
    let deposits = sink.deposits_skipped.load(Ordering::Relaxed);
    if deposits > 0 {
        out.push_str(&format!(
            "  {deposits} losing copy/copies were not deposited: this command has no conflict area \
             to write them to\n"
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
