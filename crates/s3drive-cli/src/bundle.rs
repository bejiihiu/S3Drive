//! `s3drive doctor --bundle <dir>` -- one folder with the files a support
//! ticket needs, written by a machine that may be too broken to explain itself.
//!
//! The bundle is a directory, not an archive: Windows has no `tar`, and a zip
//! writer would be a dependency for a feature whose whole point is to work when
//! nothing else does. What goes in it:
//!
//! - `version.txt` -- the build, its target and the features compiled in;
//! - `config.toml` (or `config.error.txt` / `config.missing.txt`) -- the
//!   document as this build reads it. Secrets are not part of the document
//!   (keys live in the DPAPI file), and every line is passed through
//!   [`redacted`] anyway, so a hand-written key never leaves the machine;
//! - `status.json` -- the `status --json` document: config, service, cache and
//!   the per-mount engine state as read off disk;
//! - `doctor.txt` -- the pre-flight report, endpoint checks included;
//! - `mounts.txt` -- one line per configured mount with its presence;
//! - `logs.txt` -- this build logs to the Windows event log, not to a file, so
//!   the file says that instead of pretending;
//! - `metrics.txt` -- the metric surface, or the sentence saying the build has
//!   no such feature;
//! - `install-manifest.toml` -- what setup put on the machine, when setup did;
//! - `pool.json` -- the pool's own diagnosis: catalog counters, the journal
//!   summary, and one row per member. An *allowlist* of fields, built from the
//!   catalog's numbers and never from its text, so no object key, no endpoint and
//!   no sealed credential value has a way in (the notes inside the file say so);
//! - `bundle.json` -- the list of the files above, so a reader can tell a
//!   missing file from a file nobody asked for.
//!
//! Nothing here needs the bucket, an engine or a mounted volume: every probe is
//! injected, and a document that does not parse is a *finding* (written as
//! `config.error.txt`) instead of a reason to give up. Only a filesystem that
//! refuses to hold the directory fails the command.

use std::path::{Path, PathBuf};

use s3drive_config::{Config, MountConfig};
use s3drive_service::ServiceManager;
use serde::Serialize;

use crate::doctor::{self, EndpointProbe};
use crate::engine::Layout;
use crate::engine_state::MountState;
use crate::error::CliError;
use crate::metrics;
use crate::presence;
use crate::status;

/// Schema of `bundle.json`. Bump it when a file is added or renamed: a reader
/// that knows the number can tell "this bundle is from an older build" from
/// "this bundle is incomplete".
pub const BUNDLE_SCHEMA: u32 = 1;

/// A directory of files, as it was written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bundle {
    pub dir: PathBuf,
    pub files: Vec<(String, u64)>,
}

impl Bundle {
    /// The line `doctor` prints once the directory is on disk.
    pub fn render(&self) -> String {
        let total: u64 = self.files.iter().map(|(_, bytes)| *bytes).sum();
        format!(
            "bundle: {} ({} files, {total} bytes)\n",
            self.dir.display(),
            self.files.len()
        )
    }
}

/// What the bundle needs from the machine. Every probe is a reference so the
/// files can be produced in a test without a network, a service or an engine.
pub struct Inputs<'a> {
    pub config_path: &'a Path,
    pub data_dir: &'a Path,
    pub layout: &'a Layout,
    pub service: &'a ServiceManager,
    /// `true` when this drive letter is not taken on this machine.
    pub drive_letter_free: &'a dyn Fn(&str) -> bool,
    pub probe_endpoint: &'a dyn Fn(&str) -> EndpointProbe,
    pub engine_state: &'a dyn Fn(&str, &MountConfig, &Path) -> MountState,
}

/// Write the bundle into `dir`, creating it (and its parents) if needed.
///
/// # Errors
///
/// [`CliError::Message`] when the directory cannot be created or a file cannot
/// be written; nothing else here is allowed to fail the command.
pub fn write(dir: &Path, inputs: &Inputs<'_>) -> Result<Bundle, CliError> {
    std::fs::create_dir_all(dir).map_err(|error| {
        CliError::message(format!(
            "the bundle directory {} cannot be created: {error}",
            dir.display()
        ))
    })?;

    let files: Vec<(String, String)> = vec![
        ("version.txt".to_owned(), version_report()),
        config_report(inputs.config_path),
        status_report(inputs),
        ("doctor.txt".to_owned(), doctor_report(inputs)),
        mounts_report(inputs.config_path),
        ("logs.txt".to_owned(), LOGS_NOTE.to_owned()),
        ("metrics.txt".to_owned(), metrics::snapshot()?),
        install_manifest(inputs.data_dir),
        pool_report(inputs),
    ];

    let written = files
        .into_iter()
        .map(|(name, body)| write_file(dir, &name, &body))
        .collect::<Result<Vec<_>, CliError>>()?;

    // the index of the index: written last, so it can only ever name files that
    // are already there
    let manifest = BundleManifest {
        schema: BUNDLE_SCHEMA,
        tool: "s3drive",
        version: env!("CARGO_PKG_VERSION"),
        files: written
            .iter()
            .map(|(name, bytes)| FileEntry {
                name: name.clone(),
                bytes: *bytes,
            })
            .collect(),
    };
    let text = serde_json::to_string_pretty(&manifest)
        .map_err(|error| CliError::message(format!("the bundle index: {error}")))?;
    let index = write_file(dir, "bundle.json", &format!("{text}\n"))?;

    let mut all = written;
    all.push(index);
    Ok(Bundle {
        dir: dir.to_path_buf(),
        files: all,
    })
}

/// The key names that would make a line sensitive. Nothing this product writes
/// into its document uses them (`deny_unknown_fields` would refuse the table
/// anyway), which is exactly why a line that does carry one came from a hand
/// edit -- and why the whole line goes, not just the value.
const SENSITIVE_MARKERS: [&str; 6] = [
    "access_key",
    "accesskey",
    "secret",
    "password",
    "private_key",
    "session_token",
];

/// Is this line about a key? The marker list catches the names a document would
/// spell out, and the shape check catches the rest of the family
/// (`aws_secret_access_key`, `signing_key`, `key`).
fn is_sensitive(line: &str) -> bool {
    let lowered = line.to_ascii_lowercase();
    if SENSITIVE_MARKERS
        .iter()
        .any(|marker| lowered.contains(marker))
    {
        return true;
    }
    match lowered.split_once('=') {
        Some((key, _)) => {
            let key = key.trim().trim_matches('"').trim_matches('\'');
            key == "key" || key.ends_with("_key") || key.ends_with("_secret")
        }
        None => false,
    }
}

/// Drop every line that mentions a key by name. Used on anything that came from
/// a document on disk, including the parser's own error text (a TOML error
/// quotes the offending line and the field it could not read).
pub fn redacted(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for line in text.lines() {
        if is_sensitive(line) {
            out.push_str("# redacted: this line named a key\n");
        } else {
            out.push_str(line);
            out.push('\n');
        }
    }
    out
}

fn write_file(dir: &Path, name: &str, body: &str) -> Result<(String, u64), CliError> {
    let path = dir.join(name);
    std::fs::write(&path, body).map_err(|error| {
        CliError::message(format!(
            "the bundle file {} cannot be written: {error}",
            path.display()
        ))
    })?;
    Ok((name.to_owned(), body.len() as u64))
}

fn version_report() -> String {
    let mut features: Vec<&str> = Vec::new();
    for (enabled, name) in [
        (cfg!(feature = "setup"), "setup"),
        (cfg!(feature = "update"), "update"),
        (cfg!(feature = "winfsp-host"), "winfsp-host"),
        (cfg!(feature = "metrics"), "metrics"),
    ] {
        if enabled {
            features.push(name);
        }
    }
    let features = if features.is_empty() {
        "none".to_owned()
    } else {
        features.join(", ")
    };
    format!(
        "s3drive {}\nos: {} {}\nfeatures: {features}\nprofile: {}\n",
        env!("CARGO_PKG_VERSION"),
        std::env::consts::OS,
        std::env::consts::ARCH,
        if cfg!(debug_assertions) {
            "debug"
        } else {
            "release"
        }
    )
}

/// The document as this build reads it. A document that does not parse keeps
/// its error instead of its text: the message is the finding, and the parser
/// quotes the line it choked on.
fn config_report(config_path: &Path) -> (String, String) {
    if !config_path.exists() {
        return (
            "config.missing.txt".to_owned(),
            format!("no configuration document at {}\n", config_path.display()),
        );
    }
    match Config::load(config_path) {
        Ok(config) => {
            let body = match config.to_toml_string() {
                Ok(text) => text,
                // a document that loads but will not print is a bug, and the
                // bundle still has to say something true about it
                Err(error) => format!("# the document does not print: {error}\n"),
            };
            ("config.toml".to_owned(), redacted(&body))
        }
        Err(error) => (
            "config.error.txt".to_owned(),
            redacted(&format!(
                "{} does not load: {error}\n",
                config_path.display()
            )),
        ),
    }
}

fn status_report(inputs: &Inputs<'_>) -> (String, String) {
    match status::report_json(
        inputs.config_path,
        inputs.layout,
        inputs.data_dir,
        inputs.service,
        None,
        crate::pool::now_ms(),
    ) {
        Ok(text) => ("status.json".to_owned(), text),
        Err(error) => (
            "status.error.txt".to_owned(),
            redacted(&format!("status could not be collected: {error}\n")),
        ),
    }
}

fn doctor_report(inputs: &Inputs<'_>) -> String {
    let report = doctor::run(
        inputs.config_path,
        &doctor::Probes {
            drive_letter_free: inputs.drive_letter_free,
            probe_endpoint: inputs.probe_endpoint,
            engine_state: inputs.engine_state,
            data_dir: inputs.data_dir,
            now_ms: crate::pool::now_ms(),
        },
    );
    redacted(&report.render())
}

fn mounts_report(config_path: &Path) -> (String, String) {
    match presence::mounts_report(config_path) {
        Ok(text) => ("mounts.txt".to_owned(), text),
        Err(error) => (
            "mounts.txt".to_owned(),
            redacted(&format!("the mount list is unavailable: {error}\n")),
        ),
    }
}

/// This build writes to the Windows event log, so there is no file to take the
/// last lines from. Saying that is the honest answer; an empty `logs.txt` would
/// read as "the log is empty".
const LOGS_NOTE: &str = "no log file\n\n\
This build reports through the Windows event log (`global.log_level` in the \
configuration sets how much), not into a file on disk, so there are no lines to \
attach. If the event log has entries for S3Drive, collect them with Event Viewer \
and add them to the report.\n";

fn install_manifest(data_dir: &Path) -> (String, String) {
    let path = data_dir.join(s3drive_service::INSTALL_MANIFEST_FILE_NAME);
    match std::fs::read_to_string(&path) {
        Ok(text) => ("install-manifest.toml".to_owned(), text),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => (
            "install-manifest.txt".to_owned(),
            format!(
                "no install manifest at {}: this machine was not installed by setup \
                 (a portable copy, or a document written by hand)\n",
                path.display()
            ),
        ),
        Err(error) => (
            "install-manifest.txt".to_owned(),
            format!("{} cannot be read: {error}\n", path.display()),
        ),
    }
}

#[derive(Serialize)]
struct BundleManifest<'a> {
    schema: u32,
    tool: &'a str,
    version: &'a str,
    files: Vec<FileEntry>,
}

/// `pool.json`: the pool's diagnosis, on an allowlist of fields.
///
/// Every field below was chosen by name. Nothing is copied out of the catalog by
/// dumping a row, and nothing is filtered out afterwards -- a denylist of words
/// would have to guess what a person wrote in an object key, and this file must
/// not carry one at all.
#[derive(Serialize)]
struct PoolFile {
    schema: u32,
    notes: PoolNotes,
    pool: Option<SelectedPool>,
    catalog: Option<SelectedCatalog>,
    members: Vec<SelectedMember>,
    journal: Option<SelectedJournal>,
    capacity: Vec<SelectedCapacity>,
}

/// Why the fields above are the fields above. A reader who wonders where the
/// endpoints went gets the answer instead of a guess.
#[derive(Serialize)]
struct PoolNotes {
    fields: String,
    endpoints: String,
    object_keys: String,
    credentials: String,
}

const POOL_FILE_SCHEMA: u32 = 1;

#[derive(Serialize)]
struct SelectedPool {
    name: String,
    drive_letter: String,
    mode: String,
    consistency: String,
    enabled: bool,
    control_member: String,
    copies: u8,
    state: String,
    reasons: Vec<String>,
}

#[derive(Serialize)]
struct SelectedCatalog {
    path: String,
    present: bool,
    measured: bool,
    schema: Option<u32>,
    schema_expected: u32,
    pool: Option<String>,
    seq: Option<u64>,
    live_objects: Option<u64>,
    problem: Option<String>,
}

#[derive(Serialize)]
struct SelectedMember {
    id: String,
    documented: bool,
    health: Option<String>,
    lifecycle: Option<String>,
    limit: Option<u64>,
    indexed_used: Option<u64>,
    reserved: Option<u64>,
    used: Option<u64>,
    write_eligible: bool,
    conditional_writes: String,
}

#[derive(Serialize)]
struct SelectedJournal {
    open: u64,
    rows: u64,
    seq: u64,
    stale: u64,
    oldest_open_age_secs: Option<u64>,
}

/// The ledger's own stored numbers, straight from `capacity`: no derived figure
/// is offered here, because the derived one is already in `status.json`.
#[derive(Serialize)]
struct SelectedCapacity {
    member: String,
    indexed_used: u64,
    reserve_floor: u64,
    reported_used: Option<u64>,
    reported_at_ms: Option<u64>,
    reported_source: String,
}

/// `pool.json`, or the sentence saying the document has no pool.
fn pool_report(inputs: &Inputs<'_>) -> (String, String) {
    let text = match Config::load(inputs.config_path) {
        // a document that does not load is already a finding in
        // `config.error.txt`; this file says where to look instead of repeating it
        Err(_) => serde_json::to_string_pretty(&PoolFile::absent(
            "the document does not load, so no pool was read: `config.error.txt` says why",
        )),
        Ok(config) => match &config.pool {
            None => serde_json::to_string_pretty(&PoolFile::absent(
                "the document holds no [pool] table: this machine federates nothing",
            )),
            Some(pool) => {
                let now_ms = crate::pool::now_ms();
                let facts = status::pool::facts::read(pool, inputs.data_dir, now_ms);
                let block = status::pool::block(pool, &facts, now_ms);
                serde_json::to_string_pretty(&PoolFile::of(&block, &facts))
            }
        },
    };
    match text {
        Ok(mut text) => {
            text.push('\n');
            ("pool.json".to_owned(), text)
        }
        Err(error) => (
            "pool.json".to_owned(),
            format!("{{\"error\":\"the pool report does not serialize: {error}\"}}\n"),
        ),
    }
}

impl PoolFile {
    /// The document holds no pool (or does not load at all): the file still
    /// exists, with the reason, so a reader can tell "nothing to report" from
    /// "this bundle forgot the pool".
    fn absent(reason: &str) -> Self {
        Self {
            schema: POOL_FILE_SCHEMA,
            notes: PoolNotes::with_reason(reason),
            pool: None,
            catalog: None,
            members: Vec::new(),
            journal: None,
            capacity: Vec::new(),
        }
    }

    fn of(block: &status::pool::PoolBlock, facts: &status::pool::facts::Facts) -> Self {
        Self {
            schema: POOL_FILE_SCHEMA,
            notes: PoolNotes::new(),
            pool: Some(SelectedPool {
                name: block.name.clone(),
                drive_letter: block.drive_letter.clone(),
                mode: block.mode.clone(),
                consistency: block.consistency.clone(),
                enabled: block.enabled,
                control_member: block.control_member.clone(),
                copies: block.copies,
                state: block.state.clone(),
                reasons: block.reasons.clone(),
            }),
            catalog: Some(SelectedCatalog {
                path: block.catalog.path.clone(),
                present: block.catalog.present,
                measured: block.catalog.measured,
                schema: block.catalog.schema,
                schema_expected: block.catalog.schema_expected,
                pool: block.catalog.pool.clone(),
                seq: block.catalog.seq,
                live_objects: block.catalog.live_objects,
                problem: block.catalog.problem.clone(),
            }),
            members: block
                .members
                .iter()
                .map(|member| SelectedMember {
                    id: member.id.clone(),
                    documented: member.documented,
                    health: member.health.clone(),
                    lifecycle: member.lifecycle.clone(),
                    limit: member.limit,
                    indexed_used: member.indexed_used,
                    reserved: member.reserved.as_ref().map(|figure| figure.bytes),
                    used: member.used.as_ref().map(|figure| figure.bytes),
                    write_eligible: member.write_eligible,
                    conditional_writes: member.conditional_writes.clone(),
                })
                .collect(),
            journal: Some(SelectedJournal {
                open: block.journal.open,
                rows: block.journal.rows,
                seq: block.journal.seq,
                stale: block.journal.stale,
                oldest_open_age_secs: block
                    .journal
                    .oldest_open_age_ms
                    .map(|ms| ms.div_ceil(1_000)),
            }),
            capacity: facts
                .capacity
                .values()
                .map(|row| SelectedCapacity {
                    member: row.member_id.clone(),
                    indexed_used: row.indexed_used,
                    reserve_floor: row.reserve_floor,
                    reported_used: row.reported_used,
                    reported_at_ms: row.reported_at_ms,
                    reported_source: row.reported_source.clone(),
                })
                .collect(),
        }
    }
}

impl PoolNotes {
    fn new() -> Self {
        Self {
            fields: "this file is an allowlist: every field below was chosen by name, so nothing \
                     else is copied out of the catalog or the document"
                .to_owned(),
            endpoints: "a member's endpoint, region and bucket are not here, and neither is its \
                        credentials_file: a member row is identified by its id, and where requests \
                        go is the document's business, not a support ticket's"
                .to_owned(),
            object_keys:
                "no object key appears in this file, not even as an example: a key is the \
                          name of somebody's file, and counts and sizes are enough to read a pool"
                    .to_owned(),
            credentials:
                "the per-member DPAPI blobs under credentials/ are never opened and never \
                          copied; this file holds no keys and no sealed values"
                    .to_owned(),
        }
    }

    fn with_reason(reason: &str) -> Self {
        let mut notes = Self::new();
        notes.fields = format!("{} -- pool: {reason}", notes.fields);
        notes
    }
}

#[derive(Serialize)]
struct FileEntry {
    name: String,
    bytes: u64,
}

#[cfg(test)]
mod tests;
