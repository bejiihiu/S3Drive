//! The chunk-aware pool checks `s3drive doctor` runs for a `[pool]` document.
//!
//! Every check reads only what is on this machine: the document, the local
//! catalog (`pools/<pool>/catalog.db`) and the control member's sealed key file.
//! The one check that has to look at a bucket -- whether the old
//! `.s3drive/journal/` records are still there -- goes through the injected
//! [`super::Probes::legacy_journal`] probe, whose production implementation
//! lists the control member once and gives up after three seconds; a machine
//! that cannot ask reports "not checked", never a guessed answer.
//!
//! A failure is a broken invariant a mount relies on: the catalog is not the
//! schema this build reads, the control member cannot sign (no usable sealed
//! credentials) or cannot guard writes, `indexed_used` disagrees with the
//! piece rows, or the local ref chain disagrees with itself. A warning is work
//! left behind or a promise that is weaker than asked for: members the mirror
//! or EC protection cannot spread over, open piece intents/chunk transactions,
//! GC candidates past their grace, and old `.s3drive/journal/` records.

use std::path::{Path, PathBuf};
use std::time::Duration;

use s3drive_catalog::pool::SCHEMA_VERSION;
use s3drive_config::{Config, PoolConfig};
use s3drive_storage::ListRequest;

use super::{Check, LegacyJournalProbe};
use crate::engine::pool::{Adapters, Providers};
use crate::pool::catalog::{Catalog, Facts, INTENT_GRACE_MS};
use crate::pool::status::domains_of;

/// How long the production legacy-journal probe waits for a listing.
const LEGACY_LIST_TIMEOUT: Duration = Duration::from_secs(3);

/// The local catalog as the checks need it: the schema the file carries and,
/// when this build can read it, the facts.
struct PoolFacts {
    path: PathBuf,
    schema: Option<u32>,
    facts: Option<Facts>,
    problem: Option<String>,
}

impl PoolFacts {
    fn read(pool: &PoolConfig, data_dir: &Path, now_ms: u64) -> Self {
        let path = data_dir.join("pools").join(&pool.name).join("catalog.db");
        let unread = |schema: Option<u32>, problem: String| Self {
            path: path.clone(),
            schema,
            facts: None,
            problem: Some(problem),
        };
        let catalog = match Catalog::open(&path) {
            Ok(Some(catalog)) => catalog,
            Ok(None) => {
                return Self {
                    path,
                    schema: None,
                    facts: None,
                    problem: None,
                };
            }
            Err(error) => return unread(None, error.to_string()),
        };
        let schema = match catalog.schema_version() {
            Ok(schema) => schema,
            Err(error) => return unread(None, error.to_string()),
        };
        if schema != SCHEMA_VERSION {
            let text = schema_problem(&path, &pool.name, schema);
            return unread(Some(schema), text);
        }
        match catalog.facts(now_ms) {
            Ok(facts) => Self {
                path,
                schema: Some(schema),
                facts: Some(facts),
                problem: None,
            },
            Err(error) => unread(Some(schema), error.to_string()),
        }
    }
}

/// The sentence a wrong schema earns, naming the command that converts a
/// v1/v2 file.
fn schema_problem(path: &Path, pool: &str, schema: u32) -> String {
    let at = path.display();
    match schema {
        1 => format!(
            "the pool catalog at {at} is schema v1 (whole-object). First create a v2 backup with \
             the 0.1.0 build, then run `s3drive pool migrate {pool}` offline to convert it to the \
             chunk catalog (v3); this build reads v3"
        ),
        2 => format!(
            "the pool catalog at {at} is schema v2 (whole-object); chunk storage needs schema v3. \
             Run `s3drive pool migrate {pool}` once, offline and with no mount running, to convert \
             it; then run this command again"
        ),
        other => format!(
            "the pool catalog at {at} is schema v{other}; this build reads schema v{SCHEMA_VERSION}. \
             A catalog written by a newer release cannot be read by this build"
        ),
    }
}

/// Every pool check, in the order `doctor` prints them.
pub(crate) fn checks(
    pool: &PoolConfig,
    data_dir: &Path,
    now_ms: u64,
    legacy: &LegacyJournalProbe,
) -> Vec<Check> {
    let facts = PoolFacts::read(pool, data_dir, now_ms);
    vec![
        catalog_check(pool, &facts),
        registry_check(pool, &facts),
        control_key_check(pool, data_dir),
        control_writes_check(pool),
        conditional_delete_check(pool),
        domains_check(pool),
        journal_check(pool, &facts),
        gc_check(pool, &facts),
        ledger_check(pool, &facts),
        refs_check(pool, &facts),
        legacy_journal_check(pool, legacy),
    ]
}

fn catalog_check(pool: &PoolConfig, facts: &PoolFacts) -> Check {
    let label = format!("pool catalog ({})", pool.name);
    if let Some(problem) = &facts.problem {
        return Check::fail(label, problem.clone());
    }
    let Some(read) = &facts.facts else {
        return Check::pass(
            label,
            format!(
                "{} (not created yet: this machine has never mounted the pool)",
                facts.path.display()
            ),
        );
    };
    Check::pass(
        label,
        format!(
            "{} (schema v{}, format {}, seq {}, {} files, {} chunks, {} pieces)",
            facts.path.display(),
            facts.schema.unwrap_or(0),
            read.format_version,
            read.seq,
            read.analytics.files,
            read.analytics.chunks,
            read.analytics.pieces,
        ),
    )
}

/// The registry is the `members` table and the document is the set it should
/// hold. A mount registers the document's members on open, so a missing row is
/// stale rather than broken; a row the document dropped still holds pieces.
fn registry_check(pool: &PoolConfig, state: &PoolFacts) -> Check {
    let label = format!("pool registry ({})", pool.name);
    let Some(facts) = &state.facts else {
        return Check::pass(
            label,
            "no readable catalog yet, so there is nothing to be out of sync with",
        );
    };
    let missing: Vec<&str> = pool
        .members
        .iter()
        .filter(|member| facts.member(&member.id).is_none())
        .map(|member| member.id.as_str())
        .collect();
    let extra: Vec<&str> = facts
        .members
        .iter()
        .filter(|row| !pool.members.iter().any(|member| member.id == row.id))
        .map(|row| row.id.as_str())
        .collect();
    if !missing.is_empty() {
        return Check::warn(
            label,
            format!(
                "the catalog has no row for {}; a mount registers the document's members when it \
                 opens, so the next mount syncs it",
                missing.join(", ")
            ),
        );
    }
    if !extra.is_empty() {
        return Check::warn(
            label,
            format!(
                "every member of the document has a row, and the catalog still holds {}: {} (they \
                 keep counting in Used and take no new pieces until they are drained and detached)",
                if extra.len() == 1 {
                    "a member the document dropped"
                } else {
                    "members the document dropped"
                },
                extra.join(", ")
            ),
        );
    }
    Check::pass(
        label,
        format!(
            "every {} of the document has a row",
            if pool.members.len() == 1 {
                "member".to_owned()
            } else {
                format!("{} members", pool.members.len())
            }
        ),
    )
}

/// The control member's sealed secret is the input the control chain key is
/// derived from; without it a mount refuses because manifests, heads, journal
/// records and dedup ids are all keyed from it.
fn control_key_check(pool: &PoolConfig, data_dir: &Path) -> Check {
    let label = format!("pool control key ({})", pool.name);
    let control = pool.metadata.member.as_str();
    let Some(entry) = pool.members.iter().find(|member| member.id == control) else {
        return Check::fail(
            label,
            format!(
                "{control} is pinned as the control member and is not one of the pool's members"
            ),
        );
    };
    if !entry.use_installer_credentials {
        return Check::fail(
            label,
            format!(
                "the control member {control} signs with the SDK's own chain \
                 (`use_installer_credentials = false`), so there is no sealed secret to derive the \
                 pool's control chain key from; set `use_installer_credentials = true` and seal \
                 its keys with `s3drive pool member add --write-config` (or point \
                 `credentials_file` at them)"
            ),
        );
    }
    let path = entry.credentials_file.clone().unwrap_or_else(|| {
        s3drive_credentials::member_file_path(data_dir, control).unwrap_or_default()
    });
    match s3drive_credentials::read_member_file(&path, control, &entry.endpoint) {
        Ok(_) => Check::pass(
            label,
            format!(
                "{control} has usable sealed credentials at {}; the control chain key can be \
                 derived",
                path.display()
            ),
        ),
        Err(error) => Check::fail(
            label,
            format!(
                "the control member {control} has no usable sealed credentials at {}: {error}. \
                 Seal them with `s3drive pool member add --write-config`",
                path.display()
            ),
        ),
    }
}

/// The pinned control member is where heads, manifests and the journal chain
/// live; the fleet refuses a control member that does not confirm conditional
/// writes, so this is a hard pre-flight check with the probe as the remedy.
fn control_writes_check(pool: &PoolConfig) -> Check {
    let label = format!("pool control writes ({})", pool.name);
    let control = pool.metadata.member.as_str();
    let Some(entry) = pool.members.iter().find(|member| member.id == control) else {
        return Check::pass(
            label,
            "no control member in the document; the control key check names it",
        );
    };
    let state = entry.capabilities.conditional_writes.as_str();
    if state == "confirmed" {
        return Check::pass(
            label,
            format!("{control} states conditional_writes = confirmed"),
        );
    }
    Check::fail(
        label,
        format!(
            "the control member {control} states conditional_writes = {state}; the chunk control \
             plane writes heads and journal records with If-Match and the pool refuses to mount \
             without it. Measure the endpoint with `s3drive pool member probe {} {control}` (a \
             write probe) or set `capabilities.conditional_writes = \"confirmed\"` once it is \
             proven",
            pool.name
        ),
    )
}

/// Garbage collection, piece moves and `import --remove-source` delete member
/// objects under `If-Match`; a member whose document does not confirm a
/// conditional delete defers those operations. A warning, not a failure: the
/// pool still reads and writes, it just cannot clean up on that member until
/// the axis is answered.
fn conditional_delete_check(pool: &PoolConfig) -> Check {
    let label = format!("pool conditional delete ({})", pool.name);
    let unconfirmed: Vec<String> = pool
        .members
        .iter()
        .filter(|member| {
            member.capabilities.conditional_delete != s3drive_config::CapabilityState::Confirmed
        })
        .map(|member| {
            format!(
                "{} ({})",
                member.id,
                member.capabilities.conditional_delete.as_str()
            )
        })
        .collect();
    let Some(first) = pool.members.iter().find(|member| {
        member.capabilities.conditional_delete != s3drive_config::CapabilityState::Confirmed
    }) else {
        return Check::pass(
            label,
            format!(
                "all {} member(s) state conditional_delete = confirmed",
                pool.members.len()
            ),
        );
    };
    Check::warn(
        label,
        format!(
            "conditional_delete is not confirmed for {}; garbage collection, piece moves and \
             `s3drive pool import --remove-source` defer deletes on those members until it is. \
             Run `s3drive pool member probe {} {} --write` to measure the delete condition, or \
             set it once proven with `s3drive pool member update {} {} --conditional-delete \
             confirmed`",
            unconfirmed.join(", "),
            pool.name,
            first.id,
            pool.name,
            first.id
        ),
    )
}

/// The distinct failure domains the document declares, against what the
/// default protection and every `[[pool.chunks.rules]]` entry need. Domains are
/// declared labels, not verified facts; a shortfall here is a config refusal at
/// load, and this check says the same thing on a document that somehow got past
/// it (a rule added by hand, a member probe clearing a confirmation).
fn domains_check(pool: &PoolConfig) -> Check {
    let label = format!("pool domains ({})", pool.name);
    let groups = domains_of(pool);
    let declared = groups.len();
    let summary: Vec<String> = groups
        .into_iter()
        .map(|line| format!("{} ({})", line.domain, line.members.join(", ")))
        .collect();
    let mut shortfalls = Vec::new();
    let default = pool.chunks.protection;
    let needed = usize::from(default.required_domains());
    if needed > 1 && declared < needed {
        shortfalls.push(format!(
            "protection {} needs {needed} distinct declared failure domains and the document \
             declares {declared}",
            default.as_str()
        ));
    }
    for rule in &pool.chunks.rules {
        let protection = rule.protection;
        let needed = usize::from(protection.required_domains());
        if needed > 1 && declared < needed {
            shortfalls.push(format!(
                "rule {:?} ({}) needs {needed} distinct declared failure domains and the document \
                 declares {declared}",
                rule.path,
                protection.as_str()
            ));
        }
    }
    if !shortfalls.is_empty() {
        return Check::warn(
            label,
            format!(
                "{}; declared domains (labels, not verified): {}; the pool refuses a protection \
                 it cannot place at load",
                shortfalls.join("; "),
                summary.join("; ")
            ),
        );
    }
    Check::pass(
        label,
        format!(
            "{declared} declared domain(s) among {} member(s): {}; default protection {} needs \
             {}",
            pool.members.len(),
            summary.join("; "),
            default.as_str(),
            default.required_domains()
        ),
    )
}

fn journal_check(pool: &PoolConfig, state: &PoolFacts) -> Check {
    let label = format!("pool journal ({})", pool.name);
    let Some(facts) = &state.facts else {
        return Check::pass(label, "no readable catalog yet, this pool has never run");
    };
    let open = facts.open_transactions + facts.open_piece_intents;
    if open == 0 {
        return Check::pass(label, "no open chunk transactions or piece intents");
    }
    let grace = crate::engine_state::human_age(INTENT_GRACE_MS / 1_000);
    let stale = facts.stale_transactions + facts.stale_intents;
    let mut detail = format!(
        "{} open chunk transaction(s) and {} open piece intent(s)",
        facts.open_transactions, facts.open_piece_intents
    );
    if let Some(age) = facts.oldest_open_age_ms {
        detail.push_str(&format!(
            ", oldest {}",
            crate::engine_state::human_age(age / 1_000)
        ));
    }
    if stale > 0 {
        detail.push_str(&format!("; {stale} untouched for over {grace}"));
    }
    detail.push_str(
        "; a mount's recovery pass settles them, and until it does the work is left open",
    );
    Check::warn(label, detail)
}

fn gc_check(pool: &PoolConfig, state: &PoolFacts) -> Check {
    let label = format!("pool gc ({})", pool.name);
    let grace_hours = pool.chunks.gc_grace_hours;
    if grace_hours == 0 {
        let mut detail = String::from(
            "gc_grace_hours is 0: with no grace a manual `s3drive pool gc` (or a mount's sweep) \
             can delete a chunk the moment it becomes unreachable, before a writer that is about \
             to reference it again commits; set pool.chunks.gc_grace_hours above 0",
        );
        if let Some(facts) = &state.facts
            && facts.gc_candidates > 0
        {
            detail.push_str(&format!(
                " ({} candidate(s), {} estimated, oldest marked {} ago)",
                facts.gc_candidates,
                crate::cache::human_bytes(facts.gc_candidate_bytes),
                crate::engine_state::human_age(facts.gc_oldest_marked_age_ms.unwrap_or(0) / 1_000)
            ));
        }
        return Check::warn(label, detail);
    }
    let Some(facts) = &state.facts else {
        return Check::pass(label, "no readable catalog yet, nothing to count");
    };
    if facts.gc_candidates == 0 {
        return Check::pass(label, "no GC candidates");
    }
    let grace_ms = u64::from(grace_hours).saturating_mul(3_600_000);
    let oldest_age = facts.gc_oldest_marked_age_ms.unwrap_or(0);
    let due = oldest_age >= grace_ms;
    let detail = format!(
        "{} candidate(s) ({} estimated), oldest marked {} ago; {} (grace is {grace_hours}h). \
         `s3drive pool gc {}` sweeps them once the grace has passed",
        facts.gc_candidates,
        crate::cache::human_bytes(facts.gc_candidate_bytes),
        crate::engine_state::human_age(oldest_age / 1_000),
        if due {
            "past the grace"
        } else {
            "still inside the grace"
        },
        pool.name
    );
    Check::warn(label, detail)
}

/// `capacity.indexed_used` against the sum of the member's `chunk_pieces`
/// bytes (raw = size, EC shard = the ceil(size/4) even shard size). The ledger
/// is what admission and Free are computed from, so a drift is a write path
/// that forgot its hook, not a rounding difference.
fn ledger_check(pool: &PoolConfig, state: &PoolFacts) -> Check {
    let label = format!("pool ledger ({})", pool.name);
    let Some(facts) = &state.facts else {
        return Check::pass(label, "no ledger to reconcile yet");
    };
    let mut ids: Vec<&str> = facts.capacities.keys().map(String::as_str).collect();
    for id in facts.held.keys() {
        if !facts.capacities.contains_key(id) {
            ids.push(id.as_str());
        }
    }
    ids.sort_unstable();
    let mut drifted = Vec::new();
    for id in ids {
        let stored = facts.capacities.get(id).map_or(0, |row| row.indexed_used);
        let derived = facts.held_by(id).1;
        if stored != derived {
            drifted.push(format!(
                "{id} stores {} where its piece rows add up to {}",
                crate::cache::human_bytes(stored),
                crate::cache::human_bytes(derived)
            ));
        }
    }
    if drifted.is_empty() {
        return Check::pass(
            label,
            "every member's indexed_used is the sum of its piece bytes",
        );
    }
    Check::fail(
        label,
        format!(
            "{}; the ledger is what admission and Free are computed from, so this is a write path \
             that forgot its hook",
            drifted.join("; ")
        ),
    )
}

fn refs_check(pool: &PoolConfig, state: &PoolFacts) -> Check {
    let label = format!("pool refs ({})", pool.name);
    let Some(facts) = &state.facts else {
        return Check::pass(label, "no readable catalog yet, no refs to check");
    };
    if facts.ref_problems.is_empty() {
        return Check::pass(
            label,
            "every live generation agrees with its refs and every ref with its chunk row",
        );
    }
    Check::fail(
        label,
        format!(
            "{}; `s3drive pool verify {}` is the full check",
            facts.ref_problems.join("; "),
            pool.name
        ),
    )
}

fn legacy_journal_check(pool: &PoolConfig, probe: &LegacyJournalProbe) -> Check {
    let label = format!("pool legacy journal ({})", pool.name);
    if !probe.checked {
        return Check::pass(label, format!("not checked: {}", probe.detail));
    }
    if probe.present {
        return Check::warn(
            label,
            format!(
                "legacy .s3drive/journal/ records are still in the control member's bucket ({}); \
                 the chunk control plane ignores them and they are harmless, delete them by hand \
                 when convenient",
                probe.detail
            ),
        );
    }
    Check::pass(
        label,
        format!(
            "no legacy .s3drive/journal/ records in the control member's bucket ({})",
            probe.detail
        ),
    )
}

/// The production legacy-journal probe: list one page under
/// `<reserved_prefix>/journal/` on the control member, with a three-second
/// budget. Every reason it cannot ask is a "not checked" sentence, never a
/// warning or a failure.
pub(crate) fn probe_legacy_journal(
    config: &Config,
    pool: &PoolConfig,
    data_dir: &Path,
) -> LegacyJournalProbe {
    let control = pool.metadata.member.as_str();
    let Some(entry) = pool.members.iter().find(|member| member.id == control) else {
        return LegacyJournalProbe::unchecked(
            "the control member is not described in the document",
        );
    };
    if !entry.use_installer_credentials {
        return LegacyJournalProbe::unchecked(
            "the control member signs with the SDK's own chain, so its bucket is not listed here",
        );
    }
    let key_path = entry.credentials_file.clone().unwrap_or_else(|| {
        s3drive_credentials::member_file_path(data_dir, control).unwrap_or_default()
    });
    if !key_path.is_file() {
        return LegacyJournalProbe::unchecked(format!(
            "no sealed credentials at {}",
            key_path.display()
        ));
    }
    let model = match pool.to_pool() {
        Ok(model) => model,
        Err(error) => {
            return LegacyJournalProbe::unchecked(format!("the pool does not resolve: {error}"));
        }
    };
    let store = match Providers.store(entry, config, data_dir) {
        Ok(store) => store,
        Err(error) => {
            return LegacyJournalProbe::unchecked(format!(
                "the control member adapter could not be built: {error}"
            ));
        }
    };
    let root = model.reserved_prefix.trim_end_matches('/');
    let prefix = format!("{root}/journal/");
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            return LegacyJournalProbe::unchecked(format!(
                "the local runtime did not start: {error}"
            ));
        }
    };
    let mut request = ListRequest::new(prefix.clone());
    request.max_keys = 1;
    let listing = runtime.block_on(async {
        tokio::time::timeout(
            LEGACY_LIST_TIMEOUT,
            store.list_page(request, tokio_util::sync::CancellationToken::new()),
        )
        .await
    });
    match listing {
        Ok(Ok(page)) if page.entries.is_empty() => {
            LegacyJournalProbe::checked(false, format!("nothing under {prefix}"))
        }
        Ok(Ok(page)) => LegacyJournalProbe::checked(
            true,
            format!(
                "a listing under {prefix} returned {} key(s)",
                page.entries.len()
            ),
        ),
        Ok(Err(error)) => {
            LegacyJournalProbe::unchecked(format!("listing {prefix} failed: {error}"))
        }
        Err(_) => LegacyJournalProbe::unchecked(format!(
            "listing {prefix} timed out after {LEGACY_LIST_TIMEOUT:?}"
        )),
    }
}
