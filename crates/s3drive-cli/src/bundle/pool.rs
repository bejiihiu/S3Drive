//! `pool.json`: the pool's diagnosis on an allowlist of fields.
//!
//! Every field below is chosen by name from the chunk-aware `pool status`
//! report ([`crate::pool::status::StatusReport`]) and the document's chunk
//! section. Nothing is copied out of the catalog by dumping a row, and nothing
//! is filtered out afterwards -- a denylist of words would have to guess what a
//! person put in a bucket or an object key, and this file must not carry any
//! of that at all. No endpoint, bucket, prefix, object key, credential file
//! path or sealed value has a field here to land in.

use s3drive_config::PoolConfig;
use serde::Serialize;

use crate::pool::status::StatusReport;

/// Schema of `pool.json`: two is the chunk model (one was the removed
/// whole-object block).
pub const POOL_FILE_SCHEMA: u32 = 2;

#[derive(Serialize)]
pub struct PoolFile {
    schema: u32,
    notes: PoolNotes,
    pool: Option<SelectedPool>,
    catalog: Option<SelectedCatalog>,
    usage: Option<SelectedUsage>,
    capacity: Option<SelectedCapacity>,
    members: Vec<SelectedMember>,
    domains: Vec<SelectedDomain>,
    rules: Vec<SelectedRule>,
    config: Option<SelectedConfig>,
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

#[derive(Serialize)]
struct SelectedPool {
    name: String,
    drive_letter: String,
    consistency: String,
    enabled: bool,
    mode: String,
    control_member: String,
    chunk_size: u64,
    protection: String,
    dedup: String,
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
    format: Option<u32>,
    epoch: Option<String>,
    seq: Option<u64>,
    problem: Option<String>,
}

#[derive(Serialize)]
struct SelectedUsage {
    logical: u64,
    unique: u64,
    data_stored: u64,
    parity_stored: u64,
    physical: u64,
    files: u64,
    chunks: u64,
    pieces: u64,
    generations: u64,
    open_transactions: u64,
    open_piece_intents: u64,
    stale_piece_intents: u64,
    stale_transactions: u64,
    pending_uploads: u64,
    pending_migrations: u64,
    gc_candidates: u64,
    gc_candidate_bytes: u64,
    degraded_members: u16,
    allocation_protection: String,
    declared_domains: usize,
    allocation_total: u64,
    allocation_free: Option<u64>,
}

#[derive(Serialize)]
struct SelectedCapacity {
    mode: String,
    total_source: String,
    total: Option<u64>,
    used: Option<u64>,
    reserved: Option<u64>,
    pending_uploads: Option<u64>,
    free: Option<u64>,
    reachable: Option<u64>,
    reported: Option<u64>,
    confidence: String,
    refusal: Option<String>,
}

#[derive(Serialize)]
struct SelectedMember {
    id: String,
    documented: bool,
    health: Option<String>,
    lifecycle: Option<String>,
    failure_domain: Option<String>,
    limit: Option<u64>,
    indexed_used: Option<u64>,
    used: Option<u64>,
    reserved: Option<u64>,
    pending_uploads: Option<u64>,
    reserve_floor: u64,
    free: Option<u64>,
    confidence: Option<String>,
    write_eligible: bool,
    reported_value: Option<u64>,
    reported_source: Option<String>,
    reported_at_ms: Option<u64>,
}

#[derive(Serialize)]
struct SelectedDomain {
    domain: String,
    members: usize,
}

#[derive(Serialize)]
struct SelectedRule {
    path: String,
    protection: String,
}

/// The `[pool.chunks]` knobs, in numbers, plus the capacity mode. No member
/// endpoint, bucket or key path is part of it.
#[derive(Serialize)]
struct SelectedConfig {
    capacity_mode: String,
    chunk_size: u64,
    protection: String,
    dedup: String,
    block_cache_mb: u32,
    read_concurrency: u32,
    write_concurrency: u32,
    gc_grace_hours: u32,
    max_manifest_bytes: u64,
    rule_count: usize,
}

impl PoolFile {
    /// The document holds no pool (or does not load at all): the file still
    /// exists, with the reason, so a reader can tell "nothing to report" from
    /// "this bundle forgot the pool".
    pub fn absent(reason: &str) -> Self {
        Self {
            schema: POOL_FILE_SCHEMA,
            notes: PoolNotes::with_reason(reason),
            pool: None,
            catalog: None,
            usage: None,
            capacity: None,
            members: Vec::new(),
            domains: Vec::new(),
            rules: Vec::new(),
            config: None,
        }
    }

    /// The file from the shared chunk status report and the document.
    pub fn of(block: &StatusReport, pool: &PoolConfig) -> Self {
        let usage = block.usage.as_ref().map(|usage| SelectedUsage {
            logical: usage.logical,
            unique: usage.unique,
            data_stored: usage.data_stored,
            parity_stored: usage.parity_stored,
            physical: usage.physical,
            files: usage.files,
            chunks: usage.chunks,
            pieces: usage.pieces,
            generations: usage.generations,
            open_transactions: usage.open_transactions,
            open_piece_intents: usage.open_piece_intents,
            stale_piece_intents: usage.stale_piece_intents,
            stale_transactions: usage.stale_transactions,
            pending_uploads: usage.pending_uploads,
            pending_migrations: usage.pending_migrations,
            gc_candidates: usage.gc_candidates,
            gc_candidate_bytes: usage.gc_candidate_bytes,
            degraded_members: usage.degraded_members,
            allocation_protection: block.allocation.protection.clone(),
            declared_domains: block.allocation.declared_domains,
            allocation_total: block.allocation.total,
            allocation_free: block.allocation.free,
        });

        let members = block
            .members
            .iter()
            .map(|member| {
                let domain = block
                    .domains
                    .iter()
                    .find(|line| line.members.iter().any(|id| id == &member.id))
                    .map(|line| line.domain.clone());
                let reported = member.reported.as_ref();
                SelectedMember {
                    id: member.id.clone(),
                    documented: member.documented,
                    health: member.health.clone(),
                    lifecycle: member.lifecycle.clone(),
                    failure_domain: domain,
                    limit: member.limit,
                    indexed_used: member.indexed_used,
                    used: member.used,
                    reserved: member.reserved,
                    pending_uploads: member.pending_uploads,
                    reserve_floor: member.reserve_floor,
                    free: member.free,
                    confidence: member.confidence.clone(),
                    write_eligible: member.write_eligible,
                    reported_value: reported.map(|figure| figure.value),
                    reported_source: reported.map(|figure| figure.source.clone()),
                    reported_at_ms: reported.and_then(|figure| figure.at_ms),
                }
            })
            .collect();

        let domains = block
            .domains
            .iter()
            .map(|line| SelectedDomain {
                domain: line.domain.clone(),
                members: line.members.len(),
            })
            .collect();

        let rules = block
            .rules
            .iter()
            .map(|rule| SelectedRule {
                path: rule.path.clone(),
                protection: rule.protection.clone(),
            })
            .collect();

        Self {
            schema: POOL_FILE_SCHEMA,
            notes: PoolNotes::with_reason(&format!(
                "reported state: {} ({} reason(s))",
                block.state,
                block.reasons.len()
            )),
            pool: Some(SelectedPool {
                name: block.pool.name.clone(),
                drive_letter: block.pool.drive_letter.clone(),
                consistency: block.pool.consistency.clone(),
                enabled: block.pool.enabled,
                mode: block.capacity.mode.clone(),
                control_member: block.pool.control_member.clone(),
                chunk_size: block.pool.chunk_size,
                protection: block.pool.default_protection.clone(),
                dedup: block.pool.dedup.clone(),
                state: block.state.clone(),
                reasons: block.reasons.clone(),
            }),
            catalog: Some(SelectedCatalog {
                path: block.catalog.path.clone(),
                present: block.catalog.present,
                measured: block.usage.is_some(),
                schema: block.catalog.schema_version,
                schema_expected: s3drive_catalog::pool::SCHEMA_VERSION,
                format: block.catalog.format_version,
                epoch: block.catalog.epoch.clone(),
                seq: block.catalog.seq,
                problem: block.catalog.problem.clone(),
            }),
            usage,
            capacity: Some(SelectedCapacity {
                mode: block.capacity.mode.clone(),
                total_source: block.capacity.total_source.clone(),
                total: block.capacity.total,
                used: block.capacity.used,
                reserved: block.capacity.reserved,
                pending_uploads: block.capacity.pending_uploads,
                free: block.capacity.free,
                reachable: block.capacity.reachable,
                reported: block.capacity.reported,
                confidence: block.capacity.confidence.clone(),
                refusal: block.capacity.refusal.clone(),
            }),
            members,
            domains,
            rules,
            config: Some(SelectedConfig {
                capacity_mode: pool.capacity.mode.as_str().to_owned(),
                chunk_size: block.pool.chunk_size,
                protection: block.pool.default_protection.clone(),
                dedup: block.pool.dedup.clone(),
                block_cache_mb: pool.chunks.block_cache_mb,
                read_concurrency: pool.chunks.read_concurrency,
                write_concurrency: pool.chunks.write_concurrency,
                gc_grace_hours: pool.chunks.gc_grace_hours,
                max_manifest_bytes: pool.chunks.max_manifest_bytes.as_bytes(),
                rule_count: pool.chunks.rules.len(),
            }),
        }
    }
}

impl PoolNotes {
    fn new() -> Self {
        Self {
            fields: "this file is an allowlist: every field below was chosen by name from the \
                     chunk status report, so nothing else is copied out of the catalog or the \
                     document"
                .to_owned(),
            endpoints: "a member's endpoint, region, bucket and key prefix are not here, and \
                        neither is its credential file path: a member is identified by its id, \
                        and where requests go is the document's business, not a support ticket's"
                .to_owned(),
            object_keys: "no object key and no file key appears in this file, not even as an \
                          example: a key is the name of somebody's file, and counts and sizes are \
                          enough to read a pool"
                .to_owned(),
            credentials: "the per-member DPAPI blobs under credentials/ are never opened and \
                          never copied here; this file holds no keys and no sealed values"
                .to_owned(),
        }
    }

    fn with_reason(reason: &str) -> Self {
        let mut notes = Self::new();
        notes.fields = format!("{} -- pool: {reason}", notes.fields);
        notes
    }
}
