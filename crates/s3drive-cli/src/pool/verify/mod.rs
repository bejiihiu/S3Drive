//! `s3drive pool verify`: the local consistency sweep over the chunk chain.
//!
//! Nothing is repaired and nothing is written. The checks walk the chain in
//! order: control heads against `chunk_files`, every committed generation's
//! manifest (fetched and sha-verified from the control member) against
//! `chunk_refs`, referenced chunks against their refs (size, checksum,
//! encoding, block-digest anchor), piece rows against the chunk's promised
//! encoding/copies and distinct failure domains, the capacity ledger against
//! the derived piece bytes, and snapshot refs against committed generations.
//! `--deep` re-reads selected chunks (or `--sample N`, or `--chunk ID`, or all)
//! from the member stores, verifying every piece checksum and, for EC, the
//! reconstruction from four verified shards.
//!
//! Exit codes: 0 no findings, 25 at least one disagreement or unreadable piece,
//! 26 a catalog/assembly refusal.

mod checks;
mod chunks;
mod deep;
mod render;
mod report;
mod state;

use s3drive_catalog::pool::ChunkId;
use s3drive_pool::MemberId;
use tokio_util::sync::CancellationToken;

use super::command::VerifyArgs;
use super::{Context, Report, load_document, open_assembly, pool_of, runtime};
use crate::engine::pool::Adapters;
use crate::error::{CliError, Outcome};

use report::{SCHEMA, Scope, Summary, VerifyReport};
use state::CatalogState;

/// `pool verify <name> [--deep] [--sample N] [--chunk ID] [--member ID] [--json]`.
pub(crate) fn run(
    context: &Context,
    args: &VerifyArgs,
    adapters: &dyn Adapters,
) -> Result<Report, CliError> {
    let config = load_document(context)?;
    let document = pool_of(&config, context, Some(&args.name))?;
    let assembly = open_assembly(context, &document, &config, adapters)?;
    let filter = match &args.chunk {
        Some(raw) => Some(
            ChunkId::parse(raw)
                .map_err(|error| CliError::message(format!("--chunk {raw:?}: {error}")))?,
        ),
        None => None,
    };
    let member_filter = match &args.member {
        Some(raw) => Some(
            MemberId::new(raw.clone())
                .map_err(|error| CliError::message(format!("--member {raw:?}: {error}")))?,
        ),
        None => None,
    };
    let state = CatalogState::read(&assembly)?;
    if let Some(member) = &member_filter
        && !state.member_domains.contains_key(member.as_str())
    {
        return Err(CliError::message(format!(
            "member {member} is not in this pool"
        )));
    }
    let mut report = VerifyReport {
        schema: SCHEMA,
        pool: document.name.clone(),
        scope: Scope {
            deep: args.deep,
            sample: args.sample,
            chunk: filter.as_ref().map(ToString::to_string),
            member: member_filter.as_ref().map(ToString::to_string),
        },
        clean: true,
        summary: Summary::default(),
        findings: Vec::new(),
    };
    report.summary.files = state.files.len() as u64;
    report.summary.generations = state.generations.len() as u64;
    report.summary.refs = state.refs.len() as u64;
    report.summary.chunks = state.chunks.len() as u64;
    report.summary.pieces = state.chunks.iter().map(|c| c.pieces.len() as u64).sum();
    report.summary.snapshots = state.snapshots.len() as u64;
    report.summary.ledger_members = state.capacities.len() as u64;
    let runtime = runtime()?;
    let cancel = CancellationToken::new();
    let plane = assembly.store().plane();
    if filter.is_none() {
        checks::check_heads(&mut report, &state, &runtime, plane.as_ref(), &cancel);
        checks::check_manifests(&mut report, &state, &runtime, plane.as_ref(), &cancel);
        checks::check_snapshots(&mut report, &state);
        checks::check_ledger(&mut report, &state, &assembly)?;
    }
    // chunks: refs, rows, pieces, domains
    for entry in &state.chunks {
        if let Some(filter) = &filter
            && &entry.chunk.id != filter
        {
            continue;
        }
        chunks::check_chunk(&mut report, &state, entry, member_filter.as_ref());
    }
    // deep reads
    if args.deep {
        let selected = deep::select_deep_chunks(&state, filter.as_ref(), args.sample);
        for chunk_id in selected {
            let Some(entry) = state
                .chunks
                .iter()
                .find(|entry| entry.chunk.id.as_str() == chunk_id)
            else {
                continue;
            };
            report.summary.deep_chunks += 1;
            runtime.block_on(deep::deep_check(
                &mut report,
                &assembly,
                entry,
                member_filter.as_ref(),
                &cancel,
            ));
        }
    }
    report.clean = report.findings.is_empty();
    let code = if report.clean {
        0
    } else {
        super::error::EXIT_INTEGRITY
    };
    let text = if args.json {
        super::json(&report)?
    } else {
        render::render(&report)
    };
    Ok(Report {
        text,
        outcome: Outcome::new(code),
    })
}
