//! `pool create`: a fresh `[pool]` table with its first member and a fresh v3
//! chunk catalog.

use s3drive_config::pool::{MetadataSection, PoolConfig};

use crate::error::CliError;
use crate::pool::command::CreateArgs;
use crate::pool::error::PoolError;
use crate::pool::{Context, Report, load_document, shown};

use super::errors::validation_error;
use super::flags::{chunk_size_of, consistency_of, dedup_of, member_of, protection_of};
use super::write::write;

/// `pool create`: write a `[pool]` table with its first member.
pub(crate) fn create(context: &Context, args: &CreateArgs) -> Result<Report, CliError> {
    let config = load_document(context)?;
    if let Some(existing) = &config.pool {
        return Err(CliError::message(format!(
            "{} already holds the pool {:?}; a document holds one pool, so add members with \
             `pool member add {} <id> ...`",
            shown(&context.config_path),
            existing.name,
            existing.name
        )));
    }
    let member = member_of(&args.member)?;
    let control = args
        .control_member
        .clone()
        .unwrap_or_else(|| member.id.clone());
    let chunks = s3drive_config::pool::ChunksSection {
        chunk_size: chunk_size_of(args.chunk_size.as_deref())?,
        protection: protection_of(&args.protection)?,
        dedup: dedup_of(&args.dedup)?,
        ..Default::default()
    };
    let pool = PoolConfig {
        name: args.name.clone(),
        drive_letter: args.drive_letter.clone(),
        enabled: true,
        consistency: consistency_of(&args.consistency)?,
        namespace: None,
        volume_size: None,
        capacity: Default::default(),
        placement: Default::default(),
        chunks,
        removed_replication: (),
        metadata: MetadataSection {
            member: control,
            journal: true,
            snapshots: true,
            snapshot_every_mutations: s3drive_pool::DEFAULT_SNAPSHOT_EVERY_OPS,
        },
        rules: Vec::new(),
        members: vec![member],
    };
    // validate against the declared failure domains before touching the config:
    // the model also feeds the fresh v3 catalog create writes next
    let model = pool.to_pool().map_err(validation_error)?;
    if let Err(error) = pool.chunks.validate(&model.members) {
        return Err(validation_error(error));
    }
    let report = write(context, &config, &pool, "")?;
    // a fresh chunk catalog (v3), created straight at the chunk format stamp:
    // no v2 file is ever written for a new pool
    let catalog_path = context.catalog_path(&pool.name);
    let catalog = crate::engine::pool::open_catalog(&catalog_path, &pool.name, context.now_ms)
        .map_err(|error| match error {
            crate::engine::pool::AssemblyError::Document(text) => {
                CliError::Pool(PoolError::Document(text))
            }
            crate::engine::pool::AssemblyError::Refused(text) => {
                CliError::Pool(PoolError::ChunkRefusal(text))
            }
            crate::engine::pool::AssemblyError::Unavailable(text) => CliError::message(text),
        })?;
    {
        let mut guard = catalog
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .sync_members(&model.members, context.now_ms)
            .map_err(|error| {
                CliError::message(format!(
                    "the new chunk catalog at {} could not register its members: {error}",
                    shown(&catalog_path)
                ))
            })?;
    }
    let mut text = report.text;
    text.push_str(&format!(
        "catalog:  {} (fresh chunk catalog, schema v{}, format {})\n",
        shown(&catalog_path),
        s3drive_catalog::pool::SCHEMA_VERSION,
        crate::engine::pool::CHUNK_FORMAT_VERSION
    ));
    Ok(Report {
        text,
        outcome: report.outcome,
    })
}
