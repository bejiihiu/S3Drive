//! `s3drive pool member` and `pool create`: the member set, as a document edit.
//!
//! Every verb here changes the `[pool]` table and nothing else. The order is
//! always the same: parse the flags into the document's own types, put them into
//! the parsed table, let the table validate itself (`PoolConfig::validate`, which
//! names the key), let the whole document validate (`name` and `drive_letter`
//! cannot collide with a mount), and only then render, splice and write -- with
//! `.bak` first and a rename, the way `probe --write` writes a profile.
//!
//! `remove` refuses on facts from the catalog, not on the document: a member that
//! still holds copies cannot leave (exit 23), because dropping it from the
//! document would drop the only record of where those bytes are.
//!
//! Secrets never touch the command line: `member add` seals keys it is handed by
//! the caller (this binary reads them from `S3DRIVE_MEMBER_ACCESS_KEY` and
//! `S3DRIVE_MEMBER_SECRET_KEY`, which also keep them out of shell history), with
//! the credentials crate's per-member format, one file per member.

use std::path::Path;

use super::catalog::Catalog;
use super::command::{MemberArgs, MemberCommand, NewMember, ProbeArgs, UpdateArgs};
use super::document;
use super::error::PoolError;
use super::{Adapters, Context, Report, load_document, pool_of, shown};
use crate::error::{CliError, Outcome};
use s3drive_catalog::pool::PoolCatalog;
use s3drive_config::pool::{MetadataSection, PoolMember};
use s3drive_config::{Config, PoolConfig};
use s3drive_credentials::{Keys, Scope};
use s3drive_pool::{FailureDomain, MemberHealth, MemberMode, ProviderKind};

/// A refusal that means "the pool document is invalid", naming the key.
fn document_error(message: impl std::fmt::Display) -> CliError {
    CliError::Pool(PoolError::Document(message.to_string()))
}

/// A `ConfigError` from the document layer, which always names a key.
fn config_error(error: s3drive_config::ConfigError) -> CliError {
    document_error(error)
}

/// A document refusal that is a chunk-model precondition (a protection needing
/// more declared failure domains than the pool has) is exit 26, not 20: the
/// document itself is readable, the pool just cannot promise that durability.
fn validation_error(error: s3drive_config::ConfigError) -> CliError {
    let text = error.to_string();
    if text.contains("domain") && text.contains("pool.chunks") {
        CliError::Pool(PoolError::ChunkRefusal(text))
    } else {
        document_error(error)
    }
}

// ---------------------------------------------------------------------------
// create
// ---------------------------------------------------------------------------

/// `pool create`: write a `[pool]` table with its first member.
pub(crate) fn create(
    context: &Context,
    args: &super::command::CreateArgs,
) -> Result<Report, CliError> {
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

/// `--chunk-size SIZE`: one of the five profiles; anything else names the key.
fn chunk_size_of(raw: Option<&str>) -> Result<s3drive_config::ByteSize, CliError> {
    let Some(raw) = raw else {
        return Ok(s3drive_config::pool::ChunksSection::default().chunk_size);
    };
    let bytes = s3drive_utils::parse_byte_size(raw)
        .map_err(|error| document_error(format!("pool.chunks.chunk_size: {error}")))?;
    if !s3drive_chunk::ALLOWED_CHUNK_SIZES.contains(&bytes) {
        return Err(document_error(format!(
            "pool.chunks.chunk_size: {raw:?} is not one of the supported profiles: 4MiB, 8MiB, \
             16MiB, 32MiB or 64MiB"
        )));
    }
    Ok(s3drive_config::ByteSize::from_bytes(bytes))
}

/// `--protection MODE`: `single`, `mirror-2` or `ec-4-2`.
fn protection_of(raw: &str) -> Result<s3drive_config::pool::ChunkProtection, CliError> {
    match raw {
        "single" => Ok(s3drive_config::pool::ChunkProtection::Single),
        "mirror-2" => Ok(s3drive_config::pool::ChunkProtection::Mirror2),
        "ec-4-2" => Ok(s3drive_config::pool::ChunkProtection::Ec42),
        other => Err(document_error(format!(
            "pool.chunks.protection: {other:?} is not a protection; use single, mirror-2 or ec-4-2"
        ))),
    }
}

/// `--dedup MODE`: `off` or `pool`.
fn dedup_of(raw: &str) -> Result<s3drive_config::pool::ChunkDedup, CliError> {
    match raw {
        "off" => Ok(s3drive_config::pool::ChunkDedup::Off),
        "pool" => Ok(s3drive_config::pool::ChunkDedup::Pool),
        other => Err(document_error(format!(
            "pool.chunks.dedup: {other:?} is not a dedup mode; use off or pool"
        ))),
    }
}

fn consistency_of(raw: &str) -> Result<s3drive_config::ConsistencyMode, CliError> {
    match raw {
        "exclusive" => Ok(s3drive_config::ConsistencyMode::Exclusive),
        "readonly" => Ok(s3drive_config::ConsistencyMode::Readonly),
        "optimistic" => Err(document_error(
            "pool.consistency: `optimistic` needs a namespace where the path is the key and the \
             commit carries a write condition; a pool addresses objects by catalog id, so use \
             `exclusive` or `readonly`",
        )),
        other => Err(document_error(format!(
            "pool.consistency: {other:?} is not a mode; use `exclusive` or `readonly`"
        ))),
    }
}

// ---------------------------------------------------------------------------
// add / update / remove
// ---------------------------------------------------------------------------

/// `pool member add`.
pub(crate) fn add(
    context: &Context,
    args: &MemberArgs,
    keys: Option<Keys>,
) -> Result<Report, CliError> {
    let config = load_document(context)?;
    let mut pool = pool_of(&config, context, Some(&args.pool))?;
    if pool.member(&args.member.id).is_some() {
        return Err(document_error(format!(
            "pool.members.{}: the document already describes this member; change it with \
             `pool member update {} {}`",
            args.member.id, args.pool, args.member.id
        )));
    }
    let mut member = member_of(&args.member)?;
    let mut sealed = String::new();
    if let Some(keys) = keys {
        keys.validate().map_err(|error| {
            document_error(format!("the keys for member {}: {error}", member.id))
        })?;
        let path = s3drive_credentials::member_file_path(&context.data_dir, &member.id)
            .map_err(|error| document_error(format!("member {:?}: {error}", member.id)))?;
        if args.write_config {
            seal(&path, &member.id, &member.endpoint, &keys)?;
            sealed = format!("sealed this member's keys into {}\n", shown(&path));
        } else {
            sealed = format!(
                "(the keys given would be sealed into {} by --write-config)\n",
                shown(&path)
            );
        }
        member.credentials_file = Some(path);
    }
    pool.members.push(member);
    if !args.write_config {
        // a dry run still validates: an endpoint or an id that the pool crate
        // refuses is a refusal now, not at the first mount
        pool.validate().map_err(config_error)?;
        let region = document::render(&pool).map_err(config_error)?;
        return Ok(Report::done(format!(
            "pool:     {} -- member {:?} would be added; nothing was written (add --write-config)\n{sealed}{region}",
            pool.name, args.member.id
        )));
    }
    write(
        context,
        &config,
        &pool,
        &format!("member {:?} added\n{sealed}", args.member.id),
    )
}

/// `pool member update`: only the flags that were given move.
pub(crate) fn update(context: &Context, args: &UpdateArgs) -> Result<Report, CliError> {
    let config = load_document(context)?;
    let mut pool = pool_of(&config, context, Some(&args.pool))?;
    let index = pool
        .members
        .iter()
        .position(|member| member.id == args.id)
        .ok_or_else(|| {
            CliError::message(format!(
                "the pool {:?} names no member {:?}; `pool members {}` lists them",
                pool.name, args.id, pool.name
            ))
        })?;
    {
        let member = &mut pool.members[index];
        if let Some(raw) = &args.provider {
            member.provider = provider_of(raw, &args.id)?;
        }
        if let Some(endpoint) = &args.endpoint {
            member.endpoint = endpoint.clone();
        }
        if let Some(bucket) = &args.bucket {
            member.bucket = bucket.clone();
        }
        if let Some(prefix) = &args.prefix {
            member.prefix = prefix.clone();
        }
        if let Some(region) = &args.region {
            member.region = region.clone();
        }
        if let Some(raw) = &args.mode {
            member.mode = mode_of(raw, &args.id)?;
        }
        if let Some(raw) = &args.capacity_limit {
            member.capacity_limit = Some(size_of(raw, &args.id)?);
        }
        if let Some(weight) = args.weight {
            member.weight = weight;
        }
        if let Some(raw) = &args.failure_domain {
            member.failure_domain = if raw == "derive" {
                None
            } else {
                Some(
                    FailureDomain::parse(raw)
                        .map_err(|error| member_error(&args.id, "failure_domain", &error))?,
                )
            };
        }
        if let Some(raw) = &args.conditional_delete {
            member.capabilities.conditional_delete =
                capability_state_of(raw, &args.id, "capabilities.conditional_delete")?;
        }
    }
    write(
        context,
        &config,
        &pool,
        &format!("member {:?} updated\n", args.id),
    )
}

/// `pool member remove`: refused while the catalog says the member holds copies.
pub(crate) fn remove(context: &Context, pool_name: &str, id: &str) -> Result<Report, CliError> {
    let config = load_document(context)?;
    let mut pool = pool_of(&config, context, Some(pool_name))?;
    if pool.member(id).is_none() {
        return Err(CliError::message(format!(
            "the pool {:?} names no member {id:?}; `pool members {}` lists them",
            pool.name, pool.name
        )));
    }

    // the catalog, not the document, decides whether it may go
    let path = context.catalog_path(&pool.name);
    let mut sealed = String::new();
    if let Some(catalog) = Catalog::open(&path)? {
        let facts = catalog.facts(context.now_ms)?;
        let (pieces, bytes) = facts.held_by(id);
        if pieces > 0 {
            return Err(CliError::Pool(PoolError::MemberHoldsLocations(format!(
                "member {id:?} still holds {pieces} piece(s) ({}) in the pool catalog at {}; \
                 dropping it from the document would drop the only record of where those pieces \
                 are. `pool member drain {} {id}` moves them, and `detach` lets the member go \
                 once the catalog says it is empty",
                crate::cache::human_bytes(bytes),
                shown(&path),
                pool.name
            ))));
        }
    } else {
        sealed.push_str(&format!(
            "note:     no catalog at {}, so nothing could hold copies as far as this machine knows\n",
            shown(&path)
        ));
    }

    pool.members.retain(|member| member.id != id);
    let member_keys = s3drive_credentials::member_file_path(&context.data_dir, id).ok();
    let text = write(
        context,
        &config,
        &pool,
        &format!("member {id:?} removed\n{sealed}"),
    )?;
    let mut text = text.text;
    if let Some(path) = member_keys
        && path.is_file()
    {
        text.push_str(&format!(
            "note:     the sealed keys at {} were left in place; remove that file yourself if this \
             member is never coming back\n",
            shown(&path)
        ));
    }
    Ok(Report {
        text,
        outcome: Outcome::DONE,
    })
}

// ---------------------------------------------------------------------------
// probe
// ---------------------------------------------------------------------------

/// What a probe of one endpoint answered: the report, or why it did not.
pub(crate) type Prober = dyn Fn(
    &s3drive_provider_s3::probe::ProbeRequest,
) -> Result<s3drive_provider_s3::probe::ProbeReport, String>;

/// `pool member probe`: measure the endpoint, record what it supports.
///
/// A member that does not answer leaves with exit 21 and keeps the capabilities
/// the document already had: the probe measured nothing, so nothing is written.
/// The others are measured and written in the same pass.
pub(crate) fn probe(
    context: &Context,
    args: &ProbeArgs,
    prober: &Prober,
) -> Result<Report, CliError> {
    let config = load_document(context)?;
    let mut pool = pool_of(&config, context, Some(&args.pool))?;
    let targets: Vec<String> = match &args.id {
        Some(id) => {
            if pool.member(id).is_none() {
                return Err(CliError::message(format!(
                    "the pool {:?} names no member {id:?}; `pool members {}` lists them",
                    pool.name, pool.name
                )));
            }
            vec![id.clone()]
        }
        None => pool
            .members
            .iter()
            .map(|member| member.id.clone())
            .collect(),
    };

    let mut lines = String::new();
    let mut unreachable: Vec<String> = Vec::new();
    let mut measured = 0usize;
    let mut healths: Vec<(String, MemberHealth)> = Vec::new();
    for id in &targets {
        let Some(index) = pool.members.iter().position(|member| &member.id == id) else {
            continue;
        };
        let credentials = match credentials_of(context, &pool.members[index]) {
            Ok(credentials) => credentials,
            Err(error) => {
                unreachable.push(id.clone());
                lines.push_str(&format!("{id}: not probed: {error}\n"));
                continue;
            }
        };
        let request = s3drive_provider_s3::probe::ProbeRequest {
            endpoint: pool.members[index].endpoint.clone(),
            region: pool.members[index].region.clone(),
            bucket: pool.members[index].bucket.clone(),
            prefix: pool.members[index].prefix.clone(),
            credentials,
            // without --write a member probe measures the read side only: a
            // checksum/multipart/conditional-delete pass writes megabytes into a
            // member nobody asked to fill
            write: args.write,
        };
        match prober(&request) {
            Ok(report) => {
                let mut profile = crate::probe::profile(&report);
                // a read-only probe has nothing to say about conditional deletes;
                // keep whatever the operator already confirmed (or denied) there
                if report.conditional_delete == s3drive_provider_s3::probe::ProbeState::Unknown {
                    profile.conditional_delete =
                        pool.members[index].capabilities.conditional_delete;
                }
                lines.push_str(&format!("{id}: measured {}\n", verdict(&report)));
                pool.members[index].capabilities = profile;
                measured += 1;
                healths.push((id.clone(), MemberHealth::Healthy));
            }
            Err(reason) => {
                unreachable.push(id.clone());
                lines.push_str(&format!("{id}: did not answer: {reason}\n"));
                healths.push((id.clone(), MemberHealth::Offline));
            }
        }
    }

    // the catalog is where placement and Explorer read a member's health, so a probe
    // is the one thing that can clear `offline`. Written only when a catalog already
    // exists: measuring an endpoint does not bring one into being.
    let health_lines = record_probe_health(context, &pool, &healths);

    if measured == 0 {
        return Ok(Report {
            text: format!(
                "pool:     {} -- nothing was measured and the document was left alone\n{lines}{health_lines}",
                pool.name
            ),
            outcome: Outcome::new(super::error::EXIT_MEMBER_UNREACHABLE),
        });
    }

    let text = write(
        context,
        &config,
        &pool,
        &format!(
            "{lines}{health_lines}{} member{} measured, capabilities recorded\n",
            measured,
            if measured == 1 { "" } else { "s" }
        ),
    )?;
    if unreachable.is_empty() {
        return Ok(text);
    }
    Ok(Report {
        text: format!(
            "{}could not measure: {} (exit {})\n",
            text.text,
            unreachable.join(", "),
            super::error::EXIT_MEMBER_UNREACHABLE
        ),
        outcome: Outcome::new(super::error::EXIT_MEMBER_UNREACHABLE),
    })
}

/// One sentence per member about what its endpoint answered.
fn verdict(report: &s3drive_provider_s3::probe::ProbeReport) -> String {
    use s3drive_provider_s3::probe::ProbeState;
    let writes = match report.conditional_writes {
        ProbeState::Confirmed => "conditional writes confirmed",
        ProbeState::Unavailable => {
            "conditional writes unavailable: this member can hold copies but will take none"
        }
        ProbeState::Unknown => "conditional writes not answered",
    };
    let multipart = match report.multipart {
        ProbeState::Confirmed => "multipart confirmed",
        ProbeState::Unavailable => "multipart unavailable",
        ProbeState::Unknown => "multipart not answered",
    };
    let deletes = match report.conditional_delete {
        ProbeState::Confirmed => ", conditional delete confirmed",
        ProbeState::Unavailable => ", conditional delete unavailable",
        ProbeState::Unknown => "",
    };
    format!("{writes}, {multipart}{deletes}")
}

/// The member's keys, when the document points at a sealed file.
fn credentials_of(
    context: &Context,
    member: &PoolMember,
) -> Result<Option<s3drive_provider_s3::probe::ProbeCredentials>, String> {
    if !member.use_installer_credentials {
        return Ok(None);
    }
    let path = member.credentials_file.clone().unwrap_or_else(|| {
        s3drive_credentials::member_file_path(&context.data_dir, &member.id).unwrap_or_default()
    });
    let keys = s3drive_credentials::read_member_file(&path, &member.id, &member.endpoint)
        .map_err(|error| format!("its keys could not be read from {}: {error}", shown(&path)))?;
    Ok(Some(s3drive_provider_s3::probe::ProbeCredentials {
        access_key: keys.access_key().to_owned(),
        secret_key: keys.secret_key().to_owned(),
    }))
}

/// Write a probe's verdict into the pool catalog, when a catalog exists.
///
/// A probe that answered clears `offline`; one that did not sets it. Only the catalog
/// row moves here — the document's capabilities are `probe`'s other half. The write is
/// skipped when there is no catalog: probing an endpoint must not create the file a
/// mount owns.
///
/// The lines it returns are warnings, never a failure: the probe's job is measuring,
/// and a catalog that will not take the row must not turn a good measurement into an
/// error.
fn record_probe_health(
    context: &Context,
    pool: &PoolConfig,
    healths: &[(String, MemberHealth)],
) -> String {
    if healths.is_empty() {
        return String::new();
    }
    let path = context.catalog_path(&pool.name);
    if !path.exists() {
        return String::new();
    }
    let mut catalog = match PoolCatalog::open(
        &path,
        crate::engine::pool::catalog_meta(&pool.name),
        context.now_ms,
    ) {
        Ok(catalog) => catalog,
        Err(error) => {
            return format!(
                "member health was not recorded: the pool catalog at {} would not open: {error}\n",
                shown(&path)
            );
        }
    };
    let mut lines = String::new();
    for (id, health) in healths {
        if let Err(error) = catalog.set_health(id, *health, context.now_ms) {
            lines.push_str(&format!("{id}: health not recorded: {error}\n"));
        }
    }
    lines
}

// ---------------------------------------------------------------------------
// the verb dispatch
// ---------------------------------------------------------------------------

/// `pool member ...`.
pub(crate) fn run(
    context: &Context,
    command: MemberCommand,
    adapters: &dyn Adapters,
) -> Result<Report, CliError> {
    let _ = adapters;
    match command {
        MemberCommand::Add(args) => add(context, &args, keys_from_env()?),
        MemberCommand::Update(args) => update(context, &args),
        MemberCommand::Remove { pool, id } => remove(context, &pool, &id),
        MemberCommand::Probe(args) => probe(context, &args, &measured_endpoint),
        MemberCommand::Drain(args) => super::drain::drain(context, &args, adapters),
        MemberCommand::Detach(args) => super::drain::detach(context, &args, adapters),
    }
}

/// The real prober: one throwaway runtime per call, the way `s3drive probe` runs
/// its own.
fn measured_endpoint(
    request: &s3drive_provider_s3::probe::ProbeRequest,
) -> Result<s3drive_provider_s3::probe::ProbeReport, String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| format!("the local runtime could not start: {error}"))?;
    runtime
        .block_on(s3drive_provider_s3::probe::run(
            request,
            &tokio_util::sync::CancellationToken::new(),
        ))
        .map_err(|error| error.to_string())
}

/// The keys `member add` seals, when the caller put them in the environment.
///
/// Two variables rather than two flags: an access key in argv lands in the shell
/// history, in `Get-Process` and in every terminal scrollback on the machine.
fn keys_from_env() -> Result<Option<Keys>, CliError> {
    let access = std::env::var("S3DRIVE_MEMBER_ACCESS_KEY").ok();
    let secret = std::env::var("S3DRIVE_MEMBER_SECRET_KEY").ok();
    match (access, secret) {
        (None, None) => Ok(None),
        (Some(_), None) | (None, Some(_)) => Err(CliError::message(
            "set both S3DRIVE_MEMBER_ACCESS_KEY and S3DRIVE_MEMBER_SECRET_KEY to give this member \
             its own keys, or neither to leave its credentials alone",
        )),
        (Some(access), Some(secret)) => Ok(Some(Keys::new(access, secret))),
    }
}

// ---------------------------------------------------------------------------
// shared steps
// ---------------------------------------------------------------------------

/// Render, splice, prove, and (only then) write.
fn write(
    context: &Context,
    config: &Config,
    pool: &PoolConfig,
    headline: &str,
) -> Result<Report, CliError> {
    // the table first, then the whole document: a pool name or a drive letter
    // that collides with a mount is the document's refusal, not the table's
    pool.validate().map_err(validation_error)?;
    let mut candidate = config.clone();
    candidate.pool = Some(pool.clone());
    candidate.validate().map_err(validation_error)?;

    let original = std::fs::read_to_string(&context.config_path)?;
    let edited = document::apply(&original, pool).map_err(config_error)?;
    let mut text = String::new();
    if !headline.is_empty() {
        text.push_str(&format!("pool:     {} -- {headline}", pool.name));
    }
    text.push_str(&document::commit(context, &original, &edited)?);
    text.push_str(&format!(
        "note:     a running mount of pool {:?} applies this within a few seconds (the store \
         re-reads the document on its reload window); no remount is needed\n",
        pool.name
    ));
    Ok(Report::done(text))
}

/// Seal one member's keys into its own file.
///
/// The file inherits the credentials directory's ACL (the installer creates it
/// for exactly this), which is why nothing here touches `icacls`: a report
/// command running as the wrong user must not be able to widen it.
fn seal(path: &Path, member: &str, endpoint: &str, keys: &Keys) -> Result<(), CliError> {
    let blob = s3drive_credentials::encrypt_for_member(keys, member, endpoint, Scope::CurrentUser)
        .map_err(|error| document_error(format!("member {member:?} keys: {error}")))?;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let temporary = path.with_extension("tmp");
    std::fs::write(&temporary, &blob)?;
    std::fs::rename(&temporary, path).map_err(|error| {
        let _ = std::fs::remove_file(&temporary);
        CliError::from(error)
    })
}

/// The flags of one member, in the document's own types.
///
/// Nothing here checks the endpoint, the bucket or the prefix: that is the
/// document's job, and it is the only place that names the key an operator has to
/// edit.
fn member_of(new: &NewMember) -> Result<PoolMember, CliError> {
    Ok(PoolMember {
        id: new.id.clone(),
        provider: provider_of(&new.provider, &new.id)?,
        endpoint: new.endpoint.clone(),
        region: new.region.clone(),
        bucket: new.bucket.clone(),
        prefix: new.prefix.clone(),
        mode: mode_of(&new.mode, &new.id)?,
        weight: new.weight,
        capacity_limit: new
            .capacity_limit
            .as_deref()
            .map(|raw| size_of(raw, &new.id))
            .transpose()?,
        failure_domain: new
            .failure_domain
            .as_deref()
            .map(|raw| {
                FailureDomain::parse(raw)
                    .map_err(|error| member_error(&new.id, "failure_domain", &error))
            })
            .transpose()?,
        addressing: s3drive_config::Addressing::Auto,
        use_installer_credentials: true,
        credentials_file: None,
        allow_insecure: new.allow_insecure,
        allow_private_addresses: new.allow_private_addresses,
        capabilities: s3drive_config::CapabilitiesConfig {
            conditional_writes: capability_state_of(
                &new.conditional_writes,
                &new.id,
                "capabilities.conditional_writes",
            )?,
            conditional_delete: capability_state_of(
                &new.conditional_delete,
                &new.id,
                "capabilities.conditional_delete",
            )?,
            ..s3drive_config::CapabilitiesConfig::default()
        },
        usage: s3drive_config::UsageSection::default(),
        cost: s3drive_config::CostSection::default(),
    })
}

/// The operator's statement about one capability, in the document's words.
fn capability_state_of(
    raw: &str,
    id: &str,
    field: &str,
) -> Result<s3drive_config::CapabilityState, CliError> {
    match raw {
        "confirmed" => Ok(s3drive_config::CapabilityState::Confirmed),
        "unavailable" => Ok(s3drive_config::CapabilityState::Unavailable),
        "unknown" => Ok(s3drive_config::CapabilityState::Unknown),
        other => Err(member_error(
            id,
            field,
            &format!(
                "{other:?} is not a state; use confirmed, unavailable or unknown (`pool member \
                 probe` measures it)"
            ),
        )),
    }
}

fn provider_of(raw: &str, id: &str) -> Result<ProviderKind, CliError> {
    ProviderKind::from_label(raw).ok_or_else(|| {
        member_error(
            id,
            "provider",
            &"expected one of s3, r2, b2, minio, custom (or aws)",
        )
    })
}

fn mode_of(raw: &str, id: &str) -> Result<MemberMode, CliError> {
    match raw {
        "managed" => Ok(MemberMode::Managed),
        "import" => Ok(MemberMode::Import),
        "attach" => Err(member_error(
            id,
            "mode",
            &"attach mode was removed: chunks are the only storage; use mode \"import\" and \
              `s3drive pool import` to ingest foreign objects as chunked files",
        )),
        other => Err(member_error(
            id,
            "mode",
            &format!("{other:?} is not a mode; use managed or import"),
        )),
    }
}

fn size_of(raw: &str, id: &str) -> Result<s3drive_config::ByteSize, CliError> {
    s3drive_utils::parse_byte_size(raw)
        .map(s3drive_config::ByteSize::from_bytes)
        .map_err(|error| member_error(id, "capacity_limit", &error))
}

/// A member-level refusal that names the document key it is about.
fn member_error(id: &str, field: &str, message: &dyn std::fmt::Display) -> CliError {
    document_error(format!("pool.members.{id}.{field}: {message}"))
}
