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

use s3drive_config::pool::{MetadataSection, PoolMember};
use s3drive_config::{Config, PoolConfig};
use s3drive_credentials::{Keys, Scope};
use s3drive_pool::{FailureDomain, MemberMode, ProviderKind};
use serde::Serialize;

use super::catalog::Catalog;
use super::command::{MemberArgs, MemberCommand, NewMember, ProbeArgs, UpdateArgs};
use super::document;
use super::error::PoolError;
use super::{Context, Report, bytes_of, load_document, needs_store, pool_of, shown};
use crate::error::{CliError, Outcome};

/// A refusal that means "the pool document is invalid", naming the key.
fn document_error(message: impl std::fmt::Display) -> CliError {
    CliError::Pool(PoolError::Document(message.to_string()))
}

/// A `ConfigError` from the document layer, which always names a key.
fn config_error(error: s3drive_config::ConfigError) -> CliError {
    document_error(error)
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
    let pool = PoolConfig {
        name: args.name.clone(),
        drive_letter: args.drive_letter.clone(),
        enabled: true,
        consistency: consistency_of(&args.consistency)?,
        namespace: None,
        volume_size: None,
        capacity: Default::default(),
        placement: Default::default(),
        replication: Default::default(),
        metadata: MetadataSection {
            member: control,
            journal: true,
            snapshots: true,
            snapshot_every_mutations: s3drive_pool::DEFAULT_SNAPSHOT_EVERY_OPS,
        },
        rules: Vec::new(),
        members: vec![member],
    };
    write(context, &config, &pool, "")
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
        let facts = catalog.facts()?;
        let (copies, bytes) = facts.held_by(id);
        if copies > 0 {
            return Err(CliError::Pool(PoolError::MemberHoldsLocations(format!(
                "member {id:?} still holds {copies} {} ({}) in the pool catalog at {}; dropping it \
                 from the document would drop the only record of where those bytes are. \
                 `pool member drain {} {id}` moves them, and `detach` lets the member go once the \
                 catalog says it is empty",
                if copies == 1 { "copy" } else { "copies" },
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
            // a member probe measures the read side: a capability check that
            // writes megabytes into a member nobody asked to fill is not this
            write: false,
        };
        match prober(&request) {
            Ok(report) => {
                let profile = crate::probe::profile(&report);
                lines.push_str(&format!("{id}: measured {}\n", verdict(&report)));
                pool.members[index].capabilities = profile;
                measured += 1;
            }
            Err(reason) => {
                unreachable.push(id.clone());
                lines.push_str(&format!("{id}: did not answer: {reason}\n"));
            }
        }
    }

    if measured == 0 {
        return Ok(Report {
            text: format!(
                "pool:     {} -- nothing was measured and the document was left alone\n{lines}",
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
            "{lines}{} member{} measured, capabilities recorded\n",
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
    let writes = match report.conditional_writes {
        s3drive_provider_s3::probe::ProbeState::Confirmed => "conditional writes confirmed",
        s3drive_provider_s3::probe::ProbeState::Unavailable => {
            "conditional writes unavailable: this member can hold copies but will take none"
        }
        s3drive_provider_s3::probe::ProbeState::Unknown => "conditional writes not answered",
    };
    let multipart = match report.multipart {
        s3drive_provider_s3::probe::ProbeState::Confirmed => "multipart confirmed",
        s3drive_provider_s3::probe::ProbeState::Unavailable => "multipart unavailable",
        s3drive_provider_s3::probe::ProbeState::Unknown => "multipart not answered",
    };
    format!("{writes}, {multipart}")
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

// ---------------------------------------------------------------------------
// the member list
// ---------------------------------------------------------------------------

/// One member as `pool members` prints it.
#[derive(Debug, Clone, Serialize)]
pub struct MemberView {
    /// member id.
    pub id: String,
    /// whether the document still describes it.
    pub documented: bool,
    /// `s3`, `r2`, `b2`, `minio` or `custom`.
    pub provider: String,
    /// endpoint URL.
    pub endpoint: String,
    /// bucket.
    pub bucket: String,
    /// key prefix inside the bucket.
    pub prefix: String,
    /// `managed`, `attach` or `import`.
    pub mode: String,
    /// placement weight.
    pub weight: u32,
    /// the limit the document declares.
    pub capacity_limit: Option<u64>,
    /// the declared failure domain, or nothing when it is derived.
    pub failure_domain: Option<String>,
    /// what the catalog recorded, when it has a row.
    pub health: Option<String>,
    /// what the catalog recorded, when it has a row.
    pub lifecycle: Option<String>,
    /// Σ copies this member holds, from the catalog.
    pub copies: Option<u64>,
    /// Σ the bytes those copies account for.
    pub bytes: Option<u64>,
    /// the sealed key file, when the document names one.
    pub credentials_file: Option<String>,
    /// whether that file exists.
    pub keys_present: Option<bool>,
}

/// `pool members`.
pub(crate) fn list(context: &Context, name: Option<&str>, json: bool) -> Result<Report, CliError> {
    let pool = super::pool_of_document(context, name)?;
    let path = context.catalog_path(&pool.name);
    let facts = match Catalog::open(&path)? {
        Some(catalog) => Some(catalog.facts()?),
        None => None,
    };
    let mut views: Vec<MemberView> = Vec::new();
    for member in &pool.members {
        let row = facts.as_ref().and_then(|facts| facts.member(&member.id));
        let (copies, bytes) = facts
            .as_ref()
            .map(|facts| facts.held_by(&member.id))
            .unwrap_or((0, 0));
        let key_file = member
            .credentials_file
            .clone()
            .or_else(|| s3drive_credentials::member_file_path(&context.data_dir, &member.id).ok());
        views.push(MemberView {
            id: member.id.clone(),
            documented: true,
            provider: member.provider.label().to_owned(),
            endpoint: member.endpoint.clone(),
            bucket: member.bucket.clone(),
            prefix: member.prefix.clone(),
            mode: member.mode.as_str().to_owned(),
            weight: member.weight,
            capacity_limit: member
                .capacity_limit
                .map(s3drive_config::ByteSize::as_bytes),
            failure_domain: member
                .failure_domain
                .as_ref()
                .map(|domain| format!("{domain:?}")),
            health: row
                .map(super::catalog::health_of)
                .transpose()?
                .map(|health| health.as_str().to_owned()),
            lifecycle: row
                .map(super::catalog::lifecycle_of)
                .transpose()?
                .map(|lifecycle| lifecycle.as_str().to_owned()),
            copies: facts.as_ref().map(|_| copies),
            bytes: facts.as_ref().map(|_| bytes),
            credentials_file: key_file.as_ref().map(|path| shown(path)),
            keys_present: key_file.as_ref().map(|path| path.is_file()),
        });
    }
    if let Some(facts) = &facts {
        for row in &facts.members {
            if pool.members.iter().any(|member| member.id == row.id) {
                continue;
            }
            let (copies, bytes) = facts.held_by(&row.id);
            views.push(MemberView {
                id: row.id.clone(),
                documented: false,
                provider: row.provider.clone(),
                endpoint: row.endpoint.clone(),
                bucket: row.bucket.clone(),
                prefix: row.prefix.clone(),
                mode: row.mode.clone(),
                weight: row.weight,
                capacity_limit: row.capacity_limit,
                failure_domain: Some(row.failure_domain.clone())
                    .filter(|domain| !domain.is_empty()),
                health: Some(super::catalog::health_of(row)?.as_str().to_owned()),
                lifecycle: Some(super::catalog::lifecycle_of(row)?.as_str().to_owned()),
                copies: Some(copies),
                bytes: Some(bytes),
                credentials_file: None,
                keys_present: None,
            });
        }
    }

    let report = MembersReport {
        schema: super::STATUS_SCHEMA,
        pool: pool.name.clone(),
        catalog: shown(&path),
        measured: facts.is_some(),
        members: views,
    };
    if json {
        return Ok(Report::done(super::json(&report)?));
    }
    Ok(Report::done(members_text(&report)))
}

/// The JSON document `pool members --json` prints.
#[derive(Debug, Clone, Serialize)]
pub struct MembersReport {
    /// version of this schema.
    pub schema: u32,
    /// the pool.
    pub pool: String,
    /// the catalog file that was read.
    pub catalog: String,
    /// whether a catalog was read at all.
    pub measured: bool,
    /// one line per member.
    pub members: Vec<MemberView>,
}

fn members_text(report: &MembersReport) -> String {
    let mut out = format!(
        "pool:     {} ({} {}, catalog {})\n",
        report.pool,
        report.members.len(),
        if report.members.len() == 1 {
            "member"
        } else {
            "members"
        },
        if report.measured {
            report.catalog.clone()
        } else {
            format!("{} not created yet", report.catalog)
        }
    );
    if report.members.is_empty() {
        out.push_str("(none)\n");
        return out;
    }
    for member in &report.members {
        out.push_str(&format!(
            "  {:<14} {} {}://{} {} ({} mode, weight {}, limit {})\n",
            member.id,
            if member.documented { " " } else { "!" },
            member.provider,
            member
                .endpoint
                .trim_start_matches("https://")
                .trim_start_matches("http://"),
            member.bucket,
            member.mode,
            member.weight,
            bytes_of(member.capacity_limit)
        ));
        let mut notes = Vec::new();
        match (&member.health, &member.lifecycle) {
            (Some(health), Some(lifecycle)) => notes.push(format!("{health}/{lifecycle}")),
            _ => notes.push("health not recorded".to_owned()),
        }
        if let (Some(copies), Some(bytes)) = (member.copies, member.bytes) {
            notes.push(format!(
                "holds {copies} {} ({})",
                if copies == 1 { "copy" } else { "copies" },
                crate::cache::human_bytes(bytes)
            ));
        }
        if !member.prefix.is_empty() {
            notes.push(format!("prefix {:?}", member.prefix));
        }
        if let Some(domain) = &member.failure_domain {
            notes.push(format!("domain {domain}"));
        } else {
            notes.push("domain derived from the provider".to_owned());
        }
        match (member.credentials_file.as_deref(), member.keys_present) {
            (Some(path), Some(true)) => notes.push(format!("keys in {path}")),
            (Some(path), Some(false)) => notes.push(format!("keys missing at {path}")),
            _ => {}
        }
        if !member.documented {
            notes.push("no longer in the document".to_owned());
        }
        out.push_str(&format!("  {:<14}   {}\n", "", notes.join("; ")));
    }
    out
}

// ---------------------------------------------------------------------------
// the verb dispatch
// ---------------------------------------------------------------------------

/// `pool member ...`.
pub(crate) fn run(context: &Context, command: MemberCommand) -> Result<Report, CliError> {
    match command {
        MemberCommand::Add(args) => add(context, &args, keys_from_env()?),
        MemberCommand::Update(args) => update(context, &args),
        MemberCommand::Remove { pool, id } => remove(context, &pool, &id),
        MemberCommand::Probe(args) => probe(context, &args, &measured_endpoint),
        MemberCommand::Drain(_) => Err(needs_store("member drain")),
        MemberCommand::Detach(_) => Err(needs_store("member detach")),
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
    pool.validate().map_err(config_error)?;
    let mut candidate = config.clone();
    candidate.pool = Some(pool.clone());
    candidate.validate().map_err(config_error)?;

    let original = std::fs::read_to_string(&context.config_path)?;
    let edited = document::apply(&original, pool).map_err(config_error)?;
    let mut text = String::new();
    if !headline.is_empty() {
        text.push_str(&format!("pool:     {} -- {headline}", pool.name));
    }
    text.push_str(&document::commit(context, &original, &edited)?);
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
            conditional_writes: condition_of(&new.conditional_writes, &new.id)?,
            ..s3drive_config::CapabilitiesConfig::default()
        },
        usage: s3drive_config::UsageSection::default(),
        cost: s3drive_config::CostSection::default(),
    })
}

/// The operator's statement about conditional writes, in the document's words.
fn condition_of(raw: &str, id: &str) -> Result<s3drive_config::CapabilityState, CliError> {
    match raw {
        "confirmed" => Ok(s3drive_config::CapabilityState::Confirmed),
        "unavailable" => Ok(s3drive_config::CapabilityState::Unavailable),
        "unknown" => Ok(s3drive_config::CapabilityState::Unknown),
        other => Err(member_error(
            id,
            "capabilities.conditional_writes",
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
        "attach" => Ok(MemberMode::Attach),
        "import" => Ok(MemberMode::Import),
        other => Err(member_error(
            id,
            "mode",
            &format!("{other:?} is not a mode; use managed, attach or import"),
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
