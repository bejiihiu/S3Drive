//! `pool member probe`: measure member endpoints and record what they answer.

use s3drive_catalog::pool::PoolCatalog;
use s3drive_config::pool::PoolConfig;
use s3drive_config::pool::PoolMember;
use s3drive_pool::MemberHealth;

use crate::error::{CliError, Outcome};
use crate::pool::command::ProbeArgs;
use crate::pool::error::EXIT_MEMBER_UNREACHABLE;
use crate::pool::{Context, Report, load_document, pool_of, shown};

use super::write::write;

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
            outcome: Outcome::new(EXIT_MEMBER_UNREACHABLE),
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
            EXIT_MEMBER_UNREACHABLE
        ),
        outcome: Outcome::new(EXIT_MEMBER_UNREACHABLE),
    })
}

/// The real prober: one throwaway runtime per call, the way `s3drive probe` runs
/// its own.
pub(super) fn measured_endpoint(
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
