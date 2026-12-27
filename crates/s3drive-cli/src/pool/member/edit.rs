//! `pool member add` and `pool member update`: the two verbs that put a member
//! row into the document.

use s3drive_credentials::Keys;
use s3drive_pool::FailureDomain;

use crate::error::CliError;
use crate::pool::command::{MemberArgs, UpdateArgs};
use crate::pool::{Context, Report, document, load_document, pool_of, shown};

use super::errors::{config_error, document_error, member_error};
use super::flags::{capability_state_of, member_of, mode_of, provider_of, size_of};
use super::write::{seal, write};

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

/// The keys `member add` seals, when the caller put them in the environment.
///
/// Two variables rather than two flags: an access key in argv lands in the shell
/// history, in `Get-Process` and in every terminal scrollback on the machine.
pub(super) fn keys_from_env() -> Result<Option<Keys>, CliError> {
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
