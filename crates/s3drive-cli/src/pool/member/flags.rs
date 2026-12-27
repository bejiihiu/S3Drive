//! The command-line flags of one member, in the document's own types.

use s3drive_config::pool::PoolMember;
use s3drive_pool::{FailureDomain, MemberMode, ProviderKind};

use crate::error::CliError;
use crate::pool::command::NewMember;

use super::errors::{document_error, member_error};

/// `--chunk-size SIZE`: one of the five profiles; anything else names the key.
pub(super) fn chunk_size_of(raw: Option<&str>) -> Result<s3drive_config::ByteSize, CliError> {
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
pub(super) fn protection_of(raw: &str) -> Result<s3drive_config::pool::ChunkProtection, CliError> {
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
pub(super) fn dedup_of(raw: &str) -> Result<s3drive_config::pool::ChunkDedup, CliError> {
    match raw {
        "off" => Ok(s3drive_config::pool::ChunkDedup::Off),
        "pool" => Ok(s3drive_config::pool::ChunkDedup::Pool),
        other => Err(document_error(format!(
            "pool.chunks.dedup: {other:?} is not a dedup mode; use off or pool"
        ))),
    }
}

pub(super) fn consistency_of(raw: &str) -> Result<s3drive_config::ConsistencyMode, CliError> {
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

/// The flags of one member, in the document's own types.
///
/// Nothing here checks the endpoint, the bucket or the prefix: that is the
/// document's job, and it is the only place that names the key an operator has to
/// edit.
pub(super) fn member_of(new: &NewMember) -> Result<PoolMember, CliError> {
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
pub(super) fn capability_state_of(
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

pub(super) fn provider_of(raw: &str, id: &str) -> Result<ProviderKind, CliError> {
    ProviderKind::from_label(raw).ok_or_else(|| {
        member_error(
            id,
            "provider",
            &"expected one of s3, r2, b2, minio, custom (or aws)",
        )
    })
}

pub(super) fn mode_of(raw: &str, id: &str) -> Result<MemberMode, CliError> {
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

pub(super) fn size_of(raw: &str, id: &str) -> Result<s3drive_config::ByteSize, CliError> {
    s3drive_utils::parse_byte_size(raw)
        .map(s3drive_config::ByteSize::from_bytes)
        .map_err(|error| member_error(id, "capacity_limit", &error))
}
