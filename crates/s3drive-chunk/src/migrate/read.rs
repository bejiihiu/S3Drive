//! Picking and reading a v2 object's source copy for the migration.
//!
//! A v2 object row names copies on members (`locations`). The migration picks
//! the first copy worth trying — `present` before `unverified`, then by member
//! id, then by physical key — asks that member for the whole object, and checks
//! what came back against the v2 row: length, total size when reported, and
//! the old checksum when the row carried one. A short, long or wrong body is
//! not fatal for the file while another copy can still answer: the next
//! candidate is tried and the failure is only reported when none worked.
//!
//! This is the one place that turns `locations.physical_key` into a member
//! call, so it is also where the hostile-key rule lives: a physical key under
//! the reserved control prefix or the chunk data prefix is never read as file
//! data.

use bytes::Bytes;
use s3drive_catalog::legacy_v2::{LegacyLocation, LegacyObject};
use s3drive_core::{ByteRange, Checksum, ChecksumAlgorithm, ObjectKey, algorithm_of_tag};
use s3drive_fleet::Fleet;
use s3drive_pool::{MemberId, Pool};
use s3drive_storage::{GetRangeRequest, StorageError};
use sha2::{Digest as _, Sha256};
use tokio_util::sync::CancellationToken;

/// Is this key under the control prefix or the chunk data prefix?
///
/// Neither is ever file data: a v2 catalog row pointing there is hostile or
/// broken, and the migration must not read, migrate or delete such a key.
pub(super) fn reserved_key(pool: &Pool, key: &str) -> bool {
    key == ".s3drive"
        || key.starts_with(".s3drive/")
        || key.starts_with(".s3drive\\")
        || key.starts_with("s3drive/chunks/")
        || pool.is_reserved(key)
        || pool.is_chunk_key(key)
}

/// Parse the old `objects.checksum` column into a checksum this migration can
/// actually verify.
///
/// The v2 catalog stored `algorithm:value` in the algorithm's wire form. Only
/// SHA-256 can be recomputed here (the pool's own digests are SHA-256); a row
/// carrying another algorithm is refused per file instead of being migrated
/// unverified.
pub(super) fn parse_old_checksum(raw: &str) -> Result<Checksum, String> {
    let Some((tag, value)) = raw.split_once(':') else {
        return Err(format!(
            "the v2 checksum {raw:?} is not in algorithm:value form"
        ));
    };
    let Some(algorithm) = algorithm_of_tag(tag) else {
        return Err(format!(
            "the v2 checksum names an unknown algorithm {tag:?}"
        ));
    };
    if algorithm != ChecksumAlgorithm::Sha256 {
        return Err(format!(
            "the v2 checksum uses {algorithm}, which the migration cannot verify (only SHA-256)"
        ));
    }
    Checksum::new(algorithm, value)
        .map_err(|error| format!("the v2 checksum {raw:?} is not a wire value: {error}"))
}

/// Does `data` hash to `expected` (SHA-256 wire form)?
fn verify_old_checksum(data: &[u8], expected: &Checksum) -> bool {
    let digest: [u8; 32] = Sha256::digest(data).into();
    Checksum::from_digest(ChecksumAlgorithm::Sha256, &digest)
        .is_ok_and(|actual| actual == *expected)
}

/// Read the whole source object from the first copy that answers correctly.
///
/// # Errors
///
/// A human-readable reason when no copy produced the expected bytes (bad
/// checksum column, every candidate absent/unreachable/short/mismatched), or
/// `\"cancelled\"` when the token fired (the caller checks the token and maps it
/// to [`super::MigrateError::Cancelled`]).
pub(super) async fn read_source(
    fleet: &Fleet,
    pool: &Pool,
    object: &LegacyObject,
    locations: &[LegacyLocation],
    cancel: &CancellationToken,
) -> Result<Bytes, String> {
    let old_checksum = match &object.checksum {
        Some(raw) => Some(parse_old_checksum(raw)?),
        None => None,
    };
    let mut candidates: Vec<&LegacyLocation> = locations
        .iter()
        .filter(|location| location.state.read_rank() < 2)
        .collect();
    candidates.sort_by(|left, right| {
        (
            left.state.read_rank(),
            left.member_id.as_str(),
            left.physical_key.as_str(),
        )
            .cmp(&(
                right.state.read_rank(),
                right.member_id.as_str(),
                right.physical_key.as_str(),
            ))
    });
    if candidates.is_empty() {
        return Err(
            "no readable copy: every location is missing or stale in the v2 catalog".to_owned(),
        );
    }
    let mut reasons = Vec::new();
    for location in candidates {
        if cancel.is_cancelled() {
            return Err("cancelled".to_owned());
        }
        if reserved_key(pool, &location.physical_key) {
            reasons.push(format!(
                "member {}: physical key is under a reserved prefix",
                location.member_id
            ));
            continue;
        }
        let Ok(member_id) = MemberId::new(&location.member_id) else {
            reasons.push(format!("member id {:?} is not usable", location.member_id));
            continue;
        };
        let Some(member) = fleet.member(&member_id) else {
            reasons.push(format!("member {} is not in this pool", location.member_id));
            continue;
        };
        if !member.serves_reads() {
            reasons.push(format!("member {} is detached", location.member_id));
            continue;
        }
        let Ok(key) = ObjectKey::new(location.physical_key.clone()) else {
            reasons.push(format!(
                "member {}: physical key is not a valid object key",
                location.member_id
            ));
            continue;
        };
        let request = GetRangeRequest::new(key, ByteRange::open_ended(0));
        let answer = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err("cancelled".to_owned()),
            outcome = member.raw_store().get_range(request, cancel.clone()) => outcome,
        };
        match answer {
            Ok(outcome) => {
                let len = outcome.data.len() as u64;
                if len != object.size {
                    reasons.push(format!(
                        "member {}: read {len} bytes, the v2 object row says {}",
                        location.member_id, object.size
                    ));
                    continue;
                }
                if let Some(total) = outcome.total_size
                    && total != object.size
                {
                    reasons.push(format!(
                        "member {}: reported {} bytes, the v2 object row says {}",
                        location.member_id, total, object.size
                    ));
                    continue;
                }
                if let Some(expected) = &old_checksum
                    && !verify_old_checksum(&outcome.data, expected)
                {
                    reasons.push(format!(
                        "member {}: body does not match the v2 checksum",
                        location.member_id
                    ));
                    continue;
                }
                return Ok(outcome.data);
            }
            Err(StorageError::NotFound { .. }) => {
                reasons.push(format!("member {}: not found", location.member_id));
            }
            Err(StorageError::Cancelled) => return Err("cancelled".to_owned()),
            Err(error) => {
                reasons.push(format!("member {}: {error}", location.member_id));
            }
        }
    }
    Err(format!("no readable copy: {}", reasons.join("; ")))
}
