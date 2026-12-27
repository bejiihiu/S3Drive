//! `s3drive pool import <pool> <member>`: ingest foreign whole objects into
//! chunked pool files (design §5.9).
//!
//! The member must be declared `mode = "import"`; its keys under `--prefix` are
//! listed in bounded pages, skipping the reserved control/chunk prefixes, keys
//! Windows/catalog rules cannot hold and keys already ingested. Each remaining
//! object is read whole (size and provider checksum checked) and written through
//! the chunk store as generation 1 under `foreign/<member>/<original key>`
//! (`CreateNew`, so an existing file is never overwritten). `--remove-source`
//! deletes the source object only after the chunked commit confirmed, under the
//! member's etag, and only when the member confirms conditional deletes; a
//! member that cannot is reported, never deleted blindly. `--dry-run` lists and
//! estimates, writing nothing.
//!
//! Exit codes: 0 every planned object ingested; 21 the member could not be
//! listed/reached; 25 at least one object failed or its source was left; 26 a
//! refusal (member unknown, not import mode).

use s3drive_catalog::pool::file_get;
use s3drive_catalog::pool::model::validate_file_key;
use s3drive_core::{ByteRange, ObjectKey, ReadCondition, WriteCondition};
use s3drive_pool::MemberMode;
use s3drive_storage::{
    DeleteRequest, GetRangeRequest, HeadRequest, ListRequest, ObjectStore, PutRequest, StorageError,
};
use serde::Serialize;
use tokio_util::sync::CancellationToken;

use super::command::ImportArgs;
use super::error::PoolError;
use super::{Context, Report, bytes_of, load_document, open_assembly, pool_of, runtime};
use crate::engine::pool::Adapters;
use crate::error::CliError;

const SCHEMA: u32 = 1;
/// Largest listing page asked of a member (`MAX_LIST_KEYS`).
const LIST_PAGE: u32 = 1000;
/// Stop after this many pages: a hostile lister that repeats its token stops too.
const MAX_PAGES: usize = 10_000;

#[derive(Debug, Clone, Serialize)]
struct IngestFailure {
    key: String,
    reason: String,
}

#[derive(Debug, Clone, Serialize)]
struct ImportReport {
    schema: u32,
    pool: String,
    member: String,
    prefix: String,
    dry_run: bool,
    remove_source: bool,
    listed: u64,
    skipped_reserved: u64,
    skipped_invalid: u64,
    skipped_existing: u64,
    ingested: u64,
    bytes: u64,
    sources_removed: u64,
    sources_left: u64,
    failures: Vec<IngestFailure>,
}

/// `pool import <pool> <member> [--prefix P] [--remove-source] [--dry-run] [--json]`.
pub(crate) fn run(
    context: &Context,
    args: &ImportArgs,
    adapters: &dyn Adapters,
) -> Result<Report, CliError> {
    let config = load_document(context)?;
    let document = pool_of(&config, context, Some(&args.pool))?;
    let assembly = open_assembly(context, &document, &config, adapters)?;
    let spec = assembly
        .pool()
        .members
        .iter()
        .find(|spec| spec.id.as_str() == args.member)
        .cloned()
        .ok_or_else(|| {
            CliError::Pool(PoolError::ChunkRefusal(format!(
                "the pool document has no member {:?}; add it with `s3drive pool member add`",
                args.member
            )))
        })?;
    if spec.mode != MemberMode::Import {
        return Err(CliError::Pool(PoolError::ChunkRefusal(format!(
            "member {:?} is not in import mode: foreign objects are only ingested from a member \
             declared `mode = \"import\"` (set it in [[pool.members]] and keep its prefix)",
            args.member
        ))));
    }
    let member = assembly
        .fleet()
        .member(&spec.id)
        .ok_or_else(|| {
            CliError::Pool(PoolError::ChunkRefusal(format!(
                "member {:?} has no usable adapter in the fleet",
                args.member
            )))
        })?
        .clone();
    let prefix = args.prefix.clone().unwrap_or_default();
    if prefix.starts_with('/') || prefix.starts_with('\\') || prefix.contains("..") {
        return Err(CliError::Pool(PoolError::ChunkRefusal(format!(
            "--prefix {prefix:?} must be a relative key prefix without dot segments"
        ))));
    }
    let foreign_prefixes: Vec<String> = assembly
        .pool()
        .members
        .iter()
        .filter(|other| {
            other.id != spec.id
                && other.endpoint.as_str() == spec.endpoint.as_str()
                && other.bucket == spec.bucket
        })
        .map(|other| other.prefix.clone())
        .collect();
    let runtime = runtime()?;
    let cancel = CancellationToken::new();
    let mut report = ImportReport {
        schema: SCHEMA,
        pool: document.name.clone(),
        member: args.member.clone(),
        prefix: prefix.clone(),
        dry_run: args.dry_run,
        remove_source: args.remove_source,
        listed: 0,
        skipped_reserved: 0,
        skipped_invalid: 0,
        skipped_existing: 0,
        ingested: 0,
        bytes: 0,
        sources_removed: 0,
        sources_left: 0,
        failures: Vec::new(),
    };
    let listing = runtime
        .block_on(list_all(&member, &prefix, &cancel))
        .map_err(|error| {
            CliError::Pool(PoolError::MemberUnreachable(format!(
                "member {:?} could not be listed: {error}",
                args.member
            )))
        })?;
    for entry in listing {
        let raw_key = entry.key.as_str().to_owned();
        report.listed += 1;
        if is_reserved(&raw_key) || is_foreign_prefix_key(&raw_key, &spec.prefix, &foreign_prefixes)
        {
            report.skipped_reserved += 1;
            continue;
        }
        if raw_key.ends_with('/') {
            report.skipped_invalid += 1;
            continue;
        }
        let target_key = format!("foreign/{}/{}", args.member, raw_key);
        if validate_file_key(&target_key).is_err() {
            report.skipped_invalid += 1;
            continue;
        }
        let exists = {
            let guard = assembly
                .catalog()
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard
                .read_with(|conn| file_get(conn, &target_key))
                .map_err(|error| CliError::message(format!("the pool catalog: {error}")))?
                .is_some()
        };
        if exists {
            report.skipped_existing += 1;
            continue;
        }
        if args.dry_run {
            report.ingested += 1;
            report.bytes = report.bytes.saturating_add(entry.size);
            continue;
        }
        let outcome = runtime.block_on(ingest_one(
            &assembly,
            &member,
            &args.member,
            &raw_key,
            &target_key,
            args.remove_source,
            &cancel,
        ));
        match outcome {
            Ok(Ingested::Done {
                bytes,
                removed_source,
            }) => {
                report.ingested += 1;
                report.bytes = report.bytes.saturating_add(bytes);
                if args.remove_source {
                    if removed_source {
                        report.sources_removed += 1;
                    } else {
                        report.sources_left += 1;
                    }
                }
            }
            Ok(Ingested::Existing) => report.skipped_existing += 1,
            Err(reason) => report.failures.push(IngestFailure {
                key: raw_key,
                reason,
            }),
        }
    }
    let outcome = if !report.failures.is_empty() || report.sources_left > 0 {
        super::error::EXIT_INTEGRITY
    } else {
        0
    };
    let text = if args.json {
        super::json(&report)?
    } else {
        render(&report)
    };
    Ok(Report {
        text,
        outcome: crate::error::Outcome::new(outcome),
    })
}

enum Ingested {
    Done { bytes: u64, removed_source: bool },
    Existing,
}

async fn list_all(
    member: &s3drive_fleet::MemberStore,
    prefix: &str,
    cancel: &CancellationToken,
) -> Result<Vec<s3drive_core::ObjectMetadata>, StorageError> {
    let mut out = Vec::new();
    let mut token: Option<String> = None;
    for _ in 0..MAX_PAGES {
        let mut request = ListRequest::new(prefix.to_owned());
        request.max_keys = LIST_PAGE;
        request.continuation_token = token.clone();
        let page = member.store().list_page(request, cancel.clone()).await?;
        out.extend(page.entries);
        match page.next_continuation_token {
            Some(next) if page.is_truncated => {
                if token.as_deref() == Some(next.as_str()) {
                    return Err(StorageError::InvalidRequest(
                        "the member repeated the listing token".to_owned(),
                    ));
                }
                token = Some(next);
            }
            _ => return Ok(out),
        }
    }
    Err(StorageError::InvalidRequest(
        "the listing did not end within the bounded page count".to_owned(),
    ))
}

fn is_reserved(key: &str) -> bool {
    key == ".s3drive" || key.starts_with(".s3drive/") || key.starts_with("s3drive/chunks/")
}

/// Whether `raw_key` (relative to the member's own prefix) lands under
/// another member's prefix on the same bucket. Overlapping prefixes are refused
/// when the document loads; this is the belt-and-braces skip so an import can
/// never ingest or delete another member's control or data objects.
fn is_foreign_prefix_key(raw_key: &str, own_prefix: &str, foreign_prefixes: &[String]) -> bool {
    let physical = format!("{own_prefix}{raw_key}");
    foreign_prefixes
        .iter()
        .any(|prefix| !prefix.is_empty() && s3drive_pool::path::path_is_under(&physical, prefix))
}

async fn ingest_one(
    assembly: &crate::engine::pool::Assembly,
    member: &s3drive_fleet::MemberStore,
    member_id: &str,
    raw_key: &str,
    target_key: &str,
    remove_source: bool,
    cancel: &CancellationToken,
) -> Result<Ingested, String> {
    let source_key =
        ObjectKey::new(raw_key.to_owned()).map_err(|error| format!("source key: {error}"))?;
    let head = member
        .store()
        .head(HeadRequest::new(source_key.clone()), cancel.clone())
        .await
        .map_err(|error| format!("head: {error}"))?;
    let etag = head.revision.etag.clone();
    let read = member
        .store()
        .get_range(
            GetRangeRequest::new(source_key.clone(), ByteRange::open_ended(0)),
            cancel.clone(),
        )
        .await
        .map_err(|error| format!("read: {error}"))?;
    if read.data.len() as u64 != head.size {
        return Err(format!(
            "the member returned {} bytes for a {}-byte object",
            read.data.len(),
            head.size
        ));
    }
    let target =
        ObjectKey::new(target_key.to_owned()).map_err(|error| format!("target key: {error}"))?;
    let request = PutRequest {
        key: target,
        data: read.data,
        condition: WriteCondition::CreateNew,
        checksum: head.checksum.clone(),
        content_type: None,
    };
    match assembly.store().put(request, cancel.clone()).await {
        Ok(outcome) => {
            let bytes = outcome.size;
            let removed_source = if remove_source {
                remove_source_object(member, &source_key, etag.as_ref(), cancel).await?
            } else {
                false
            };
            let _ = member_id;
            Ok(Ingested::Done {
                bytes,
                removed_source,
            })
        }
        Err(StorageError::PreconditionFailed | StorageError::ConditionalConflict) => {
            Ok(Ingested::Existing)
        }
        Err(error) => Err(format!("chunk write: {error}")),
    }
}

/// Delete the foreign source under its recorded etag; returns whether it was
/// removed. A member that does not confirm conditional deletes leaves the
/// source (never an unconditional delete).
async fn remove_source_object(
    member: &s3drive_fleet::MemberStore,
    key: &ObjectKey,
    etag: Option<&s3drive_core::Etag>,
    cancel: &CancellationToken,
) -> Result<bool, String> {
    if !member.store().conditional_delete().is_confirmed() {
        return Ok(false);
    }
    let Some(etag) = etag else {
        return Ok(false);
    };
    let request = DeleteRequest {
        key: key.clone(),
        condition: ReadCondition::new(Some(etag.clone()), None),
    };
    match member.store().delete(request, cancel.clone()).await {
        Ok(()) | Err(StorageError::NotFound { .. }) => Ok(true),
        Err(StorageError::PreconditionFailed | StorageError::ConditionalConflict) => Ok(false),
        Err(error) => Err(format!("source delete: {error}")),
    }
}

fn render(report: &ImportReport) -> String {
    let mut text = format!(
        "pool:      {}\nmember:    {} (prefix {:?})\nmode:      {}\nlisted:    {} object(s)\n\
         skipped:   {} reserved, {} invalid, {} already imported\n",
        report.pool,
        report.member,
        report.prefix,
        if report.dry_run { "dry run" } else { "import" },
        report.listed,
        report.skipped_reserved,
        report.skipped_invalid,
        report.skipped_existing
    );
    text.push_str(&format!(
        "ingested:  {}{} ({})\n",
        report.ingested,
        if report.dry_run { " would be" } else { "" },
        bytes_of(Some(report.bytes))
    ));
    if report.remove_source {
        text.push_str(&format!(
            "sources:   {} removed, {} left\n",
            report.sources_removed, report.sources_left
        ));
    }
    if !report.failures.is_empty() {
        text.push_str(&format!("failures:  {}\n", report.failures.len()));
        for failure in &report.failures {
            text.push_str(&format!("  {}: {}\n", failure.key, failure.reason));
        }
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_under_a_foreign_prefix_is_not_ours() {
        assert!(
            is_foreign_prefix_key("secret.bin", "data/aws/", &["data/".to_owned()]),
            "the outer member's view sees the nested member's subtree as foreign"
        );
        assert!(
            !is_foreign_prefix_key("secret.bin", "data/other/", &["data/aws/".to_owned()]),
            "data/other/ is disjoint from data/aws/"
        );
        assert!(
            !is_foreign_prefix_key("x", "data/", &[String::new()]),
            "the empty prefix is the whole bucket and never a foreign subtree"
        );
    }
}
