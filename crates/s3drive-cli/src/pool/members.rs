//! `s3drive pool members`: the member set, as the document and the catalog
//! have it.
//!
//! Two sources, one table. The document says what the operator described -- id,
//! provider, endpoint, bucket, prefix, mode, weight, declared limit, declared
//! failure domain -- and the catalog says what the pool has observed -- health,
//! lifecycle, and how many pieces each member really holds. A member in one and
//! not the other is printed rather than hidden: a document that names a member
//! the catalog does not know yet is a pool that has not mounted since, and a
//! catalog member the document dropped still holds pieces.
//!
//! Nothing here guesses: a member with no catalog row prints "health not
//! recorded", and a failure domain the document leaves out prints as derived
//! from the provider rather than as a value somebody typed.

use std::collections::BTreeMap;

use super::capacity::{self, MemberNumbers};
use super::catalog::Catalog;
use super::{Context, Report, bytes_of, pool_of_document, shown};
use crate::error::CliError;
use serde::Serialize;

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
    /// `managed` or `import`.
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
    /// pieces this member holds in `chunk_pieces`.
    pub pieces: Option<u64>,
    /// bytes those pieces account for.
    pub bytes: Option<u64>,
    /// the used side the capacity arithmetic enforces.
    pub used: Option<u64>,
    /// reservations that have not landed.
    pub reserved: Option<u64>,
    /// what may still be written here.
    pub free: Option<u64>,
    /// the sealed key file, when the document names one.
    pub credentials_file: Option<String>,
    /// whether that file exists.
    pub keys_present: Option<bool>,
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

/// `pool members`.
pub(crate) fn list(context: &Context, name: Option<&str>, json: bool) -> Result<Report, CliError> {
    let pool = pool_of_document(context, name)?;
    let path = context.catalog_path(&pool.name);
    let facts = match Catalog::open(&path)? {
        Some(catalog) => Some(catalog.facts(context.now_ms)?),
        None => None,
    };
    let numbers: BTreeMap<String, MemberNumbers> =
        capacity::lines(&pool, facts.as_ref(), context.now_ms)?
            .iter()
            .map(|line| {
                (
                    line.id.as_str().to_owned(),
                    MemberNumbers::of(line, context.now_ms),
                )
            })
            .collect();

    let mut views: Vec<MemberView> = Vec::new();
    for member in &pool.members {
        let row = facts.as_ref().and_then(|facts| facts.member(&member.id));
        let (pieces, bytes) = facts
            .as_ref()
            .map(|facts| facts.held_by(&member.id))
            .unwrap_or((0, 0));
        let key_file = member
            .credentials_file
            .clone()
            .or_else(|| s3drive_credentials::member_file_path(&context.data_dir, &member.id).ok());
        let number = numbers.get(&member.id);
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
            failure_domain: member.failure_domain.as_ref().map(|domain| domain.key()),
            health: row
                .map(super::catalog::health_of)
                .transpose()?
                .map(|health| health.as_str().to_owned()),
            lifecycle: row
                .map(super::catalog::lifecycle_of)
                .transpose()?
                .map(|lifecycle| lifecycle.as_str().to_owned()),
            pieces: facts.as_ref().map(|_| pieces),
            bytes: facts.as_ref().map(|_| bytes),
            used: number.and_then(|number| number.used),
            reserved: number.and_then(|number| number.reserved),
            free: number.and_then(|number| number.free),
            credentials_file: key_file.as_ref().map(|path| shown(path)),
            keys_present: key_file.as_ref().map(|path| path.is_file()),
        });
    }
    if let Some(facts) = &facts {
        for row in &facts.members {
            if pool.members.iter().any(|member| member.id == row.id) {
                continue;
            }
            let (pieces, bytes) = facts.held_by(&row.id);
            let number = numbers.get(&row.id);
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
                pieces: Some(pieces),
                bytes: Some(bytes),
                used: number.and_then(|number| number.used),
                reserved: number.and_then(|number| number.reserved),
                free: number.and_then(|number| number.free),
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
    Ok(Report::done(text(&report)))
}

fn text(report: &MembersReport) -> String {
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
        if let (Some(pieces), Some(bytes)) = (member.pieces, member.bytes) {
            notes.push(format!(
                "holds {pieces} {} ({})",
                if pieces == 1 { "piece" } else { "pieces" },
                crate::cache::human_bytes(bytes)
            ));
        }
        if let (Some(used), Some(free)) = (member.used, member.free) {
            notes.push(format!(
                "used {}, free {}",
                crate::cache::human_bytes(used),
                crate::cache::human_bytes(free)
            ));
        }
        if !member.prefix.is_empty() {
            notes.push(format!("prefix {:?}", member.prefix));
        }
        match &member.failure_domain {
            Some(domain) => notes.push(format!("domain {domain}")),
            None => notes.push("domain derived from the provider".to_owned()),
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
