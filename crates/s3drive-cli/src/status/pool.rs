//! The `pool` block of `s3drive status`: the same chunk-aware report
//! `s3drive pool status` prints, read without a mount behind it.
//!
//! The screen itself is built once in [`crate::pool::status`]; this module
//! only opens the pool catalog read-only under the data directory and hands
//! the facts over. Nothing here touches a bucket: the document and the local
//! `pools/<pool>/catalog.db` are the whole input.
//!
//! A catalog that is missing is "not measured", one that is unreadable or a
//! v2 file the build refuses is reported as a problem on the block -- the
//! `status` screen reports, it does not refuse (the exit code belongs to an
//! invalid document or an unknown name, as before).

use std::path::Path;

use s3drive_config::PoolConfig;

use crate::pool::Context;
use crate::pool::capacity::AllocationBlock;
use crate::pool::catalog::Catalog;
use crate::pool::status::{self as pool_status, StatusReport};

/// Build the pool block for `status`, when the document has a pool and the
/// name asked for (if any) names it.
pub(crate) fn collect(pool: &PoolConfig, data_dir: &Path, now_ms: u64) -> StatusReport {
    let path = Context {
        config_path: std::path::PathBuf::new(),
        data_dir: data_dir.to_path_buf(),
        now_ms,
    }
    .catalog_path(&pool.name);

    let (facts, problem) = match Catalog::open(&path) {
        Ok(Some(catalog)) => match catalog.facts(now_ms) {
            Ok(facts) => (Some(facts), None),
            Err(error) => (None, Some(error.to_string())),
        },
        Ok(None) => (None, None),
        Err(error) => (None, Some(error.to_string())),
    };

    match pool_status::report(pool, facts.as_ref(), problem.clone(), &path, now_ms) {
        Ok(report) => report,
        Err(error) => {
            // a row this build cannot spell (or an arithmetic refusal) is a
            // finding, not a reason to fail the whole status screen
            pool_status::report(pool, None, Some(error.to_string()), &path, now_ms)
                .unwrap_or_else(|fallback| unreachable_fallback(&pool.name, &fallback.to_string()))
        }
    }
}

/// The block for a document that loaded but whose pool cannot even be
/// described: should be unreachable with no facts, but the screen still has to
/// say something true instead of panicking.
fn unreachable_fallback(pool: &str, error: &str) -> StatusReport {
    StatusReport {
        schema: pool_status::STATUS_SCHEMA,
        state: pool_status::UNMEASURED.to_owned(),
        reasons: vec![error.to_owned()],
        pool: pool_status::PoolLine {
            name: pool.to_owned(),
            drive_letter: String::new(),
            consistency: String::new(),
            enabled: false,
            control_member: String::new(),
            members: 0,
            chunk_size: 0,
            default_protection: String::new(),
            dedup: String::new(),
        },
        catalog: pool_status::CatalogLine {
            path: String::new(),
            present: false,
            schema_version: None,
            format_version: None,
            epoch: None,
            seq: None,
            problem: Some(error.to_owned()),
        },
        usage: None,
        capacity: pool_status::CapacityBlock {
            mode: String::new(),
            total_source: String::new(),
            total: None,
            used: None,
            reserved: None,
            pending_uploads: None,
            free: None,
            reachable: None,
            reported: None,
            confidence: "unknown".to_owned(),
            computed: String::new(),
            source: String::new(),
            refusal: Some(error.to_owned()),
        },
        allocation: AllocationBlock {
            protection: String::new(),
            declared_domains: 0,
            total: 0,
            free: None,
            formula_total: String::new(),
            formula_free: String::new(),
        },
        members: Vec::new(),
        domains: Vec::new(),
        rules: Vec::new(),
    }
}
