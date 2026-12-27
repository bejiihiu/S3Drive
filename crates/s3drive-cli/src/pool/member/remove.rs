//! `pool member remove`: refused while the catalog says the member holds copies.

use crate::error::{CliError, Outcome};
use crate::pool::catalog::Catalog;
use crate::pool::error::PoolError;
use crate::pool::{Context, Report, load_document, pool_of, shown};

use super::write::write;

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
