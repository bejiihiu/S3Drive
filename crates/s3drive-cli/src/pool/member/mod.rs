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

mod create;
mod edit;
mod errors;
mod flags;
mod probe;
mod remove;
mod write;

use super::command::MemberCommand;
use super::{Adapters, Context, Report};
use crate::error::CliError;

use edit::keys_from_env;

pub(crate) use create::create;
pub(crate) use edit::{add, update};
pub(crate) use probe::probe;
pub(crate) use remove::remove;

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
        MemberCommand::Probe(args) => probe(context, &args, &probe::measured_endpoint),
        MemberCommand::Drain(args) => super::drain::drain(context, &args, adapters),
        MemberCommand::Detach(args) => super::drain::detach(context, &args, adapters),
    }
}
