//! `s3drive conflicts`: the writes that found somebody else's version, and the
//! decision a person makes about them.
//!
//! A commit that loses its conditional write is never dropped: the engine
//! copies the local bytes into the mount's `conflicts` area and, under
//! `on_conflict = "manual"`, parks the file there. This module is the other
//! half of that: `list` reads the area the way `status` does, and `resolve`
//! applies a decision through the same commit machinery a mount uses.
//!
//! Two rules the code follows:
//!
//! - a decided conflict is not a licence to delete the copy. The `.local` (and,
//!   for `--keep local`, the `.remote`) files stay where they are;
//! - resolving while the volume is mounted is refused. A live engine holds open
//!   entry state, and changing the index under it would hand the mount a
//!   revision it stopped holding: unmount, decide, mount again.

use std::path::Path;
use std::time::SystemTime;

use s3drive_config::MountConfig;
use s3drive_consistency::conflict::{ConflictRecord, ConflictResolver, Resolution};
use s3drive_fs::ConflictSide;
use serde::Serialize;
use uuid::Uuid;

use crate::cache::human_bytes;
use crate::cli::{ConflictKeep, ConflictsCommand};
use crate::engine::{self, Layout};
use crate::error::{CliError, Outcome};
use crate::presence::Presence;
use crate::{config, engine_state};

/// Run one `s3drive conflicts` verb.
pub fn run(command: ConflictsCommand, config_path: &Path) -> Result<Outcome, CliError> {
    match command {
        ConflictsCommand::List { name, json } => {
            let config = config::load(config_path)?;
            let (name, mount) = crate::pick_mount(&config, config_path, name.as_deref())?;
            let layout = Layout::machine();
            let runtime = runtime()?;
            let text =
                runtime.block_on(list_report(&name, &mount, &layout, json, SystemTime::now()))?;
            print!("{text}");
            Ok(Outcome::DONE)
        }
        ConflictsCommand::Resolve { name, id, keep } => {
            resolve(Some(name.as_str()), &id, keep, config_path)
        }
    }
}

/// A conflict as the list prints it.
#[derive(Serialize)]
struct ListedConflict {
    id: String,
    entry: String,
    object_key: String,
    size: u64,
    created_ms: u64,
    age_seconds: u64,
    /// The copy of what this machine wrote.
    yours: String,
    /// The copy of what the bucket held, when a `local` policy or a resolve
    /// kept one.
    theirs: Option<String>,
    local_etag: Option<String>,
    remote_etag: Option<String>,
}

impl ListedConflict {
    fn of(record: &ConflictRecord, now: SystemTime) -> Self {
        Self {
            id: record.id.to_string(),
            entry: record.entry.to_string(),
            object_key: record.object_key.clone(),
            size: record.size,
            created_ms: record.created_ms,
            age_seconds: age_seconds(now, record.created()),
            yours: record.preserved.display().to_string(),
            theirs: remote_copy(record).map(|path| path.display().to_string()),
            local_etag: record.local_revision.etag.clone(),
            remote_etag: record.remote_revision.etag.clone(),
        }
    }
}

/// The whole answer: what is open, what is decided, and where the files are.
#[derive(Serialize)]
struct ListReport {
    mount: String,
    area: String,
    open: Vec<ListedConflict>,
    decided: usize,
}

/// Read one mount's conflict area and render it. No store, no engine: a
/// conflict list has to work on a machine whose endpoint is unreachable.
pub async fn list_report(
    name: &str,
    mount: &MountConfig,
    layout: &Layout,
    json: bool,
    now: SystemTime,
) -> Result<String, CliError> {
    let resolver = resolver_for(name, mount, layout);
    let records = resolver.records().await?;
    let open: Vec<&ConflictRecord> = records.iter().filter(|record| record.is_open()).collect();
    let decided = records.len() - open.len();

    if json {
        let report = ListReport {
            mount: name.to_owned(),
            area: resolver.area().display().to_string(),
            open: open
                .iter()
                .map(|record| ListedConflict::of(record, now))
                .collect(),
            decided,
        };
        let text = serde_json::to_string_pretty(&report).map_err(|error| {
            CliError::message(format!("the list could not be encoded: {error}"))
        })?;
        return Ok(format!("{text}\n"));
    }

    let area = resolver.area().display();
    if open.is_empty() {
        return Ok(if records.is_empty() {
            format!("no conflicts in {area}\n")
        } else {
            format!("no open conflicts in {area} ({decided} decided)\n")
        });
    }

    let mut text = format!(
        "{} open conflict{} in {area}\n",
        open.len(),
        if open.len() == 1 { "" } else { "s" }
    );
    for record in open {
        let listed = ListedConflict::of(record, now);
        text.push_str(&format!("  {}\n", listed.id));
        text.push_str(&format!("    file:    {}\n", listed.object_key));
        text.push_str(&format!(
            "    yours:   {} ({})\n",
            listed.yours,
            human_bytes(listed.size)
        ));
        if let Some(theirs) = &listed.theirs {
            text.push_str(&format!("    theirs:  {theirs}\n"));
        } else {
            text.push_str(&format!(
                "    theirs:  revision {} in the bucket\n",
                listed.remote_etag.as_deref().unwrap_or("unknown")
            ));
        }
        text.push_str(&format!(
            "    opened:  {} ago\n",
            engine_state::human_age(listed.age_seconds)
        ));
    }
    text.push_str("\ndecide with: s3drive conflicts resolve <NAME> <ID> --keep local|remote\n");
    Ok(text)
}

/// Apply a decision to one parked conflict.
fn resolve(
    name: Option<&str>,
    id: &str,
    keep: ConflictKeep,
    config_path: &Path,
) -> Result<Outcome, CliError> {
    let config = config::load(config_path)?;
    let (name, mount) = crate::pick_mount(&config, config_path, name)?;
    let layout = Layout::machine();
    let resolver = resolver_for(&name, &mount, &layout);
    let id = Uuid::parse_str(id)
        .map_err(|error| CliError::message(format!("{id:?} is not a conflict id: {error}")))?;

    let runtime = runtime()?;
    let record = runtime.block_on(async {
        resolver
            .records()
            .await?
            .into_iter()
            .find(|record| record.id == id)
            .ok_or_else(|| {
                CliError::message(format!("no conflict {id} in {}", resolver.area().display()))
            })
    })?;
    if !record.is_open() {
        return Err(CliError::message(format!(
            "conflict {id} was already decided ({}); nothing to resolve",
            decided_word(record.resolution)
        )));
    }
    // a live volume holds the entry in memory; changing the index under it
    // would hand it a revision it stopped holding
    if Presence::of(&name, &mount.normalized_drive_letter()) != Presence::NotMounted {
        return Err(CliError::message(format!(
            "mount {name:?} is mounted: unmount it, resolve the conflict, then mount again"
        )));
    }

    let side = match keep {
        ConflictKeep::Local => ConflictSide::Local,
        ConflictKeep::Remote => ConflictSide::Remote,
    };
    let entry = runtime.block_on(async {
        let engine = engine::open_maintenance(&name, &config, &mount, &layout).await?;
        Ok::<_, CliError>(engine.resolve_conflict(&record, side).await?)
    })?;

    // the record is closed last: if anything above failed, the conflict stays
    // visible instead of reading as decided
    let resolution = match keep {
        ConflictKeep::Local => Resolution::LocalWins,
        ConflictKeep::Remote => Resolution::RemoteWins,
    };
    runtime.block_on(resolver.mark_decided(&resolver.record_path(id), resolution))?;

    print!(
        "conflict {id}: kept the {} version\n  file:   {}\n  size:   {}\n  yours:  {}\n",
        side_word(keep),
        record.object_key,
        human_bytes(entry.size),
        record.preserved.display()
    );
    if let Some(theirs) = remote_copy(&record) {
        println!("  theirs: {}", theirs.display());
    }
    Ok(Outcome::DONE)
}

/// The resolver for one mount: its area, and the policy the document states
/// (a record's own decision is what counts, this only says what a fresh
/// conflict would do).
fn resolver_for(name: &str, mount: &MountConfig, layout: &Layout) -> ConflictResolver {
    ConflictResolver::new(
        layout.conflicts(name),
        engine::conflict_policy(mount.on_conflict),
    )
}

/// Where the copy of the bucket's version sits, when one was kept.
fn remote_copy(record: &ConflictRecord) -> Option<std::path::PathBuf> {
    let path = record.preserved.with_extension("remote");
    path.is_file().then_some(path)
}

fn runtime() -> Result<tokio::runtime::Runtime, CliError> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| CliError::message(format!("the local runtime could not start: {error}")))
}

fn age_seconds(now: SystemTime, then: SystemTime) -> u64 {
    now.duration_since(then).map_or(0, |age| age.as_secs())
}

fn side_word(keep: ConflictKeep) -> &'static str {
    match keep {
        ConflictKeep::Local => "local",
        ConflictKeep::Remote => "bucket",
    }
}

fn decided_word(resolution: Resolution) -> &'static str {
    match resolution {
        Resolution::LocalWins => "keeping the local bytes",
        Resolution::RemoteWins => "keeping the bucket's version",
        Resolution::Parked => "parked",
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use s3drive_config::Config;
    use s3drive_consistency::conflict::{Conflict, ConflictPolicy};
    use s3drive_namespace::{EntryId, Revision};

    fn mount() -> MountConfig {
        // native: a conflict record is a fact about a shared key, and the
        // listing half of `conflicts` reads the area without an engine, so the
        // mode only has to be one whose document loads
        Config::from_toml_str(
            "[mounts.work]\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\n\
             namespace = \"native\"\n",
        )
        .unwrap()
        .mounts
        .remove("work")
        .unwrap()
    }

    fn scratch(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "s3drive-cli-conflicts-{tag}-{}-{}",
            std::process::id(),
            Uuid::now_v7()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// A parked conflict with both copies, as the engine leaves it.
    async fn parked(layout: &Layout, root: &Path) -> ConflictRecord {
        let local = root.join("bytes.bin");
        std::fs::write(&local, b"payload").unwrap();
        let entry = EntryId::from_uuid(Uuid::now_v7());
        let local_revision = Revision::new(Some("\"a\""), None);
        let remote_revision = Revision::new(Some("\"b\""), None);
        let resolver = ConflictResolver::new(layout.conflicts("work"), ConflictPolicy::Manual);
        let outcome = resolver
            .resolve(
                Conflict {
                    entry,
                    local: &local,
                    local_revision: &local_revision,
                    remote_revision: &remote_revision,
                    object_key: "docs/doc.txt",
                },
                SystemTime::now(),
            )
            .await
            .unwrap();
        std::fs::write(outcome.preserved.with_extension("remote"), b"their bytes").unwrap();
        resolver.open_conflicts().await.unwrap().remove(0)
    }

    #[tokio::test]
    async fn a_parked_conflict_is_listed_with_both_copies_and_the_size() {
        let root = scratch("list");
        let layout = Layout::under(&root);
        let record = parked(&layout, &root).await;

        let text = list_report("work", &mount(), &layout, false, SystemTime::now())
            .await
            .unwrap();
        assert!(text.contains("1 open conflict"), "{text}");
        assert!(text.contains(&record.id.to_string()), "{text}");
        assert!(text.contains("docs/doc.txt"), "{text}");
        assert!(text.contains(".local"), "{text}");
        assert!(text.contains(".remote"), "{text}");
        assert!(text.contains("7 B"), "the size is printable: {text}");
    }

    #[tokio::test]
    async fn the_json_list_carries_what_a_script_needs() {
        let root = scratch("json");
        let layout = Layout::under(&root);
        let record = parked(&layout, &root).await;

        let text = list_report("work", &mount(), &layout, true, SystemTime::now())
            .await
            .unwrap();
        let value: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(value["mount"], "work");
        assert_eq!(value["decided"], 0);
        assert_eq!(value["open"][0]["id"], record.id.to_string());
        assert_eq!(value["open"][0]["size"], 7);
        assert_eq!(value["open"][0]["remote_etag"], "b");
        assert_eq!(value["open"][0]["local_etag"], "a");
    }

    #[tokio::test]
    async fn an_empty_area_says_so_instead_of_nothing() {
        let root = scratch("empty");
        let layout = Layout::under(&root);
        let text = list_report("work", &mount(), &layout, false, SystemTime::now())
            .await
            .unwrap();
        assert!(text.contains("no conflicts"), "{text}");
    }

    #[test]
    fn a_bad_id_is_refused_by_name() {
        let root = scratch("bad-id");
        let config_path = root.join("config.toml");
        std::fs::write(
            &config_path,
            "[mounts.work]\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\n\
             namespace = \"native\"\n",
        )
        .unwrap();
        let error = resolve(
            Some("work"),
            "not-a-uuid",
            ConflictKeep::Local,
            &config_path,
        )
        .unwrap_err();
        assert!(error.to_string().contains("not a conflict id"), "{error}");
    }
}
