//! Surgical edits to the `[pool]` region of a configuration document.
//!
//! The document belongs to the operator: comments, blank lines, ordering, the
//! mounts' tables. Re-serialising the whole file would rewrite every line (serde
//! keeps no comments), so the edit replaces exactly the lines that belong to the
//! pool and leaves the rest byte for byte. Then it proves the result: the text
//! has to read back as the same document with only `pool` changed, or it is
//! refused and the file keeps what it had.
//!
//! The region is every table whose name is `pool` or starts with `pool.` --
//! `[pool]`, `[pool.capacity]`, `[[pool.members]]`, `[pool.members.usage]`,
//! `[[pool.rules]]`. Comments *inside* the region are regenerated from the
//! table (the same trade `probe` makes for `[mounts.<name>.capabilities]`);
//! everything outside it, including the comment block an operator put above the
//! next table, is untouched.

use s3drive_config::{Config, ConfigError, PoolConfig};

use crate::error::CliError;
use crate::pool::Context;

/// The `[pool]` region as it would sit in a document.
///
/// The body comes from the serializer rather than from a hand-written format
/// string, so a field the config grows appears here by itself and can never
/// disagree with what the parser accepts.
pub fn render(pool: &PoolConfig) -> Result<String, ConfigError> {
    let value = toml::Value::try_from(pool)
        .map_err(|error| ConfigError::invalid("pool", error.to_string()))?;
    let mut wrapper = toml::map::Map::new();
    wrapper.insert("pool".to_owned(), value);
    toml::to_string(&wrapper).map_err(|error| ConfigError::invalid("pool", error.to_string()))
}

/// Put `pool` into `text`, keeping every byte outside the pool region.
///
/// # Errors
///
/// `text` does not parse; it has a pool written with dotted keys (no region to
/// replace); or the edited text does not read back as the same document with
/// only the pool changed -- the last one means the edit is wrong, so it is
/// refused instead of written.
pub fn apply(text: &str, pool: &PoolConfig) -> Result<String, ConfigError> {
    let line_ending = if text.contains("\r\n") { "\r\n" } else { "\n" };
    let normalized = text.replace("\r\n", "\n");
    let trailing_newline = normalized.ends_with('\n');

    let before = Config::from_toml_str(&normalized)?;
    let region = render(pool)?;
    let region_lines: Vec<String> = region.lines().map(str::to_owned).collect();

    let lines: Vec<&str> = normalized.lines().collect();
    let mut edited: Vec<String> = lines.iter().map(|line| (*line).to_owned()).collect();

    if before.pool.is_some()
        && !lines
            .iter()
            .any(|line| header_name(line).as_deref() == Some("pool"))
    {
        return Err(ConfigError::invalid(
            "pool",
            "the pool is written with dotted keys (`pool.name = ...`) instead of a `[pool]` \
             header, so there is no region to replace; write it as `[pool]` and try again",
        ));
    }

    let start = lines.iter().position(|line| in_region(line));
    let mut insertion = Vec::new();
    match start {
        Some(start) => {
            let mut end = start + 1;
            while end < lines.len() && !starts_a_foreign_table(&lines, end) {
                end += 1;
            }
            // blank lines and the comment block right above the next table
            // belong to that table, not to the pool
            while end > start + 1 {
                let previous = edited[end - 1].trim();
                if previous.is_empty() || previous.starts_with('#') {
                    end -= 1;
                } else {
                    break;
                }
            }
            insertion.extend(region_lines.iter().cloned());
            if end < edited.len() {
                insertion.push(String::new());
            }
            edited.splice(start..end, insertion);
        }
        None if before.pool.is_some() => {
            return Err(ConfigError::invalid(
                "pool",
                "the pool is written with dotted keys (`pool.name = ...`) instead of a `[pool]` \
                 header, so there is no region to replace; write it as `[pool]` and try again",
            ));
        }
        None => {
            if let Some(last) = edited.last_mut()
                && !last.trim().is_empty()
            {
                insertion.push(String::new());
            }
            insertion.extend(region_lines.iter().cloned());
            edited.extend(insertion);
        }
    }

    let mut out = edited.join("\n");
    if trailing_newline || !out.ends_with('\n') {
        out.push('\n');
    }
    if line_ending != "\n" {
        out = out.replace('\n', line_ending);
    }

    // the invariant: everything parses, and only the pool moved
    let after = Config::from_toml_str(&out).map_err(|error| {
        ConfigError::invalid(
            "pool",
            format!("{error}; the file was left untouched, edit the table by hand"),
        )
    })?;
    let mut expected = before;
    expected.pool = Some(pool.clone());
    if after != expected {
        return Err(ConfigError::invalid(
            "pool",
            "the edited document would not read back as the same configuration; the file was left \
             untouched, edit the table by hand",
        ));
    }
    Ok(out)
}

/// Copy the document to `.bak`, then rename the new text over it.
///
/// A half-written document is never a document anything reads: the text lands in
/// a sibling `.tmp` file first and the rename is what publishes it.
pub fn commit(context: &Context, original: &str, edited: &str) -> Result<String, CliError> {
    if edited == original {
        return Ok(format!(
            "{} already says this; nothing was written\n",
            super::shown(&context.config_path)
        ));
    }
    let backup = backup_path(&context.config_path);
    std::fs::copy(&context.config_path, &backup)?;
    write_atomic(&context.config_path, edited)?;
    Ok(format!(
        "wrote {} (the previous file is {})\n{}",
        super::shown(&context.config_path),
        super::shown(&backup),
        crate::probe::diff(original, edited)
    ))
}

/// `config.toml` -> `config.toml.bak`: a suffix, not a replaced extension, so
/// the backup cannot be mistaken for a configuration file.
fn backup_path(config_path: &std::path::Path) -> std::path::PathBuf {
    let mut name = config_path.file_name().unwrap_or_default().to_os_string();
    name.push(".bak");
    config_path.with_file_name(name)
}

/// Write next to the target, then rename over it.
fn write_atomic(path: &std::path::Path, text: &str) -> Result<(), CliError> {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(".tmp");
    let temporary = path.with_file_name(name);
    std::fs::write(&temporary, text.as_bytes())?;
    std::fs::rename(&temporary, path).map_err(|error| {
        let _ = std::fs::remove_file(&temporary);
        CliError::from(error)
    })
}

/// Is this line a header that belongs to the pool region?
fn in_region(line: &str) -> bool {
    header_name(line).is_some_and(|name| name == "pool" || name.starts_with("pool."))
}

/// Does the line at `index` open a table that is not the pool's? A comment or a
/// value line never does, so the loop keeps walking through them.
fn starts_a_foreign_table(lines: &[&str], index: usize) -> bool {
    header_name(lines[index]).is_some_and(|name| name != "pool" && !name.starts_with("pool."))
}

/// The table name of a header line, `[x]` or `[[x]]`, ignoring a trailing
/// comment. `None` for anything that is not a header.
fn header_name(line: &str) -> Option<String> {
    let trimmed = line.trim_start();
    if !trimmed.starts_with('[') {
        return None;
    }
    let array = trimmed.starts_with("[[");
    let open = if array { 2 } else { 1 };
    let close = trimmed.find(']')?;
    let name = &trimmed[open..close];
    if name.is_empty() || (array && !trimmed[close..].starts_with("]]")) {
        return None;
    }
    let consumed = if array { close + 2 } else { close + 1 };
    let rest = trimmed.get(consumed..).unwrap_or_default().trim_start();
    // `[x] # note` is still a header; `[x] junk` is not TOML at all
    if rest.is_empty() || rest.starts_with('#') {
        Some(name.to_owned())
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use s3drive_config::pool::{MetadataSection, PoolMember};

    /// A document with a mount, comments, and no pool yet.
    pub(crate) const DOC: &str = "\
# the machine's own document
[global]
log_level = \"info\"

# the one bucket this machine had before the pool
[mounts.work]
endpoint = \"https://s3.example.com\"
bucket = \"assets\"
drive_letter = \"W:\"
namespace = \"native\"
";

    pub(crate) fn member(id: &str) -> PoolMember {
        PoolMember {
            id: id.to_owned(),
            provider: s3drive_pool::ProviderKind::R2,
            endpoint: format!("https://{id}.example.com"),
            region: "auto".to_owned(),
            bucket: format!("{id}-cold"),
            prefix: String::new(),
            mode: s3drive_pool::MemberMode::Managed,
            weight: 1,
            capacity_limit: None,
            failure_domain: None,
            addressing: s3drive_config::Addressing::Auto,
            use_installer_credentials: true,
            credentials_file: None,
            allow_insecure: false,
            allow_private_addresses: false,
            capabilities: s3drive_config::CapabilitiesConfig {
                conditional_writes: s3drive_config::CapabilityState::Confirmed,
                ..s3drive_config::CapabilitiesConfig::default()
            },
            usage: s3drive_config::UsageSection::default(),
            cost: s3drive_config::CostSection::default(),
        }
    }

    pub(crate) fn pool(name: &str, members: Vec<PoolMember>) -> PoolConfig {
        let control = members
            .first()
            .map(|member| member.id.clone())
            .unwrap_or_default();
        PoolConfig {
            name: name.to_owned(),
            drive_letter: "S:".to_owned(),
            enabled: true,
            consistency: s3drive_config::ConsistencyMode::Exclusive,
            namespace: None,
            volume_size: None,
            capacity: Default::default(),
            placement: Default::default(),
            replication: Default::default(),
            chunks: Default::default(),
            metadata: MetadataSection {
                member: control,
                journal: true,
                snapshots: true,
                snapshot_every_mutations: s3drive_pool::DEFAULT_SNAPSHOT_EVERY_OPS,
            },
            rules: Vec::new(),
            members,
        }
    }

    #[test]
    fn a_pool_is_added_at_the_end_and_nothing_else_moves() {
        let edited = apply(DOC, &pool("prod", vec![member("r2")])).unwrap();
        let parsed = Config::from_toml_str(&edited).unwrap();
        assert_eq!(
            parsed.pool.as_ref().map(|pool| pool.name.as_str()),
            Some("prod")
        );
        assert_eq!(parsed.mounts["work"].bucket, "assets", "the mount survived");
        for kept in [
            "# the machine's own document",
            "# the one bucket",
            "[global]",
        ] {
            assert!(edited.contains(kept), "{kept} is gone:\n{edited}");
        }
    }

    #[test]
    fn a_second_edit_replaces_the_region_in_place() {
        let once = apply(DOC, &pool("prod", vec![member("r2")])).unwrap();
        let mut changed = pool("prod", vec![member("r2"), member("b2")]);
        changed.drive_letter = "T:".to_owned();
        let twice = apply(&once, &changed).unwrap();
        assert_eq!(twice.matches("[pool]").count(), 1, "{twice}");
        assert_eq!(twice.matches("[[pool.members]]").count(), 2, "{twice}");
        let parsed = Config::from_toml_str(&twice).unwrap();
        let parsed_pool = parsed.pool.unwrap();
        assert_eq!(parsed_pool.drive_letter, "T:");
        assert_eq!(parsed_pool.members.len(), 2);
        assert_eq!(
            parsed.mounts["work"].bucket, "assets",
            "the mount is still there once"
        );
    }

    #[test]
    fn a_comment_block_above_the_next_table_stays_with_it() {
        let doc = format!(
            "{}\n# the mount below is mine\n[mounts.work]\nendpoint = \"https://s3.example.com\"\n\
             bucket = \"assets\"\ndrive_letter = \"W:\"\nnamespace = \"native\"\n",
            render(&pool("prod", vec![member("r2")])).unwrap()
        );
        let mut edited_pool = pool("prod", vec![member("r2")]);
        edited_pool.drive_letter = "T:".to_owned();
        let edited = apply(&doc, &edited_pool).unwrap();
        assert!(
            edited.contains("# the mount below is mine\n[mounts.work]"),
            "{edited}"
        );
        Config::from_toml_str(&edited).unwrap();
    }

    #[test]
    fn windows_line_endings_stay_windows_line_endings() {
        let doc = DOC.replace('\n', "\r\n");
        let edited = apply(&doc, &pool("prod", vec![member("r2")])).unwrap();
        assert!(!edited.replace("\r\n", "").contains('\n'), "{edited:?}");
        Config::from_toml_str(&edited).unwrap();
    }

    /// A pool written with dotted keys has no region to replace, and appending a
    /// second `[pool]` would be a duplicate table: it is refused instead.
    #[test]
    fn a_dotted_pool_is_refused_rather_than_duplicated() {
        let doc = format!(
            "pool.name = \"prod\"\npool.metadata.member = \"r2\"\n{DOC}\n\
             [[pool.members]]\nid = \"r2\"\nprovider = \"r2\"\n\
             endpoint = \"https://r2.example.com\"\nbucket = \"r2-cold\"\n\
             [pool.members.capabilities]\nconditional_writes = \"confirmed\"\n"
        );
        let error = apply(&doc, &pool("prod", vec![member("r2")])).unwrap_err();
        assert!(error.to_string().contains("dotted keys"), "{error}");
    }

    /// The rendered region is what the parser accepts, member sub-tables
    /// included: a two-member document round-trips through the crate's own
    /// types.
    #[test]
    fn the_rendered_region_round_trips() {
        let two = pool("prod", vec![member("r2"), member("b2")]);
        let region = render(&two).unwrap();
        assert!(region.starts_with("[pool]\n"), "{region}");
        assert!(region.contains("[[pool.members]]"), "{region}");
        assert!(region.contains("[pool.metadata]"), "{region}");
        let document = format!(
            "{region}\n[mounts.keep]\nendpoint = \"https://s3.example.com\"\nbucket = \
             \"assets\"\ndrive_letter = \"W:\"\nnamespace = \"native\"\n"
        );
        let parsed = Config::from_toml_str(&document).unwrap();
        assert_eq!(parsed.pool, Some(two));
    }
}
