//! One-table edits to a configuration document.
//!
//! A measured provider profile has to land in the document an operator already
//! owns -- comments, ordering, blank lines and all. Parsing the file and
//! serializing it again would rewrite every line (serde keeps no comments), so
//! the edit is surgical instead: find the table, replace its body, then prove
//! that the result parses back to the same document with nothing but that one
//! profile changed. A caller that writes the returned text can only ever have
//! changed the table it asked about.

use crate::capability::CapabilitiesConfig;
use crate::error::ConfigError;
use crate::root::Config;

/// Render `[mounts.<name>.capabilities]` as it would sit in a document.
///
/// The body comes from the serializer rather than from a hand-written format
/// string, so a new field on [`CapabilitiesConfig`] appears here by itself and
/// can never disagree with what the parser accepts.
pub fn render_capabilities_table(
    mount: &str,
    profile: &CapabilitiesConfig,
) -> Result<String, ConfigError> {
    let value = toml::Value::try_from(profile).map_err(|error| ConfigError::InvalidValue {
        field: "capabilities".to_owned(),
        message: format!("could not render the profile: {error}"),
    })?;
    let mut wrapper = toml::map::Map::new();
    wrapper.insert("capabilities".to_owned(), value);
    let rendered = toml::to_string(&wrapper).map_err(|error| ConfigError::InvalidValue {
        field: "capabilities".to_owned(),
        message: format!("could not render the profile: {error}"),
    })?;
    // `toml::to_string` writes the wrapper's own header first; the caller wants
    // the real table name instead.
    let body = rendered
        .strip_prefix("[capabilities]\n")
        .unwrap_or(rendered.as_str());
    let mut out = format!("[mounts.{mount}.capabilities]\n");
    out.push_str(body);
    Ok(out)
}

/// Put `profile` into `text` as `[mounts.<mount>.capabilities]`, keeping every
/// other byte of the document (comments included) as it was.
///
/// # Errors
///
/// `text` does not parse, the document has no `mounts.<mount>` table written as
/// a header, or the edited text does not parse back to the same document with
/// only that profile changed -- the last one means the edit is wrong, so it is
/// refused instead of written.
pub fn upsert_capabilities(
    text: &str,
    mount: &str,
    profile: &CapabilitiesConfig,
) -> Result<String, ConfigError> {
    let line_ending = if text.contains("\r\n") { "\r\n" } else { "\n" };
    let normalized = text.replace("\r\n", "\n");
    let trailing_newline = normalized.ends_with('\n');

    let before = Config::from_toml_str(&normalized)?;
    if !before.mounts.contains_key(mount) {
        return Err(ConfigError::invalid(
            format!("mounts.{mount}"),
            "the document has no mount with this name",
        ));
    }

    let table = render_capabilities_table(mount, profile)?;
    let table_lines: Vec<String> = table.lines().map(str::to_owned).collect();

    let lines: Vec<&str> = normalized.lines().collect();
    let headers = headers(&lines);
    let own = format!("mounts.{mount}.capabilities");
    let parent = format!("mounts.{mount}");

    let mut edited: Vec<String> = lines.iter().map(|line| (*line).to_owned()).collect();
    if let Some(index) = headers.iter().position(|(name, _)| *name == own) {
        let (_, header) = headers[index];
        let body_end = headers
            .get(index + 1)
            .map_or(lines.len(), |(_, next)| *next);
        // the header stays where it is; only its body is swapped, together with
        // the blank line that separated it from the next table
        let mut replacement: Vec<String> = table_lines.iter().skip(1).cloned().collect();
        if body_end < lines.len() {
            replacement.push(String::new());
        }
        edited.splice(header + 1..body_end, replacement);
    } else {
        let Some((_, parent_header)) = headers.iter().find(|(name, _)| *name == parent) else {
            return Err(ConfigError::invalid(
                format!("mounts.{mount}"),
                "the mount is not written as a `[mounts.<name>]` header, so this table cannot be \
                 placed without guessing; add `[mounts.<name>.capabilities]` by hand",
            ));
        };
        // the end of the mount's own body, before anything that belongs to the
        // next table -- including the comment block an operator put above it
        let mut start = headers
            .iter()
            .find(|(_, header)| header > parent_header)
            .map_or(edited.len(), |(_, header)| *header);
        while start > parent_header + 1 {
            let previous = edited[start - 1].trim();
            if previous.is_empty() || previous.starts_with('#') {
                start -= 1;
            } else {
                break;
            }
        }
        let mut insertion = vec![String::new()];
        insertion.extend(table_lines.iter().cloned());
        if start < edited.len() {
            insertion.push(String::new());
        }
        edited.splice(start..start, insertion);
    }

    let mut out = edited.join("\n");
    if trailing_newline {
        out.push('\n');
    }
    if line_ending != "\n" {
        out = out.replace('\n', line_ending);
    }

    // the invariant: everything parses, and only this profile moved
    let after = Config::from_toml_str(&out)?;
    let mut expected = before;
    if let Some(entry) = expected.mounts.get_mut(mount) {
        entry.capabilities = profile.clone();
    }
    if after != expected {
        return Err(ConfigError::invalid(
            format!("mounts.{mount}.capabilities"),
            "the edited document would not read back as the same configuration; the file was left \
             untouched, edit the table by hand",
        ));
    }
    Ok(out)
}

/// Every `[table]` header in the document, with the line it sits on. Array
/// tables (`[[x]]`) are not ours and are ignored.
fn headers(lines: &[&str]) -> Vec<(String, usize)> {
    let mut found = Vec::new();
    for (index, line) in lines.iter().enumerate() {
        if let Some(name) = table_name(line) {
            found.push((name, index));
        }
    }
    found
}

fn table_name(line: &str) -> Option<String> {
    let trimmed = line.trim_start();
    if !trimmed.starts_with('[') || trimmed.starts_with("[[") {
        return None;
    }
    let close = trimmed.find(']')?;
    let name = &trimmed[1..close];
    if name.is_empty() {
        return None;
    }
    let rest = trimmed[close + 1..].trim_start();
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

    use s3drive_core::ChecksumAlgorithm;

    use super::*;
    use crate::capability::{Addressing, CapabilityState};

    const DOC: &str = "\
# s3drive: the machine's own document
[global]
log_level = \"info\"

[cache]
directory = \"C:\\\\ProgramData\\\\S3Drive\\\\cache\"

# the bucket this machine is set up for
[mounts.work]
endpoint = \"https://s3.example.com\"
bucket = \"b\"
drive_letter = \"S:\"
namespace = \"native\"

# uploads
[mounts.work.multipart]
part_size = \"128MiB\"
";

    fn profile() -> CapabilitiesConfig {
        CapabilitiesConfig {
            conditional_writes: CapabilityState::Confirmed,
            conditional_complete: CapabilityState::Unavailable,
            conditional_delete: CapabilityState::Unknown,
            multipart: CapabilityState::Confirmed,
            checksums: vec![ChecksumAlgorithm::Sha256, ChecksumAlgorithm::Crc32],
            addressing: Addressing::Path,
        }
    }

    #[test]
    fn a_missing_table_is_added_under_its_mount() {
        let edited = upsert_capabilities(DOC, "work", &profile()).unwrap();
        assert!(edited.contains("[mounts.work.capabilities]"), "{edited}");
        assert!(
            edited.contains("conditional_writes = \"confirmed\""),
            "{edited}"
        );
        assert!(
            edited.contains("checksums = [\"sha256\", \"crc32\"]"),
            "{edited}"
        );
        // it lands with the mount, not at the end of the file
        let capabilities = edited.find("[mounts.work.capabilities]").unwrap();
        let multipart = edited.find("[mounts.work.multipart]").unwrap();
        assert!(capabilities < multipart, "{edited}");

        let parsed = Config::from_toml_str(&edited).unwrap();
        assert_eq!(parsed.mounts["work"].capabilities, profile());
    }

    #[test]
    fn comments_and_ordering_survive_the_edit() {
        let edited = upsert_capabilities(DOC, "work", &profile()).unwrap();
        for kept in [
            "# s3drive: the machine's own document",
            "# the bucket this machine is set up for",
            "# uploads",
            "[global]",
            "[cache]",
        ] {
            assert!(edited.contains(kept), "{kept} is gone:\n{edited}");
        }
        let before = DOC.lines().position(|line| line == "[mounts.work]");
        let after = edited.lines().position(|line| line == "[mounts.work]");
        assert_eq!(before, after, "the mount table moved");
    }

    #[test]
    fn a_second_run_replaces_the_body_instead_of_appending_a_table() {
        let once = upsert_capabilities(DOC, "work", &profile()).unwrap();
        let twice = upsert_capabilities(&once, "work", &CapabilitiesConfig::default()).unwrap();
        assert_eq!(
            twice.matches("[mounts.work.capabilities]").count(),
            1,
            "{twice}"
        );
        let parsed = Config::from_toml_str(&twice).unwrap();
        assert!(parsed.mounts["work"].capabilities.is_unproven());
        // and every other table is still there exactly once
        assert_eq!(twice.matches("[mounts.work.multipart]").count(), 1);
        assert_eq!(twice.matches("[mounts.work]").count(), 1);
    }

    #[test]
    fn a_table_at_the_end_of_the_file_keeps_its_trailing_newline() {
        let doc = "[mounts.work]\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\n\
                   namespace = \"native\"\n";
        let edited = upsert_capabilities(doc, "work", &profile()).unwrap();
        assert!(edited.ends_with('\n'), "{edited:?}");
        assert!(!edited.ends_with("\n\n"), "{edited:?}");
        let parsed = Config::from_toml_str(&edited).unwrap();
        assert_eq!(parsed.mounts["work"].capabilities, profile());
    }

    #[test]
    fn windows_line_endings_stay_windows_line_endings() {
        let doc = "[mounts.work]\r\nendpoint = \"https://s3.example.com\"\r\nbucket = \"b\"\r\n\
                   namespace = \"native\"\r\n";
        let edited = upsert_capabilities(doc, "work", &profile()).unwrap();
        assert!(
            edited.contains("\r\n[mounts.work.capabilities]\r\n"),
            "{edited:?}"
        );
        assert!(!edited.replace("\r\n", "").contains('\n'), "{edited:?}");
        assert_eq!(
            Config::from_toml_str(&edited).unwrap().mounts["work"].capabilities,
            profile()
        );
    }

    #[test]
    fn an_unknown_mount_and_a_broken_document_are_refused() {
        let error = upsert_capabilities(DOC, "nope", &profile()).unwrap_err();
        assert!(error.to_string().contains("no mount"), "{error}");
        let error = upsert_capabilities("this is not toml [[[\n", "work", &profile()).unwrap_err();
        assert!(!error.to_string().is_empty());
        // a mount written with dotted keys has no header to put a table under
        let dotted = "[mounts]\nwork.endpoint = \"https://s3.example.com\"\n\
                      work.bucket = \"b\"\nwork.namespace = \"native\"\n";
        let error = upsert_capabilities(dotted, "work", &profile()).unwrap_err();
        assert!(error.to_string().contains("by hand"), "{error}");
    }

    #[test]
    fn the_rendered_table_is_the_document_shape_of_the_profile() {
        let rendered = render_capabilities_table("work", &profile()).unwrap();
        let expected = "\
[mounts.work.capabilities]
addressing = \"path\"
checksums = [\"sha256\", \"crc32\"]
conditional_complete = \"unavailable\"
conditional_writes = \"confirmed\"
multipart = \"confirmed\"
";
        assert_eq!(rendered, expected);
        // and the words are the ones the parser accepts, not a second spelling
        let parsed: crate::mount::MountConfig = toml::from_str(&format!(
            "endpoint = \"https://s3.example.com\"\nbucket = \"b\"\n{}",
            rendered.replacen("[mounts.work.capabilities]", "[capabilities]", 1)
        ))
        .unwrap();
        assert_eq!(parsed.capabilities, profile());
    }

    #[test]
    fn a_measured_conditional_delete_is_rendered_and_reads_back() {
        for state in [CapabilityState::Confirmed, CapabilityState::Unavailable] {
            let mut measured = profile();
            measured.conditional_delete = state;
            let edited = upsert_capabilities(DOC, "work", &measured).unwrap();
            assert!(
                edited.contains(&format!("conditional_delete = \"{}\"", state.as_str())),
                "{edited}"
            );
            assert!(edited.contains("# uploads"), "{edited}");
            assert_eq!(
                Config::from_toml_str(&edited).unwrap().mounts["work"].capabilities,
                measured
            );
        }
        // not probed (the default) stays out of the body, so adding the knob
        // does not rewrite tables that never stated it
        let unprobed = profile();
        let edited = upsert_capabilities(DOC, "work", &unprobed).unwrap();
        assert!(!edited.contains("conditional_delete"), "{edited}");
    }

    #[test]
    fn a_header_with_a_trailing_comment_still_counts() {
        let doc = "[mounts.work] # mine\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\n\
                   namespace = \"native\"\n";
        let edited = upsert_capabilities(doc, "work", &profile()).unwrap();
        assert!(edited.contains("[mounts.work.capabilities]"), "{edited}");
        assert_eq!(
            Config::from_toml_str(&edited).unwrap().mounts["work"].capabilities,
            profile()
        );
    }
}
