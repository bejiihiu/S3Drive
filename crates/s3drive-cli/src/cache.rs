//! `s3drive cache ...` -- look at and trim the on-disk block cache.
//!
//! Both verbs work straight off the directory: no engine, no fetcher, no
//! config beyond the cache root. `inspect` never touches anything; `clear`
//! removes clean unpinned blocks only, so staged (dirty) data cannot be lost
//! through the CLI.

use std::path::{Path, PathBuf};

use s3drive_cache::{CacheDirReport, clear_cache_dir_clean, inspect_cache_dir};

use crate::error::CliError;

/// Pick the cache root: explicit flag, then `S3DRIVE_CACHE_DIRECTORY`, then
/// the configured directory, then the machine-wide default. Same precedence
/// the service resolves at startup.
pub fn resolve_root(explicit: Option<&Path>, from_config: Option<&Path>) -> PathBuf {
    let from_env = std::env::var_os("S3DRIVE_CACHE_DIRECTORY")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from);
    resolve_root_from(explicit, from_env, from_config)
}

/// [`resolve_root`] with the environment read already done, so the precedence
/// is testable without touching process state.
pub fn resolve_root_from(
    explicit: Option<&Path>,
    from_env: Option<PathBuf>,
    from_config: Option<&Path>,
) -> PathBuf {
    if let Some(path) = explicit {
        return path.to_path_buf();
    }
    if let Some(path) = from_env {
        return path;
    }
    match from_config {
        Some(path) => path.to_path_buf(),
        None => crate::paths::data_dir().join("cache"),
    }
}

/// Human byte count for the report (1024-based, one decimal past KiB).
pub fn human_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    if bytes < 1024 {
        return format!("{bytes} B");
    }
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit + 1 < UNITS.len() {
        value /= 1024.0;
        unit += 1;
    }
    format!("{value:.1} {}", UNITS[unit])
}

fn report_text(report: &CacheDirReport, root: &Path) -> String {
    let mut out = format!("cache directory: {}\n", root.display());
    if !report.exists {
        out.push_str("  (no cache on this machine yet)\n");
        return out;
    }
    out.push_str(&format!(
        "  blocks: {} ({} clean, {} dirty, {} pinned)\n",
        report.entries, report.clean_entries, report.dirty_entries, report.pinned_entries
    ));
    out.push_str(&format!(
        "  data on disk: {} ({} reclaimable)\n",
        human_bytes(report.total_bytes),
        human_bytes(report.clean_bytes)
    ));
    if report.malformed_entries > 0 || report.orphan_data_files > 0 {
        out.push_str(&format!(
            "  needs a look: {} malformed, {} orphaned data files\n",
            report.malformed_entries, report.orphan_data_files
        ));
    }
    out
}

pub fn inspect_report(root: &Path) -> Result<String, CliError> {
    let report = inspect_cache_dir(root)?;
    Ok(report_text(&report, root))
}

/// Clear clean blocks. Requires an explicit `--yes` -- deleting a cache on a
/// typo is not a thing this command is allowed to do.
pub fn clear_report(root: &Path, confirmed: bool) -> Result<String, CliError> {
    if !confirmed {
        return Err(CliError::message(
            "refusing to clear the cache without --yes; run `s3drive cache inspect` first \
             to see what would go",
        ));
    }
    let cleared = clear_cache_dir_clean(root)?;
    let mut out = format!(
        "removed {} blocks ({}) from {}\n",
        cleared.removed_entries,
        human_bytes(cleared.removed_bytes),
        root.display()
    );
    if cleared.skipped_protected > 0 {
        out.push_str(&format!(
            "  kept {} dirty or pinned blocks\n",
            cleared.skipped_protected
        ));
    }
    if cleared.skipped_malformed > 0 {
        out.push_str(&format!(
            "  kept {} malformed entries for inspection\n",
            cleared.skipped_malformed
        ));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn human_bytes_scales() {
        assert_eq!(human_bytes(0), "0 B");
        assert_eq!(human_bytes(999), "999 B");
        assert_eq!(human_bytes(1024), "1.0 KiB");
        assert_eq!(human_bytes(1536), "1.5 KiB");
        assert_eq!(human_bytes(1024 * 1024), "1.0 MiB");
        assert_eq!(human_bytes(3 * 1024 * 1024 * 1024), "3.0 GiB");
    }

    #[test]
    fn explicit_root_wins_over_everything() {
        let explicit = Path::new("D:/tmp/cache-flag");
        let configured = Path::new("D:/tmp/cache-config");
        let env = PathBuf::from("D:/tmp/cache-env");
        assert_eq!(
            resolve_root_from(Some(explicit), Some(env), Some(configured)),
            explicit
        );
    }

    #[test]
    fn environment_beats_the_configuration_file() {
        let configured = Path::new("D:/tmp/cache-config");
        let env = PathBuf::from("D:/tmp/cache-env");
        assert_eq!(
            resolve_root_from(None, Some(env.clone()), Some(configured)),
            env
        );
    }

    #[test]
    fn configured_root_is_used_without_a_flag() {
        let configured = Path::new("D:/tmp/cache-config");
        assert_eq!(resolve_root_from(None, None, Some(configured)), configured);
        assert!(
            resolve_root_from(None, None, None).ends_with("S3Drive/cache"),
            "default root should sit under the data directory"
        );
    }

    #[test]
    fn inspecting_a_missing_root_reports_an_empty_cache() {
        let dir = s3drive_testkit::TestDir::new("cli-cache-absent");
        let text = inspect_report(&dir.join("absent")).unwrap();
        assert!(text.contains("no cache"), "{text}");
    }

    #[test]
    fn clear_refuses_without_confirmation() {
        let err = clear_report(Path::new("D:/tmp/whatever"), false).unwrap_err();
        assert!(err.to_string().contains("--yes"), "{err}");
    }

    #[test]
    fn clear_on_an_empty_root_removes_nothing() {
        let dir = s3drive_testkit::TestDir::new("cli-cache-clear-none");
        let text = clear_report(&dir.join("absent"), true).unwrap();
        assert!(text.contains("removed 0 blocks"), "{text}");
    }
}
