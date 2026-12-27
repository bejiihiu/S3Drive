//! `s3drive metrics`.
//!
//! The metric surface of the process, read out on request:
//!
//! - no flag: install the Prometheus recorder, render the scrape payload once
//!   and print it. Nothing is left running;
//! - `--serve <ADDR>`: the same payload over HTTP at `/metrics`, so a scraper
//!   can pull it. This is the only place in the binary that builds a runtime
//!   just to answer requests, and only when the flag names an address.
//!
//! Both live behind the `metrics` feature, which is off by default in every
//! build: a default process carries no registry and no recorder at all. Without
//! the feature the verb still parses -- the help screen should not change shape
//! between builds -- and says that this build cannot help.

use std::net::SocketAddr;

use crate::cli::MetricsArgs;
use crate::error::{CliError, Outcome};

/// What the command says when the surface was compiled out.
pub const NOT_ENABLED: &str = "metrics are not enabled in this build; rebuild with \
     `cargo build -p s3drive-cli --features metrics`";

/// An address an operator asked a long-running command to serve `/metrics` on.
///
/// It is a plain value with no dependency on the metrics feature, so the command
/// line can name the request in every build and the mount can refuse it in a
/// build that cannot honour it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListenOptions {
    /// Where to bind.
    pub addr: SocketAddr,
    /// Whether a non-loopback address was allowed explicitly.
    pub allow_remote: bool,
}

#[cfg(feature = "metrics")]
mod enabled;
#[cfg(feature = "metrics")]
mod endpoint;
#[cfg(feature = "metrics")]
mod serve;

#[cfg(feature = "metrics")]
pub use endpoint::{Endpoint, serve_in_background};

/// Print the scrape payload, or serve it.
pub fn run(args: &MetricsArgs) -> Result<Outcome, CliError> {
    #[cfg(feature = "metrics")]
    {
        enabled::run(args)
    }
    #[cfg(not(feature = "metrics"))]
    {
        let _ = args;
        println!("{NOT_ENABLED}");
        Ok(Outcome::DONE)
    }
}

/// Start recording before doing work, without letting a metrics problem stop
/// the work. Used by the commands that are worth counting (`mount`).
#[cfg(feature = "metrics")]
pub fn start_best_effort() {
    enabled::start_best_effort();
}

/// The scrape payload of this process, for a support bundle. Nothing is served
/// and nothing is left running: the recorder is installed (or reused) and read
/// once, so a bundle carries the same counters `s3drive metrics` would print.
pub fn snapshot() -> Result<String, CliError> {
    #[cfg(feature = "metrics")]
    {
        let recorder = enabled::recorder()?;
        Ok(enabled::scrape(&recorder))
    }
    #[cfg(not(feature = "metrics"))]
    {
        Ok(format!("{NOT_ENABLED}\n"))
    }
}

/// Count piece bytes a rebalance or drain run moved. Without the `metrics`
/// feature this is a no-op, like the crate-level metric hooks.
pub fn rebalance_bytes_moved(bytes: u64) {
    #[cfg(feature = "metrics")]
    {
        s3drive_telemetry::metrics::Metrics::new().chunks_rebalance_bytes_moved(bytes);
    }
    #[cfg(not(feature = "metrics"))]
    {
        let _ = bytes;
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[cfg(not(feature = "metrics"))]
    fn args(serve: Option<&str>, allow_remote: bool) -> MetricsArgs {
        MetricsArgs {
            serve: serve.map(|addr| addr.parse().unwrap()),
            allow_remote,
        }
    }

    /// A build without the feature is not an error: the command answers, says
    /// what to rebuild, and exits 0 so a script probing it does not read a
    /// refusal as a breakage.
    #[cfg(not(feature = "metrics"))]
    #[test]
    fn a_build_without_the_feature_says_so_and_succeeds() {
        assert_eq!(run(&args(None, false)).unwrap(), Outcome::DONE);
        assert!(
            NOT_ENABLED.contains("not enabled in this build"),
            "{NOT_ENABLED}"
        );
    }

    /// The counter the payload carries, read back by name.
    #[cfg(feature = "metrics")]
    fn scrapes(text: &str) -> u64 {
        text.lines()
            .find_map(|line| line.strip_prefix("s3drive_cli_scrapes_total "))
            .and_then(|value| value.trim().parse().ok())
            .unwrap_or(0)
    }

    /// With the feature the payload is the exporter's own text, and the one
    /// sample a fresh recorder cannot be without -- the scrape itself -- shows
    /// up in it and grows.
    #[cfg(feature = "metrics")]
    #[test]
    fn the_render_carries_a_counter() {
        let recorder = enabled::recorder().unwrap();
        let first = enabled::scrape(&recorder);
        assert!(
            first.contains("# TYPE s3drive_cli_scrapes_total counter"),
            "missing counter family in:\n{first}"
        );
        let second = enabled::scrape(&recorder);
        assert!(
            scrapes(&second) > scrapes(&first),
            "a scrape must count itself: {} then {}\n{second}",
            scrapes(&first),
            scrapes(&second)
        );
    }

    /// The recorder lives in one process-wide slot: the second caller gets a
    /// handle instead of the exporter's `AlreadyInstalled` failure.
    #[cfg(feature = "metrics")]
    #[test]
    fn a_second_caller_gets_the_recorder_too() {
        let first = enabled::recorder().unwrap();
        let second = enabled::recorder().unwrap();
        assert!(
            enabled::scrape(&second).contains("s3drive_cli_scrapes_total"),
            "the second handle must see the same registry"
        );
        drop(first);
    }

    /// The reason these two checks live in a test rather than in someone's head:
    /// both are build-time facts, so a build that loses one still compiles,
    /// still passes every other test, and only tells on the machine it shipped
    /// to. They read the files relative to the crate, not to the working
    /// directory, so `cargo test` finds them from anywhere.
    fn repo_text(relative: &str) -> String {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(relative);
        std::fs::read_to_string(&path)
            .unwrap_or_else(|error| panic!("{} is unreadable: {error}", path.display()))
    }

    /// `mount` settles the journal and sweeps orphans through
    /// `s3drive-consistency` before the drive letter exists, so every counter
    /// that crate emits has to be compiled into this binary. Attention in the
    /// manifest is the whole mechanism: without it those emitters are identity
    /// functions and the `s3drive_consistency_*` families never appear in a
    /// scrape, while `mount` keeps printing the same recovery line.
    #[test]
    fn the_metrics_feature_counts_every_crate_the_binary_drives() {
        let manifest = repo_text("Cargo.toml");
        let features = manifest
            .split("[features]")
            .nth(1)
            .expect("the manifest has no [features] section");
        let metrics = features
            .split("metrics = [")
            .nth(1)
            .and_then(|rest| rest.split(']').next())
            .expect("the manifest has no metrics feature");
        for counted in [
            "s3drive-cache/metrics",
            "s3drive-chunk/metrics",
            "s3drive-consistency/metrics",
            "s3drive-fs/metrics",
            "s3drive-gc/metrics",
            "s3drive-telemetry/prometheus",
            "s3drive-transaction/metrics",
        ] {
            assert!(
                metrics.contains(counted),
                "the metrics feature does not enable {counted}:\n{metrics}"
            );
        }
    }

    /// End to end through the binary's own feature: a chunk put and read
    /// through the real `ChunkStore` over a fake fleet must show up in the
    /// scrape this build renders. `s3drive-cli/metrics` is what enables the
    /// counting features of `s3drive-chunk`, `s3drive-gc` and
    /// `s3drive-transaction`; if any link drops, these families disappear.
    #[cfg(feature = "metrics")]
    #[test]
    fn a_chunk_put_and_read_reach_the_scrape() {
        use crate::pool::fixtures::{World, chunk_document};

        let recorder = enabled::recorder().unwrap();
        let mut world = World::new(
            "metrics-chunk",
            &chunk_document("single", "4MiB"),
            &[("s3drive/data/a", 4096)],
        );
        let _ = world.read("s3drive/data/a");
        let text = enabled::scrape(&recorder);
        world.close_and_drop();

        let sample = |name: &str| -> u64 {
            text.lines()
                .filter_map(|line| {
                    line.strip_prefix(&format!("{name}{{"))
                        .or_else(|| line.strip_prefix(&format!("{name} ")))
                })
                .filter_map(|rest| rest.rsplit(' ').next())
                .filter_map(|value| value.trim().parse::<u64>().ok())
                .sum()
        };
        assert!(
            sample("s3drive_chunks_writes_total") >= 1,
            "a put did not count a write:\n{text}"
        );
        assert!(
            sample("s3drive_chunks_bytes_written_total") >= 4096,
            "a put did not count its bytes:\n{text}"
        );
        assert!(
            sample("s3drive_chunks_reads_total") >= 1,
            "a read did not count:\n{text}"
        );
        assert!(
            sample("s3drive_chunks_bytes_read_total") >= 4096,
            "a read did not count its bytes:\n{text}"
        );
        assert!(
            text.contains("s3drive_chunks_transactions_total"),
            "the publish did not count a transaction outcome:\n{text}"
        );
        assert!(
            text.contains("s3drive_chunks_block_cache_misses_total")
                || text.contains("s3drive_chunks_block_cache_hits_total"),
            "the block cache lookup was not counted:\n{text}"
        );
    }

    /// The release line and the CLI feature are the two links that put the
    /// chunk counter families into a shipped scrape: the release builds
    /// `s3drive-cli/metrics`, and that feature must keep enabling the counting
    /// feature of every chunk crate the binary links (`chunk`, `gc`,
    /// `transaction`), or their emitters compile to identity functions.
    #[test]
    fn the_chunk_counting_features_hide_behind_the_cli_metrics_feature() {
        for crate_name in ["s3drive-chunk", "s3drive-gc", "s3drive-transaction"] {
            let manifest = repo_text(&format!("../{crate_name}/Cargo.toml"));
            assert!(
                manifest.contains("metrics = [\"dep:s3drive-telemetry\"]"),
                "{crate_name} lost its metrics feature:\n{manifest}"
            );
            let cli = repo_text("Cargo.toml");
            assert!(
                cli.contains(&format!("\"{crate_name}/metrics\"")),
                "s3drive-cli does not enable {crate_name}/metrics:\n{cli}"
            );
        }
    }

    /// The one command that produces the shipped executable. The release is
    /// meant to be the product the docs describe, so it carries both features:
    /// `winfsp-host` is what makes `mount` mount, `metrics` is what makes
    /// `s3drive metrics` and `mount --metrics-listen` answer instead of
    /// "not enabled in this build".
    #[test]
    fn the_release_builds_the_host_and_the_metric_surface() {
        let workflow = repo_text("../../.github/workflows/release.yml");
        let build = workflow
            .lines()
            .find(|line| line.contains("cargo build") && line.contains("-p s3drive-cli"))
            .expect("release.yml never builds s3drive-cli");
        for feature in ["s3drive-cli/winfsp-host", "s3drive-cli/metrics"] {
            assert!(
                build.contains(feature),
                "the release build does not enable {feature}: {build}"
            );
        }
    }
}
