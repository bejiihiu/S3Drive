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
}
