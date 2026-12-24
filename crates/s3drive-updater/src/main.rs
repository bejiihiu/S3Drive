//! `updater` -- the auto-update entry point.
//!
//! Two commands and one exit-code contract, because the service drives this
//! binary from an event: `check` answers 0 when the machine is current and 10
//! when a newer release exists, so the caller can act without parsing output.
//!
//! The parsing, the wording and the exit codes live in
//! [`s3drive_updater::cli`], because `s3drive.exe update` runs the same code.
//! This file is the standalone binary's thin wrapper around it.

use std::process::ExitCode;

use s3drive_updater::cli::{self, EXIT_FAILURE, EXIT_USAGE};

fn main() -> ExitCode {
    let options = match cli::parse(std::env::args().skip(1)) {
        Ok(options) => options,
        Err(message) => {
            eprintln!("error: {message}\n\n{}", cli::USAGE);
            return ExitCode::from(EXIT_USAGE);
        }
    };
    match cli::execute(&options) {
        Ok(code) => ExitCode::from(code),
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::from(EXIT_FAILURE)
        }
    }
}
