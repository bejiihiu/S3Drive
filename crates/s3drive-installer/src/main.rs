//! `installer` -- the S3Drive setup program.
//!
//! The command line and every decision live in the library
//! ([`s3drive_installer::cli`]), because `s3drive.exe setup` runs the same code.
//! This file is a parse and an exit code.

use std::process::ExitCode;

use clap::Parser;
use s3drive_installer::cli::{InstallerCli, run};

fn main() -> ExitCode {
    let cli = InstallerCli::parse();
    match run(&cli.setup) {
        Ok(0) => ExitCode::SUCCESS,
        Ok(_) => ExitCode::from(2),
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::from(1)
        }
    }
}
