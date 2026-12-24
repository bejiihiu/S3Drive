//! `s3drive` -- the binary.
//!
//! Everything worth testing lives in the library. This file does four things:
//! set logging up, find out which program it is by its own file name, recognise
//! the SCM entry point (the service control manager starts this same executable
//! with `service run`), and turn the command's result into a process exit code.

use std::process::ExitCode;

use clap::Parser;
use s3drive_cli::{Cli, Command, EXIT_FAILURE, ServiceCommand};

fn main() -> ExitCode {
    match s3drive_telemetry::init_from_env() {
        Ok(()) | Err(s3drive_telemetry::TelemetryError::AlreadyInitialized) => {}
        Err(error) => eprintln!("logging setup failed: {error}"),
    }

    // a copy named installer.exe or updater.exe says what it wants before the
    // command line does
    let cli = match Cli::try_parse_from(s3drive_cli::dispatch::normalize(std::env::args_os())) {
        Ok(cli) => cli,
        // help, --version and a bad command line print themselves and pick
        // their own exit code (0 and 2), which is the contract scripts expect
        Err(error) => error.exit(),
    };
    if matches!(cli.command, Command::Service(ServiceCommand::Run)) {
        return run_as_service();
    }

    match s3drive_cli::run(cli) {
        Ok(outcome) => ExitCode::from(outcome.code()),
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::from(error.exit_code())
        }
    }
}

/// Enter the SCM dispatcher. Nothing mounts yet -- the WinFsp adapter is not
/// linked into this build -- so the body waits for the stop signal and reports
/// a clean shutdown. The SCM still sees a service that starts, answers
/// Interrogate and stops, which is what `service install/start/stop` exercises.
#[cfg(windows)]
fn run_as_service() -> ExitCode {
    let outcome = s3drive_service::run_service(s3drive_service::SERVICE_NAME, |shutdown| {
        Box::pin(async move {
            shutdown.cancelled().await;
            let result: Result<(), s3drive_service::ServiceError> = Ok(());
            result
        })
    });
    match outcome {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("service failed: {error}");
            ExitCode::from(EXIT_FAILURE)
        }
    }
}

#[cfg(not(windows))]
fn run_as_service() -> ExitCode {
    eprintln!("error: the s3drive service runs on Windows only");
    ExitCode::from(EXIT_FAILURE)
}
