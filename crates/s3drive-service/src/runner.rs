//! Service runtime: SCM dispatcher, status reporting and the shutdown token
//! everything else selects on.
//!
//! The body of the service is handed in as a closure so this crate stays
//! engine-agnostic: the CLI (or a later engine crate) decides what "run"
//! means, and gets one [`tokio_util::sync::CancellationToken`] that fires on
//! Stop / Shutdown / Ctrl-close. No sleeping in a poll loop, no detached
//! threads: the body runs as a task, and the service returns as soon as the
//! token fires, which is what makes `sc stop` finish promptly instead of
//! waiting for a stop timeout.
//!
//! `define_windows_service!` expands to the `extern "system"` entry point and
//! its unavoidable `unsafe` block -- that is the crate's macro, not our code,
//! so the lint is allowed for this module only.
#![allow(unsafe_code)]

use std::ffi::OsString;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use tokio_util::sync::CancellationToken;
use windows_service::service::{
    ServiceControl, ServiceControlAccept, ServiceExitCode, ServiceState, ServiceStatus, ServiceType,
};
use windows_service::service_control_handler::{self, ServiceControlHandlerResult};
use windows_service::{define_windows_service, service_dispatcher};

use crate::error::ServiceError;

/// The async body the service runs. Boxed because the SCM hands us a plain
/// `extern "system" fn` and the concrete future type cannot travel through it.
pub type ServiceFuture = Pin<Box<dyn Future<Output = Result<(), ServiceError>> + Send + 'static>>;

type ServiceBody = Box<dyn FnOnce(CancellationToken) -> ServiceFuture + Send>;

/// The SCM calls into a plain `extern "system" fn`, so the caller's body has
/// to sit in a static slot for exactly one service run.
static BODY: OnceLock<Mutex<Option<ServiceBody>>> = OnceLock::new();

define_windows_service!(ffi_service_main, s3drive_service_main);

/// Run the SCM dispatcher for `service_name`; returns when the service stops.
/// Blocks the calling thread for the whole service lifetime.
pub fn run_service<F>(service_name: &str, body: F) -> Result<(), ServiceError>
where
    F: FnOnce(CancellationToken) -> ServiceFuture + Send + 'static,
{
    let slot = BODY.get_or_init(|| Mutex::new(None));
    {
        let mut guard = slot
            .lock()
            .map_err(|_| ServiceError::Control("service body slot poisoned".to_owned()))?;
        *guard = Some(Box::new(body));
    }
    service_dispatcher::start(service_name, ffi_service_main)
        .map_err(|e| ServiceError::Control(e.to_string()))
}

fn s3drive_service_main(_arguments: Vec<OsString>) {
    if let Err(error) = run_service_main() {
        tracing::error!(%error, "service body failed");
    }
}

fn run_service_main() -> Result<(), ServiceError> {
    let body = BODY
        .get()
        .and_then(|slot| slot.lock().ok())
        .and_then(|mut guard| guard.take())
        .ok_or_else(|| ServiceError::Control("service started without a body".to_owned()))?;

    let shutdown = CancellationToken::new();
    let handler_token = shutdown.clone();
    let event_handler = move |control| -> ServiceControlHandlerResult {
        match control {
            ServiceControl::Interrogate => ServiceControlHandlerResult::NoError,
            ServiceControl::Stop => {
                handler_token.cancel();
                ServiceControlHandlerResult::NoError
            }
            ServiceControl::Shutdown | ServiceControl::Preshutdown => {
                handler_token.cancel();
                ServiceControlHandlerResult::NoError
            }
            _ => ServiceControlHandlerResult::NotImplemented,
        }
    };

    let status = service_control_handler::register(SERVICE_NAME, event_handler)
        .map_err(|e| ServiceError::Control(e.to_string()))?;

    report(
        &status,
        ServiceState::StartPending,
        ServiceControlAccept::empty(),
    )?;
    report(
        &status,
        ServiceState::Running,
        ServiceControlAccept::STOP | ServiceControlAccept::SHUTDOWN,
    )?;

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| ServiceError::Control(format!("could not build the tokio runtime: {e}")))?;

    let body_token = shutdown.clone();
    let outcome = runtime.block_on(async move {
        let mut task = tokio::spawn(async move { body(body_token).await });
        tokio::select! {
            joined = &mut task => join_outcome(joined),
            () = shutdown.cancelled() => settle_body(&mut task, SHUTDOWN_GRACE).await,
        }
    });

    let exit_code = match &outcome {
        Ok(()) => ServiceExitCode::Win32(0),
        Err(error) => {
            tracing::error!(%error, "service stopped with an error");
            ServiceExitCode::ServiceSpecific(1)
        }
    };
    report_with_exit(&status, ServiceState::Stopped, exit_code)?;
    outcome
}

/// How long the body gets to unwind after a stop was requested. The SCM is
/// told Stopped once the body returned or this ran out.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(10);

/// Wait for the body after a stop. It watches the same token and should return
/// on its own; waiting for it means the SCM sees Stopped only after the last
/// store call is done, and the grace keeps a body that ignores the token from
/// parking the stop forever.
async fn settle_body(
    task: &mut tokio::task::JoinHandle<Result<(), ServiceError>>,
    grace: Duration,
) -> Result<(), ServiceError> {
    match tokio::time::timeout(grace, task).await {
        Ok(joined) => join_outcome(joined),
        Err(_) => Err(ServiceError::Control(format!(
            "the service body did not stop within {grace:?}"
        ))),
    }
}

/// The body's own answer, or the reason it never gave one.
fn join_outcome(
    joined: std::result::Result<Result<(), ServiceError>, tokio::task::JoinError>,
) -> Result<(), ServiceError> {
    match joined {
        Ok(result) => result,
        Err(join) => Err(ServiceError::Control(format!(
            "service body panicked: {join}"
        ))),
    }
}

fn report(
    status: &windows_service::service_control_handler::ServiceStatusHandle,
    state: ServiceState,
    accepted: ServiceControlAccept,
) -> Result<(), ServiceError> {
    report_with_exit_accept(status, state, accepted, ServiceExitCode::Win32(0))
}

fn report_with_exit(
    status: &windows_service::service_control_handler::ServiceStatusHandle,
    state: ServiceState,
    exit_code: ServiceExitCode,
) -> Result<(), ServiceError> {
    report_with_exit_accept(status, state, ServiceControlAccept::empty(), exit_code)
}

fn report_with_exit_accept(
    status: &windows_service::service_control_handler::ServiceStatusHandle,
    state: ServiceState,
    accepted: ServiceControlAccept,
    exit_code: ServiceExitCode,
) -> Result<(), ServiceError> {
    status
        .set_service_status(ServiceStatus {
            service_type: ServiceType::OWN_PROCESS,
            current_state: state,
            controls_accepted: accepted,
            exit_code,
            checkpoint: 0,
            wait_hint: Duration::from_secs(10),
            process_id: None,
        })
        .map_err(|e| ServiceError::Control(e.to_string()))
}

/// Name registered with the SCM. Kept here so the dispatcher and the manager
/// cannot drift apart.
pub const SERVICE_NAME: &str = "S3Drive";

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[tokio::test]
    async fn a_body_that_stops_on_its_own_is_waited_for() {
        let mut task = tokio::spawn(async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            Ok(())
        });
        settle_body(&mut task, Duration::from_secs(5))
            .await
            .expect("a body that returns is a clean stop");
    }

    #[tokio::test]
    async fn a_body_that_ignores_the_token_hits_the_grace() {
        let mut task = tokio::spawn(async {
            tokio::time::sleep(Duration::from_secs(30)).await;
            Ok(())
        });
        let error = settle_body(&mut task, Duration::from_millis(10))
            .await
            .expect_err("the grace has to end the wait");
        assert!(error.to_string().contains("did not stop"), "{error}");
    }

    #[tokio::test]
    async fn a_failing_body_reports_its_own_error() {
        let mut task =
            tokio::spawn(async { Err(ServiceError::Control("mount went away".to_owned())) });
        let error = settle_body(&mut task, Duration::from_secs(5))
            .await
            .expect_err("a body error is not a clean stop");
        assert!(error.to_string().contains("mount went away"), "{error}");
    }

    #[tokio::test]
    async fn a_panicking_body_is_reported_not_swallowed() {
        let mut task: tokio::task::JoinHandle<Result<(), ServiceError>> =
            tokio::spawn(async { panic!("boom") });
        let error = settle_body(&mut task, Duration::from_secs(5))
            .await
            .expect_err("a panic in the body is a failed service");
        assert!(error.to_string().contains("panicked"), "{error}");
    }
}
