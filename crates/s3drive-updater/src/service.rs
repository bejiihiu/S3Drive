//! Starting and stopping the SCM service, and waiting for the state to settle.
//!
//! `ReplaceFileW` fails while the target is open, so "stopped" cannot be
//! assumed — it has to be waited for. The wait loop is a plain function over a
//! probe closure: the real probe asks the SCM, the tests answer from a script,
//! and both go through the same timeout.

use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::error::UpdateError;

/// How often the SCM is asked while waiting for a transition.
pub const POLL: Duration = Duration::from_millis(250);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServiceState {
    Stopped,
    Running,
    /// A state this build does not name; the raw label is kept so it can be
    /// printed instead of guessed at.
    Other(String),
}

impl ServiceState {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Stopped => "stopped",
            Self::Running => "running",
            Self::Other(_) => "another state",
        }
    }
}

impl fmt::Display for ServiceState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stopped | Self::Running => f.write_str(self.label()),
            Self::Other(raw) => f.write_str(raw),
        }
    }
}

pub trait ServiceControl: Send + Sync {
    /// The state the SCM reports right now.
    fn state(&self) -> Result<ServiceState, UpdateError>;

    /// Ask the service to stop and wait until it reports stopped.
    fn stop(&self) -> Result<(), UpdateError>;

    /// Ask the service to start and wait until it reports running.
    fn start(&self) -> Result<(), UpdateError>;

    /// Fail early when this process cannot drive the service, before anything
    /// is downloaded. This is the elevation guard.
    fn require_elevation(&self) -> Result<(), UpdateError>;
}

impl<T: ServiceControl + ?Sized> ServiceControl for Arc<T> {
    fn state(&self) -> Result<ServiceState, UpdateError> {
        (**self).state()
    }

    fn stop(&self) -> Result<(), UpdateError> {
        (**self).stop()
    }

    fn start(&self) -> Result<(), UpdateError> {
        (**self).start()
    }

    fn require_elevation(&self) -> Result<(), UpdateError> {
        (**self).require_elevation()
    }
}

/// Poll `probe` until it reports `wanted`, or give up.
pub fn wait_for_state(
    name: &str,
    mut probe: impl FnMut() -> Result<ServiceState, UpdateError>,
    wanted: ServiceState,
    timeout: Duration,
    poll: Duration,
) -> Result<(), UpdateError> {
    let deadline = Instant::now() + timeout;
    loop {
        let current = probe()?;
        if current == wanted {
            return Ok(());
        }
        let now = Instant::now();
        if now >= deadline {
            return Err(UpdateError::ServiceTimeout {
                name: name.to_owned(),
                wanted: wanted.label(),
                timeout_secs: timeout.as_secs(),
                last: current.to_string(),
            });
        }
        std::thread::sleep(poll.min(deadline.saturating_duration_since(now)));
    }
}

#[cfg(windows)]
mod win32 {
    use std::sync::Arc;
    use std::time::Duration;

    use windows_service::service::{Service, ServiceAccess, ServiceState as Win32State};
    use windows_service::service_manager::{ServiceManager, ServiceManagerAccess};

    use super::{POLL, ServiceControl, ServiceState, wait_for_state};
    use crate::error::UpdateError;

    /// The real control surface, over `windows-service`.
    pub struct WindowsServiceControl {
        name: String,
        timeout: Duration,
        poll: Duration,
    }

    impl WindowsServiceControl {
        pub fn new(name: impl Into<String>, timeout: Duration) -> Self {
            Self {
                name: name.into(),
                timeout,
                poll: POLL,
            }
        }

        #[cfg(test)]
        fn with_poll(mut self, poll: Duration) -> Self {
            self.poll = poll;
            self
        }

        pub fn name(&self) -> &str {
            &self.name
        }

        fn open(&self, access: ServiceAccess) -> Result<Service, UpdateError> {
            let manager =
                ServiceManager::local_computer(None::<&str>, ServiceManagerAccess::CONNECT)
                    .map_err(|error| UpdateError::Service {
                        message: format!("opening the service manager: {error}"),
                    })?;
            manager
                .open_service(self.name.as_str(), access)
                .map_err(|error| self.map_access("open", error))
        }

        fn map_access(&self, verb: &str, error: windows_service::Error) -> UpdateError {
            if is_access_denied(&error) {
                UpdateError::NotElevated {
                    detail: format!(
                        "the SCM refused to {verb} the {} service with access denied",
                        self.name
                    ),
                }
            } else {
                UpdateError::Service {
                    message: format!("{verb} the {} service: {error}", self.name),
                }
            }
        }
    }

    fn is_access_denied(error: &windows_service::Error) -> bool {
        matches!(error, windows_service::Error::Winapi(io) if io.raw_os_error() == Some(5))
    }

    fn describe(state: Win32State) -> ServiceState {
        match state {
            Win32State::Stopped => ServiceState::Stopped,
            Win32State::Running => ServiceState::Running,
            other => ServiceState::Other(format!("{other:?}")),
        }
    }

    impl ServiceControl for WindowsServiceControl {
        fn state(&self) -> Result<ServiceState, UpdateError> {
            let service = self.open(ServiceAccess::QUERY_STATUS)?;
            let status = service
                .query_status()
                .map_err(|error| UpdateError::Service {
                    message: format!("querying the {} service: {error}", self.name),
                })?;
            Ok(describe(status.current_state))
        }

        fn stop(&self) -> Result<(), UpdateError> {
            if self.state()? == ServiceState::Stopped {
                return Ok(());
            }
            let service = self.open(ServiceAccess::STOP | ServiceAccess::QUERY_STATUS)?;
            service
                .stop()
                .map_err(|error| self.map_access("stop", error))?;
            wait_for_state(
                &self.name,
                || self.state(),
                ServiceState::Stopped,
                self.timeout,
                self.poll,
            )
        }

        fn start(&self) -> Result<(), UpdateError> {
            if self.state()? == ServiceState::Running {
                return Ok(());
            }
            let service = self.open(ServiceAccess::START | ServiceAccess::QUERY_STATUS)?;
            service
                .start::<&str>(&[])
                .map_err(|error| self.map_access("start", error))?;
            wait_for_state(
                &self.name,
                || self.state(),
                ServiceState::Running,
                self.timeout,
                self.poll,
            )
        }

        fn require_elevation(&self) -> Result<(), UpdateError> {
            // start/stop rights on a service are granted to administrators
            // only; the SCM answers access denied otherwise. Opening is real,
            // not a token probe, so there is no way to fake the answer.
            self.open(ServiceAccess::START | ServiceAccess::STOP | ServiceAccess::QUERY_STATUS)?;
            Ok(())
        }
    }

    /// Wired for callers that want the name without importing the type twice.
    pub fn service_control(name: impl Into<String>, timeout: Duration) -> Arc<dyn ServiceControl> {
        Arc::new(WindowsServiceControl::new(name, timeout))
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn the_wrapper_answers_with_the_name_it_was_given() {
            let control = WindowsServiceControl::new("S3Drive", Duration::from_secs(1))
                .with_poll(Duration::ZERO);
            assert_eq!(control.name(), "S3Drive");
        }
    }
}

#[cfg(windows)]
pub use win32::{WindowsServiceControl, service_control};

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    #[test]
    fn waiting_reaches_the_state_in_a_few_polls() {
        let mut script = vec![
            ServiceState::Other("stop pending".to_owned()),
            ServiceState::Stopped,
        ]
        .into_iter();
        let result = wait_for_state(
            "S3Drive",
            || Ok(script.next().unwrap_or(ServiceState::Stopped)),
            ServiceState::Stopped,
            Duration::from_secs(5),
            Duration::ZERO,
        );
        assert!(result.is_ok());
    }

    #[test]
    fn waiting_times_out_and_reports_the_last_state() {
        let error = wait_for_state(
            "S3Drive",
            || Ok(ServiceState::Running),
            ServiceState::Stopped,
            Duration::ZERO,
            Duration::ZERO,
        )
        .unwrap_err();
        match error {
            UpdateError::ServiceTimeout {
                name, wanted, last, ..
            } => {
                assert_eq!(name, "S3Drive");
                assert_eq!(wanted, "stopped");
                assert_eq!(last, "running");
            }
            other => panic!("expected a timeout, got {other:?}"),
        }
    }

    #[test]
    fn a_probe_error_stops_waiting_immediately() {
        let error = wait_for_state(
            "S3Drive",
            || {
                Err(UpdateError::Service {
                    message: "gone".to_owned(),
                })
            },
            ServiceState::Stopped,
            Duration::from_secs(5),
            Duration::ZERO,
        )
        .unwrap_err();
        assert!(matches!(error, UpdateError::Service { .. }));
    }

    #[test]
    fn the_states_read_like_english() {
        assert_eq!(ServiceState::Stopped.to_string(), "stopped");
        assert_eq!(ServiceState::Running.label(), "running");
        assert_eq!(
            ServiceState::Other("paused".to_owned()).to_string(),
            "paused"
        );
    }
}
