//! Interactive-session guard.
//!
//! WinFsp mounts live in a user's session: drive letters are per-session
//! namespace, and session 0 (where the SCM starts services) has none. So a
//! mount request coming from the service has to fail loudly instead of
//! pretending to have mounted something. [`RunMode::Service`] is the
//! authoritative answer -- the dispatcher definitely runs in session 0 --
//! and [`RunMode::detect`] is the best-effort version for a bare CLI process.

use crate::error::ServiceError;

/// Where this process believes it runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunMode {
    /// Started by the service control manager, i.e. session 0.
    Service,
    /// Started from a console/desktop session.
    Interactive,
}

impl RunMode {
    pub fn is_interactive(self) -> bool {
        matches!(self, Self::Interactive)
    }

    /// `SESSIONNAME` is `Services` for processes the SCM hosts; anything else
    /// (including a missing variable) counts as interactive. This is a hint
    /// for the CLI only -- inside the service the mode is passed in directly.
    pub fn detect() -> Self {
        Self::from_session_name(std::env::var("SESSIONNAME").ok().as_deref())
    }

    pub fn from_session_name(name: Option<&str>) -> Self {
        match name {
            Some(value) if value.trim().eq_ignore_ascii_case("Services") => Self::Service,
            _ => Self::Interactive,
        }
    }
}

/// Refuse the operation unless an interactive session is available.
pub fn require_interactive(mode: RunMode) -> Result<(), ServiceError> {
    if mode.is_interactive() {
        Ok(())
    } else {
        Err(ServiceError::InteractiveSessionRequired)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    #[test]
    fn session_name_decides_the_mode() {
        assert_eq!(
            RunMode::from_session_name(Some("Services")),
            RunMode::Service
        );
        assert_eq!(
            RunMode::from_session_name(Some("services")),
            RunMode::Service
        );
        assert_eq!(
            RunMode::from_session_name(Some("Console")),
            RunMode::Interactive
        );
        assert_eq!(RunMode::from_session_name(None), RunMode::Interactive);
    }

    #[test]
    fn service_mode_refuses_to_mount() {
        let err = require_interactive(RunMode::Service).unwrap_err();
        assert!(matches!(err, ServiceError::InteractiveSessionRequired));
        assert!(require_interactive(RunMode::Interactive).is_ok());
    }
}
