//! The Windows half of the supervisor: real processes, one job object, one
//! wait call.
//!
//! Everything here is deliberately thin. The policy — who gets spawned, when a
//! start counts as failed, what the run's exit code is — lives in the parent
//! module and is tested with fakes; this file only knows how to ask Windows for
//! the things that policy needs.

#![allow(unsafe_code)]

use std::path::{Path, PathBuf};

use super::{Child, Spawner, Target, mount_args};
use crate::error::CliError;
use crate::recovery::Recovery;

/// The Windows supervisor: `std::process::Child` values in one job object.
pub struct SystemSpawner {
    exe: PathBuf,
    config: PathBuf,
    recovery: Recovery,
    job: Job,
}

impl SystemSpawner {
    /// Bind the spawner to this executable and one document.
    ///
    /// # Errors
    ///
    /// the document path cannot be made absolute, this executable cannot be
    /// found, or the job object could not be created or configured.
    pub fn new(config: &Path, recovery: Recovery) -> Result<Self, CliError> {
        Ok(Self {
            exe: std::env::current_exe()?,
            config: std::path::absolute(config)?,
            recovery,
            job: Job::create()?,
        })
    }
}

impl Spawner for SystemSpawner {
    fn spawn(&self, target: &Target) -> Result<Box<dyn Child>, CliError> {
        let mut command = std::process::Command::new(&self.exe);
        command.args(mount_args(&self.config, target, self.recovery));
        // stdout and stderr are inherited on purpose: prefixing a volume's
        // output with the name it already prints costs a pipe and a thread per
        // mount, and buys a reader nothing
        let child = command.spawn().map_err(|error| {
            CliError::message(format!("could not start `{}`: {error}", self.exe.display()))
        })?;
        if let Err(error) = self.job.assign(&child) {
            // a child the job does not hold would outlive its supervisor
            let mut child = child;
            let _ = child.kill();
            let _ = child.wait();
            return Err(error);
        }
        Ok(Box::new(SystemChild {
            name: target.name.clone(),
            child,
        }))
    }

    fn wait_all(&self, handles: &[usize]) -> Result<(), CliError> {
        wait_for_all(handles)
    }
}

/// One `s3drive mount <name>` process.
struct SystemChild {
    name: String,
    child: std::process::Child,
}

impl Child for SystemChild {
    fn name(&self) -> &str {
        &self.name
    }

    fn pid(&self) -> u32 {
        self.child.id()
    }

    fn poll(&mut self) -> Result<Option<i32>, CliError> {
        let status = self.child.try_wait()?;
        Ok(status.map(|status| status.code().unwrap_or(crate::EXIT_FAILURE.into())))
    }

    fn exit_code(&mut self) -> Result<i32, CliError> {
        let status = self.child.wait()?;
        Ok(status.code().unwrap_or(crate::EXIT_FAILURE.into()))
    }

    fn wait_handle(&self) -> usize {
        use std::os::windows::io::AsRawHandle as _;

        self.child.as_raw_handle() as usize
    }
}

/// The job object every child is assigned to.
struct Job(windows::Win32::Foundation::HANDLE);

impl Job {
    fn create() -> Result<Self, CliError> {
        use windows::Win32::System::JobObjects::{
            CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
            JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
            SetInformationJobObject,
        };
        use windows::core::PCWSTR;

        let job = unsafe { CreateJobObjectW(None, PCWSTR::null()) }.map_err(|error| {
            CliError::message(format!(
                "could not create the job object the mounts would live in: {error}"
            ))
        })?;
        let job = Self(job);
        let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
        limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        unsafe {
            SetInformationJobObject(
                job.0,
                JobObjectExtendedLimitInformation,
                &limits as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION as *const core::ffi::c_void,
                u32::try_from(std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>())
                    .unwrap_or(u32::MAX),
            )
        }
        .map_err(|error| {
            CliError::message(format!(
                "could not make the job object kill its mounts when this process ends: {error}"
            ))
        })?;
        Ok(job)
    }

    fn assign(&self, child: &std::process::Child) -> Result<(), CliError> {
        use std::os::windows::io::AsRawHandle as _;
        use windows::Win32::Foundation::HANDLE;
        use windows::Win32::System::JobObjects::AssignProcessToJobObject;

        let process = HANDLE(child.as_raw_handle() as _);
        unsafe { AssignProcessToJobObject(self.0, process) }.map_err(|error| {
            CliError::message(format!(
                "could not put mount pid {} into the job object: {error}",
                child.id()
            ))
        })
    }
}

impl Drop for Job {
    fn drop(&mut self) {
        use windows::Win32::Foundation::CloseHandle;

        if !self.0.is_invalid() {
            unsafe {
                let _ = CloseHandle(self.0);
            }
        }
    }
}

/// One blocking wait for every child.
fn wait_for_all(handles: &[usize]) -> Result<(), CliError> {
    use windows::Win32::Foundation::{HANDLE, WAIT_OBJECT_0};
    use windows::Win32::System::Threading::{INFINITE, WaitForMultipleObjects};

    if handles.is_empty() {
        return Ok(());
    }
    let handles: Vec<HANDLE> = handles.iter().map(|handle| HANDLE(*handle as _)).collect();
    let event = unsafe { WaitForMultipleObjects(&handles, true, INFINITE) };
    if event == WAIT_OBJECT_0 {
        Ok(())
    } else {
        Err(CliError::message(format!(
            "waiting for {} mount processes failed: {}",
            handles.len(),
            windows::core::Error::from_thread()
        )))
    }
}
