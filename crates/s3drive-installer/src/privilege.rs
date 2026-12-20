//! Am I elevated?
//!
//! Service mode writes to the SCM, which a standard user cannot do. The check
//! is a probe, not a guarantee -- the SCM still refuses at `sc create` -- but
//! it is the difference between "run this as administrator" and a bare exit
//! code 5 from `sc.exe`.

/// `true` when this process holds an elevated token. Always `false` off
/// Windows, where there is no SCM to write to anyway.
#[cfg(windows)]
pub fn is_admin() -> bool {
    #![allow(unsafe_code)]

    // SAFETY: IsUserAnAdmin takes no arguments and returns a BOOL.
    unsafe { windows::Win32::UI::Shell::IsUserAnAdmin().as_bool() }
}

#[cfg(not(windows))]
pub fn is_admin() -> bool {
    false
}

#[cfg(all(test, windows))]
mod tests {
    use super::*;

    #[test]
    fn the_probe_answers_without_panicking() {
        // either answer is fine; the point is that it is a real probe
        let _ = is_admin();
    }
}
