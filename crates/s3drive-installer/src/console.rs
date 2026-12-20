//! The console the wizard talks to, and the theme it draws with.
//!
//! Two halves. [`Terminal`] is the seam: a screen to draw, a line to read, a key
//! to wait for. [`CmdTerminal`] is the real cmd window -- ANSI escapes for the
//! screen, the console's own line editing for text, and `ReadConsoleInputW` for
//! the menus so the arrow keys work. The tests use a scripted terminal instead,
//! which is the whole reason the trait exists.
//!
//! No TUI crate: the drawing is a handful of escape sequences, and a dependency
//! that owns the alternate screen buffer would fight the console it runs in.

use std::io::{IsTerminal, Write};

use crate::error::InstallerError;

/// A keypress the menus understand. Everything else is [`Key::Other`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Key {
    Up,
    Down,
    Enter,
    Escape,
    Digit(u8),
    Interrupt,
    Other,
}

/// Where the wizard draws and where its answers come from.
pub trait Terminal {
    /// `false` when stdin or stdout is redirected: no screens, no keys, plain
    /// prompts only.
    fn interactive(&self) -> bool;

    /// Replace the screen with `text`.
    fn draw(&mut self, text: &str) -> Result<(), InstallerError>;

    /// One line of input. `None` is end of input, which the wizard treats as
    /// "cancel" rather than looping forever.
    fn read_line(&mut self) -> Result<Option<String>, InstallerError>;

    /// One line of input that is not echoed back (the S3 secret).
    fn read_secret_line(&mut self) -> Result<Option<String>, InstallerError> {
        self.read_line()
    }

    /// Wait for a menu keypress.
    fn read_key(&mut self) -> Result<Key, InstallerError>;
}

/// ANSI styling, off when the terminal is not a console (or `NO_COLOR` is set,
/// or the caller asked for plain output).
#[derive(Debug, Clone, Copy)]
pub struct Theme {
    ansi: bool,
}

impl Theme {
    pub fn ansi() -> Self {
        Self { ansi: true }
    }

    pub fn plain() -> Self {
        Self { ansi: false }
    }

    /// Colors when they help: a real console and no `NO_COLOR` in the way.
    pub fn from_env(interactive: bool) -> Self {
        let no_color = std::env::var_os("NO_COLOR").is_some_and(|value| !value.is_empty());
        if interactive && !no_color {
            Self::ansi()
        } else {
            Self::plain()
        }
    }

    fn wrap(self, code: &str, text: &str) -> String {
        if self.ansi {
            format!("\u{1b}[{code}m{text}\u{1b}[0m")
        } else {
            text.to_owned()
        }
    }

    pub fn title(self, text: &str) -> String {
        self.wrap("1;36", text)
    }

    pub fn strong(self, text: &str) -> String {
        self.wrap("1", text)
    }

    pub fn dim(self, text: &str) -> String {
        self.wrap("2", text)
    }

    pub fn ok(self, text: &str) -> String {
        self.wrap("32", text)
    }

    pub fn warn(self, text: &str) -> String {
        self.wrap("33", text)
    }

    pub fn error(self, text: &str) -> String {
        self.wrap("31", text)
    }

    pub fn selected(self, text: &str) -> String {
        self.wrap("7", text)
    }
}

/// Clear the screen and put the cursor in the top-left corner.
pub const CLEAR: &str = "\u{1b}[2J\u{1b}[H";

/// The real cmd window.
pub struct CmdTerminal {
    interactive: bool,
}

impl CmdTerminal {
    pub fn new() -> Self {
        Self {
            interactive: std::io::stdin().is_terminal() && std::io::stdout().is_terminal(),
        }
    }
}

impl Default for CmdTerminal {
    fn default() -> Self {
        Self::new()
    }
}

impl Terminal for CmdTerminal {
    fn interactive(&self) -> bool {
        self.interactive
    }

    fn draw(&mut self, text: &str) -> Result<(), InstallerError> {
        let mut stdout = std::io::stdout();
        let prefix = if self.interactive { CLEAR } else { "" };
        write!(stdout, "{prefix}{text}")
            .map_err(|e| InstallerError::io("could not write to the console", "<stdout>", e))?;
        stdout
            .flush()
            .map_err(|e| InstallerError::io("could not flush the console", "<stdout>", e))
    }

    fn read_line(&mut self) -> Result<Option<String>, InstallerError> {
        let mut line = String::new();
        let read = std::io::stdin()
            .read_line(&mut line)
            .map_err(|e| InstallerError::io("could not read from the console", "<stdin>", e))?;
        if read == 0 {
            return Ok(None);
        }
        Ok(Some(line.trim_end_matches(['\r', '\n']).to_owned()))
    }

    fn read_secret_line(&mut self) -> Result<Option<String>, InstallerError> {
        if !self.interactive {
            return self.read_line();
        }
        // Echo off for one read, then back on: the same console the rest of the
        // wizard uses, so no second input path and no raw-mode line editor.
        let guard = match EchoGuard::quiet() {
            Ok(guard) => guard,
            Err(_) => return self.read_line(),
        };
        let line = self.read_line();
        drop(guard);
        // the console never echoed the newline, so print one ourselves
        let _ = writeln!(std::io::stdout());
        line
    }

    fn read_key(&mut self) -> Result<Key, InstallerError> {
        if self.interactive {
            read_key_blocking()
        } else {
            // redirected stdin: a typed "\u{1b}[A" cannot happen, but a piped
            // arrow-key sequence can, and a bare line means Enter.
            match self.read_line()? {
                None => Ok(Key::Interrupt),
                Some(line) => Ok(match line.as_str() {
                    "\u{1b}[A" | "k" => Key::Up,
                    "\u{1b}[B" | "j" => Key::Down,
                    "" | "\r" => Key::Enter,
                    "\u{1b}" => Key::Escape,
                    single if single.len() == 1 => {
                        let byte = single.as_bytes()[0];
                        if byte.is_ascii_digit() {
                            Key::Digit(byte - b'0')
                        } else {
                            Key::Other
                        }
                    }
                    _ => Key::Other,
                }),
            }
        }
    }
}

/// Console input mode with echo switched off, restored on drop -- including on
/// the error path, so a failure never leaves the window not echoing.
#[cfg(windows)]
struct EchoGuard {
    handle: windows::Win32::Foundation::HANDLE,
    original: windows::Win32::System::Console::CONSOLE_MODE,
}

#[cfg(windows)]
impl EchoGuard {
    fn quiet() -> Result<Self, InstallerError> {
        #![allow(unsafe_code)]
        use windows::Win32::System::Console::{
            CONSOLE_MODE, ENABLE_ECHO_INPUT, GetConsoleMode, GetStdHandle, STD_INPUT_HANDLE,
            SetConsoleMode,
        };

        let handle = unsafe { GetStdHandle(STD_INPUT_HANDLE) }
            .map_err(|e| console_error("GetStdHandle", e))?;
        let mut original = CONSOLE_MODE(0);
        unsafe { GetConsoleMode(handle, &mut original) }
            .map_err(|e| console_error("GetConsoleMode", e))?;
        let quiet = CONSOLE_MODE(original.0 & !ENABLE_ECHO_INPUT.0);
        unsafe { SetConsoleMode(handle, quiet) }.map_err(|e| console_error("SetConsoleMode", e))?;
        Ok(Self { handle, original })
    }
}

#[cfg(windows)]
impl Drop for EchoGuard {
    fn drop(&mut self) {
        #![allow(unsafe_code)]
        // SAFETY: restoring the mode we read a moment ago; nothing else is
        // touched and a failure here has no better answer than ignoring it.
        unsafe {
            let _ = windows::Win32::System::Console::SetConsoleMode(self.handle, self.original);
        }
    }
}

/// Block until one menu key arrives. Line input, echo and Ctrl+C processing are
/// switched off for the duration, so the arrow keys arrive as key events
/// instead of editing a line nobody can see.
#[cfg(windows)]
fn read_key_blocking() -> Result<Key, InstallerError> {
    #![allow(unsafe_code)]
    use windows::Win32::System::Console::{
        CONSOLE_MODE, ENABLE_ECHO_INPUT, ENABLE_LINE_INPUT, ENABLE_PROCESSED_INPUT, GetConsoleMode,
        GetStdHandle, INPUT_RECORD, KEY_EVENT, ReadConsoleInputW, STD_INPUT_HANDLE, SetConsoleMode,
    };
    use windows::Win32::UI::Input::KeyboardAndMouse::{VK_DOWN, VK_ESCAPE, VK_RETURN, VK_UP};

    struct ModeGuard {
        handle: windows::Win32::Foundation::HANDLE,
        original: CONSOLE_MODE,
    }

    impl Drop for ModeGuard {
        fn drop(&mut self) {
            // SAFETY: restoring the mode this guard replaced.
            unsafe {
                let _ = SetConsoleMode(self.handle, self.original);
            }
        }
    }

    let handle =
        unsafe { GetStdHandle(STD_INPUT_HANDLE) }.map_err(|e| console_error("GetStdHandle", e))?;
    let mut original = CONSOLE_MODE(0);
    unsafe { GetConsoleMode(handle, &mut original) }
        .map_err(|e| console_error("GetConsoleMode", e))?;
    let raw = CONSOLE_MODE(
        original.0 & !(ENABLE_LINE_INPUT.0 | ENABLE_ECHO_INPUT.0 | ENABLE_PROCESSED_INPUT.0),
    );
    unsafe { SetConsoleMode(handle, raw) }.map_err(|e| console_error("SetConsoleMode", e))?;
    let _guard = ModeGuard { handle, original };

    let mut records = [INPUT_RECORD::default(); 1];
    loop {
        let mut read = 0u32;
        unsafe { ReadConsoleInputW(handle, &mut records, &mut read) }
            .map_err(|e| console_error("ReadConsoleInputW", e))?;
        if read == 0 {
            continue;
        }
        let record = &records[0];
        if record.EventType != KEY_EVENT as u16 {
            continue;
        }
        // SAFETY: the event type says the union holds a key event.
        let key = unsafe { record.Event.KeyEvent };
        if !key.bKeyDown.as_bool() {
            continue;
        }
        match key.wVirtualKeyCode {
            code if code == VK_UP.0 => return Ok(Key::Up),
            code if code == VK_DOWN.0 => return Ok(Key::Down),
            code if code == VK_RETURN.0 => return Ok(Key::Enter),
            code if code == VK_ESCAPE.0 => return Ok(Key::Escape),
            _ => {}
        }
        // SAFETY: same union, same event.
        let ch = unsafe { key.uChar.UnicodeChar };
        match ch {
            3 => return Ok(Key::Interrupt),
            0x31..=0x39 => return Ok(Key::Digit((ch - 0x30) as u8)),
            _ => {}
        }
    }
}

#[cfg(not(windows))]
fn read_key_blocking() -> Result<Key, InstallerError> {
    Err(InstallerError::Credentials {
        message: "keyboard menus are only implemented for the Windows console".to_owned(),
    })
}

#[cfg(windows)]
fn console_error(what: &str, source: windows::core::Error) -> InstallerError {
    InstallerError::Io {
        action: format!("console call {what} failed"),
        path: "<console>".into(),
        source: std::io::Error::other(source.to_string()),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

    use super::*;

    #[test]
    fn the_plain_theme_adds_no_escape_codes() {
        let theme = Theme::plain();
        assert_eq!(theme.title("Setup"), "Setup");
        assert_eq!(theme.error("boom"), "boom");
        assert_eq!(theme.selected("item"), "item");
    }

    #[test]
    fn the_ansi_theme_wraps_and_resets() {
        let theme = Theme::ansi();
        assert_eq!(theme.title("Setup"), "\u{1b}[1;36mSetup\u{1b}[0m");
        assert!(theme.selected("item").ends_with("\u{1b}[0m"));
    }

    #[test]
    fn no_color_in_the_environment_turns_color_off() {
        // one process-global variable, one test touching it
        unsafe { std::env::set_var("NO_COLOR", "1") };
        let from_env = Theme::from_env(true);
        unsafe { std::env::remove_var("NO_COLOR") };
        assert_eq!(from_env.title("x"), "x");
        assert_ne!(Theme::from_env(true).title("x"), "x");
        assert_eq!(Theme::from_env(false).title("x"), "x");
    }
}
