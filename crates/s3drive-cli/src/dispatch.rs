//! One exe, several names.
//!
//! The release publishes a single `s3drive.exe`. A copy named `installer.exe`
//! or `updater.exe` keeps working: the program looks at the name it was started
//! under and behaves like that binary used to, so shortcuts, scheduled tasks
//! and scripts written before the merge keep running.
//!
//! Nothing here reads the environment: the entry point hands in
//! `std::env::args_os()`, the tests hand in a vector.

use std::ffi::{OsStr, OsString};
use std::path::Path;

/// The program an executable name stands for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Prog {
    /// `s3drive`, and any other name.
    S3drive,
    /// `installer.exe`: the setup wizard.
    Setup,
    /// `updater.exe`: the update check and apply.
    Update,
}

/// File stems (the name without `.exe`), lower-case.
const SETUP_STEMS: [&str; 1] = ["installer"];
const UPDATE_STEMS: [&str; 1] = ["updater"];

/// Which program is running, judged by its own file name.
pub fn prog_of(exe: &Path) -> Prog {
    let Some(stem) = exe.file_stem().and_then(OsStr::to_str) else {
        return Prog::S3drive;
    };
    let stem = stem.to_ascii_lowercase();
    if SETUP_STEMS.contains(&stem.as_str()) {
        Prog::Setup
    } else if UPDATE_STEMS.contains(&stem.as_str()) {
        Prog::Update
    } else {
        Prog::S3drive
    }
}

/// The verb that makes the command line say what the name already said.
///
/// A build with that surface compiled out answers `None`, so the binary never
/// asks clap for a subcommand it does not have.
pub fn verb(prog: Prog) -> Option<&'static str> {
    match prog {
        Prog::S3drive => None,
        Prog::Setup => cfg!(feature = "setup").then_some("setup"),
        Prog::Update => cfg!(feature = "update").then_some("update"),
    }
}

/// Rewrite `argv` so the clap tree sees the verb the executable name implies.
pub fn normalize(argv: impl IntoIterator<Item = OsString>) -> Vec<OsString> {
    let mut argv: Vec<OsString> = argv.into_iter().collect();
    let Some(first) = argv.first() else {
        return argv;
    };
    let Some(verb) = verb(prog_of(Path::new(first))) else {
        return argv;
    };
    // somebody already typed it -- do not say it twice
    if argv.get(1).map(OsString::as_os_str) == Some(OsStr::new(verb)) {
        return argv;
    }
    argv.insert(1, OsString::from(verb));
    argv
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;
    #[cfg(any(feature = "setup", feature = "update"))]
    use clap::Parser;

    fn prog(name: &str) -> Prog {
        prog_of(Path::new(name))
    }

    #[test]
    fn the_three_names_are_recognised() {
        assert_eq!(prog("s3drive.exe"), Prog::S3drive);
        assert_eq!(prog("installer.exe"), Prog::Setup);
        assert_eq!(prog("updater.exe"), Prog::Update);
    }

    #[test]
    fn the_name_comes_from_the_file_stem_and_ignores_case_and_folder() {
        assert_eq!(
            prog("C:\\ProgramData\\S3Drive\\bin\\s3drive.exe"),
            Prog::S3drive
        );
        assert_eq!(
            prog("C:\\Users\\someone\\Downloads\\INSTALLER.EXE"),
            Prog::Setup
        );
        assert_eq!(prog("Updater.Exe"), Prog::Update);
        // no extension, a different name, an empty path: all plain s3drive
        assert_eq!(prog("installer"), Prog::Setup);
        assert_eq!(prog("s3drive-setup.exe"), Prog::S3drive);
        assert_eq!(prog(""), Prog::S3drive);
    }

    #[test]
    fn a_setup_copy_gets_the_verb_in_front_of_its_own_arguments() {
        let argv = normalize([
            OsString::from("C:\\x\\installer.exe"),
            OsString::from("repair"),
        ]);
        assert_eq!(
            argv,
            vec![
                OsString::from("C:\\x\\installer.exe"),
                OsString::from("setup"),
                OsString::from("repair"),
            ]
        );
    }

    #[test]
    fn an_update_copy_gets_its_verb_too() {
        let argv = normalize([
            OsString::from("updater.exe"),
            OsString::from("check"),
            OsString::from("--config"),
            OsString::from("u.json"),
        ]);
        assert_eq!(argv[1], OsString::from("update"));
        assert_eq!(argv.len(), 5);
    }

    #[test]
    fn a_plain_s3drive_argv_is_left_alone() {
        let argv = normalize([OsString::from("s3drive.exe"), OsString::from("status")]);
        assert_eq!(
            argv,
            vec![OsString::from("s3drive.exe"), OsString::from("status")]
        );
        assert!(normalize(Vec::new()).is_empty());
    }

    #[test]
    fn a_verb_that_is_already_there_is_not_repeated() {
        let argv = normalize([OsString::from("installer.exe"), OsString::from("setup")]);
        assert_eq!(argv.len(), 2);
    }

    /// The whole point: a file named `installer.exe` parses into the setup
    /// command, with setup's own scenarios behind it.
    #[cfg(feature = "setup")]
    #[test]
    fn a_copy_named_installer_exe_parses_as_setup() {
        let argv = normalize([
            OsString::from("C:\\Users\\someone\\installer.exe"),
            OsString::from("repair"),
        ]);
        let cli = crate::Cli::try_parse_from(argv).unwrap();
        match cli.command {
            crate::Command::Setup(args) => assert_eq!(
                args.scenario,
                Some(s3drive_installer::cli::ScenarioCommand::Repair)
            ),
            other => panic!("expected setup, got {other:?}"),
        }
    }

    #[cfg(feature = "update")]
    #[test]
    fn a_copy_named_updater_exe_parses_as_update() {
        let argv = normalize([OsString::from("updater.exe"), OsString::from("check")]);
        let cli = crate::Cli::try_parse_from(argv).unwrap();
        match cli.command {
            crate::Command::Update(args) => assert!(matches!(
                args.command,
                crate::UpdateCommand::Check { config: None }
            )),
            other => panic!("expected update, got {other:?}"),
        }
    }
}
