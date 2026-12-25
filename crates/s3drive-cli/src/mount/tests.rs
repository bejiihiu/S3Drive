#![allow(clippy::unwrap_used, clippy::expect_used)]

use super::*;
use crate::{doctor, stop};
use std::path::PathBuf;

const TWO_MOUNTS: &str = r#"
[mounts.production]
endpoint = "https://s3.example.com"
bucket = "b1"
drive_letter = "S:"
namespace = "native"

[mounts.archive]
endpoint = "https://s3.example.com"
bucket = "b2"
drive_letter = "T:"
namespace = "native"
"#;

const ONE_MOUNT: &str = r#"
[mounts.production]
endpoint = "https://s3.example.com"
bucket = "b1"
drive_letter = "S:"
namespace = "native"
"#;

const TWO_MOUNTS_WITH_ONE_DISABLED: &str = r#"
[mounts.production]
endpoint = "https://s3.example.com"
bucket = "b1"
drive_letter = "S:"
namespace = "native"

[mounts.archive]
endpoint = "https://s3.example.com"
bucket = "b2"
drive_letter = "T:"
enabled = false
namespace = "native"
"#;

fn temp_config(name: &str, text: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("s3drive-cli-mount-{name}"));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config.toml");
    std::fs::write(&path, text).unwrap();
    path
}

#[test]
fn the_only_mount_is_the_default_target() {
    let path = temp_config("only", ONE_MOUNT);
    let config = config::load(&path).unwrap();
    assert_eq!(resolve_name(&config, &path, None).unwrap(), "production");
    let _ = std::fs::remove_dir_all(path.parent().unwrap());
}

#[test]
fn several_mounts_need_a_name() {
    let path = temp_config("several", TWO_MOUNTS);
    let config = config::load(&path).unwrap();
    let error = resolve_name(&config, &path, None).unwrap_err();
    assert!(error.to_string().contains("name one"), "{error}");
    let _ = std::fs::remove_dir_all(path.parent().unwrap());
}

#[test]
fn an_unknown_name_lists_what_there_is() {
    let path = temp_config("unknown", TWO_MOUNTS);
    let config = config::load(&path).unwrap();
    let error = resolve_name(&config, &path, Some("nope")).unwrap_err();
    assert!(error.to_string().contains("archive"), "{error}");
    let _ = std::fs::remove_dir_all(path.parent().unwrap());
}

#[test]
fn no_mounts_at_all_is_a_plain_failure() {
    let path = temp_config("empty", "[cache]\nmax_size = \"1GiB\"\n");
    let config = config::load(&path).unwrap();
    let error = resolve_name(&config, &path, None).unwrap_err();
    assert_eq!(error.exit_code(), crate::EXIT_FAILURE);
    assert!(error.to_string().contains("no mounts"), "{error}");
    let _ = std::fs::remove_dir_all(path.parent().unwrap());
}

#[test]
fn all_means_every_configured_mount() {
    let path = temp_config("targets", TWO_MOUNTS);
    let config = config::load(&path).unwrap();
    let targets = resolve_targets(&config, &path, None, true).unwrap();
    assert_eq!(targets, vec!["archive".to_owned(), "production".to_owned()]);
    let one = resolve_targets(&config, &path, Some("production"), false).unwrap();
    assert_eq!(one, vec!["production".to_owned()]);
    let _ = std::fs::remove_dir_all(path.parent().unwrap());
}

/// A disabled mount is not started by `--all` and is still mountable by
/// name: the flag decides what the logon task starts, nothing else.
#[test]
fn a_disabled_mount_is_skipped_by_all_and_still_mountable_by_name() {
    let path = temp_config("enabled-flag", TWO_MOUNTS_WITH_ONE_DISABLED);
    let config = config::load(&path).unwrap();

    let targets = supervisor_targets(&config, &path).unwrap();
    assert_eq!(targets.len(), 1, "{targets:?}");
    assert_eq!(targets[0].name, "production");
    assert_eq!(targets[0].letter, "S:");

    // by name it is a normal mount: resolution does not look at the flag
    assert_eq!(
        resolve_name(&config, &path, Some("archive")).unwrap(),
        "archive"
    );
    let _ = std::fs::remove_dir_all(path.parent().unwrap());
}

#[test]
fn a_document_where_every_mount_is_disabled_starts_nothing_and_says_why() {
    let all_off = temp_config(
        "enabled-all-off",
        r#"
[mounts.one]
endpoint = "https://s3.example.com"
bucket = "b1"
enabled = false
namespace = "native"

[mounts.two]
endpoint = "https://s3.example.com"
bucket = "b2"
drive_letter = "T:"
enabled = false
namespace = "native"
"#,
    );
    let config_off = config::load(&all_off).unwrap();
    let error = supervisor_targets(&config_off, &all_off).unwrap_err();
    assert!(error.to_string().contains("all are disabled"), "{error}");
    assert_eq!(error.exit_code(), crate::EXIT_FAILURE);
    let _ = std::fs::remove_dir_all(all_off.parent().unwrap());
}

#[test]
fn unmounting_a_name_nobody_mounted_says_so() {
    let path = temp_config("unmount", ONE_MOUNT);
    let error = unmount(&path, Some("production"), false).unwrap_err();
    assert!(error.to_string().contains("nothing is mounted"), "{error}");
    assert_eq!(error.exit_code(), crate::EXIT_FAILURE);
    let _ = std::fs::remove_dir_all(path.parent().unwrap());
}

/// `unmount --all` on a session where nothing listens anywhere is one
/// honest failure, not a silent success: the caller asked to take drives
/// down and none were there.
#[test]
fn unmounting_everything_on_an_idle_session_is_a_failure() {
    let path = temp_config("unmount-all-idle", TWO_MOUNTS);
    let error = unmount_in(&path, None, true, RunMode::Interactive).unwrap_err();
    let text = error.to_string();
    assert!(text.contains("nothing is mounted"), "{text}");
    assert!(text.contains("archive"), "{text}");
    assert!(text.contains("production"), "{text}");
    assert_eq!(error.exit_code(), crate::EXIT_FAILURE);
    let _ = std::fs::remove_dir_all(path.parent().unwrap());
}

/// One live mount and one that nobody mounted: the live one comes down,
/// the idle one is reported as such, and the run is a success.
#[test]
fn unmounting_everything_takes_down_what_is_up() {
    // the wait this path runs watches the real drive letters, so the test
    // asks the machine which two are free instead of assuming
    let Some((live_letter, idle_letter)) = two_free_letters() else {
        eprintln!("skipping: this machine has no two free drive letters");
        return;
    };
    let tag = std::process::id();
    let live = format!("live-{tag}");
    let idle = format!("idle-{tag}");
    let path = temp_config(
        "unmount-all-live",
        &format!(
            "[mounts.{live}]\nendpoint = \"https://s3.example.com\"\nbucket = \"b1\"\n\
                 drive_letter = \"{live_letter}\"\nnamespace = \"native\"\n\n\
                 [mounts.{idle}]\nendpoint = \"https://s3.example.com\"\nbucket = \"b2\"\n\
                 drive_letter = \"{idle_letter}\"\nnamespace = \"native\"\n"
        ),
    );
    // the listening end of one mount, as a running `s3drive mount` holds it
    let signal = stop::StopSignal::create(&live).unwrap();
    let report = unmount_in(&path, None, true, RunMode::Interactive).unwrap();
    assert_eq!(report.unmounted, 1, "{}", report.text);
    assert_eq!(report.idle, 1, "{}", report.text);
    assert_eq!(report.failed, 0, "{}", report.text);
    assert!(!report.incomplete());
    assert!(
        report
            .text
            .contains(&format!("unmounted {live} ({live_letter})")),
        "{}",
        report.text
    );
    assert!(
        report.text.contains(&format!("{idle}: nothing is mounted")),
        "{}",
        report.text
    );
    drop(signal);
    let _ = std::fs::remove_dir_all(path.parent().unwrap());
}

/// Two drive letters nothing on this machine holds, for tests that watch
/// the real letters.
fn two_free_letters() -> Option<(String, String)> {
    let free: Vec<String> = ('D'..='Z')
        .rev()
        .map(|letter| format!("{letter}:"))
        .filter(|letter| !doctor::drive_letter_in_use(letter))
        .collect();
    match free.as_slice() {
        [first, second, ..] => Some((first.clone(), second.clone())),
        _ => None,
    }
}

/// A drive letter belongs to a user's session, and the SCM starts services
/// in session 0. Both verbs have to say so instead of pretending.
#[test]
fn both_verbs_refuse_a_service_session() {
    let path = temp_config("session", ONE_MOUNT);
    let mounting = mount_in(
        &path,
        None,
        false,
        Recovery::default(),
        false,
        None,
        RunMode::Service,
    )
    .unwrap_err();
    let unmounting = unmount_in(&path, None, false, RunMode::Service).unwrap_err();
    for error in [mounting, unmounting] {
        assert!(
            matches!(error, CliError::Service(_)),
            "expected the session guard, got {error:?}"
        );
        assert!(
            error.to_string().contains("interactive"),
            "the message says what is wrong: {error}"
        );
    }
    let _ = std::fs::remove_dir_all(path.parent().unwrap());
}

/// One endpoint means one volume, and `--all` is several: the flag is refused
/// before anything is started rather than quietly folded into one volume.
#[cfg(feature = "metrics")]
#[test]
fn a_metrics_endpoint_names_one_volume_under_all() {
    let path = temp_config("all-listen", TWO_MOUNTS);
    let listen = ListenOptions {
        addr: "127.0.0.1:0".parse().unwrap(),
        allow_remote: false,
    };
    let error = mount_in(
        &path,
        None,
        true,
        Recovery::default(),
        false,
        Some(listen),
        RunMode::Interactive,
    )
    .unwrap_err();
    assert!(
        error.to_string().contains("mount a volume by name"),
        "{error}"
    );
    let _ = std::fs::remove_dir_all(path.parent().unwrap());
}

/// The same refusal when `--all` happens to cover one volume: the meaning of a
/// flag must not depend on how many tables the document has, so `--all
/// --metrics-listen` is an error either way instead of silently mounting with
/// an endpoint in one case and refusing in the other.
#[cfg(feature = "metrics")]
#[test]
fn a_metrics_endpoint_is_refused_under_all_with_one_mount_too() {
    let path = temp_config("all-listen-one", ONE_MOUNT);
    let listen = ListenOptions {
        addr: "127.0.0.1:0".parse().unwrap(),
        allow_remote: false,
    };
    let error = mount_in(
        &path,
        None,
        true,
        Recovery::default(),
        false,
        Some(listen),
        RunMode::Interactive,
    )
    .unwrap_err();
    assert!(
        error.to_string().contains("mount a volume by name"),
        "{error}"
    );
    let _ = std::fs::remove_dir_all(path.parent().unwrap());
}
