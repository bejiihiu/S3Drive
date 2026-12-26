//! `s3drive probe` -- measure what this endpoint actually supports, and record
//! the answer in the document that decides whether the volume can write.
//!
//! The mount path reads `[mounts.<name>.capabilities]` before every commit and
//! refuses a condition the document never confirmed. That is the right default
//! and a miserable first run: the volume appears, Explorer lists the bucket, and
//! the first save fails. This verb is the way out -- it runs the checks from
//! the probe suite listed in `docs/research/provider-matrix.md` against the endpoint, prints what it
//! found, and (with `--write`) puts the measured profile into the document.
//!
//! The document edit is surgical (see [`s3drive_config::upsert_capabilities`]):
//! comments and ordering survive, the file is copied to `.bak` first, and the
//! new text lands by rename so a crash cannot leave half a document.

use std::path::{Path, PathBuf};

use s3drive_config::{Addressing, CapabilitiesConfig, CapabilityState};
use s3drive_provider_s3::probe::{
    self as provider_probe, Outcome as CheckOutcome, ProbeCheck, ProbeCredentials, ProbeReport,
    ProbeRequest, ProbeState,
};

use crate::error::{CliError, Outcome};

/// Exit code for "the probe ran, and the endpoint is not proven to write".
///
/// Deliberately not `3`: that code already means "this build has no mount
/// engine", and a wrapper branching on the number has to be able to tell a
/// read-only endpoint apart from a missing feature. `4` is "setup finished with
/// failed steps" for the same reason. See the table in `docs/cli.md`.
pub const EXIT_PROFILE_UNPROVEN: u8 = 5;

/// What the probe concluded, in the shape the document stores.
///
/// The mapping is the whole point: a state the probe never measured stays
/// `unknown`, which the engine treats as unavailable, and an explicit
/// `unavailable` is an answer that stops the mount from lecturing about it.
pub fn profile(report: &ProbeReport) -> CapabilitiesConfig {
    CapabilitiesConfig {
        conditional_writes: state(report.conditional_writes),
        conditional_complete: state(report.conditional_complete),
        conditional_delete: state(report.conditional_delete),
        multipart: state(report.multipart),
        checksums: report.checksums.clone(),
        addressing: if report.path_style {
            Addressing::Path
        } else {
            Addressing::Auto
        },
    }
}

fn state(state: ProbeState) -> CapabilityState {
    match state {
        ProbeState::Confirmed => CapabilityState::Confirmed,
        ProbeState::Unavailable => CapabilityState::Unavailable,
        ProbeState::Unknown => CapabilityState::Unknown,
    }
}

/// Run the probe for one configured mount.
pub fn run(config_path: &Path, mount: Option<&str>, write: bool) -> Result<Outcome, CliError> {
    let config = crate::config::load(config_path)?;
    let (name, mount) = crate::pick_mount(&config, config_path, mount)?;
    let credentials = if mount.use_installer_credentials {
        let keys = crate::credentials::load(&name, &mount)?;
        Some(ProbeCredentials {
            access_key: keys.access_key().to_owned(),
            secret_key: keys.secret_key().to_owned(),
        })
    } else {
        None
    };
    let report = runtime()?
        .block_on(provider_probe::run(
            &ProbeRequest {
                endpoint: mount.endpoint.clone(),
                region: mount.region.clone(),
                bucket: mount.bucket.clone(),
                prefix: mount.prefix.clone(),
                credentials,
                write,
            },
            &tokio_util::sync::CancellationToken::new(),
        ))
        .map_err(|error| {
            CliError::message(format!(
                "the endpoint {} was not probed, so nothing was recorded: {}",
                mount.endpoint,
                failure(&error)
            ))
        })?;

    let profile = profile(&report);
    print!("{}", render(&name, &report, &profile));
    if write {
        print!("{}", apply(config_path, &name, &profile)?);
    }
    Ok(if report.confirms_writes() {
        Outcome::DONE
    } else {
        Outcome::new(EXIT_PROFILE_UNPROVEN)
    })
}

fn runtime() -> Result<tokio::runtime::Runtime, CliError> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| CliError::message(format!("the local runtime could not start: {error}")))
}

/// The probe's failure, in the sentence a person can act on.
///
/// `StorageError`'s own `Display` prints the derived form (`provider errorSome`);
/// what belongs on this screen is the provider's own sentence, its code when
/// there is one, and -- for the one failure that is a configuration mistake
/// rather than an endpoint's answer -- where the keys should come from.
fn failure(error: &s3drive_storage::StorageError) -> String {
    let mut text = match error {
        s3drive_storage::StorageError::Provider {
            code: Some(code),
            message,
        } => format!("{code}: {message}"),
        s3drive_storage::StorageError::Provider {
            code: None,
            message,
        } => message.clone(),
        other => other.to_string(),
    };
    if text.contains("SdkCredentialsNotLoaded") {
        text.push_str(
            " -- this mount signs with the SDK's own chain (use_installer_credentials = false) \
             and it found no keys: store them with `s3drive setup reconfigure`, point \
             `credentials_file` at the file they are in, or export AWS_ACCESS_KEY_ID and \
             AWS_SECRET_ACCESS_KEY",
        );
    }
    text
}

/// The probe the setup wizard asks for.
///
/// The wizard is synchronous and carries no S3 client, so the endpoint work
/// lives here and the wizard gets an answer: the profile to write and the lines
/// to show. This is the only place in the installer path that reaches the
/// network, which is why it is an injection and not a dependency.
#[cfg(feature = "setup")]
pub struct EndpointProber;

#[cfg(feature = "setup")]
impl s3drive_installer::Prober for EndpointProber {
    fn probe(
        &self,
        question: &s3drive_installer::ProbeQuestion<'_>,
    ) -> Result<s3drive_installer::ProbeAnswer, String> {
        let request = ProbeRequest {
            endpoint: question.endpoint.to_owned(),
            region: question.region.to_owned(),
            bucket: question.bucket.to_owned(),
            prefix: question.prefix.to_owned(),
            credentials: Some(ProbeCredentials {
                access_key: question.access_key.to_owned(),
                secret_key: question.secret_key.to_owned(),
            }),
            // setup measures the read side, which is where the one answer a
            // commit needs lives; a two-part upload during an install would
            // spend 10 MiB of somebody's bucket without being asked
            write: false,
        };
        let runtime = runtime().map_err(|error| error.to_string())?;
        let report = runtime
            .block_on(provider_probe::run(
                &request,
                &tokio_util::sync::CancellationToken::new(),
            ))
            .map_err(|error| error.to_string())?;
        Ok(s3drive_installer::ProbeAnswer {
            capabilities: profile(&report),
            summary: screens(&report),
        })
    }
}

/// The probe's lines without the report furniture: what the wizard's screen has
/// room for.
pub fn screens(report: &ProbeReport) -> Vec<String> {
    let mut lines: Vec<String> = report.checks.iter().map(line).collect();
    for line in &mut lines {
        line.truncate(line.trim_end().len());
    }
    lines.push(format!(
        "checksums: {}",
        if report.checksums.is_empty() {
            "not claimed".to_owned()
        } else {
            report
                .checksums
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        }
    ));
    lines
}

/// What a person reads: one line per check, the measured profile, and the one
/// sentence that says what it means for this volume.
pub fn render(name: &str, report: &ProbeReport, profile: &CapabilitiesConfig) -> String {
    let mut out = format!(
        "probe: {name} -> {} bucket {:?} prefix {:?}\n",
        report.endpoint, report.bucket, report.prefix
    );
    for check in &report.checks {
        out.push_str(&line(check));
    }
    out.push('\n');
    match s3drive_config::render_capabilities_table(name, profile) {
        Ok(table) => out.push_str(&table),
        Err(error) => out.push_str(&format!("the profile could not be rendered: {error}\n")),
    }
    out.push('\n');
    out.push_str(&verdict(report));
    out
}

fn line(check: &ProbeCheck) -> String {
    let mark = match check.outcome {
        CheckOutcome::Passed => "ok  ",
        CheckOutcome::Absent => "no  ",
        CheckOutcome::Skipped => "skip",
    };
    format!("{mark} {}: {}\n", check.step, check.detail)
}

/// The sentence that decides whether the operator has a working volume.
fn verdict(report: &ProbeReport) -> String {
    if report.confirms_writes() {
        let mut text = "conditional writes are confirmed: the volume can save files.\n".to_owned();
        if report.conditional_delete != ProbeState::Confirmed {
            text.push_str(&format!(
                "conditional delete is {}: guarded deletes (garbage collection, piece moves, \
                 releasing an exclusive lock) are refused until it is confirmed; re-run with \
                 --write to measure it, or set `conditional_delete = \"confirmed\"` once proven.\n",
                report.conditional_delete
            ));
        }
        return text;
    }
    let (what, why) = match report.conditional_writes {
        ProbeState::Unavailable => (
            "the endpoint ignores conditional writes",
            "a commit cannot be guarded, so S3Drive will not overwrite here",
        ),
        _ => (
            "conditional writes were not answered",
            "the probe ran into an answer it could not use",
        ),
    };
    format!(
        "{what}: {why}. The volume will mount and refuse to save. Record the profile with \
         `--write` to make this deliberate, or set `unconditional_commits = true` on the mount \
         to accept last-writer-wins.\n"
    )
}

/// Put the measured profile into the document: backup first, then a rename.
pub fn apply(
    config_path: &Path,
    name: &str,
    profile: &CapabilitiesConfig,
) -> Result<String, CliError> {
    let original = std::fs::read_to_string(config_path)?;
    let edited = s3drive_config::upsert_capabilities(&original, name, profile)?;
    if edited == original {
        return Ok(format!(
            "{} already says this; nothing was written\n",
            config_path.display()
        ));
    }
    let backup = backup_path(config_path);
    std::fs::copy(config_path, &backup)?;
    write_atomic(config_path, &edited)?;
    Ok(format!(
        "wrote {} (the previous file is {})\n{}",
        config_path.display(),
        backup.display(),
        diff(&original, &edited)
    ))
}

/// `config.toml` -> `config.toml.bak`: a suffix, not a replaced extension, so
/// the backup cannot be mistaken for a configuration file.
fn backup_path(config_path: &Path) -> PathBuf {
    let mut name = config_path.file_name().unwrap_or_default().to_os_string();
    name.push(".bak");
    config_path.with_file_name(name)
}

/// Write next to the target, then rename over it: a half-written document is
/// never a document anything reads.
fn write_atomic(path: &Path, text: &str) -> Result<(), CliError> {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(".tmp");
    let temporary = path.with_file_name(name);
    std::fs::write(&temporary, text.as_bytes())?;
    std::fs::rename(&temporary, path).map_err(|error| {
        let _ = std::fs::remove_file(&temporary);
        CliError::from(error)
    })
}

/// One changed region with a little context, which is exactly what a table edit
/// produces. Lines outside the shared prefix and suffix are shown with their
/// sign; anything between belongs to the change.
pub fn diff(before: &str, after: &str) -> String {
    const CONTEXT: usize = 3;
    let a: Vec<&str> = before.lines().collect();
    let b: Vec<&str> = after.lines().collect();
    let prefix = a.iter().zip(&b).take_while(|(x, y)| x == y).count();
    let room = a.len().min(b.len()) - prefix;
    let suffix = a
        .iter()
        .rev()
        .zip(b.iter().rev())
        .take(room)
        .take_while(|(x, y)| x == y)
        .count();

    let mut out = String::new();
    if prefix == a.len() && prefix == b.len() {
        return out;
    }
    for line in &a[prefix.saturating_sub(CONTEXT)..prefix] {
        out.push_str(&format!(" {line}\n"));
    }
    for line in &a[prefix..a.len() - suffix] {
        out.push_str(&format!("-{line}\n"));
    }
    for line in &b[prefix..b.len() - suffix] {
        out.push_str(&format!("+{line}\n"));
    }
    if suffix > 0 {
        let start = b.len() - suffix;
        for line in &b[start..(start + CONTEXT).min(b.len())] {
            out.push_str(&format!(" {line}\n"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use s3drive_core::ChecksumAlgorithm;

    use super::*;

    fn report(state: ProbeState) -> ProbeReport {
        ProbeReport {
            endpoint: "https://s3.example.com".to_owned(),
            bucket: "b".to_owned(),
            prefix: "workspace".to_owned(),
            conditional_writes: state,
            conditional_complete: state,
            conditional_delete: state,
            multipart: ProbeState::Unknown,
            checksums: vec![ChecksumAlgorithm::Sha256],
            path_style: true,
            range_reads: true,
            checks: vec![ProbeCheck {
                step: "conditional create",
                outcome: CheckOutcome::Passed,
                detail: "412 PreconditionFailed".to_owned(),
            }],
        }
    }

    fn scratch(name: &str) -> s3drive_testkit::TestDir {
        s3drive_testkit::TestDir::new(&format!("cli-probe-{name}"))
    }

    #[test]
    fn a_measured_report_becomes_the_document_shape() {
        let profile = profile(&report(ProbeState::Confirmed));
        assert_eq!(profile.conditional_writes, CapabilityState::Confirmed);
        assert_eq!(profile.conditional_complete, CapabilityState::Confirmed);
        assert_eq!(profile.conditional_delete, CapabilityState::Confirmed);
        assert_eq!(profile.multipart, CapabilityState::Unknown);
        assert_eq!(profile.checksums, vec![ChecksumAlgorithm::Sha256]);
        assert_eq!(profile.addressing, Addressing::Path);
        assert!(!profile.is_unproven());
    }

    #[test]
    fn an_unanswered_conditional_delete_stays_unknown_in_the_document() {
        // the read-only probe never asks the delete question: nothing claimed
        let unasked = ProbeReport {
            conditional_delete: ProbeState::Unknown,
            ..report(ProbeState::Confirmed)
        };
        let unanswered = profile(&unasked);
        assert_eq!(unanswered.conditional_delete, CapabilityState::Unknown);
        // and `unknown` is left out of the rendered table by the config layer
        let table = s3drive_config::render_capabilities_table("work", &unanswered).unwrap();
        assert!(!table.contains("conditional_delete"), "{table}");

        // an answer (either way) is written and reads back
        let answered = ProbeReport {
            conditional_delete: ProbeState::Unavailable,
            ..report(ProbeState::Confirmed)
        };
        let answered_profile = profile(&answered);
        assert_eq!(
            answered_profile.conditional_delete,
            CapabilityState::Unavailable
        );
        let table = s3drive_config::render_capabilities_table("work", &answered_profile).unwrap();
        assert!(
            table.contains("conditional_delete = \"unavailable\""),
            "{table}"
        );
        let parsed: s3drive_config::MountConfig = toml::from_str(&format!(
            "endpoint = \"https://s3.example.com\"\nbucket = \"b\"\n{}",
            table.replacen("[mounts.work.capabilities]", "[capabilities]", 1)
        ))
        .unwrap();
        assert_eq!(parsed.capabilities, answered_profile);
    }

    #[test]
    fn writing_a_measured_conditional_delete_lands_in_the_config() {
        let dir = scratch("delete");
        let path = dir.join("config.toml");
        std::fs::write(
            &path,
            "[mounts.work]\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\nnamespace = \"native\"\n",
        )
        .unwrap();
        let profile = profile(&report(ProbeState::Confirmed));
        apply(&path, "work", &profile).unwrap();
        let written = std::fs::read_to_string(&path).unwrap();
        assert!(
            written.contains("conditional_delete = \"confirmed\""),
            "{written}"
        );
        let parsed = s3drive_config::Config::from_toml_str(&written).unwrap();
        assert_eq!(parsed.mounts["work"].capabilities, profile);
    }

    #[test]
    fn an_ignored_header_is_recorded_as_an_answer_and_stays_unproven() {
        let measured = profile(&report(ProbeState::Unavailable));
        assert_eq!(measured.conditional_writes, CapabilityState::Unavailable);
        // "we probed it and it does not do this" is an answer, so the mount
        // does not warn about an unproven profile any more
        assert!(!measured.is_unproven());
        // ... and a probe that never asked leaves it open
        let unasked = profile(&report(ProbeState::Unknown));
        assert!(unasked.is_unproven());
    }

    #[test]
    fn the_screen_says_what_the_volume_will_do() {
        let confirmed = report(ProbeState::Confirmed);
        let text = render("work", &confirmed, &profile(&confirmed));
        assert!(text.contains("[mounts.work.capabilities]"), "{text}");
        assert!(text.contains("can save files"), "{text}");
        assert!(text.contains("ok   conditional create"), "{text}");

        let ignored = report(ProbeState::Unavailable);
        let text = render("work", &ignored, &profile(&ignored));
        assert!(text.contains("refuse to save"), "{text}");
        assert!(text.contains("unconditional_commits"), "{text}");
    }

    #[test]
    fn the_screen_says_when_conditional_delete_is_not_confirmed() {
        let unasked = ProbeReport {
            conditional_delete: ProbeState::Unknown,
            ..report(ProbeState::Confirmed)
        };
        let text = render("work", &unasked, &profile(&unasked));
        assert!(text.contains("can save files"), "{text}");
        assert!(text.contains("conditional delete is unknown"), "{text}");
        assert!(text.contains("--write"), "{text}");
        assert!(
            !text.contains("\nconditional_delete = "),
            "the table must not claim what the probe did not measure:\n{text}"
        );

        // once measured, the note goes away and the table carries the answer
        let measured = report(ProbeState::Confirmed);
        let text = render("work", &measured, &profile(&measured));
        assert!(
            text.contains("conditional_delete = \"confirmed\""),
            "{text}"
        );
        assert!(!text.contains("conditional delete is"), "{text}");
    }

    #[test]
    fn writing_the_profile_keeps_the_rest_of_the_document() {
        let dir = scratch("write");
        let path = dir.join("config.toml");
        std::fs::write(
            &path,
            "# my own notes\n[global]\nlog_level = \"info\"\n\n[mounts.work]\n\
             endpoint = \"https://s3.example.com\"\nbucket = \"b\"\nnamespace = \"native\"\n",
        )
        .unwrap();

        let profile = profile(&report(ProbeState::Confirmed));
        let text = apply(&path, "work", &profile).unwrap();
        assert!(text.contains("previous file is"), "{text}");
        assert!(text.contains("+[mounts.work.capabilities]"), "{text}");

        let written = std::fs::read_to_string(&path).unwrap();
        assert!(written.contains("# my own notes"), "{written}");
        let parsed = s3drive_config::Config::from_toml_str(&written).unwrap();
        assert_eq!(parsed.mounts["work"].capabilities, profile);

        // the previous file is next to it, byte for byte
        let backup = std::fs::read_to_string(backup_path(&path)).unwrap();
        assert!(backup.contains("# my own notes"), "{backup}");
        assert!(!backup.contains("capabilities"), "{backup}");

        // and a second run is a no-op, not a second table
        let again = apply(&path, "work", &profile).unwrap();
        assert!(again.contains("nothing was written"), "{again}");
        assert_eq!(
            std::fs::read_to_string(&path)
                .unwrap()
                .matches("[mounts.work.capabilities]")
                .count(),
            1
        );
    }

    #[test]
    fn the_diff_shows_the_change_and_nothing_else() {
        let before = (1..=20)
            .map(|n| format!("k{n} = {n}"))
            .collect::<Vec<_>>()
            .join("\n");
        let after = before.replace("k10 = 10", "k10 = 100");
        let text = diff(&before, &after);
        assert!(text.contains("-k10 = 10"), "{text}");
        assert!(text.contains("+k10 = 100"), "{text}");
        // three lines of context on each side, not the whole file
        assert_eq!(text.lines().count(), 8, "{text}");
        assert!(text.contains(" k7 = 7"), "{text}");
        assert!(!text.contains("k1 = 1"), "{text}");
        assert_eq!(diff(&before, &before), "");
    }

    #[test]
    fn a_backup_keeps_the_documents_own_name() {
        assert_eq!(
            backup_path(Path::new("C:/x/config.toml")),
            PathBuf::from("C:/x/config.toml.bak")
        );
        assert_eq!(
            backup_path(Path::new("/etc/s3drive.toml")),
            PathBuf::from("/etc/s3drive.toml.bak")
        );
    }
}
