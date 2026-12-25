//! Whether a configured mount is live in this session.
//!
//! A mounted volume lives in the process that mounted it, and the only handles
//! the outside world has on it are the per-mount unmount event and the drive
//! letter. Both are cheap probes: an `OpenEventW` that either finds the object
//! or does not, and a drive root that either resolves or does not. Nothing here
//! starts a thread, polls or keeps state -- `s3drive mounts` is a short-lived
//! process that asks and prints, and `s3drive status` asks once per mount while
//! building its screen.
//!
//! What the two probes can and cannot say: "a listener exists" is not the same
//! as "the volume works". A mount whose dispatcher stopped still holds its
//! event until the process ends, so a listening name whose letter is gone is
//! reported as broken rather than up.

use std::path::Path;

use crate::config;
use crate::doctor;
use crate::error::CliError;
use crate::stop;

/// What the two probes say about one mount.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Presence {
    /// A process is listening and its letter is there.
    Up,
    /// Nobody is listening in this session.
    NotMounted,
    /// A process listens but the letter is gone: the volume cannot be used.
    Broken,
}

impl Presence {
    /// The word the CLI prints, and the one `status --json` carries.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Up => "up",
            Self::NotMounted => "not mounted",
            Self::Broken => "broken",
        }
    }

    /// One mount, as the machine answers right now.
    #[must_use]
    pub fn of(name: &str, letter: &str) -> Self {
        if !stop::is_listening(name) {
            return Self::NotMounted;
        }
        if doctor::drive_letter_in_use(letter) {
            Self::Up
        } else {
            Self::Broken
        }
    }
}

/// The `s3drive mounts` screen: one line per configured volume.
///
/// A pool is a volume like any other here: the same letter probe, the same three
/// words. What the screen deliberately does not say is what the numbers on the
/// drive are -- `status` and `pool status` are for that.
///
/// # Errors
///
/// [`CliError::Config`] when the document exists and does not parse, and
/// [`CliError::ConfigMissing`] when there is no document at all: a machine with
/// no configuration has no mounts to report, and inventing an empty screen for
/// it would hide the reason.
pub fn mounts_report(config_path: &Path) -> Result<String, CliError> {
    let config = config::load(config_path)?;
    Ok(render(config_path, &config))
}

fn render(config_path: &Path, config: &s3drive_config::Config) -> String {
    let volumes = crate::mount::volumes(config);
    if volumes.is_empty() {
        return format!("no mounts configured in {}\n", config_path.display());
    }
    let width = volumes
        .iter()
        .map(|volume| volume.name.len())
        .max()
        .unwrap_or_default();
    let mut out = String::new();
    for volume in &volumes {
        let presence = Presence::of(&volume.name, &volume.letter);
        out.push_str(&format!(
            "{:width$}  {}  {}\n",
            volume.name,
            volume.letter,
            presence.as_str()
        ));
    }
    out
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn the_words_are_the_three_answers() {
        assert_eq!(Presence::Up.as_str(), "up");
        assert_eq!(Presence::NotMounted.as_str(), "not mounted");
        assert_eq!(Presence::Broken.as_str(), "broken");
    }

    #[test]
    fn a_name_nobody_listens_on_is_not_mounted() {
        assert_eq!(
            Presence::of("this-name-has-no-mount", "S:"),
            Presence::NotMounted
        );
    }

    /// The system drive always resolves, so it is the honest stand-in for "a
    /// letter somebody holds".
    #[test]
    fn a_listener_with_its_letter_is_up() {
        let Some(free) = ('D'..='Z')
            .rev()
            .map(|letter| format!("{letter}:"))
            .find(|letter| !doctor::drive_letter_in_use(letter))
        else {
            eprintln!("skipping: this machine has no free drive letter");
            return;
        };
        let name = format!("presence-{}", std::process::id());
        let signal = stop::StopSignal::create(&name).unwrap();
        assert_eq!(Presence::of(&name, "C:"), Presence::Up);
        // the same listener on a letter nobody holds is the broken volume
        assert_eq!(Presence::of(&name, &free), Presence::Broken);
        drop(signal);
        assert_eq!(Presence::of(&name, "C:"), Presence::NotMounted);
    }

    #[test]
    fn a_document_lists_every_volume_once() {
        let config = s3drive_config::Config::from_toml_str(
            "[mounts.beta]\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\n\
             drive_letter = \"T:\"\nnamespace = \"native\"\n\
             [mounts.alpha]\nendpoint = \"https://s3.example.com\"\nbucket = \"a\"\n\
             namespace = \"native\"\n",
        )
        .unwrap();
        let text = render(Path::new("C:/config.toml"), &config);
        assert_eq!(
            text, "alpha  S:  not mounted\nbeta   T:  not mounted\n",
            "{text}"
        );
        let empty = s3drive_config::Config::default();
        let text = render(Path::new("C:/config.toml"), &empty);
        assert!(text.contains("no mounts configured"), "{text}");
    }

    /// The pool is one more volume on this screen: the same word, the letter
    /// `[pool]` names.
    #[test]
    fn the_pool_is_listed_beside_the_mounts() {
        let config = s3drive_config::Config::from_toml_str(
            "[mounts.work]\nendpoint = \"https://s3.example.com\"\nbucket = \"a\"\n\
             namespace = \"native\"\n\n\
             [pool]\nname = \"bulk\"\ndrive_letter = \"U:\"\n\
             [pool.metadata]\nmember = \"aws\"\n\n\
             [[pool.members]]\nid = \"aws\"\nprovider = \"s3\"\n\
             endpoint = \"https://s3.example.com\"\nbucket = \"pool-aws\"\n\
             [pool.members.capabilities]\nconditional_writes = \"confirmed\"\n",
        )
        .unwrap();
        let text = render(Path::new("C:/config.toml"), &config);
        assert_eq!(
            text, "work  S:  not mounted\nbulk  U:  not mounted\n",
            "{text}"
        );
    }
}
