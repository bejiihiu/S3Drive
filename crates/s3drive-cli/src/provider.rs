//! The provider profile of one mount, and the sentence a mount owes the
//! operator when the document states nothing.
//!
//! The adapter's defaults are honest-unknown, so an endpoint nobody confirmed
//! refuses every condition a commit needs. That is the right default and a
//! terrible surprise: the volume mounts, Explorer shows the bucket, and the
//! first save fails. This module turns what the document says into what the
//! adapter reads, and names the gap out loud at mount time.

use s3drive_config::{CapabilitiesConfig, CapabilityState, MountConfig};
use s3drive_storage::Capabilities;
use s3drive_storage::capabilities::ConditionalWriteSupport;

/// The capabilities an adapter for this mount reports.
///
/// Two of the fields are three-state and keep their state; a plain `bool`
/// capability has nowhere to put "not probed", so `unknown` collapses to
/// `false` -- exactly what the adapter's own default says.
pub fn capabilities(config: &CapabilitiesConfig) -> Capabilities {
    Capabilities {
        conditional_writes: write_support(config.conditional_writes),
        conditional_complete: write_support(config.conditional_complete),
        multipart: config.multipart == CapabilityState::Confirmed,
        checksums: config.checksums.clone(),
        // `build()` mirrors this from `force_path_style`, which is a config
        // fact rather than a probe result
        path_style: config.addressing.is_path_style(),
        // no document knob for these three, and nothing gates on them today:
        // reported as "not stated" rather than claimed on the operator's behalf
        versioning: false,
        copy: false,
        range_reads: false,
    }
}

/// Whether a document explicitly confirmed conditional deletes (`If-Match` on
/// `DeleteObject`), in the adapter's own tri-state.
///
/// `None` means the document said nothing: the adapter's default applies (only
/// an Amazon S3 endpoint is confirmed on its own, every other endpoint stays
/// unknown and refuses a conditioned delete). `Confirmed` is an explicit
/// operator opt-in for an endpoint the operator has verified; `Unavailable`
/// stops the adapter from ever sending the condition.
pub fn conditional_delete(config: &CapabilitiesConfig) -> Option<ConditionalWriteSupport> {
    match config.conditional_delete {
        CapabilityState::Confirmed => Some(ConditionalWriteSupport::Confirmed),
        CapabilityState::Unavailable => Some(ConditionalWriteSupport::Unavailable),
        CapabilityState::Unknown => None,
    }
}

fn write_support(state: CapabilityState) -> ConditionalWriteSupport {
    match state {
        CapabilityState::Confirmed => ConditionalWriteSupport::Confirmed,
        CapabilityState::Unavailable => ConditionalWriteSupport::Unavailable,
        CapabilityState::Unknown => ConditionalWriteSupport::Unknown,
    }
}

/// What a mount says when the document never confirmed conditional writes.
///
/// `None` means the document answered that one question, so there is nothing
/// to warn about; a profile that says `unavailable` is just as deliberate as
/// one that says `confirmed`. Stating `multipart` or `conditional_complete`
/// on its own is not an answer here: neither of them lets a put carry a
/// condition, and a put is where every commit starts.
pub fn unproven_notice(name: &str, mount: &MountConfig) -> Option<String> {
    if !mount.capabilities.is_unproven() {
        return None;
    }
    if mount.unconditional_commits {
        // the operator already chose last-writer-wins; no need to explain it
        // back to them
        return None;
    }
    Some(format!(
        "  note: [mounts.{name}.capabilities] never confirms conditional_writes, so the volume \
         will mount and\n        refuse to write. Probe the endpoint and record \
         `conditional_writes = \"confirmed\"` there\n        (and `conditional_complete` / \
         `multipart` if they were probed too), or set\n        `unconditional_commits = true` \
         to accept last-writer-wins.\n"
    ))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use s3drive_core::ChecksumAlgorithm;

    use super::*;

    fn mount(profile: CapabilitiesConfig) -> MountConfig {
        MountConfig {
            endpoint: "https://s3.example.com".to_owned(),
            region: "auto".to_owned(),
            bucket: "b".to_owned(),
            prefix: String::new(),
            enabled: true,
            drive_letter: "S:".to_owned(),
            volume_size: s3drive_config::mount::default_volume_size(),
            namespace: s3drive_config::NamespaceMode::Managed,
            consistency: s3drive_config::ConsistencyMode::Optimistic,
            cache_mode: s3drive_config::CacheMode::Standard,
            dispatcher_threads: s3drive_config::mount::DEFAULT_DISPATCHER_THREADS,
            deadlines: s3drive_config::DeadlineConfig::default(),
            multipart: s3drive_config::MultipartConfig::default(),
            retry: s3drive_config::RetryConfig::default(),
            capabilities: profile,
            unconditional_commits: false,
            revalidate_on_open: true,
            revalidate_ttl_ms: s3drive_config::mount::DEFAULT_REVALIDATE_TTL_MS,
            use_installer_credentials: false,
            credentials_file: None,
            pins: Vec::new(),
            on_conflict: s3drive_config::OnConflict::Manual,
        }
    }

    #[test]
    fn a_stated_profile_reaches_the_adapter() {
        let profile = CapabilitiesConfig {
            conditional_writes: CapabilityState::Confirmed,
            conditional_complete: CapabilityState::Unavailable,
            conditional_delete: CapabilityState::Unknown,
            multipart: CapabilityState::Confirmed,
            checksums: vec![ChecksumAlgorithm::Sha256],
            addressing: s3drive_config::Addressing::Path,
        };
        let caps = capabilities(&profile);
        assert_eq!(caps.conditional_writes, ConditionalWriteSupport::Confirmed);
        assert_eq!(
            caps.conditional_complete,
            ConditionalWriteSupport::Unavailable
        );
        assert!(caps.multipart && caps.path_style);
        assert_eq!(caps.checksums, vec![ChecksumAlgorithm::Sha256]);
        assert!(!caps.copy && !caps.versioning && !caps.range_reads);
    }

    #[test]
    fn an_explicitly_absent_capability_is_an_answer_not_a_gap() {
        let profile = CapabilitiesConfig {
            conditional_writes: CapabilityState::Unavailable,
            ..CapabilitiesConfig::default()
        };
        let caps = capabilities(&profile);
        assert_eq!(
            caps.conditional_writes,
            ConditionalWriteSupport::Unavailable
        );
        assert!(!caps.supports_condition(&s3drive_core::WriteCondition::CreateNew));
        // the document said something, so the mount does not lecture about it
        assert!(unproven_notice("work", &mount(profile)).is_none());
    }

    #[test]
    fn an_empty_profile_keeps_the_honest_defaults() {
        let caps = capabilities(&CapabilitiesConfig::default());
        assert_eq!(caps, Capabilities::default());
        assert!(!caps.supports_condition(&s3drive_core::WriteCondition::CreateNew));
    }

    #[test]
    fn the_notice_names_the_table_and_the_way_out() {
        let notice = unproven_notice("work", &mount(CapabilitiesConfig::default())).unwrap();
        assert!(notice.contains("[mounts.work.capabilities]"), "{notice}");
        assert!(notice.contains("unconditional_commits"), "{notice}");

        // an answered put says nothing
        let stated = CapabilitiesConfig {
            conditional_writes: CapabilityState::Confirmed,
            ..CapabilitiesConfig::default()
        };
        assert!(unproven_notice("work", &mount(stated)).is_none());

        // and neither does an operator who already accepted the trade
        let mut accepted = mount(CapabilitiesConfig::default());
        accepted.unconditional_commits = true;
        assert!(unproven_notice("work", &accepted).is_none());
    }

    #[test]
    fn conditional_delete_is_only_wired_from_an_explicit_opt_in() {
        use s3drive_config::CapabilityState;
        let mut profile = CapabilitiesConfig::default();
        assert_eq!(
            conditional_delete(&profile),
            None,
            "silence keeps the adapter's own default (AWS only)"
        );
        profile.conditional_delete = CapabilityState::Confirmed;
        assert_eq!(
            conditional_delete(&profile),
            Some(ConditionalWriteSupport::Confirmed)
        );
        profile.conditional_delete = CapabilityState::Unavailable;
        assert_eq!(
            conditional_delete(&profile),
            Some(ConditionalWriteSupport::Unavailable)
        );
    }

    #[test]
    fn stating_only_multipart_does_not_silence_the_write_notice() {
        // the document mentions the endpoint, but not the answer a commit
        // needs: the volume still mounts and refuses every save, so the note
        // is still owed
        let profile = CapabilitiesConfig {
            multipart: CapabilityState::Confirmed,
            conditional_complete: CapabilityState::Confirmed,
            ..CapabilitiesConfig::default()
        };
        let notice = unproven_notice("work", &mount(profile)).unwrap();
        assert!(notice.contains("conditional_writes"), "{notice}");
    }
}
