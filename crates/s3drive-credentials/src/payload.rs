//! The plaintext inside the sealed file, and the two rules that make it safe:
//! which layout a blob is, and what a blob is allowed to claim.
//!
//! Two layouts exist. The first release wrote two lines, access then secret, and
//! a mount read the first two lines and ignored anything after them. A pool
//! needs more than that: one file per member, a statement of which member the
//! keys are for, and a fingerprint of the endpoint they were issued for, so a
//! file cannot be moved onto another member and a rewritten `endpoint =` cannot
//! quietly hand someone else's keys to a new host.
//!
//! The newer layout is five lines:
//!
//! ```text
//! s3drive-credentials/2
//! member=aws-primary
//! endpoint-sha256=6f0c…                              (64 lower-case hex digits)
//! <access key>
//! <secret key>
//! ```
//!
//! The parse rules are deliberate and both of them are stricter than the first
//! release:
//!
//! * A first line that starts with `s3drive-credentials/` is a version marker.
//!   It must be a marker this build knows; an unknown one is a refusal, never a
//!   pair of keys. Any other first line is the legacy two-line layout, and then
//!   the payload has to be exactly two lines -- a third line is a refusal, not
//!   something to skip.
//! * The header fields are positional: marker, `member=`, `endpoint-sha256=`,
//!   access, secret. No reordering, no duplicates, no unknown fields, nothing
//!   trimming itself on the way in.

use std::path::{Path, PathBuf};

use sha2::Digest as _;

use crate::Keys;
use crate::error::CredentialsError;

/// First line of the current payload layout.
pub const VERSION_MARKER: &str = "s3drive-credentials/2";

/// Every version marker starts with this. An access key never does: the
/// character set of a real key has no `/` in it in any provider we support, and
/// this prefix is reserved so that a future layout is never mistaken for a key.
const MARKER_PREFIX: &str = "s3drive-credentials/";

/// Subdirectory of the data directory that holds one sealed file per pool
/// member.
pub const CREDENTIALS_DIR_NAME: &str = "credentials";

/// Longest member id accepted, matching the pool's own limit.
pub const MAX_MEMBER_ID_LEN: usize = 32;

/// What a payload turned out to be.
///
/// `Debug` is derived so a test can `unwrap_err`; it goes through [`Keys`]'s own
/// redacted `Debug`, so it prints no secret either.
#[derive(Debug)]
pub(crate) enum Payload {
    /// Two lines: access, secret. Written before the pool existed, still what a
    /// single mount reads.
    Legacy(Keys),
    /// The marker, the member the blob belongs to, the endpoint fingerprint and
    /// the keys.
    Bound {
        member: String,
        endpoint_sha256: String,
        keys: Keys,
    },
}

/// Read a decrypted payload. The only entry point that decides "v1 or v2".
pub(crate) fn parse(text: &str) -> Result<Payload, CredentialsError> {
    let lines: Vec<&str> = text.lines().collect();
    let Some(first) = lines.first() else {
        return Err(CredentialsError::Malformed);
    };
    if first.starts_with(MARKER_PREFIX) {
        return parse_bound(first, &lines);
    }
    if lines.len() != 2 {
        // the bug this replaces: "take the first two lines, ignore the rest"
        return Err(CredentialsError::Malformed);
    }
    let keys = Keys::new(first.to_string(), lines[1]);
    // an empty or space-ridden pair cannot sign anything, and it is what a
    // truncated or hand-edited file looks like
    keys.validate()?;
    Ok(Payload::Legacy(keys))
}

fn parse_bound(marker: &str, lines: &[&str]) -> Result<Payload, CredentialsError> {
    if marker != VERSION_MARKER {
        return Err(CredentialsError::UnknownVersion {
            marker: marker.chars().take(64).collect(),
        });
    }
    if lines.len() != 5 {
        return Err(CredentialsError::Malformed);
    }
    let member = lines[1]
        .strip_prefix("member=")
        .ok_or(CredentialsError::Malformed)?;
    let fingerprint = lines[2]
        .strip_prefix("endpoint-sha256=")
        .ok_or(CredentialsError::Malformed)?;
    // the header is what binds the blob, so a header that is not exactly the
    // shape we write is refused here rather than compared loosely later
    validate_member_id(member)?;
    if fingerprint.len() != 64 || !fingerprint.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(CredentialsError::Malformed);
    }
    let keys = Keys::new(lines[3].to_string(), lines[4].to_string());
    keys.validate()?;
    Ok(Payload::Bound {
        member: member.to_owned(),
        endpoint_sha256: fingerprint.to_ascii_lowercase(),
        keys,
    })
}

/// The two-line payload of the first release.
pub(crate) fn render_legacy(keys: &Keys) -> Vec<u8> {
    format!("{}\n{}\n", keys.access_key(), keys.secret_key()).into_bytes()
}

/// A payload that names its member and the endpoint it was sealed for.
pub(crate) fn render_bound(member: &str, endpoint_sha256: &str, keys: &Keys) -> Vec<u8> {
    format!(
        "{VERSION_MARKER}\nmember={member}\nendpoint-sha256={endpoint_sha256}\n{}\n{}\n",
        keys.access_key(),
        keys.secret_key()
    )
    .into_bytes()
}

/// The endpoint fingerprint a blob is bound to: sha256 of the normalised
/// endpoint, lower-case hex.
///
/// Normalised means trimmed, no trailing `/`, ASCII-lower-cased. The case fold
/// is safe because an endpoint carries no path (the pool refuses a base path)
/// and a scheme and host are case-insensitive. This string is frozen: every
/// sealed blob on disk is compared against it, so changing the rule would turn
/// every stored member into an `EndpointMismatch`.
pub fn endpoint_fingerprint(endpoint: &str) -> String {
    let normalised = endpoint.trim().trim_end_matches('/').to_ascii_lowercase();
    let digest = sha2::Sha256::digest(normalised.as_bytes());
    hex(&digest[..])
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;

    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut text, byte| {
            // writing into a String cannot fail
            let _ = write!(text, "{byte:02x}");
            text
        })
}

/// Whether a string can name a member, and therefore a file on disk.
///
/// The same shape as the pool's member id (`[a-z0-9._-]{1,32}`, not a dot name),
/// plus the one rule the pool does not need: the id becomes `<id>.dpapi`, so it
/// must not be a Windows device name. `con` is a legal member id and an illegal
/// file name, and a credential file that cannot be created is a worse failure
/// than a refused id.
pub fn validate_member_id(member: &str) -> Result<(), CredentialsError> {
    let refuse = || CredentialsError::InvalidMemberId {
        max: MAX_MEMBER_ID_LEN,
    };
    if member.is_empty() || member.len() > MAX_MEMBER_ID_LEN || member == "." || member == ".." {
        return Err(refuse());
    }
    if !member
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(refuse());
    }
    if is_device_name(member) {
        return Err(refuse());
    }
    Ok(())
}

/// `CON`, `prn.txt`, `LPT1` -- names the file system keeps for devices, with or
/// without an extension.
fn is_device_name(member: &str) -> bool {
    const DEVICES: [&str; 22] = [
        "con", "prn", "aux", "nul", "com1", "com2", "com3", "com4", "com5", "com6", "com7", "com8",
        "com9", "lpt1", "lpt2", "lpt3", "lpt4", "lpt5", "lpt6", "lpt7", "lpt8", "lpt9",
    ];
    let stem = member.split('.').next().unwrap_or(member);
    DEVICES.contains(&stem)
}

/// File name of one member's sealed blob.
pub fn member_file_name(member: &str) -> Result<String, CredentialsError> {
    validate_member_id(member)?;
    Ok(format!("{member}.dpapi"))
}

/// `<data_dir>\credentials\<member>.dpapi`, the one place a member's keys live.
pub fn member_file_path(data_dir: &Path, member: &str) -> Result<PathBuf, CredentialsError> {
    Ok(data_dir
        .join(CREDENTIALS_DIR_NAME)
        .join(member_file_name(member)?))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn keys() -> Keys {
        Keys::new("AKIAEXAMPLE", "s3cr3t-with/slash+==")
    }

    fn bound(keys: &Keys) -> Vec<u8> {
        render_bound(
            "aws-primary",
            &endpoint_fingerprint("https://s3.example"),
            keys,
        )
    }

    fn text(bytes: &[u8]) -> String {
        String::from_utf8(bytes.to_vec()).unwrap()
    }

    #[test]
    fn a_two_line_payload_is_the_legacy_format() {
        let text = text(&render_legacy(&keys()));
        assert_eq!(text.lines().count(), 2);
        match parse(&text).unwrap() {
            Payload::Legacy(read) => assert_eq!(read, keys()),
            Payload::Bound { .. } => panic!("a two-line payload cannot be bound"),
        }
    }

    #[test]
    fn a_third_line_is_a_refusal_not_a_line_to_skip() {
        // what the old reader did: take two lines and shrug at the rest
        assert!(matches!(
            parse("AKIAEXAMPLE\nsecret\nsomething-else\n"),
            Err(CredentialsError::Malformed)
        ));
        // and a blank third line is still a third line
        assert!(matches!(
            parse("AKIAEXAMPLE\nsecret\n\n"),
            Err(CredentialsError::Malformed)
        ));
    }

    #[test]
    fn a_truncated_payload_is_refused() {
        for payload in ["", "AKIAEXAMPLE", "AKIAEXAMPLE\n", "\n\n"] {
            assert!(
                parse(payload).is_err(),
                "{payload:?} was accepted as a key pair"
            );
        }
    }

    #[test]
    fn the_bound_payload_round_trips() {
        let payload = text(&bound(&keys()));
        let lines: Vec<&str> = payload.lines().collect();
        assert_eq!(lines[0], VERSION_MARKER);
        assert_eq!(lines[1], "member=aws-primary");
        assert!(lines[2].starts_with("endpoint-sha256="));
        assert_eq!(lines[3], "AKIAEXAMPLE");
        assert_eq!(lines[4], "s3cr3t-with/slash+==");
        match parse(&payload).unwrap() {
            Payload::Bound {
                member,
                endpoint_sha256,
                keys: read,
            } => {
                assert_eq!(member, "aws-primary");
                assert_eq!(endpoint_sha256, endpoint_fingerprint("https://s3.example"));
                assert_eq!(read, keys());
            }
            Payload::Legacy(_) => panic!("a marked payload is not legacy"),
        }
    }

    #[test]
    fn a_bound_payload_with_an_extra_line_is_refused() {
        let mut payload = text(&bound(&keys()));
        payload.push_str("one-more\n");
        assert!(matches!(parse(&payload), Err(CredentialsError::Malformed)));
    }

    #[test]
    fn a_bound_payload_with_a_short_header_is_refused() {
        let lines: Vec<String> = text(&bound(&keys())).lines().map(str::to_owned).collect();
        for cut in 1..lines.len() {
            let short = format!("{}\n", lines[..cut].join("\n"));
            assert!(
                matches!(parse(&short), Err(CredentialsError::Malformed)),
                "a {cut}-line payload was accepted"
            );
        }
    }

    #[test]
    fn a_header_field_that_is_not_where_it_belongs_is_refused() {
        let good = endpoint_fingerprint("https://s3.example");
        for swapped in [
            // member and fingerprint in the wrong order
            format!("{VERSION_MARKER}\nendpoint-sha256={good}\nmember=aws\nAKIA\nsecret\n"),
            // a renamed field
            format!("{VERSION_MARKER}\nmember_id=aws\nendpoint-sha256={good}\nAKIA\nsecret\n"),
            // a fingerprint that is not a sha256
            format!("{VERSION_MARKER}\nmember=aws\nendpoint-sha256=abc\nAKIA\nsecret\n"),
            // a member id that would be a path or a device
            format!("{VERSION_MARKER}\nmember=../aws\nendpoint-sha256={good}\nAKIA\nsecret\n"),
            format!("{VERSION_MARKER}\nmember=con\nendpoint-sha256={good}\nAKIA\nsecret\n"),
        ] {
            assert!(parse(&swapped).is_err(), "{swapped:?} was accepted");
        }
    }

    #[test]
    fn an_unknown_version_is_named_rather_than_read_as_keys() {
        let error = parse("s3drive-credentials/3\nmember=aws\nAKIA\nsecret\n").unwrap_err();
        assert!(
            matches!(&error, CredentialsError::UnknownVersion { marker } if marker.ends_with("/3")),
            "{error:?}"
        );
    }

    #[test]
    fn the_endpoint_fingerprint_folds_the_way_a_url_does() {
        let one = endpoint_fingerprint("https://s3.example");
        assert_eq!(one.len(), 64);
        assert!(one.bytes().all(|b| b.is_ascii_hexdigit()));
        for same in [
            "https://S3.Example",
            "https://s3.example/",
            "  https://s3.example  ",
        ] {
            assert_eq!(endpoint_fingerprint(same), one, "{same}");
        }
        assert_ne!(endpoint_fingerprint("https://s3.example:9000"), one);
        assert_ne!(endpoint_fingerprint("http://s3.example"), one);
    }

    #[test]
    fn a_member_id_has_to_be_a_file_name_too() {
        for good in ["aws", "r2-primary", "b2_eu.1", "a"] {
            assert!(validate_member_id(good).is_ok(), "{good}");
            assert_eq!(member_file_name(good).unwrap(), format!("{good}.dpapi"));
        }
        for bad in [
            "",
            ".",
            "..",
            "../aws",
            "AWS",
            "with space",
            "con",
            "CON",
            "con.dpapi",
            "lpt1",
            &"a".repeat(MAX_MEMBER_ID_LEN + 1),
        ] {
            assert!(
                matches!(
                    validate_member_id(bad),
                    Err(CredentialsError::InvalidMemberId { .. })
                ),
                "{bad:?} was accepted"
            );
        }
    }

    #[test]
    fn a_member_file_sits_in_its_own_directory() {
        let path = member_file_path(Path::new("C:/ProgramData/S3Drive"), "aws").unwrap();
        assert_eq!(
            path,
            PathBuf::from("C:/ProgramData/S3Drive/credentials/aws.dpapi")
        );
    }
}
