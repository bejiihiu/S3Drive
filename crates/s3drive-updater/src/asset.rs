//! Picking the file to install, and refusing anything unverifiable.
//!
//! Two rules, both fail-closed: the asset name must match exactly, and its
//! digest must be `sha256:` plus 64 hex characters. A release without a digest
//! is not an update — it is a question the updater has no way to answer.

use std::fmt;

use crate::error::UpdateError;
use crate::release::{Asset, Release};

/// A verified-by-construction SHA-256 digest.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Digest {
    bytes: [u8; 32],
}

impl Digest {
    pub const PREFIX: &'static str = "sha256:";

    /// Parse `sha256:<64 hex characters>`.
    pub fn parse(raw: &str) -> Option<Self> {
        let hex = raw.strip_prefix(Self::PREFIX)?;
        let bytes = hex.as_bytes();
        if bytes.len() != 64 {
            return None;
        }
        let mut digest = [0u8; 32];
        let (pairs, _) = bytes.as_chunks::<2>();
        for (slot, pair) in digest.iter_mut().zip(pairs) {
            let high = hex_value(pair[0])?;
            let low = hex_value(pair[1])?;
            *slot = (high << 4) | low;
        }
        Some(Self { bytes: digest })
    }

    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self { bytes }
    }

    pub fn to_hex(self) -> String {
        let mut text = String::with_capacity(64);
        for byte in self.bytes {
            text.push(hex_digit(byte >> 4));
            text.push(hex_digit(byte & 0x0f));
        }
        text
    }
}

impl fmt::Display for Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}{}", Self::PREFIX, self.to_hex())
    }
}

impl fmt::Debug for Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn hex_digit(value: u8) -> char {
    match value {
        0..=9 => char::from(b'0' + value),
        _ => char::from(b'a' + value - 10),
    }
}

/// Everything the download needs, already validated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssetSpec {
    pub name: String,
    pub url: String,
    pub size: u64,
    pub digest: Digest,
}

/// Pick `name` out of the release and validate it.
///
/// `max_bytes` is the hard cap the download enforces; the API's own size has to
/// fit under it. A size of zero is refused too: an executable is never empty,
/// and a zero would disable the bound.
pub fn select(release: &Release, name: &str, max_bytes: u64) -> Result<AssetSpec, UpdateError> {
    let matches: Vec<&Asset> = release
        .assets
        .iter()
        .filter(|asset| asset.name == name)
        .collect();
    let asset = match matches.as_slice() {
        [] => {
            return Err(UpdateError::MissingAsset {
                name: name.to_owned(),
            });
        }
        [only] => *only,
        many => {
            return Err(UpdateError::DuplicateAsset {
                name: name.to_owned(),
                count: many.len(),
            });
        }
    };

    let digest = match &asset.digest {
        None => {
            return Err(UpdateError::NoDigest {
                name: asset.name.clone(),
            });
        }
        Some(raw) => Digest::parse(raw).ok_or_else(|| UpdateError::BadDigest {
            name: asset.name.clone(),
            digest: raw.clone(),
        })?,
    };

    if asset.size == 0 || asset.size > max_bytes {
        return Err(UpdateError::BadAssetSize {
            name: asset.name.clone(),
            size: asset.size,
            limit: max_bytes,
        });
    }

    let url =
        asset
            .browser_download_url
            .clone()
            .ok_or_else(|| UpdateError::MissingDownloadUrl {
                name: asset.name.clone(),
            })?;

    Ok(AssetSpec {
        name: asset.name.clone(),
        url,
        size: asset.size,
        digest,
    })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    const HEX: &str = "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824";

    fn release(asset: &str) -> Release {
        Release::from_json(&format!(r#"{{"tag_name":"v2.0.0","assets":[{asset}]}}"#)).unwrap()
    }

    fn asset(name: &str, size: u64, digest: Option<&str>, url: Option<&str>) -> String {
        let digest = match digest {
            Some(value) => format!(r#""{value}""#),
            None => "null".to_owned(),
        };
        let url = match url {
            Some(value) => format!(r#""{value}""#),
            None => "null".to_owned(),
        };
        format!(
            r#"{{"name":"{name}","size":{size},"digest":{digest},"browser_download_url":{url}}}"#
        )
    }

    #[test]
    fn a_digest_round_trips_through_text() {
        let digest = Digest::parse(&format!("sha256:{HEX}")).unwrap();
        assert_eq!(digest.to_hex(), HEX);
        assert_eq!(digest.to_string(), format!("sha256:{HEX}"));
        assert!(format!("{digest:?}").starts_with("sha256:"));
    }

    #[test]
    fn a_digest_needs_the_prefix_and_64_hex_characters() {
        assert!(Digest::parse(HEX).is_none(), "prefix missing");
        assert!(Digest::parse(&format!("sha256:{}", &HEX[..62])).is_none());
        assert!(Digest::parse(&format!("sha256:{}zz", &HEX[..62])).is_none());
        assert!(Digest::parse(&format!("md5:{HEX}")).is_none());
        assert!(Digest::parse(&format!("sha256:{}", "0".repeat(64))).is_some());
    }

    #[test]
    fn the_exact_asset_is_selected_and_others_ignored() {
        let release = release(&format!(
            "{},{}",
            asset(
                "installer.exe",
                128,
                Some(&format!("sha256:{HEX}")),
                Some("https://e/i")
            ),
            asset(
                "s3drive.exe",
                256,
                Some(&format!("sha256:{HEX}")),
                Some("https://e/s")
            )
        ));
        let spec = select(&release, "s3drive.exe", 1024).unwrap();
        assert_eq!(spec.name, "s3drive.exe");
        assert_eq!(spec.size, 256);
        assert_eq!(spec.url, "https://e/s");
    }

    #[test]
    fn a_missing_asset_is_named_in_the_error() {
        let release = release(&asset(
            "installer.exe",
            1,
            Some(&format!("sha256:{HEX}")),
            Some("https://e/i"),
        ));
        let error = select(&release, "s3drive.exe", 1024).unwrap_err();
        assert!(matches!(error, UpdateError::MissingAsset { name } if name == "s3drive.exe"));
    }

    #[test]
    fn a_duplicate_asset_name_is_refused() {
        let one = asset(
            "s3drive.exe",
            1,
            Some(&format!("sha256:{HEX}")),
            Some("https://e/a"),
        );
        let two = asset(
            "s3drive.exe",
            2,
            Some(&format!("sha256:{HEX}")),
            Some("https://e/b"),
        );
        let release = release(&format!("{one},{two}"));
        assert!(matches!(
            select(&release, "s3drive.exe", 1024).unwrap_err(),
            UpdateError::DuplicateAsset { count: 2, .. }
        ));
    }

    #[test]
    fn a_release_without_a_digest_fails_closed() {
        let release = release(&asset("s3drive.exe", 1, None, Some("https://e/s")));
        assert!(matches!(
            select(&release, "s3drive.exe", 1024).unwrap_err(),
            UpdateError::NoDigest { .. }
        ));
    }

    #[test]
    fn a_digest_that_is_not_sha256_fails_closed() {
        let release = release(&asset(
            "s3drive.exe",
            1,
            Some(&format!("blake3:{HEX}")),
            Some("https://e/s"),
        ));
        assert!(matches!(
            select(&release, "s3drive.exe", 1024).unwrap_err(),
            UpdateError::BadDigest { .. }
        ));
    }

    #[test]
    fn a_size_outside_the_cap_fails_closed() {
        let digest = Some(format!("sha256:{HEX}"));
        let doc = release(&asset(
            "s3drive.exe",
            0,
            digest.as_deref(),
            Some("https://e/s"),
        ));
        assert!(matches!(
            select(&doc, "s3drive.exe", 1024).unwrap_err(),
            UpdateError::BadAssetSize { size: 0, .. }
        ));
        let doc = release(&asset(
            "s3drive.exe",
            2048,
            digest.as_deref(),
            Some("https://e/s"),
        ));
        assert!(matches!(
            select(&doc, "s3drive.exe", 1024).unwrap_err(),
            UpdateError::BadAssetSize { size: 2048, .. }
        ));
    }

    #[test]
    fn a_missing_url_is_refused() {
        let release = release(&asset(
            "s3drive.exe",
            1,
            Some(&format!("sha256:{HEX}")),
            None,
        ));
        assert!(matches!(
            select(&release, "s3drive.exe", 1024).unwrap_err(),
            UpdateError::MissingDownloadUrl { .. }
        ));
    }
}
