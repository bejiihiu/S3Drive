//! Reading `/releases/latest` and deciding what the tag means.
//!
//! Minimal on purpose: only the fields the updater acts on are deserialized.
//! Everything else the API sends is ignored, so a schema addition upstream
//! cannot break the check.

use semver::Version;
use serde::Deserialize;

use crate::error::UpdateError;
use crate::http::{HttpClient, HttpRequest, USER_AGENT, with_token};

/// GitHub's published API version header; pinning it is what keeps the shape
/// of the payload stable.
pub const API_VERSION: &str = "2026-03-10";

/// A release document is tiny; anything near this is a hostile response.
const JSON_LIMIT: usize = 1024 * 1024;

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct Release {
    pub tag_name: String,
    #[serde(default)]
    pub draft: bool,
    #[serde(default)]
    pub prerelease: bool,
    #[serde(default)]
    pub assets: Vec<Asset>,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct Asset {
    pub name: String,
    #[serde(default)]
    pub size: u64,
    #[serde(default)]
    pub digest: Option<String>,
    #[serde(default)]
    pub browser_download_url: Option<String>,
}

impl Release {
    pub fn from_json(text: &str) -> Result<Self, UpdateError> {
        serde_json::from_str(text).map_err(|error| UpdateError::ReleaseJson {
            message: error.to_string(),
        })
    }

    /// The version the tag names, `v` prefix optional.
    pub fn version(&self) -> Result<Version, UpdateError> {
        let raw = self.tag_name.trim();
        let trimmed = raw
            .strip_prefix('v')
            .or_else(|| raw.strip_prefix('V'))
            .unwrap_or(raw);
        Version::parse(trimmed).map_err(|_| UpdateError::BadTag {
            tag: self.tag_name.clone(),
        })
    }

    /// `/latest` is supposed to skip these already; refusing them here means a
    /// future API change hands us nothing installable instead of a prerelease.
    pub fn ensure_installable(&self) -> Result<(), UpdateError> {
        if self.draft {
            return Err(UpdateError::UnusableRelease {
                tag: self.tag_name.clone(),
                kind: "draft",
            });
        }
        if self.prerelease {
            return Err(UpdateError::UnusableRelease {
                tag: self.tag_name.clone(),
                kind: "prerelease",
            });
        }
        Ok(())
    }
}

/// `GET /repos/{owner}/{repo}/releases/latest`.
///
/// 403 is reported as [`UpdateError::RateLimited`] and 404 as
/// [`UpdateError::NotFound`]; neither is ever confused with "up to date".
pub fn fetch_latest(
    client: &dyn HttpClient,
    owner: &str,
    repo: &str,
) -> Result<Release, UpdateError> {
    let url = format!("https://api.github.com/repos/{owner}/{repo}/releases/latest");
    let request = with_token(
        HttpRequest::new(url.clone())
            .header("User-Agent", USER_AGENT)
            .header("Accept", "application/vnd.github+json")
            .header("X-GitHub-Api-Version", API_VERSION),
    );
    let mut response = client.get(&request)?;
    match response.status() {
        200..=299 => {}
        403 => return Err(UpdateError::RateLimited { url }),
        404 => {
            return Err(UpdateError::NotFound {
                repo: format!("{owner}/{repo}"),
            });
        }
        status => return Err(UpdateError::HttpStatus { url, status }),
    }
    let text = response.text(&url, JSON_LIMIT)?;
    Release::from_json(&text)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::http::{HttpClient, HttpResponse};
    use std::sync::Mutex;

    struct FakeHttp {
        replies: Mutex<Vec<(u16, String)>>,
        seen: Mutex<Vec<HttpRequest>>,
    }

    impl FakeHttp {
        fn one(status: u16, body: &str) -> Self {
            Self {
                replies: Mutex::new(vec![(status, body.to_owned())]),
                seen: Mutex::new(Vec::new()),
            }
        }
    }

    impl HttpClient for FakeHttp {
        fn get(&self, request: &HttpRequest) -> Result<HttpResponse, UpdateError> {
            self.seen.lock().unwrap().push(HttpRequest {
                url: request.url.clone(),
                headers: request.headers.clone(),
            });
            let mut replies = self.replies.lock().unwrap();
            let (status, body) = if replies.len() > 1 {
                replies.remove(0)
            } else {
                replies.first().cloned().expect("a scripted reply")
            };
            Ok(HttpResponse::new(
                status,
                std::io::Cursor::new(body.into_bytes()),
            ))
        }
    }

    const RELEASE: &str = r#"{
        "tag_name": "v1.10.0",
        "draft": false,
        "prerelease": false,
        "name": "S3Drive 1.10.0",
        "assets": [
            {
                "name": "s3drive.exe",
                "size": 4096,
                "digest": "sha256:0000000000000000000000000000000000000000000000000000000000000000",
                "browser_download_url": "https://example.com/s3drive.exe"
            }
        ]
    }"#;

    #[test]
    fn parses_the_fields_the_updater_uses() {
        let release = Release::from_json(RELEASE).unwrap();
        assert_eq!(release.assets.len(), 1);
        assert_eq!(release.assets[0].name, "s3drive.exe");
        assert_eq!(release.assets[0].size, 4096);
    }

    #[test]
    fn a_v_prefixed_tag_becomes_a_version() {
        let release = Release::from_json(RELEASE).unwrap();
        assert_eq!(release.version().unwrap(), Version::new(1, 10, 0));
    }

    #[test]
    fn versions_compare_as_versions_not_strings() {
        let release = Release::from_json(RELEASE).unwrap();
        let version = release.version().unwrap();
        assert!(version > Version::parse("1.9.9").unwrap());
        assert!(version < Version::parse("1.10.1").unwrap());
    }

    #[test]
    fn a_tag_that_is_not_a_version_is_refused() {
        let release = Release::from_json(r#"{"tag_name":"nightly-2026-12-20"}"#).unwrap();
        assert!(matches!(
            release.version().unwrap_err(),
            UpdateError::BadTag { .. }
        ));
    }

    #[test]
    fn drafts_and_prereleases_are_not_installable() {
        let draft = Release::from_json(r#"{"tag_name":"v1.0.0","draft":true}"#).unwrap();
        assert!(matches!(
            draft.ensure_installable().unwrap_err(),
            UpdateError::UnusableRelease { kind: "draft", .. }
        ));
        let pre = Release::from_json(r#"{"tag_name":"v1.0.0-rc.1","prerelease":true}"#).unwrap();
        assert!(matches!(
            pre.ensure_installable().unwrap_err(),
            UpdateError::UnusableRelease {
                kind: "prerelease",
                ..
            }
        ));
    }

    #[test]
    fn the_request_carries_the_headers_github_expects() {
        let fake = FakeHttp::one(200, RELEASE);
        fetch_latest(&fake, "bejiihiu", "S3Drive").unwrap();
        let seen = fake.seen.lock().unwrap();
        let request = &seen[0];
        assert_eq!(
            request.url,
            "https://api.github.com/repos/bejiihiu/S3Drive/releases/latest"
        );
        let headers: Vec<(&str, &str)> = request
            .headers
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str()))
            .collect();
        assert!(headers.contains(&("Accept", "application/vnd.github+json")));
        assert!(headers.contains(&("X-GitHub-Api-Version", API_VERSION)));
        assert!(headers.iter().any(|(name, _)| *name == "User-Agent"));
    }

    #[test]
    fn a_403_is_rate_limited_and_not_an_empty_answer() {
        let fake = FakeHttp::one(403, r#"{"message":"API rate limit exceeded"}"#);
        let error = fetch_latest(&fake, "bejiihiu", "S3Drive").unwrap_err();
        assert!(matches!(error, UpdateError::RateLimited { .. }));
    }

    #[test]
    fn a_404_is_not_found() {
        let fake = FakeHttp::one(404, r#"{"message":"Not Found"}"#);
        let error = fetch_latest(&fake, "bejiihiu", "S3Drive").unwrap_err();
        assert!(matches!(error, UpdateError::NotFound { .. }));
    }

    #[test]
    fn any_other_status_keeps_its_code() {
        let fake = FakeHttp::one(500, "");
        let error = fetch_latest(&fake, "bejiihiu", "S3Drive").unwrap_err();
        assert!(matches!(error, UpdateError::HttpStatus { status: 500, .. }));
    }

    #[test]
    fn broken_json_is_an_error_not_an_empty_release() {
        let fake = FakeHttp::one(200, "not json");
        let error = fetch_latest(&fake, "bejiihiu", "S3Drive").unwrap_err();
        assert!(matches!(error, UpdateError::ReleaseJson { .. }));
    }
}
