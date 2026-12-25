//! Every way the updater refuses, with the sentence the caller gets.
//!
//! The rule behind the list: an update is applied only when every step is
//! proven. A missing digest, an unparsable tag, an over-size download, a
//! service that will not stop — each is its own variant, so the binary can
//! print something useful and a caller can tell "nothing new" (which is not an
//! error) from "could not tell" (which is).

use std::path::PathBuf;

use thiserror::Error;

#[derive(Debug, Error)]
pub enum UpdateError {
    /// GitHub answered 403. Almost always the anonymous rate limit, and never
    /// "you are up to date".
    #[error(
        "GitHub refused the request with 403 for {url}: the anonymous rate limit is 60 requests \
         an hour per address; set S3DRIVE_UPDATE_TOKEN to raise it"
    )]
    RateLimited { url: String },

    #[error("no published release for {repo} (GitHub answered 404)")]
    NotFound { repo: String },

    #[error("GitHub answered HTTP {status} for {url}")]
    HttpStatus { url: String, status: u16 },

    #[error("the request to {url} failed: {message}")]
    Transport { url: String, message: String },
    #[error("the response from {url} is larger than {limit} bytes; refusing to read it")]
    ResponseTooLarge { url: String, limit: usize },

    #[error("the release JSON did not parse: {message}")]
    ReleaseJson { message: String },

    #[error("release {tag} is a {kind} and is not offered to installed machines")]
    UnusableRelease { tag: String, kind: &'static str },

    #[error("release tag {tag:?} is not a semantic version")]
    BadTag { tag: String },

    #[error("the release lists {count} assets named {name}; refusing to guess which one is meant")]
    DuplicateAsset { name: String, count: usize },

    #[error("the release carries no asset named {name}; publish it as a bare file with a digest")]
    MissingAsset { name: String },

    #[error("asset {name} has no download URL")]
    MissingDownloadUrl { name: String },

    /// Fail closed: without a digest there is nothing to verify.
    #[error("asset {name} carries no digest; refusing to install a file that cannot be verified")]
    NoDigest { name: String },

    #[error("asset {name} has digest {digest:?}; only sha256:<64 hex characters> is accepted")]
    BadDigest { name: String, digest: String },

    #[error(
        "asset {name} reports {size} bytes; a zero size or one above the {limit} cap is refused"
    )]
    BadAssetSize { name: String, size: u64, limit: u64 },

    #[error("the download of {name} passed {limit} bytes and was stopped")]
    TooLarge { name: String, limit: u64 },

    #[error("the download of {name} did not finish within {timeout_ms} ms and was stopped")]
    DownloadTimeout { name: String, timeout_ms: u64 },

    #[error("the staging directory {path} is a link; refusing to write through it")]
    StagingLink { path: PathBuf },

    #[error("the download of {name} does not match its digest: expected {expected}, got {actual}")]
    DigestMismatch {
        name: String,
        expected: String,
        actual: String,
    },

    #[error("{action} {path}: {source}")]
    Io {
        action: String,
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

    #[error("install manifest {path}: {message}")]
    Manifest { path: PathBuf, message: String },

    #[error("update state {path}: {message}")]
    State { path: PathBuf, message: String },

    #[error("{version} is already installed; nothing to apply")]
    AlreadyInstalled { version: String },

    #[error(
        "the update to {version} is on disk but could not be recorded: {detail}. The next check \
         will offer it again; fix the state file or run `s3drive setup repair`"
    )]
    StateNotRecorded { version: String, detail: String },

    #[error("updater configuration {path}: {message}")]
    Config { path: PathBuf, message: String },

    /// A drive is still mounted, so the image on disk is still in use:
    /// `ReplaceFileW` would fail on it.
    #[error(
        "a drive is still mounted: {detail}. An update replaces the executable every mount runs \
         from, so the drives have to come down first"
    )]
    MountInUse { detail: String },

    #[error("service control: {message}")]
    Service { message: String },

    #[error(
        "the {name} service did not reach {wanted} within {timeout_secs}s (last state: {last})"
    )]
    ServiceTimeout {
        name: String,
        wanted: &'static str,
        timeout_secs: u64,
        last: String,
    },

    #[error("replacing {path} failed with Windows error {code}")]
    Replace { path: PathBuf, code: u32 },

    #[error("the new binary failed its health check: {detail}")]
    Unhealthy { detail: String },

    #[error(
        "the update to {version} failed its health check and was rolled back: {detail}. The \
         previous binary is back in place"
    )]
    RolledBack { version: String, detail: String },

    #[error(
        "the update failed and the rollback did not complete: {detail}. The installation needs \
         attention: run `s3drive setup repair`, then start the service again"
    )]
    RollbackFailed { detail: String },

    #[error(
        "applying an update needs an elevated console: {detail}. Start the updater from an \
         administrator prompt, or let the installer run it"
    )]
    NotElevated { detail: String },

    #[error("could not run {program}: {source}")]
    Spawn {
        program: String,
        #[source]
        source: std::io::Error,
    },

    #[error("{program} did not answer within {timeout_ms} ms; the process was killed")]
    HealthTimeout { program: String, timeout_ms: u64 },

    #[error("{what} runs on Windows only")]
    Platform { what: &'static str },
}

impl UpdateError {
    pub fn io(action: impl Into<String>, path: impl Into<PathBuf>, source: std::io::Error) -> Self {
        Self::Io {
            action: action.into(),
            path: path.into(),
            source,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_rate_limit_says_what_to_do_about_it() {
        let error = UpdateError::RateLimited {
            url: "https://api.github.com/x".to_owned(),
        };
        let text = error.to_string();
        assert!(text.contains("403"), "{text}");
        assert!(text.contains("S3DRIVE_UPDATE_TOKEN"), "{text}");
    }

    #[test]
    fn the_io_helper_keeps_the_path() {
        let error = UpdateError::io(
            "could not read",
            "C:/x/y",
            std::io::Error::from(std::io::ErrorKind::NotFound),
        );
        let text = error.to_string();
        assert!(text.contains("could not read"), "{text}");
        assert!(text.contains("C:/x/y"), "{text}");
    }
}
