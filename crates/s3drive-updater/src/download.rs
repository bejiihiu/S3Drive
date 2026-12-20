//! Streaming a verified asset into a staging directory.
//!
//! The file is written as `<name>.part`, hashed while it travels, and only
//! renamed to `<name>` once the digest matches. A mismatch removes the partial
//! file: the staging directory never holds bytes the updater has not proved.
//!
//! Time is bounded as well as size: the caller passes a budget, the copy loop
//! checks it between reads, and a server that trickles bytes cannot keep the
//! apply alive past the deadline.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use sha2::{Digest as _, Sha256};

use crate::asset::{AssetSpec, Digest};
use crate::error::UpdateError;
use crate::http::{HttpClient, HttpRequest, USER_AGENT, with_token};

const CHUNK: usize = 64 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedFile {
    pub path: PathBuf,
    pub bytes: u64,
    pub digest: Digest,
}

/// Create the staging directory and prove it is a plain directory.
///
/// A junction or symlink planted where `.staging` belongs would make the
/// updater write the download wherever the link points and then swap that file
/// in. The check runs after the directory exists, because `create_dir_all`
/// happily creates subdirectories through a link.
pub fn prepare(directory: &Path) -> Result<(), UpdateError> {
    std::fs::create_dir_all(directory)
        .map_err(|source| UpdateError::io("could not create", directory, source))?;
    match is_link(directory) {
        Ok(true) => Err(UpdateError::StagingLink {
            path: directory.to_path_buf(),
        }),
        Ok(false) => Ok(()),
        Err(source) => Err(UpdateError::io("could not inspect", directory, source)),
    }
}

/// Whether the path is a link (any platform) or a reparse point (Windows
/// junctions are reparse points without being symlinks).
fn is_link(path: &Path) -> std::io::Result<bool> {
    let metadata = std::fs::symlink_metadata(path)?;
    if metadata.file_type().is_symlink() {
        return Ok(true);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
        Ok(metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0)
    }
    #[cfg(not(windows))]
    {
        Ok(false)
    }
}

/// Re-hash a staged file and compare it with the release's digest.
///
/// Called immediately before the swap: between the download and the
/// `ReplaceFileW` the file sits in a directory other processes can write to,
/// and the digest is the only statement about whose bytes are in it.
pub fn verify_staged(path: &Path, asset: &AssetSpec) -> Result<Digest, UpdateError> {
    let file = std::fs::File::open(path)
        .map_err(|source| UpdateError::io("could not open", path, source))?;
    let (digest, bytes) = digest_of(file, asset.size, path, &asset.name)?;
    if digest != asset.digest {
        return Err(UpdateError::DigestMismatch {
            name: asset.name.clone(),
            expected: asset.digest.to_string(),
            actual: digest.to_string(),
        });
    }
    debug_assert_eq!(bytes, asset.size, "the size check above is the guard");
    Ok(digest)
}

/// Hash a reader, refusing more than `limit` bytes.
fn digest_of(
    mut reader: impl std::io::Read,
    limit: u64,
    path: &Path,
    name: &str,
) -> Result<(Digest, u64), UpdateError> {
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; CHUNK];
    let mut total: u64 = 0;
    loop {
        let read = reader
            .read(&mut buffer)
            .map_err(|source| UpdateError::io("could not read", path, source))?;
        if read == 0 {
            break;
        }
        total = total.saturating_add(read as u64);
        if total > limit {
            return Err(UpdateError::TooLarge {
                name: name.to_owned(),
                limit,
            });
        }
        hasher.update(&buffer[..read]);
    }
    let finished = hasher.finalize();
    let mut bytes = [0u8; 32];
    bytes.copy_from_slice(&finished[..]);
    Ok((Digest::from_bytes(bytes), total))
}

/// Download `asset` into `directory` and verify it before returning the path.
///
/// `budget` bounds the transfer: when it runs out the partial file is removed
/// and [`UpdateError::DownloadTimeout`] is returned.
pub fn stage(
    client: &dyn HttpClient,
    asset: &AssetSpec,
    directory: &Path,
    budget: Duration,
) -> Result<StagedFile, UpdateError> {
    prepare(directory)?;

    let part = directory.join(format!("{}.part", asset.name));
    let landed = directory.join(&asset.name);

    let request = with_token(
        HttpRequest::new(asset.url.clone())
            .header("User-Agent", USER_AGENT)
            .header("Accept", "application/octet-stream"),
    );
    let mut response = client.get(&request)?;
    match response.status() {
        200..=299 => {}
        status => {
            return Err(UpdateError::HttpStatus {
                url: asset.url.clone(),
                status,
            });
        }
    }

    let outcome = write_and_hash(&mut response, &part, asset, budget);
    match outcome {
        Ok((digest, bytes)) => {
            std::fs::rename(&part, &landed)
                .map_err(|source| UpdateError::io("could not rename", &part, source))?;
            Ok(StagedFile {
                path: landed,
                bytes,
                digest,
            })
        }
        Err(error) => {
            // a partial download is litter, not a rollback candidate
            let _ = std::fs::remove_file(&part);
            Err(error)
        }
    }
}

/// Copy the body to `part`, hashing as it goes, and compare only when the whole
/// file is on disk. The deadline is checked between reads, so a body that never
/// ends is stopped by time as well as by the declared size.
fn write_and_hash(
    response: &mut crate::http::HttpResponse,
    part: &Path,
    asset: &AssetSpec,
    budget: Duration,
) -> Result<(Digest, u64), UpdateError> {
    let mut file = std::fs::File::create(part)
        .map_err(|source| UpdateError::io("could not create", part, source))?;
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; CHUNK];
    let mut total: u64 = 0;
    let deadline = Instant::now() + budget;

    loop {
        let read = response
            .reader()
            .read(&mut buffer)
            .map_err(|source| UpdateError::io("could not read the download into", part, source))?;
        if read == 0 {
            break;
        }
        total = total.saturating_add(read as u64);
        if total > asset.size {
            return Err(UpdateError::TooLarge {
                name: asset.name.clone(),
                limit: asset.size,
            });
        }
        hasher.update(&buffer[..read]);
        file.write_all(&buffer[..read])
            .map_err(|source| UpdateError::io("could not write", part, source))?;
        if Instant::now() >= deadline {
            return Err(UpdateError::DownloadTimeout {
                name: asset.name.clone(),
                timeout_ms: budget.as_millis() as u64,
            });
        }
    }

    file.sync_all()
        .map_err(|source| UpdateError::io("could not flush", part, source))?;
    drop(file);

    let finished = hasher.finalize();
    let mut bytes = [0u8; 32];
    bytes.copy_from_slice(&finished[..]);
    let digest = Digest::from_bytes(bytes);

    if digest != asset.digest {
        return Err(UpdateError::DigestMismatch {
            name: asset.name.clone(),
            expected: asset.digest.to_string(),
            actual: digest.to_string(),
        });
    }
    Ok((digest, total))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;
    use crate::http::{HttpClient, HttpResponse};
    use std::sync::Mutex;

    struct FakeHttp {
        status: u16,
        body: Vec<u8>,
        seen: Mutex<Vec<HttpRequest>>,
    }

    impl FakeHttp {
        fn new(status: u16, body: &[u8]) -> Self {
            Self {
                status,
                body: body.to_vec(),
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
            Ok(HttpResponse::new(
                self.status,
                std::io::Cursor::new(self.body.clone()),
            ))
        }
    }

    fn sha256_of(bytes: &[u8]) -> Digest {
        let mut hasher = Sha256::new();
        hasher.update(bytes);
        let finished = hasher.finalize();
        let mut digest = [0u8; 32];
        digest.copy_from_slice(&finished[..]);
        Digest::from_bytes(digest)
    }

    fn spec(digest: Digest, size: u64) -> AssetSpec {
        AssetSpec {
            name: "s3drive.exe".to_owned(),
            url: "https://example.com/s3drive.exe".to_owned(),
            size,
            digest,
        }
    }

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("s3drive-updater-download-{name}"));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    /// A budget no test download comes close to.
    const GENEROUS: Duration = Duration::from_secs(600);

    #[test]
    fn a_verified_download_lands_under_its_own_name() {
        let dir = temp_dir("ok");
        let body = b"a tiny binary".to_vec();
        let asset = spec(sha256_of(&body), body.len() as u64);
        let http = FakeHttp::new(200, &body);
        let staged = stage(&http, &asset, &dir, GENEROUS).unwrap();

        assert_eq!(std::fs::read(&staged.path).unwrap(), body);
        assert_eq!(staged.digest, asset.digest);
        assert!(staged.path.ends_with("s3drive.exe"));
        assert!(!dir.join("s3drive.exe.part").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn one_corrupted_byte_is_refused_and_leaves_nothing_behind() {
        let dir = temp_dir("corrupt");
        let body = b"a tiny binary".to_vec();
        let asset = spec(sha256_of(&body), body.len() as u64);
        let mut corrupted = body.clone();
        corrupted[0] ^= 0xff;
        let http = FakeHttp::new(200, &corrupted);

        let error = stage(&http, &asset, &dir, GENEROUS).unwrap_err();
        assert!(matches!(error, UpdateError::DigestMismatch { .. }));
        assert!(!dir.join("s3drive.exe").exists());
        assert!(!dir.join("s3drive.exe.part").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_body_longer_than_the_declared_size_is_stopped() {
        let dir = temp_dir("too-large");
        let body = vec![0u8; 4096];
        let asset = spec(sha256_of(&body), 64);
        let http = FakeHttp::new(200, &body);

        let error = stage(&http, &asset, &dir, GENEROUS).unwrap_err();
        assert!(matches!(error, UpdateError::TooLarge { limit: 64, .. }));
        assert!(!dir.join("s3drive.exe.part").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_non_2xx_answer_never_touches_the_staging_directory() {
        let dir = temp_dir("status");
        let body = b"nope".to_vec();
        let asset = spec(sha256_of(&body), body.len() as u64);
        let http = FakeHttp::new(404, &body);

        let error = stage(&http, &asset, &dir, GENEROUS).unwrap_err();
        assert!(matches!(error, UpdateError::HttpStatus { status: 404, .. }));
        assert!(!dir.join("s3drive.exe").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Sends one byte per read, slowly, and never reaches the end on its own
    /// within any test deadline.
    struct Trickle {
        remaining: usize,
        pause: Duration,
    }

    impl std::io::Read for Trickle {
        fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
            if self.remaining == 0 || buffer.is_empty() {
                return Ok(0);
            }
            std::thread::sleep(self.pause);
            self.remaining -= 1;
            buffer[0] = b'x';
            Ok(1)
        }
    }

    #[test]
    fn a_body_that_trickles_is_stopped_by_the_deadline() {
        let dir = temp_dir("trickle");
        std::fs::create_dir_all(&dir).unwrap();
        let asset = spec(sha256_of(b"whatever"), 1_000_000);
        let trickle = Trickle {
            remaining: 1_000_000,
            pause: Duration::from_millis(20),
        };
        let mut response = crate::http::HttpResponse::new(200, trickle);
        let part = dir.join("s3drive.exe.part");
        let started = std::time::Instant::now();

        let error =
            write_and_hash(&mut response, &part, &asset, Duration::from_millis(100)).unwrap_err();

        assert!(
            matches!(
                error,
                UpdateError::DownloadTimeout {
                    timeout_ms: 100,
                    ..
                }
            ),
            "{error}"
        );
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "stopped on the deadline, not on the size: {:?}",
            started.elapsed()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_download_carries_a_user_agent_and_no_credential() {
        let dir = temp_dir("headers");
        let body = b"x".to_vec();
        let asset = spec(sha256_of(&body), 1);
        let http = FakeHttp::new(200, &body);
        stage(&http, &asset, &dir, GENEROUS).unwrap();
        let seen = http.seen.lock().unwrap();
        assert!(
            seen[0].headers.iter().any(|(name, _)| name == "User-Agent"),
            "GitHub refuses a request without a user agent"
        );
        assert!(
            !seen[0]
                .headers
                .iter()
                .any(|(name, _)| name == "Authorization"),
            "the asset host is not the API host; the digest is what proves the file"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    // ---- the staging directory ---------------------------------------------

    /// A real reparse point: a junction on Windows (no elevation needed), a
    /// directory symlink elsewhere.
    fn make_link(link: &Path, target: &Path) -> std::io::Result<()> {
        #[cfg(windows)]
        {
            let status = std::process::Command::new("cmd")
                .args(["/c", "mklink", "/J"])
                .arg(link)
                .arg(target)
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .status()?;
            if status.success() {
                Ok(())
            } else {
                Err(std::io::Error::other("mklink /J failed"))
            }
        }
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(target, link)
        }
    }

    #[test]
    fn a_staging_directory_that_is_a_link_is_refused() {
        let dir = temp_dir("linked");
        let elsewhere = temp_dir("linked-target");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::create_dir_all(&elsewhere).unwrap();
        let staging = dir.join("staging");
        if make_link(&staging, &elsewhere).is_err() {
            // no privilege to plant a link: nothing to prove on this host
            eprintln!("skipping: this host cannot create a directory link");
            let _ = std::fs::remove_dir_all(&dir);
            let _ = std::fs::remove_dir_all(&elsewhere);
            return;
        }

        let error = prepare(&staging).unwrap_err();

        assert!(matches!(error, UpdateError::StagingLink { .. }), "{error}");
        assert!(
            std::fs::read_dir(&elsewhere).unwrap().next().is_none(),
            "nothing is written through the link"
        );
        let _ = std::fs::remove_dir(&staging);
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&elsewhere);
    }

    #[test]
    fn a_plain_staging_directory_is_accepted() {
        let dir = temp_dir("plain");
        let staging = dir.join("staging");
        prepare(&staging).unwrap();
        assert!(staging.is_dir());
        // idempotent: a second prepare on an existing directory is fine
        prepare(&staging).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    // ---- the second look at the staged bytes -------------------------------

    #[test]
    fn a_staged_file_that_still_matches_is_accepted() {
        let dir = temp_dir("verify-ok");
        prepare(&dir).unwrap();
        let body = b"the new binary".to_vec();
        let asset = spec(sha256_of(&body), body.len() as u64);
        let landed = dir.join("s3drive.exe");
        std::fs::write(&landed, &body).unwrap();

        assert_eq!(verify_staged(&landed, &asset).unwrap(), asset.digest);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_staged_file_rewritten_after_the_download_is_refused() {
        let dir = temp_dir("verify-swapped");
        prepare(&dir).unwrap();
        let body = b"the new binary".to_vec();
        let asset = spec(sha256_of(&body), body.len() as u64);
        let landed = dir.join("s3drive.exe");
        std::fs::write(&landed, &body).unwrap();
        // what an attacker with write access to staging does between the
        // download and the swap; same length, so only the digest can tell
        std::fs::write(&landed, b"the old binary").unwrap();

        let error = verify_staged(&landed, &asset).unwrap_err();

        assert!(
            matches!(error, UpdateError::DigestMismatch { .. }),
            "{error}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_staged_file_that_grew_past_the_declared_size_is_refused() {
        let dir = temp_dir("verify-grown");
        prepare(&dir).unwrap();
        let asset = spec(sha256_of(b"short"), 4);
        let landed = dir.join("s3drive.exe");
        std::fs::write(&landed, b"much longer than four").unwrap();

        let error = verify_staged(&landed, &asset).unwrap_err();

        assert!(
            matches!(error, UpdateError::TooLarge { limit: 4, .. }),
            "{error}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
