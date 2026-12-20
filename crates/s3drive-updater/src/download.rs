//! Streaming a verified asset into a staging directory.
//!
//! The file is written as `<name>.part`, hashed while it travels, and only
//! renamed to `<name>` once the digest matches. A mismatch removes the partial
//! file: the staging directory never holds bytes the updater has not proved.

use std::io::Write;
use std::path::{Path, PathBuf};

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

/// Download `asset` into `directory` and verify it before returning the path.
pub fn stage(
    client: &dyn HttpClient,
    asset: &AssetSpec,
    directory: &Path,
) -> Result<StagedFile, UpdateError> {
    std::fs::create_dir_all(directory)
        .map_err(|source| UpdateError::io("could not create", directory, source))?;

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

    let outcome = write_and_hash(&mut response, &part, asset);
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
/// file is on disk.
fn write_and_hash(
    response: &mut crate::http::HttpResponse,
    part: &Path,
    asset: &AssetSpec,
) -> Result<(Digest, u64), UpdateError> {
    let mut file = std::fs::File::create(part)
        .map_err(|source| UpdateError::io("could not create", part, source))?;
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; CHUNK];
    let mut total: u64 = 0;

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

    #[test]
    fn a_verified_download_lands_under_its_own_name() {
        let dir = temp_dir("ok");
        let body = b"a tiny binary".to_vec();
        let asset = spec(sha256_of(&body), body.len() as u64);
        let http = FakeHttp::new(200, &body);
        let staged = stage(&http, &asset, &dir).unwrap();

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

        let error = stage(&http, &asset, &dir).unwrap_err();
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

        let error = stage(&http, &asset, &dir).unwrap_err();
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

        let error = stage(&http, &asset, &dir).unwrap_err();
        assert!(matches!(error, UpdateError::HttpStatus { status: 404, .. }));
        assert!(!dir.join("s3drive.exe").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_download_carries_a_user_agent_and_no_credential() {
        let dir = temp_dir("headers");
        let body = b"x".to_vec();
        let asset = spec(sha256_of(&body), 1);
        let http = FakeHttp::new(200, &body);
        stage(&http, &asset, &dir).unwrap();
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
}
