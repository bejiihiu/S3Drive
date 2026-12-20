//! The transport seam.
//!
//! One trait, one request shape: the release check and the asset download both
//! need a blocking GET with headers and a streamed body, and nothing else. Tests
//! answer through [`HttpClient`] so no test touches the network.
//!
//! The token comes from the environment only. It is attached by the caller and
//! never logged — the error paths carry the URL, never the headers.

use std::io::Read;
use std::time::Duration;

use crate::error::UpdateError;

/// Environment variable carrying an optional GitHub token.
pub const TOKEN_ENV: &str = "S3DRIVE_UPDATE_TOKEN";

/// The only host a token is ever sent to.
pub const API_HOST: &str = "api.github.com";

/// `User-Agent` for every request; GitHub rejects one that is missing.
pub const USER_AGENT: &str = concat!("s3drive-updater/", env!("CARGO_PKG_VERSION"));

const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(30);
const READ_TIMEOUT: Duration = Duration::from_secs(60);

pub struct HttpRequest {
    pub url: String,
    pub headers: Vec<(String, String)>,
}

impl HttpRequest {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            headers: Vec::new(),
        }
    }

    #[must_use]
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }
}

pub struct HttpResponse {
    status: u16,
    body: Box<dyn Read + Send>,
}

impl HttpResponse {
    pub fn new(status: u16, body: impl Read + Send + 'static) -> Self {
        Self {
            status,
            body: Box::new(body),
        }
    }

    pub fn status(&self) -> u16 {
        self.status
    }

    /// The body as a reader. The caller enforces its own size limit while
    /// copying, so a hostile server cannot make us allocate without bound.
    pub fn reader(&mut self) -> &mut dyn Read {
        self.body.as_mut()
    }

    /// Read the body as UTF-8, refusing anything above `limit` bytes.
    pub fn text(&mut self, url: &str, limit: usize) -> Result<String, UpdateError> {
        let mut text = String::new();
        self.body
            .by_ref()
            .take(limit as u64 + 1)
            .read_to_string(&mut text)
            .map_err(|source| {
                UpdateError::io("could not read the response body from", url, source)
            })?;
        if text.len() > limit {
            return Err(UpdateError::ResponseTooLarge {
                url: url.to_owned(),
                limit,
            });
        }
        Ok(text)
    }
}

pub trait HttpClient: Send + Sync {
    fn get(&self, request: &HttpRequest) -> Result<HttpResponse, UpdateError>;
}

impl<T: HttpClient + ?Sized> HttpClient for std::sync::Arc<T> {
    fn get(&self, request: &HttpRequest) -> Result<HttpResponse, UpdateError> {
        (**self).get(request)
    }
}

/// The token from the environment, trimmed; empty means absent.
pub fn token_from_env() -> Option<String> {
    std::env::var(TOKEN_ENV)
        .ok()
        .map(|token| token.trim().to_owned())
        .filter(|token| !token.is_empty())
}

/// Attach the optional bearer token, and only where it belongs.
///
/// The token is accepted by `api.github.com` and by nothing else on our path:
/// an asset download goes to a `browser_download_url`, which redirects to a
/// release-asset host. Sending `Authorization` there proves nothing (the digest
/// is what makes the file trustworthy) and hands a credential to a second host
/// for no reason. So the header is added by host allow-list, not by "we have a
/// token".
#[must_use]
pub fn with_token(request: HttpRequest) -> HttpRequest {
    with_token_from(token_from_env().as_deref(), request)
}

/// [`with_token`] with the token supplied by the caller, which is what the
/// tests use so no test has to mutate the process environment.
#[must_use]
pub fn with_token_from(token: Option<&str>, request: HttpRequest) -> HttpRequest {
    match token {
        Some(token) if host_is_api(&request.url) => {
            request.header("Authorization", format!("Bearer {token}"))
        }
        _ => request,
    }
}

/// Whether a URL points at the GitHub API, the only host that may see a token.
pub fn host_is_api(url: &str) -> bool {
    host_of(url).is_some_and(|host| host == API_HOST)
}

/// Host of an absolute `https://` URL, lowercased, without userinfo or port.
fn host_of(url: &str) -> Option<String> {
    let rest = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("HTTPS://"))?;
    let authority = rest.split(['/', '?', '#']).next()?;
    let host = authority.rsplit('@').next()?.split(':').next()?.trim();
    if host.is_empty() {
        return None;
    }
    Some(host.to_ascii_lowercase())
}

/// The real client: blocking `ureq` over rustls.
///
/// `budget` bounds the whole exchange — connect, headers and body — so the
/// transport refuses to sit on a stalled peer even before the download loop
/// notices. The loop enforces the tighter per-asset deadline.
pub struct UreqClient {
    agent: ureq::Agent,
}

impl UreqClient {
    pub fn new() -> Self {
        Self::with_budget(Duration::from_secs(
            crate::config::DEFAULT_DOWNLOAD_TIMEOUT_SECS,
        ))
    }

    pub fn with_budget(budget: Duration) -> Self {
        let config = ureq::Agent::config_builder()
            .user_agent(USER_AGENT)
            .http_status_as_error(false)
            .https_only(true)
            .timeout_connect(Some(CONNECT_TIMEOUT))
            .timeout_recv_response(Some(RESPONSE_TIMEOUT))
            .timeout_recv_body(Some(budget))
            .timeout_global(Some(budget))
            .timeout_per_read(Some(READ_TIMEOUT))
            .build();
        Self {
            agent: config.into(),
        }
    }
}

impl Default for UreqClient {
    fn default() -> Self {
        Self::new()
    }
}

impl HttpClient for UreqClient {
    fn get(&self, request: &HttpRequest) -> Result<HttpResponse, UpdateError> {
        let mut builder = self.agent.get(request.url.as_str());
        for (name, value) in &request.headers {
            builder = builder.header(name.as_str(), value.as_str());
        }
        let response = builder.call().map_err(|error| UpdateError::Transport {
            url: request.url.clone(),
            message: error.to_string(),
        })?;
        let status = response.status().as_u16();
        Ok(HttpResponse {
            status,
            body: Box::new(response.into_body().into_reader()),
        })
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    #[test]
    fn a_header_is_kept_verbatim() {
        let request = HttpRequest::new("https://example.com")
            .header("Accept", "application/json")
            .header("X-Test", "1");
        assert_eq!(request.url, "https://example.com");
        assert_eq!(request.headers.len(), 2);
        assert_eq!(request.headers[0].0, "Accept");
        assert_eq!(request.headers[1].1, "1");
    }

    #[test]
    fn text_reads_a_small_body() {
        let mut response = HttpResponse::new(200, std::io::Cursor::new(b"{\"a\":1}".to_vec()));
        assert_eq!(response.text("https://x", 64).unwrap(), "{\"a\":1}");
    }

    #[test]
    fn text_refuses_a_body_above_the_limit() {
        let mut response = HttpResponse::new(200, std::io::Cursor::new(vec![b'a'; 100]));
        let error = response.text("https://x", 10).unwrap_err();
        assert!(matches!(
            error,
            UpdateError::ResponseTooLarge { limit: 10, .. }
        ));
    }

    #[test]
    fn the_status_comes_through_unchanged() {
        let response = HttpResponse::new(404, std::io::Cursor::new(Vec::new()));
        assert_eq!(response.status(), 404);
    }

    #[test]
    fn a_token_goes_to_the_api_host_and_nowhere_else() {
        let api = with_token_from(
            Some("secret"),
            HttpRequest::new("https://api.github.com/repos/x/y/releases/latest"),
        );
        assert!(
            api.headers
                .iter()
                .any(|(name, value)| name == "Authorization" && value == "Bearer secret"),
            "the API host authenticates the check"
        );

        for url in [
            "https://example.com/s3drive.exe",
            "https://objects.githubusercontent.com/a/b?token=1",
            "https://github.com/x/y/releases/download/v1/s3drive.exe",
            "http://api.github.com/repos/x/y/releases/latest",
            "https://api.github.com.evil.example/x",
        ] {
            let request = with_token_from(Some("secret"), HttpRequest::new(url));
            assert!(
                !request
                    .headers
                    .iter()
                    .any(|(name, _)| name == "Authorization"),
                "no credential to {url}"
            );
        }
    }

    #[test]
    fn without_a_token_nothing_is_added() {
        let request = with_token_from(None, HttpRequest::new("https://api.github.com/x"));
        assert!(request.headers.is_empty());
    }

    #[test]
    fn the_host_of_an_url_ignores_userinfo_path_and_port() {
        assert!(host_is_api("https://api.github.com/repos/x"));
        assert!(host_is_api("https://API.GITHUB.COM/x"));
        assert!(host_is_api("https://api.github.com:443/x"));
        assert!(!host_is_api("https://api.github.com@evil.example/x"));
        assert!(!host_is_api("https://example.com/api.github.com"));
        assert!(!host_is_api("api.github.com/x"));
    }
}
