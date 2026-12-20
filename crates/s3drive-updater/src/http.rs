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

/// Attach the optional bearer token. Callers build on this instead of reading
/// the environment themselves, so a token is never accidentally written down.
#[must_use]
pub fn with_token(request: HttpRequest) -> HttpRequest {
    match token_from_env() {
        Some(token) => request.header("Authorization", format!("Bearer {token}")),
        None => request,
    }
}

/// The real client: blocking `ureq` over rustls.
pub struct UreqClient {
    agent: ureq::Agent,
}

impl UreqClient {
    pub fn new() -> Self {
        let config = ureq::Agent::config_builder()
            .user_agent(USER_AGENT)
            .http_status_as_error(false)
            .https_only(true)
            .timeout_connect(Some(CONNECT_TIMEOUT))
            .timeout_recv_response(Some(RESPONSE_TIMEOUT))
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
}
