//! The scrape endpoint a long-running command (a mount) keeps open while it
//! works.
//!
//! `s3drive metrics --serve` answers scrapes on the thread that asked for them;
//! `s3drive mount` cannot - that thread parks on the volume's stop events - so
//! the same accept loop is put on one named thread instead. That thread is the
//! **only** thing this module starts, it exists only when the operator asked
//! for an endpoint with `--metrics-listen`, and it goes away with the command:
//! the listener is bound here (so a taken port fails before a drive letter
//! appears), the loop watches a shutdown signal, and [`Endpoint::shutdown`]
//! joins it.
//!
//! Without the signal the loop would outlive the mount and keep an idle
//! runtime alive, which is exactly the background thread this binary refuses to
//! leave behind.

use std::net::SocketAddr;
use std::thread::JoinHandle;

use tokio::sync::oneshot;

use super::{enabled, serve};
use crate::error::CliError;

/// A scrape endpoint running on its own thread.
///
/// Dropping it stops the thread: a mount that fails after the endpoint came up
/// has nothing to hand back by hand, so the cleanup cannot depend on somebody
/// writing it.
#[derive(Debug)]
pub struct Endpoint {
    addr: SocketAddr,
    stop: Option<oneshot::Sender<()>>,
    thread: Option<JoinHandle<Result<(), CliError>>>,
}

impl Endpoint {
    /// Where the endpoint actually listens (the port is real even when the
    /// request was `:0`).
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Stop the endpoint and wait for its thread.
    ///
    /// # Errors
    ///
    /// the accept loop ended with an error, or the thread panicked.
    pub fn shutdown(mut self) -> Result<(), CliError> {
        self.stop_and_join()
    }

    fn stop_and_join(&mut self) -> Result<(), CliError> {
        if let Some(stop) = self.stop.take() {
            // a closed receiver means the loop already ended on its own
            let _ = stop.send(());
        }
        let Some(thread) = self.thread.take() else {
            return Ok(());
        };
        thread
            .join()
            .map_err(|_| CliError::message("the metrics endpoint thread panicked"))?
    }
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        // the caller asked for a full answer already where it cared; here the
        // only job is to not leave the thread behind
        let _ = self.stop_and_join();
    }
}

/// Bind `addr` and answer `GET /metrics` from this process's recorder on a
/// thread of its own.
///
/// # Errors
///
/// a non-loopback address without `allow_remote`, an address that cannot be
/// bound, a recorder that will not install, or a thread that will not start.
pub fn serve_in_background(addr: SocketAddr, allow_remote: bool) -> Result<Endpoint, CliError> {
    serve::ensure_allowed(addr, allow_remote)?;
    let recorder = enabled::recorder()?;
    let listener = serve::bind(addr)?;
    let addr = listener.local_addr().map_err(|error| {
        CliError::message(format!("the metrics endpoint has no address: {error}"))
    })?;
    let (stop, told) = oneshot::channel();
    let thread = std::thread::Builder::new()
        .name("s3drive-metrics".to_owned())
        .spawn(move || {
            serve::serve_until(listener, move || enabled::scrape(&recorder), async move {
                // the sender going away is the same stop as a pressed Ctrl+C
                let _ = told.await;
            })
        })
        .map_err(|error| {
            CliError::message(format!(
                "the metrics endpoint thread did not start: {error}"
            ))
        })?;
    Ok(Endpoint {
        addr,
        stop: Some(stop),
        thread: Some(thread),
    })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use std::io::{Read, Write};
    use std::net::TcpStream as StdStream;
    use std::time::{Duration, Instant};

    use super::*;

    /// How long a test waits for the endpoint before calling it dead.
    const DEADLINE: Duration = Duration::from_secs(20);

    /// One request over a fresh connection, retrying the connect until the
    /// deadline: the listener is bound before the thread starts, so the first
    /// attempt normally wins and the retry only covers scheduling.
    fn request(addr: SocketAddr, path: &str) -> String {
        let deadline = Instant::now() + DEADLINE;
        let mut last = None;
        while Instant::now() < deadline {
            match StdStream::connect_timeout(&addr, Duration::from_millis(500)) {
                Ok(mut stream) => {
                    stream.set_read_timeout(Some(DEADLINE)).unwrap();
                    let request =
                        format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
                    stream.write_all(request.as_bytes()).unwrap();
                    let mut response = String::new();
                    stream.read_to_string(&mut response).unwrap();
                    return response;
                }
                Err(error) => {
                    last = Some(error);
                    std::thread::sleep(Duration::from_millis(20));
                }
            }
        }
        panic!("the metrics endpoint never accepted a connection: {last:?}");
    }

    /// The endpoint answers with this process's samples - the ones a live mount
    /// would be recording - and its thread is gone once it is shut down.
    #[test]
    fn a_background_endpoint_serves_the_live_registry_and_stops() {
        let endpoint = serve_in_background("127.0.0.1:0".parse().unwrap(), false).unwrap();
        let addr = endpoint.local_addr();
        // a sample taken after the recorder exists is what a mounted volume
        // would be pushing all along
        s3drive_telemetry::metrics::Metrics::new().fs_open();

        let response = request(addr, "/metrics");
        assert!(
            response.starts_with("HTTP/1.1 200 OK"),
            "expected a 200, got:\n{response}"
        );
        assert!(
            response.contains("text/plain; version=0.0.4"),
            "a scraper keys on the exposition content type:\n{response}"
        );
        assert!(
            response.contains("s3drive_fs_opens_total"),
            "the payload must carry the engine's counters:\n{response}"
        );

        endpoint.shutdown().unwrap();
        let gone = StdStream::connect_timeout(&addr, Duration::from_millis(500));
        assert!(
            gone.is_err(),
            "a shut-down endpoint must not keep the port open"
        );
    }

    /// A wildcard address is a decision the operator makes, not a default.
    #[test]
    fn a_public_address_needs_the_flag() {
        let error = serve_in_background("0.0.0.0:0".parse().unwrap(), false).unwrap_err();
        assert!(error.to_string().contains("--allow-remote"), "{error}");
        assert!(error.to_string().contains("0.0.0.0"), "{error}");
    }
}
