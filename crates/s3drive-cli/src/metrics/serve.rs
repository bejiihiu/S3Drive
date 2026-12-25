//! The opt-in HTTP endpoint: `GET /metrics` on a socket this command opened.
//!
//! This is the one place in the binary that builds a runtime to answer
//! requests, and it only exists when `--serve` names an address. The runtime is
//! a current-thread one and the accept loop runs on the calling thread, so the
//! process gains no worker pool, no upkeep timer and nothing that wakes up
//! while nobody is scraping. `Ctrl+C` ends the loop and the command returns.
//!
//! Loopback is the default and the only address accepted without
//! `--allow-remote`: a scrape endpoint other machines can reach is an operator
//! decision, not a default one.

use std::future::Future;
use std::io;
use std::net::{SocketAddr, TcpListener as StdListener};
use std::time::Duration;

use s3drive_telemetry::metrics::Prometheus;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use super::enabled::scrape;
use crate::error::{CliError, Outcome};

/// What Prometheus expects back: the 0.0.4 text format the exporter renders.
const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// How long one request may take to arrive. A half-open connection must not
/// keep the loop from the next scrape; the timeout only runs while a request is
/// actually being answered.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// Serve the payload on `addr` until the console interrupts.
pub fn run(
    addr: SocketAddr,
    allow_remote: bool,
    recorder: Prometheus,
) -> Result<Outcome, CliError> {
    ensure_allowed(addr, allow_remote)?;
    let listener = bind(addr)?;
    let local = listener.local_addr().map_err(|error| {
        CliError::message(format!("the metrics endpoint has no address: {error}"))
    })?;
    say(&format!(
        "serving metrics on http://{local}/metrics (Ctrl+C to stop)\n"
    ));
    serve_until(listener, move || scrape(&recorder), std::future::pending())?;
    say("stopped serving metrics\n");
    Ok(Outcome::DONE)
}

/// The address rule, shared by every endpoint this binary can open: loopback
/// unless the operator said otherwise, and a sentence that says why.
pub fn ensure_allowed(addr: SocketAddr, allow_remote: bool) -> Result<(), CliError> {
    if !addr.ip().is_loopback() && !allow_remote {
        return Err(CliError::message(format!(
            "refusing to serve metrics on {addr}: that address is reachable from other \
             machines; use 127.0.0.1:<port>, or pass --allow-remote if that is what you mean"
        )));
    }
    Ok(())
}

/// Bind on the calling thread, so the address is known -- and a taken port is
/// an error -- before any loop starts.
pub fn bind(addr: SocketAddr) -> Result<StdListener, CliError> {
    let listener = StdListener::bind(addr)?;
    listener.set_nonblocking(true)?;
    Ok(listener)
}

/// Answer scrapes until `shutdown` resolves or the console interrupts.
///
/// Takes an already-bound listener and a plain closure for the payload: that is
/// what lets a test put a payload on an ephemeral port without installing a
/// process-wide recorder.
pub fn serve_until(
    listener: StdListener,
    render: impl Fn() -> String,
    shutdown: impl Future<Output = ()>,
) -> Result<(), CliError> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| {
            CliError::message(format!("the metrics runtime could not start: {error}"))
        })?;
    runtime.block_on(async move {
        let listener = TcpListener::from_std(listener)?;
        let interrupted = tokio::signal::ctrl_c();
        tokio::pin!(interrupted);
        tokio::pin!(shutdown);
        loop {
            tokio::select! {
                () = &mut shutdown => break,
                _ = &mut interrupted => break,
                accepted = listener.accept() => {
                    let (mut stream, _peer) = accepted?;
                    // a client that hangs up mid-request is not the endpoint's
                    // problem; the next scrape gets the next connection
                    let _ = answer(&mut stream, &render).await;
                }
            }
        }
        Ok(())
    })
}

/// Read one request, write one response, close.
async fn answer(stream: &mut TcpStream, render: &impl Fn() -> String) -> io::Result<()> {
    let mut request = [0u8; 2048];
    let read = match tokio::time::timeout(REQUEST_TIMEOUT, stream.read(&mut request)).await {
        Ok(bytes) => bytes?,
        // nothing arrived in time: hang up without an answer
        Err(_) => return Ok(()),
    };
    // only the request line matters, and it is the first one
    let head = String::from_utf8_lossy(&request[..read]);
    let mut parts = head.lines().next().unwrap_or_default().split_whitespace();
    let method = parts.next().unwrap_or_default();
    let path = parts.next().unwrap_or_default();
    let path = path.split('?').next().unwrap_or_default();

    let (status, content_type, body) = if method == "GET" && path == "/metrics" {
        (200u16, CONTENT_TYPE, render())
    } else {
        (
            404,
            "text/plain; charset=utf-8",
            "not found; scrape GET /metrics\n".to_owned(),
        )
    };
    let head = format!(
        "HTTP/1.1 {status} {}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n\
         Connection: close\r\n\r\n",
        reason(status),
        body.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(body.as_bytes()).await?;
    stream.flush().await?;
    let _ = stream.shutdown().await;
    Ok(())
}

fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        _ => "Not Found",
    }
}

/// Print one line and flush it: the command blocks right after, so an
/// unflushed line would look like it never started.
fn say(text: &str) {
    use std::io::Write as _;

    print!("{text}");
    let _ = std::io::stdout().flush();
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use std::io::{Read, Write};
    use std::net::TcpStream as StdStream;
    use std::time::Instant;

    use super::*;

    const PAYLOAD: &str = "# TYPE s3drive_cli_scrapes_total counter\ns3drive_cli_scrapes_total 1\n";

    /// How long the test waits for the endpoint to answer before calling it
    /// dead. Generous on purpose: a loaded CI box is still not a hang.
    const DEADLINE: Duration = Duration::from_secs(20);

    /// One request over a fresh connection, retrying the connect until the
    /// deadline: the listener is bound before the loop starts, so the first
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

    /// An ephemeral port, the real accept loop, one scrape and one stray path.
    #[test]
    fn a_scrape_gets_the_payload_in_the_exposition_format() {
        let listener = bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let server = std::thread::spawn(move || {
            serve_until(listener, || PAYLOAD.to_owned(), async move {
                let _ = stopped.await;
            })
        });

        let response = request(addr, "/metrics");
        assert!(
            response.starts_with("HTTP/1.1 200 OK"),
            "expected a 200, got:\n{response}"
        );
        assert!(
            response.contains("Content-Type: text/plain; version=0.0.4; charset=utf-8"),
            "a scraper keys on the exposition content type:\n{response}"
        );
        assert!(
            response.contains("# TYPE s3drive_cli_scrapes_total counter"),
            "the body must be the exposition payload:\n{response}"
        );
        assert!(
            response.ends_with(PAYLOAD),
            "the body must arrive whole and last:\n{response}"
        );

        let missing = request(addr, "/nope");
        assert!(
            missing.starts_with("HTTP/1.1 404"),
            "only /metrics is served, got:\n{missing}"
        );

        let _ = stop.send(());
        assert!(server.join().unwrap().is_ok(), "the loop must stop cleanly");
    }

    /// A wildcard address is a decision; without the flag it is a refusal with
    /// the reason in the sentence.
    #[test]
    fn a_public_address_needs_the_flag() {
        let recorder = super::super::enabled::recorder().unwrap();
        let error = run("0.0.0.0:0".parse().unwrap(), false, recorder.clone()).unwrap_err();
        assert!(error.to_string().contains("--allow-remote"), "{error}");
        assert!(error.to_string().contains("0.0.0.0"), "{error}");
    }
}
