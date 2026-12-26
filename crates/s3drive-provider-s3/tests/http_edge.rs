//! Wire-level behaviour of the adapter against a real local HTTP endpoint:
//! a body that is larger than the request asked for, a 3xx answer, and a
//! member that accepts the connection and never answers. These are the three
//! places where a hostile S3-compatible endpoint could otherwise make the
//! adapter read without a bound, follow a redirect, or wait forever.
//!
//! The server here is a tiny hand-rolled TCP listener that answers just
//! enough HTTP for the SDK client; it counts requests and bytes it managed to
//! write, which is what the assertions pin.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use s3drive_core::{ByteRange, ObjectKey, ReadCondition};
use s3drive_provider_s3::S3Store;
use s3drive_storage::{DeleteRequest, GetRangeRequest, HeadRequest, ObjectStore, StorageError};
use s3drive_utils::RetryPolicy;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;

fn config(endpoint: &str) -> s3drive_provider_s3::S3StoreConfig {
    s3drive_provider_s3::S3StoreConfig::new("test-bucket")
        .with_region("us-east-1")
        .with_endpoint_url(endpoint)
        .with_force_path_style(true)
        .with_static_credentials("AKIAFAKEFAKEFAKEFAKE", "fake-secret-for-tests", None)
        // one attempt: these tests count requests, and a retry budget would
        // turn one hostile answer into several
        .with_retry_policy(RetryPolicy {
            max_attempts: 1,
            ..RetryPolicy::default()
        })
}

fn store(endpoint: &str) -> S3Store {
    config(endpoint).build().unwrap()
}

/// Start a local TCP server. The handler is invoked once per accepted
/// connection with the connection and the 1-based request number; the
/// returned counter is the number of accepted requests.
async fn spawn_server<F, Fut>(handler: F) -> (String, Arc<AtomicUsize>)
where
    F: Fn(TcpStream, usize) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let hits = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&hits);
    tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                return;
            };
            let number = counter.fetch_add(1, Ordering::SeqCst) + 1;
            let future = handler(socket, number);
            tokio::spawn(future);
        }
    });
    (endpoint, hits)
}

#[allow(dead_code)]
struct RequestHead {
    #[allow(dead_code)]
    method: String,
    #[allow(dead_code)]
    target: String,
    headers: HashMap<String, String>,
}

#[allow(dead_code)]
impl RequestHead {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).map(String::as_str)
    }
}

async fn read_head(socket: &mut TcpStream) -> std::io::Result<RequestHead> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let position = loop {
        if let Some(position) = buf.windows(4).position(|window| window == b"\r\n\r\n") {
            break position;
        }
        let read = socket.read(&mut chunk).await?;
        if read == 0 {
            return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof));
        }
        buf.extend_from_slice(&chunk[..read]);
    };
    let text = String::from_utf8_lossy(&buf[..position]).to_string();
    let mut lines = text.split("\r\n");
    let mut request_line = lines.next().unwrap_or_default().split(' ');
    let method = request_line.next().unwrap_or_default().to_owned();
    let target = request_line.next().unwrap_or_default().to_owned();
    let mut headers = HashMap::new();
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_owned());
        }
    }
    Ok(RequestHead {
        method,
        target,
        headers,
    })
}

async fn write_raw(socket: &mut TcpStream, response: &[u8]) -> std::io::Result<()> {
    socket.write_all(response).await?;
    socket.flush().await
}

fn key(raw: &str) -> ObjectKey {
    ObjectKey::new(raw).unwrap()
}

fn closed_range(start: u64, len: u64) -> ByteRange {
    ByteRange::from_start_len(start, len).unwrap()
}

fn provider_code(error: &StorageError) -> Option<&str> {
    match error {
        StorageError::Provider { code, .. } => code.as_deref(),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// M1: a body larger than the request can never be materialised
// ---------------------------------------------------------------------------

#[tokio::test]
async fn announced_content_length_over_the_requested_range_is_refused_before_the_body() {
    let (endpoint, _hits) = spawn_server(|mut socket, _| async move {
        let _ = read_head(&mut socket).await;
        let head = "HTTP/1.1 206 Partial Content\r\n\
                    Content-Range: bytes 0-4095/8192\r\n\
                    Content-Length: 10737418240\r\n\
                    ETag: \"e1\"\r\n\
                    Connection: close\r\n\r\n";
        let _ = write_raw(&mut socket, head.as_bytes()).await;
        // no body: an adapter that reads it would hang here until the outer
        // timeout fires
        tokio::time::sleep(Duration::from_secs(10)).await;
    })
    .await;
    let store = store(&endpoint);
    let request = GetRangeRequest::new(key("range.bin"), closed_range(0, 4096));

    let answer = tokio::time::timeout(
        Duration::from_secs(2),
        store.get_range(request, CancellationToken::new()),
    )
    .await
    .expect("the adapter must refuse the announced length before waiting for the body");
    let error = answer.expect_err("a 10 GiB announced body must be refused");
    assert_eq!(provider_code(&error), Some("ResponseTooLarge"), "{error:?}");
}

#[tokio::test]
async fn a_whole_object_read_with_a_huge_announced_length_is_refused_before_the_body() {
    let (endpoint, _hits) = spawn_server(|mut socket, _| async move {
        let _ = read_head(&mut socket).await;
        let head = "HTTP/1.1 200 OK\r\n\
                    Content-Length: 10737418240\r\n\
                    ETag: \"e1\"\r\n\
                    Connection: close\r\n\r\n";
        let _ = write_raw(&mut socket, head.as_bytes()).await;
        tokio::time::sleep(Duration::from_secs(10)).await;
    })
    .await;
    let store = store(&endpoint);
    let request = GetRangeRequest::new(key("whole.bin"), ByteRange::open_ended(0));

    let answer = tokio::time::timeout(
        Duration::from_secs(2),
        store.get_range(request, CancellationToken::new()),
    )
    .await
    .expect("the whole-object path must refuse the announced length before the body");
    let error = answer.expect_err("a 10 GiB announced whole object must be refused");
    assert_eq!(provider_code(&error), Some("ResponseTooLarge"), "{error:?}");
}

#[tokio::test]
async fn a_chunked_body_over_the_requested_range_is_cut_while_streaming() {
    const TOTAL: u64 = 16 * 1024 * 1024;
    let written = Arc::new(AtomicU64::new(0));
    let written_server = Arc::clone(&written);
    let (endpoint, _hits) = spawn_server(move |mut socket, _| {
        let written = Arc::clone(&written_server);
        async move {
            let _ = read_head(&mut socket).await;
            let head = "HTTP/1.1 206 Partial Content\r\n\
                        Content-Range: bytes 0-4095/8192\r\n\
                        Transfer-Encoding: chunked\r\n\
                        ETag: \"e1\"\r\n\
                        Connection: close\r\n\r\n";
            if write_raw(&mut socket, head.as_bytes()).await.is_err() {
                return;
            }
            let payload = [b'x'; 4096];
            // one chunked frame per 4 KiB, forever-ish: the adapter must stop
            // reading after the 4 KiB the request asked for, long before the
            // server is done
            for _ in 0..(TOTAL / 4096) {
                if write_raw(&mut socket, b"1000\r\n").await.is_err()
                    || write_raw(&mut socket, &payload).await.is_err()
                    || write_raw(&mut socket, b"\r\n").await.is_err()
                {
                    return;
                }
                written.fetch_add(4096, Ordering::SeqCst);
            }
            let _ = write_raw(&mut socket, b"0\r\n\r\n").await;
        }
    })
    .await;
    let store = store(&endpoint);
    let request = GetRangeRequest::new(key("stream.bin"), closed_range(0, 4096));

    let answer = tokio::time::timeout(
        Duration::from_secs(5),
        store.get_range(request, CancellationToken::new()),
    )
    .await
    .expect("the streaming cap must fire promptly, not after the whole body");
    let error = answer.expect_err("a body larger than the requested range must be refused");
    assert_eq!(provider_code(&error), Some("ResponseTooLarge"), "{error:?}");

    tokio::time::sleep(Duration::from_millis(150)).await;
    let sent = written.load(Ordering::SeqCst);
    assert!(
        sent < 4 * 1024 * 1024,
        "adapter read too far into the hostile body: server pushed {sent} bytes before the cut"
    );
}

#[tokio::test]
async fn a_closed_range_exactly_at_the_limit_is_answerable() {
    let body: Vec<u8> = (0..4096u32).map(|n| (n % 251) as u8).collect();
    let body_server = body.clone();
    let (endpoint, _hits) = spawn_server(move |mut socket, _| {
        let body = body_server.clone();
        async move {
            let _ = read_head(&mut socket).await;
            let head = "HTTP/1.1 206 Partial Content\r\n\
                        Content-Range: bytes 0-4095/8192\r\n\
                        Content-Length: 4096\r\n\
                        ETag: \"e1\"\r\n\
                        Connection: close\r\n\r\n";
            let _ = write_raw(&mut socket, head.as_bytes()).await;
            let _ = write_raw(&mut socket, &body).await;
        }
    })
    .await;
    let store = store(&endpoint);
    let request = GetRangeRequest::new(key("exact.bin"), closed_range(0, 4096));
    let outcome = tokio::time::timeout(
        Duration::from_secs(2),
        store.get_range(request, CancellationToken::new()),
    )
    .await
    .expect("a body at the limit must not hang")
    .expect("a body exactly at the requested limit is a valid answer");
    assert_eq!(outcome.data.len(), 4096);
    assert_eq!(&outcome.data[..], &body[..]);
    assert_eq!(outcome.total_size, Some(8192));
}

#[tokio::test]
async fn a_short_body_with_content_range_is_refused() {
    let (endpoint, _hits) = spawn_server(|mut socket, _| async move {
        let _ = read_head(&mut socket).await;
        let response = "HTTP/1.1 206 Partial Content\r\n\
                        Content-Range: bytes 0-4095/8192\r\n\
                        Content-Length: 10\r\n\
                        ETag: \"e1\"\r\n\
                        Connection: close\r\n\r\n\
                        short-body";
        let _ = write_raw(&mut socket, response.as_bytes()).await;
    })
    .await;
    let store = store(&endpoint);
    let request = GetRangeRequest::new(key("short.bin"), closed_range(0, 4096));
    let error = tokio::time::timeout(
        Duration::from_secs(2),
        store.get_range(request, CancellationToken::new()),
    )
    .await
    .expect("a short body must answer, not hang")
    .expect_err("a body shorter than its own content-range must be refused");
    assert!(
        matches!(error, StorageError::Provider { .. }),
        "expected a typed provider refusal, got {error:?}"
    );
}

#[tokio::test]
async fn a_short_closed_range_without_content_range_is_refused() {
    let (endpoint, _hits) = spawn_server(|mut socket, _| async move {
        let _ = read_head(&mut socket).await;
        let response = "HTTP/1.1 200 OK\r\n\
                        Content-Length: 10\r\n\
                        ETag: \"e1\"\r\n\
                        Connection: close\r\n\r\n\
                        short-body";
        let _ = write_raw(&mut socket, response.as_bytes()).await;
    })
    .await;
    let store = store(&endpoint);
    let request = GetRangeRequest::new(key("short-no-cr.bin"), closed_range(0, 4096));
    let answer = tokio::time::timeout(
        Duration::from_secs(2),
        store.get_range(request, CancellationToken::new()),
    )
    .await
    .expect("a short body must answer, not hang");
    let error = answer.expect_err("10 bytes for a 4096-byte range is a truncated answer");
    assert!(
        matches!(error, StorageError::Provider { .. }),
        "expected a typed provider refusal, got {error:?}"
    );
}

#[tokio::test]
async fn a_short_whole_object_with_an_announced_length_is_refused() {
    let (endpoint, _hits) = spawn_server(|mut socket, _| async move {
        let _ = read_head(&mut socket).await;
        let response = "HTTP/1.1 200 OK\r\n\
                        Content-Length: 100\r\n\
                        ETag: \"e1\"\r\n\
                        Connection: close\r\n\r\n\
                        short-body";
        let _ = write_raw(&mut socket, response.as_bytes()).await;
        let _ = socket.shutdown().await;
    })
    .await;
    let store = store(&endpoint);
    let request = GetRangeRequest::new(key("short-whole.bin"), ByteRange::open_ended(0));
    let error = tokio::time::timeout(
        Duration::from_secs(2),
        store.get_range(request, CancellationToken::new()),
    )
    .await
    .expect("a truncated whole object must answer, not hang")
    .expect_err("a body shorter than its content-length must be refused");
    assert!(
        matches!(error, StorageError::Provider { .. }),
        "expected a typed provider refusal, got {error:?}"
    );
}

// ---------------------------------------------------------------------------
// M4: a guarded delete is refused unless conditional deletes are confirmed
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_guarded_delete_on_an_unconfirmed_endpoint_is_refused_before_the_network() {
    let (endpoint, hits) = spawn_server(|mut socket, _| async move {
        let _ = read_head(&mut socket).await;
        let _ = write_raw(&mut socket, b"HTTP/1.1 204 No Content\r\n\r\n").await;
    })
    .await;
    let capabilities = s3drive_storage::Capabilities {
        conditional_writes: s3drive_storage::ConditionalWriteSupport::Confirmed,
        ..s3drive_storage::Capabilities::default()
    };
    let store = config(&endpoint)
        .with_capabilities(capabilities)
        .build()
        .unwrap();
    let mut request = DeleteRequest::new(key("piece.bin"));
    request.condition = ReadCondition::new(Some(s3drive_core::Etag::new("\"e1\"").unwrap()), None);
    let error = store
        .delete(request, CancellationToken::new())
        .await
        .expect_err("a custom endpoint has not confirmed conditional deletes");
    assert!(
        matches!(error, StorageError::InvalidRequest(_)),
        "expected a pre-flight refusal, got {error:?}"
    );
    assert!(
        error.to_string().contains("conditional_delete"),
        "the refusal must name the missing axis: {error}"
    );
    assert_eq!(
        hits.load(Ordering::SeqCst),
        0,
        "no request may leave the adapter for an unconfirmed guarded delete"
    );
}

#[tokio::test]
async fn a_confirmed_guarded_delete_sends_if_match_to_the_endpoint() {
    type SeenCalls = Arc<std::sync::Mutex<Vec<(String, Option<String>)>>>;
    let seen: SeenCalls = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen_server = Arc::clone(&seen);
    let (endpoint, hits) = spawn_server(move |mut socket, _| {
        let seen = Arc::clone(&seen_server);
        async move {
            let head = read_head(&mut socket).await;
            if let Ok(head) = head {
                seen.lock().unwrap().push((
                    head.method.clone(),
                    head.header("if-match").map(str::to_owned),
                ));
            }
            let _ = write_raw(&mut socket, b"HTTP/1.1 204 No Content\r\n\r\n").await;
        }
    })
    .await;
    let capabilities = s3drive_storage::Capabilities {
        conditional_writes: s3drive_storage::ConditionalWriteSupport::Confirmed,
        ..s3drive_storage::Capabilities::default()
    };
    let store = config(&endpoint)
        .with_capabilities(capabilities)
        .with_conditional_delete(s3drive_storage::ConditionalWriteSupport::Confirmed)
        .build()
        .unwrap();
    let mut request = DeleteRequest::new(key("piece.bin"));
    request.condition = ReadCondition::new(Some(s3drive_core::Etag::new("\"e1\"").unwrap()), None);
    store
        .delete(request, CancellationToken::new())
        .await
        .expect("an explicitly confirmed conditional delete goes through");
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    let calls = seen.lock().unwrap().clone();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "DELETE");
    assert_eq!(calls[0].1.as_deref(), Some("\"e1\""));
}

// ---------------------------------------------------------------------------
// M6: any 3xx is a typed refusal and is never followed
// ---------------------------------------------------------------------------

#[tokio::test]
async fn redirects_are_typed_refusals_and_never_followed() {
    for status in [301u16, 302, 303, 307, 308] {
        let target_hits = Arc::new(AtomicUsize::new(0));
        let target_counter = Arc::clone(&target_hits);
        let (target, _) = spawn_server(move |mut socket, _| {
            let counter = Arc::clone(&target_counter);
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                let _ = read_head(&mut socket).await;
                let _ = write_raw(
                    &mut socket,
                    b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await;
            }
        })
        .await;
        let location = format!("{target}/elsewhere");
        let location_server = location.clone();
        let (endpoint, hits) = spawn_server(move |mut socket, _| {
            let location = location_server.clone();
            async move {
                let _ = read_head(&mut socket).await;
                let response = format!(
                    "HTTP/1.1 {status} Redirect\r\nLocation: {location}\r\n\
                     Content-Length: 0\r\nConnection: close\r\n\r\n"
                );
                let _ = write_raw(&mut socket, response.as_bytes()).await;
            }
        })
        .await;
        let store = store(&endpoint);
        let request = GetRangeRequest::new(key("redirect.bin"), ByteRange::open_ended(0));
        let error = store
            .get_range(request, CancellationToken::new())
            .await
            .expect_err("a 3xx answer must be a typed refusal");
        assert_eq!(
            provider_code(&error),
            Some("Redirect"),
            "status {status}: {error:?}"
        );
        assert!(
            !error.to_string().contains(&location),
            "the Location header must neither be requested nor echoed: {error}"
        );
        assert_eq!(
            hits.load(Ordering::SeqCst),
            1,
            "status {status}: exactly one request, no retry and no second hop"
        );
        assert_eq!(
            target_hits.load(Ordering::SeqCst),
            0,
            "status {status}: the redirect target must not be contacted"
        );
    }
}

#[tokio::test]
async fn redirect_is_refused_for_head_and_delete_too_without_requesting_location() {
    let targets: Arc<std::sync::Mutex<Vec<String>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen_server = Arc::clone(&targets);
    let (endpoint, hits) = spawn_server(move |mut socket, _| {
        let seen = Arc::clone(&seen_server);
        async move {
            let head = read_head(&mut socket).await;
            if let Ok(head) = head {
                seen.lock().unwrap().push(head.target.clone());
            }
            let response = "HTTP/1.1 302 Found\r\n\
                            Location: /moved/elsewhere\r\n\
                            Content-Length: 0\r\nConnection: close\r\n\r\n";
            let _ = write_raw(&mut socket, response.as_bytes()).await;
        }
    })
    .await;
    let store = store(&endpoint);

    let head_error = store
        .head(HeadRequest::new(key("head.bin")), CancellationToken::new())
        .await
        .expect_err("a redirect on HEAD must be refused");
    assert_eq!(
        provider_code(&head_error),
        Some("Redirect"),
        "{head_error:?}"
    );

    let delete_error = store
        .delete(
            DeleteRequest::new(key("delete.bin")),
            CancellationToken::new(),
        )
        .await
        .expect_err("a redirect on DELETE must be refused");
    assert_eq!(
        provider_code(&delete_error),
        Some("Redirect"),
        "{delete_error:?}"
    );

    assert_eq!(hits.load(Ordering::SeqCst), 2, "one request per operation");
    let seen = targets.lock().unwrap().clone();
    assert_eq!(seen.len(), 2);
    assert!(
        seen.iter()
            .all(|target| !target.contains("moved/elsewhere")),
        "Location must never be requested: {seen:?}"
    );
}

// ---------------------------------------------------------------------------
// M6: TLS is always verified; an https endpoint with a bad channel fails
// as a typed dispatch error (no insecure knob exists in S3StoreConfig)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn an_https_endpoint_that_speaks_plaintext_fails_as_a_typed_dispatch_error() {
    let (http_endpoint, hits) = spawn_server(|mut socket, _| async move {
        let mut buf = [0u8; 1024];
        let _ = socket.read(&mut buf).await;
        let _ = write_raw(
            &mut socket,
            b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        )
        .await;
    })
    .await;
    let endpoint = http_endpoint.replacen("http://", "https://", 1);
    let store = store(&endpoint);
    let answer = tokio::time::timeout(
        Duration::from_secs(5),
        store.head(HeadRequest::new(key("tls.bin")), CancellationToken::new()),
    )
    .await
    .expect("a TLS handshake failure must be prompt");
    let error = answer.expect_err("an https endpoint that speaks plaintext must be refused");
    assert!(
        matches!(error, StorageError::Provider { .. }),
        "expected a typed transport refusal, got {error:?}"
    );
    assert_eq!(
        provider_code(&error),
        Some("SdkDispatchFailure"),
        "TLS/TCP dispatch failures stay typed: {error:?}"
    );
    assert_eq!(hits.load(Ordering::SeqCst), 1);
}

// ---------------------------------------------------------------------------
// M7: one stalled member must not hold a permit or a read path forever
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_stalled_member_is_cut_at_the_request_timeout_and_releases_the_slot() {
    let (endpoint, hits) = spawn_server(|mut socket, number| async move {
        let _ = read_head(&mut socket).await;
        if number == 1 {
            // accept the connection and never answer
            tokio::time::sleep(Duration::from_secs(10)).await;
            return;
        }
        let response = "HTTP/1.1 200 OK\r\n\
                        Content-Length: 0\r\n\
                        ETag: \"e1\"\r\n\
                        Connection: close\r\n\r\n";
        let _ = write_raw(&mut socket, response.as_bytes()).await;
    })
    .await;
    let store = config(&endpoint)
        .with_max_concurrent_requests(1)
        .with_request_timeout(Duration::from_millis(200))
        .build()
        .unwrap();

    let started = std::time::Instant::now();
    let answer = tokio::time::timeout(
        Duration::from_secs(3),
        store.head(
            HeadRequest::new(key("stalled.bin")),
            CancellationToken::new(),
        ),
    )
    .await
    .expect("the request deadline must fire, not wait for the member");
    let error = answer.expect_err("a stalled member must time out");
    assert_eq!(provider_code(&error), Some("SdkTimeout"), "{error:?}");
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_millis(150),
        "the deadline fired too early: {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_secs(2),
        "the deadline fired too late: {elapsed:?}"
    );

    // the semaphore slot must be free again: with a capacity of one, a
    // leaked permit would make this second call hang until the outer timeout
    let ok = tokio::time::timeout(
        Duration::from_secs(2),
        store.head(
            HeadRequest::new(key("stalled.bin")),
            CancellationToken::new(),
        ),
    )
    .await
    .expect("the second call must not wait on a leaked permit")
    .expect("the second request is answered");
    assert_eq!(ok.size, 0);
    assert_eq!(hits.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_stalled_response_body_is_cut_at_the_request_timeout() {
    let (endpoint, _hits) = spawn_server(|mut socket, _| async move {
        let _ = read_head(&mut socket).await;
        let head = "HTTP/1.1 200 OK\r\n\
                    Content-Length: 100\r\n\
                    ETag: \"e1\"\r\n\
                    Connection: close\r\n\r\n\
                    abc";
        let _ = write_raw(&mut socket, head.as_bytes()).await;
        // headers arrived, body never finishes
        tokio::time::sleep(Duration::from_secs(10)).await;
    })
    .await;
    let store = config(&endpoint)
        .with_request_timeout(Duration::from_millis(200))
        .build()
        .unwrap();
    let answer = tokio::time::timeout(
        Duration::from_secs(3),
        store.get_range(
            GetRangeRequest::new(key("stalled-body.bin"), ByteRange::open_ended(0)),
            CancellationToken::new(),
        ),
    )
    .await
    .expect("a slow body must be cut at the request deadline");
    let error = answer.expect_err("a body that never finishes must time out");
    assert_eq!(provider_code(&error), Some("SdkTimeout"), "{error:?}");
}
