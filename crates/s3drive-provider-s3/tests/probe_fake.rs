//! The capability probe against a fake S3 endpoint.
//!
//! Three things have to be true, and each one is a test here: an endpoint that
//! honours the conditional headers produces a `confirmed` profile; an endpoint
//! that accepts them and ignores them produces `unavailable` -- recorded as an
//! answer, never as a guess; an endpoint that does not answer at all fails the
//! call, because a profile written from a dead endpoint is a lie with a
//! timestamp.
//!
//! The fake server answers just enough of the S3 protocol for the adapter's own
//! client to talk to it: `HeadBucket`, `PutObject` (with `If-None-Match`),
//! `GetObject` (with `Range`), `DeleteObject`, and the multipart create / part /
//! complete / abort cycle. It keeps objects in memory, so a test can also check
//! that the probe left nothing behind.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use s3drive_provider_s3::ProbeCredentials;
use s3drive_provider_s3::probe::{self, ProbeRequest, ProbeState};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;

/// What a fake endpoint refuses to do.
#[derive(Debug, Clone, Copy, Default)]
struct Behaviour {
    /// Accept `If-None-Match: *` and overwrite anyway (B2, pre-fix MinIO).
    ignore_conditions: bool,
    /// Refuse a checksum header with `501 NotImplemented` (Wasabi-style silence
    /// about S3 checksums).
    refuse_checksums: bool,
    /// Refuse `CreateMultipartUpload`.
    refuse_multipart: bool,
    /// Accept `If-Match` on `DeleteObject` and delete anyway (an endpoint that
    /// does not check delete conditions).
    ignore_delete_conditions: bool,
    /// Refuse `If-Match` on `DeleteObject` with `501 NotImplemented`.
    refuse_delete_conditions: bool,
    /// Answer 412 to every conditioned delete, even with the matching etag.
    always_412_delete: bool,
}

struct Stored {
    body: Vec<u8>,
    etag: String,
}

#[derive(Default)]
struct State {
    objects: Mutex<HashMap<String, Stored>>,
    next_etag: AtomicU64,
}

impl State {
    fn keys(&self) -> Vec<String> {
        self.objects.lock().unwrap().keys().cloned().collect()
    }

    fn new_etag(&self) -> String {
        let n = self.next_etag.fetch_add(1, Ordering::Relaxed) + 1;
        format!("\"etag-{n}\"")
    }
}

struct FakeS3 {
    endpoint: String,
    state: Arc<State>,
    bucket: String,
}

impl FakeS3 {
    async fn start(behaviour: Behaviour) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let state = Arc::new(State::default());
        let bucket = "probe-bucket".to_owned();
        let serving_state = Arc::clone(&state);
        let serving_bucket = bucket.clone();
        tokio::spawn(async move {
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    return;
                };
                let state = Arc::clone(&serving_state);
                let bucket = serving_bucket.clone();
                tokio::spawn(async move {
                    let _ = handle(socket, state, behaviour, bucket).await;
                });
            }
        });
        Self {
            endpoint,
            state,
            bucket,
        }
    }

    fn request(&self, prefix: &str, write: bool) -> ProbeRequest {
        ProbeRequest {
            endpoint: self.endpoint.clone(),
            region: "us-east-1".to_owned(),
            bucket: self.bucket.clone(),
            prefix: prefix.to_owned(),
            credentials: Some(ProbeCredentials {
                access_key: "AKIAFAKEFAKEFAKEFAKE".to_owned(),
                secret_key: "fake-secret-for-the-probe".to_owned(),
            }),
            write,
        }
    }
}

// -- the server -------------------------------------------------------------

struct Request {
    method: String,
    target: String,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

impl Request {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).map(String::as_str)
    }

    fn has(&self, name: &str) -> bool {
        self.headers.contains_key(name)
    }
}

async fn handle(
    mut socket: TcpStream,
    state: Arc<State>,
    behaviour: Behaviour,
    bucket: String,
) -> std::io::Result<()> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 8192];
    let head_end = loop {
        if let Some(position) = find(&buf, b"\r\n\r\n") {
            break position;
        }
        let read = socket.read(&mut chunk).await?;
        if read == 0 {
            return Ok(());
        }
        buf.extend_from_slice(&chunk[..read]);
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
    let mut lines = head.split("\r\n");
    let mut request_line = lines.next().unwrap_or_default().split(' ');
    let method = request_line.next().unwrap_or_default().to_owned();
    let target = request_line.next().unwrap_or_default().to_owned();
    let mut headers = HashMap::new();
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_owned());
        }
    }
    let mut request = Request {
        method,
        target,
        headers,
        body: Vec::new(),
    };
    request.body = read_body(&mut socket, &buf[head_end + 4..], &request.headers).await?;

    let response = route(&request, &state, behaviour, &bucket);
    socket.write_all(&response).await?;
    socket.flush().await?;
    Ok(())
}

async fn read_body(
    socket: &mut TcpStream,
    already: &[u8],
    headers: &HashMap<String, String>,
) -> std::io::Result<Vec<u8>> {
    let mut buf = already.to_vec();
    let chunked = headers
        .get("transfer-encoding")
        .is_some_and(|value| value.contains("chunked"));
    if !chunked {
        let length = headers
            .get("content-length")
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(0);
        fill(socket, &mut buf, length).await?;
        buf.truncate(length);
        return Ok(buf);
    }
    // aws-chunked: "<hex size>\r\n<bytes>\r\n" ... "0\r\n\r\n"
    let mut body = Vec::new();
    let mut cursor = 0;
    loop {
        let line_end = loop {
            if let Some(position) = find(&buf[cursor..], b"\r\n") {
                break cursor + position;
            }
            extend(socket, &mut buf).await?;
        };
        let header = String::from_utf8_lossy(&buf[cursor..line_end]).to_string();
        let size_hex = header.split(';').next().unwrap_or_default().trim();
        let size = usize::from_str_radix(size_hex, 16).unwrap_or(0);
        let start = line_end + 2;
        fill(socket, &mut buf, start + size + 2).await?;
        body.extend_from_slice(&buf[start..start + size]);
        cursor = start + size + 2;
        if size == 0 {
            return Ok(body);
        }
    }
}

async fn fill(socket: &mut TcpStream, buf: &mut Vec<u8>, want: usize) -> std::io::Result<()> {
    while buf.len() < want {
        extend(socket, buf).await?;
    }
    Ok(())
}

async fn extend(socket: &mut TcpStream, buf: &mut Vec<u8>) -> std::io::Result<()> {
    let mut chunk = [0u8; 65536];
    let read = socket.read(&mut chunk).await?;
    if read == 0 {
        return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof));
    }
    buf.extend_from_slice(&chunk[..read]);
    Ok(())
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

fn route(request: &Request, state: &State, behaviour: Behaviour, bucket: &str) -> Vec<u8> {
    let host = request.header("host").unwrap_or_default();
    let virtual_hosted = host.starts_with(&format!("{bucket}."));

    // path-style: /bucket/... ; virtual-hosted: the bucket is in the Host header
    let path = request.target.split('?').next().unwrap_or_default();
    let query = request
        .target
        .split_once('?')
        .map(|(_, query)| query)
        .unwrap_or_default();
    let key = if virtual_hosted {
        path.trim_start_matches('/').to_owned()
    } else {
        let rest = path.trim_start_matches('/');
        match rest.split_once('/') {
            Some((first, tail)) if first == bucket => tail.to_owned(),
            Some(_) => return reply(404, &[], error_body("NoSuchBucket", "wrong bucket")),
            None if rest == bucket => String::new(),
            None => return reply(404, &[], error_body("NoSuchBucket", "wrong bucket")),
        }
    };

    let mut objects = state.objects.lock().unwrap();

    if request.method == "HEAD" && key.is_empty() {
        return reply(200, &[], Vec::new());
    }

    if request.method == "PUT" && !request.has("x-amz-copy-source") {
        if query.contains("partNumber") {
            // UploadPart: the body is a part, not the object
            return reply(200, &[("ETag", "\"part-etag\"")], Vec::new());
        }
        if behaviour.refuse_checksums
            && request
                .headers
                .keys()
                .any(|name| name.starts_with("x-amz-checksum-"))
        {
            return reply(501, &[], error_body("NotImplemented", "no checksums here"));
        }
        if request.has("x-amz-checksum-sha256") {
            // the SDK signs the digest of the body it sent; a wrong one would
            // be `BadDigest`, which is not what this fake is for
            let etag = state.new_etag();
            objects.insert(
                key.clone(),
                Stored {
                    body: request.body.clone(),
                    etag: etag.clone(),
                },
            );
            return reply(200, &[("ETag", etag.as_str())], Vec::new());
        }
        let exists = objects.contains_key(&key);
        let conditional = request.header("if-none-match") == Some("*");
        if exists && conditional && !behaviour.ignore_conditions {
            return reply(
                412,
                &[],
                error_body(
                    "PreconditionFailed",
                    "At least one of the pre-conditions you specified did not hold",
                ),
            );
        }
        let etag = state.new_etag();
        objects.insert(
            key.clone(),
            Stored {
                body: request.body.clone(),
                etag: etag.clone(),
            },
        );
        return reply(200, &[("ETag", etag.as_str())], Vec::new());
    }

    if request.method == "POST" && query.starts_with("uploads") {
        if behaviour.refuse_multipart {
            return reply(
                501,
                &[],
                error_body("NotImplemented", "no multipart uploads here"),
            );
        }
        let body = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
             <InitiateMultipartUploadResult><Bucket>{bucket}</Bucket><Key>{key}</Key>\
             <UploadId>fake-upload-id</UploadId></InitiateMultipartUploadResult>"
        );
        return reply(200, &[], body.into_bytes());
    }

    if request.method == "POST" && query.starts_with("uploadId") {
        let exists = objects.contains_key(&key);
        let conditional = request.header("if-none-match") == Some("*");
        if exists && conditional && !behaviour.ignore_conditions {
            return reply(
                412,
                &[],
                error_body("PreconditionFailed", "the key already exists"),
            );
        }
        let etag = state.new_etag();
        objects.insert(
            key.clone(),
            Stored {
                body: b"completed multipart".to_vec(),
                etag: etag.clone(),
            },
        );
        let body = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
             <CompleteMultipartUploadResult><Location>{bucket}/{key}</Location>\
             <Bucket>{bucket}</Bucket><Key>{key}</Key><ETag>{etag}</ETag>\
             </CompleteMultipartUploadResult>"
        );
        return reply(200, &[], body.into_bytes());
    }

    if request.method == "DELETE" {
        if query.starts_with("uploadId") {
            return reply(204, &[], Vec::new());
        }
        if let Some(if_match) = request.header("if-match") {
            if behaviour.refuse_delete_conditions {
                return reply(
                    501,
                    &[],
                    error_body("NotImplemented", "no conditional deletes here"),
                );
            }
            if behaviour.always_412_delete {
                return reply(
                    412,
                    &[],
                    error_body("PreconditionFailed", "the condition did not hold"),
                );
            }
            match objects.get(&key).map(|stored| stored.etag.clone()) {
                Some(etag) if etag == if_match => {
                    objects.remove(&key);
                    return reply(204, &[], Vec::new());
                }
                Some(_) if behaviour.ignore_delete_conditions => {
                    objects.remove(&key);
                    return reply(204, &[], Vec::new());
                }
                Some(_) => {
                    return reply(
                        412,
                        &[],
                        error_body("PreconditionFailed", "the etag did not match"),
                    );
                }
                None => return reply(404, &[], error_body("NoSuchKey", "no such key")),
            }
        }
        objects.remove(&key);
        return reply(204, &[], Vec::new());
    }

    if request.method == "GET" {
        let Some(object) = objects.get(&key).map(|stored| stored.body.clone()) else {
            return reply(404, &[], error_body("NoSuchKey", "no such key"));
        };
        let total = object.len();
        if let Some(range) = request.header("range") {
            // only the closed form the probe sends: bytes=start-end
            let spec = range.trim_start_matches("bytes=");
            let (start, end) = spec.split_once('-').unwrap_or(("0", "0"));
            let start: usize = start.parse().unwrap_or(0);
            let end: usize = end.parse().unwrap_or(total.saturating_sub(1));
            let end = end.min(total.saturating_sub(1));
            let slice = object[start..=end].to_vec();
            let header = format!("bytes {start}-{end}/{total}");
            return reply(
                206,
                &[
                    ("Content-Range", header.as_str()),
                    ("Accept-Ranges", "bytes"),
                ],
                slice,
            );
        }
        return reply(200, &[], object);
    }

    reply(405, &[], error_body("MethodNotAllowed", "not this one"))
}

fn error_body(code: &str, message: &str) -> Vec<u8> {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
         <Error><Code>{code}</Code><Message>{message}</Message>\
         <RequestId>fake-request</RequestId></Error>"
    )
    .into_bytes()
}

fn reply(status: u16, headers: &[(&str, &str)], body: Vec<u8>) -> Vec<u8> {
    let mut head = format!("HTTP/1.1 {status} {}\r\n", reason(status));
    head.push_str("x-amz-request-id: fake-request\r\n");
    head.push_str("Content-Type: application/xml\r\n");
    for (name, value) in headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str(&format!("Content-Length: {}\r\n", body.len()));
    head.push_str("Connection: close\r\n\r\n");
    let mut out = head.into_bytes();
    out.extend_from_slice(&body);
    out
}

fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        204 => "No Content",
        206 => "Partial Content",
        400 => "Bad Request",
        404 => "Not Found",
        405 => "Method Not Allowed",
        412 => "Precondition Failed",
        501 => "Not Implemented",
        _ => "Unknown",
    }
}

// -- tests ------------------------------------------------------------------

fn token() -> CancellationToken {
    CancellationToken::new()
}

#[tokio::test]
async fn a_confirming_endpoint_yields_a_confirmed_profile() {
    let fake = FakeS3::start(Behaviour::default()).await;
    let report = probe::run(&fake.request("workspace", true), &token())
        .await
        .expect("the fake endpoint answers every check");

    assert_eq!(report.conditional_writes, ProbeState::Confirmed);
    assert_eq!(report.conditional_complete, ProbeState::Confirmed);
    assert_eq!(report.conditional_delete, ProbeState::Confirmed);
    assert_eq!(report.multipart, ProbeState::Confirmed);
    assert!(report.range_reads);
    assert_eq!(
        report.checksums,
        vec![s3drive_core::ChecksumAlgorithm::Sha256]
    );
    assert!(!report.path_style, "both styles answer here");
    assert!(report.confirms_writes());

    // the probe leaves no mess: no object, no half-finished upload
    assert!(
        fake.state.keys().is_empty(),
        "the scratch object was left behind: {:?}",
        fake.state.keys()
    );
}

#[tokio::test]
async fn an_endpoint_that_ignores_the_condition_is_recorded_as_unavailable() {
    let fake = FakeS3::start(Behaviour {
        ignore_conditions: true,
        ..Behaviour::default()
    })
    .await;
    let report = probe::run(&fake.request("workspace", true), &token())
        .await
        .expect("an ignored header is an answer, not a failure");

    assert_eq!(report.conditional_writes, ProbeState::Unavailable);
    assert_eq!(report.conditional_complete, ProbeState::Unavailable);
    // multipart itself still works on this endpoint
    assert_eq!(report.multipart, ProbeState::Confirmed);
    // and the delete axis is answered on its own: this fake checks If-Match on
    // DeleteObject even though its puts ignore the condition
    assert_eq!(report.conditional_delete, ProbeState::Confirmed);
    assert!(!report.confirms_writes());
    assert!(fake.state.keys().is_empty());
}

#[tokio::test]
async fn an_endpoint_that_answers_both_styles_keeps_the_default_addressing() {
    // a fake on 127.0.0.1 is addressed path-style either way (a virtual-hosted
    // hostname cannot be made out of an IP), so what this pins is that the
    // probe accepts the endpoint it reached instead of failing on a style
    let fake = FakeS3::start(Behaviour::default()).await;
    let report = probe::run(&fake.request("", false), &token())
        .await
        .expect("the endpoint answers");

    assert!(
        !report.path_style,
        "the default style is the one that answered"
    );
    assert!(report.confirms_writes());
    assert!(fake.state.keys().is_empty());
}

#[tokio::test]
async fn without_write_the_write_side_checks_are_skipped_and_the_mi_bill_is_small() {
    let fake = FakeS3::start(Behaviour::default()).await;
    let report = probe::run(&fake.request("workspace", false), &token())
        .await
        .expect("the read-side checks stand on their own");

    assert_eq!(report.conditional_writes, ProbeState::Confirmed);
    assert_eq!(report.multipart, ProbeState::Unknown, "nothing was claimed");
    assert_eq!(report.conditional_complete, ProbeState::Unknown);
    assert_eq!(report.conditional_delete, ProbeState::Unknown);
    assert!(report.checksums.is_empty());
    assert!(report.range_reads);
    let skipped: Vec<&str> = report
        .checks
        .iter()
        .filter(|check| check.outcome == probe::Outcome::Skipped)
        .map(|check| check.step)
        .collect();
    assert!(skipped.contains(&"multipart"), "{skipped:?}");
    assert!(skipped.contains(&"checksum round-trip"), "{skipped:?}");
    assert!(skipped.contains(&"conditional delete"), "{skipped:?}");
}

#[tokio::test]
async fn an_endpoint_that_ignores_delete_conditions_is_recorded_as_unavailable() {
    let fake = FakeS3::start(Behaviour {
        ignore_delete_conditions: true,
        ..Behaviour::default()
    })
    .await;
    let report = probe::run(&fake.request("workspace", true), &token())
        .await
        .expect("an ignored header on delete is an answer, not a failure");

    assert_eq!(report.conditional_delete, ProbeState::Unavailable);
    // the put side still answered on its own
    assert_eq!(report.conditional_writes, ProbeState::Confirmed);
    let check = report
        .checks
        .iter()
        .find(|check| check.step == "conditional delete")
        .unwrap();
    assert!(
        check.detail.contains("ignored"),
        "the check must say the header was ignored: {check:?}"
    );
    assert!(fake.state.keys().is_empty());
}

#[tokio::test]
async fn a_refused_delete_condition_is_recorded_as_unavailable() {
    let fake = FakeS3::start(Behaviour {
        refuse_delete_conditions: true,
        ..Behaviour::default()
    })
    .await;
    let report = probe::run(&fake.request("workspace", true), &token())
        .await
        .expect("a 501 on the delete condition is the endpoint answering");

    assert_eq!(report.conditional_delete, ProbeState::Unavailable);
    assert_eq!(report.conditional_writes, ProbeState::Confirmed);
    let check = report
        .checks
        .iter()
        .find(|check| check.step == "conditional delete")
        .unwrap();
    assert!(check.detail.contains("NotImplemented"), "{check:?}");
    // the unconditional cleanup still removed the scratch object
    assert!(fake.state.keys().is_empty());
}

#[tokio::test]
async fn a_412_on_the_fresh_etag_is_not_recorded_as_confirmed() {
    let fake = FakeS3::start(Behaviour {
        always_412_delete: true,
        ..Behaviour::default()
    })
    .await;
    let report = probe::run(&fake.request("workspace", true), &token())
        .await
        .expect("an unexpected 412 is a check result, not a failed probe");

    assert_eq!(report.conditional_delete, ProbeState::Unknown);
    assert_ne!(report.conditional_delete, ProbeState::Confirmed);
    assert!(fake.state.keys().is_empty());
}

#[tokio::test]
async fn the_probe_never_deletes_an_object_it_did_not_create() {
    let fake = FakeS3::start(Behaviour::default()).await;
    fake.state.objects.lock().unwrap().insert(
        "workspace/keep.txt".to_owned(),
        Stored {
            body: b"somebody else's bytes".to_vec(),
            etag: "\"foreign-etag\"".to_owned(),
        },
    );
    let report = probe::run(&fake.request("workspace", true), &token())
        .await
        .expect("the fake endpoint answers every check");
    assert_eq!(report.conditional_delete, ProbeState::Confirmed);
    assert_eq!(
        fake.state.keys(),
        vec!["workspace/keep.txt".to_owned()],
        "the probe touched a key outside its own scratch object"
    );
}

#[tokio::test]
async fn a_refused_checksum_or_multipart_is_an_answer_not_a_failure() {
    let fake = FakeS3::start(Behaviour {
        refuse_checksums: true,
        refuse_multipart: true,
        ..Behaviour::default()
    })
    .await;
    let report = probe::run(&fake.request("workspace", true), &token())
        .await
        .expect("a 501 is the endpoint answering");

    assert!(report.checksums.is_empty(), "{:?}", report.checksums);
    assert_eq!(report.multipart, ProbeState::Unavailable);
    assert_eq!(
        report.conditional_writes,
        ProbeState::Confirmed,
        "the put side still answered"
    );
}

#[tokio::test]
async fn an_unreachable_endpoint_fails_instead_of_reporting_unknown() {
    // bind and drop: the port is closed, so the connection is refused
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);

    let request = ProbeRequest {
        endpoint,
        region: "us-east-1".to_owned(),
        bucket: "b".to_owned(),
        prefix: String::new(),
        credentials: Some(ProbeCredentials {
            access_key: "AKIAFAKEFAKEFAKEFAKE".to_owned(),
            secret_key: "fake-secret-for-the-probe".to_owned(),
        }),
        write: false,
    };
    let error = probe::run(&request, &token())
        .await
        .expect_err("a dead endpoint is a failure, not an empty profile");
    let text = error.to_string().to_lowercase();
    assert!(
        text.contains("dispatch") || text.contains("connect") || text.contains("unreachable"),
        "{text}"
    );
}
