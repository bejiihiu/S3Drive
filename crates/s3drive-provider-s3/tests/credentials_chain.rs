//! The default credential chain has to be a real provider, not a documented
//! intention.
//!
//! aws-sdk-s3's config carries no chain of its own: a builder that never
//! installs a credentials provider sends requests unsigned (or fails with "no
//! credentials") no matter what the environment holds. So the observable
//! difference is not "an error happened" -- it is *which* error, and whether
//! a request that does go out is signed.
//!
//! The environment is process-global, so both cases run one at a time behind
//! a lock, with every `AWS_*` variable the chain reads pinned to a value that
//! makes the outcome independent of the machine running the tests.

#![allow(unsafe_code)] // the env setters are unsafe in edition 2024; serialised below
#![allow(clippy::unwrap_used, clippy::expect_used)]
// the lock guards the process environment, not data the mutex owns, and it
// has to stay held across the call whose credential resolution reads it --
// that is the whole point of the guard here.
#![allow(clippy::await_holding_lock)]

use std::sync::Mutex;
use std::time::Duration;

use s3drive_core::ObjectKey;
use s3drive_provider_s3::{S3Store, S3StoreConfig};
use s3drive_storage::ObjectStore as _;
use s3drive_storage::objects::HeadRequest;
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

static ENV_LOCK: Mutex<()> = Mutex::new(());

/// Everything the default chain may consult. Cleared per test so a
/// developer's own profile cannot decide the result.
const CHAIN_VARS: &[&str] = &[
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_PROFILE",
    "AWS_DEFAULT_PROFILE",
    "AWS_CONFIG_FILE",
    "AWS_SHARED_CREDENTIALS_FILE",
    "AWS_WEB_IDENTITY_TOKEN_FILE",
    "AWS_ROLE_ARN",
    "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
    "AWS_CONTAINER_CREDENTIALS_FULL_URI",
];

/// Fake keys: real credentials never belong in a test, and the wire format is
/// the only thing under test here.
const TEST_ACCESS_KEY: &str = "AKIAIOSFODNN7EXAMPLE";
const TEST_SECRET_KEY: &str = "wJalrXUtnFEMIexampleKEYnotreal";

fn reset_chain_env() {
    // SAFETY: every test in this file holds ENV_LOCK across its environment
    // edits, so no other thread reads or writes the environment meanwhile.
    unsafe {
        for key in CHAIN_VARS {
            std::env::remove_var(key);
        }
        // no IMDS probe from a build machine, and shared config pointed at
        // paths that cannot exist
        std::env::set_var("AWS_EC2_METADATA_DISABLED", "true");
        std::env::set_var("AWS_CONFIG_FILE", "s3drive-test-no-such-config");
        std::env::set_var(
            "AWS_SHARED_CREDENTIALS_FILE",
            "s3drive-test-no-such-credentials",
        );
    }
}

fn store_at(endpoint: &str) -> S3Store {
    S3StoreConfig::new("s3drive-test-bucket")
        .with_region("us-east-1")
        .with_endpoint_url(endpoint)
        .with_force_path_style(true)
        .build()
        .expect("store construction is offline and needs no credentials")
}

async fn head(store: S3Store) -> s3drive_storage::StorageError {
    let key = ObjectKey::new("chain/subject.txt").expect("valid key");
    store
        .head(HeadRequest::new(key), CancellationToken::new())
        .await
        .expect_err("the endpoint is either a closed port or a listener that never answers")
}

#[tokio::test]
async fn without_credentials_the_chain_refuses_before_the_wire() {
    let _guard = ENV_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    reset_chain_env();

    // nothing listens here, so the only way this call gets past credential
    // resolution is by not resolving credentials at all.
    let rendered = head(store_at("http://127.0.0.1:1"))
        .await
        .to_string()
        .to_lowercase();
    assert!(
        rendered.contains("credential"),
        "expected a credentials failure, got: {rendered}"
    );
}

#[tokio::test]
async fn with_env_credentials_the_chain_signs_the_request() {
    let _guard = ENV_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    reset_chain_env();
    // SAFETY: ENV_LOCK is held for the whole test.
    unsafe {
        std::env::set_var("AWS_ACCESS_KEY_ID", TEST_ACCESS_KEY);
        std::env::set_var("AWS_SECRET_ACCESS_KEY", TEST_SECRET_KEY);
    }

    // a listener that captures the request head and never answers: the point
    // is what the SDK sent, not what it got back.
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind a local listener");
    let endpoint = format!(
        "http://{}",
        listener.local_addr().expect("listener address")
    );
    let store = store_at(&endpoint);

    let head_task = tokio::spawn(async move { head(store).await });

    // bounded on purpose: a client that never dials must fail the test with
    // a sentence, not hang the suite.
    let accepted = tokio::time::timeout(Duration::from_secs(20), listener.accept()).await;
    let (mut socket, _) = accepted
        .expect("the SDK never connected to the endpoint it was given")
        .expect("accept the SDK connection");

    let mut request = Vec::new();
    let mut chunk = [0u8; 1024];
    loop {
        let read = tokio::time::timeout(Duration::from_secs(20), socket.read(&mut chunk))
            .await
            .expect("the request head never arrived")
            .expect("read the request head");
        if read == 0 {
            break;
        }
        request.extend_from_slice(&chunk[..read]);
        if request.windows(4).any(|window| window == b"\r\n\r\n") {
            break;
        }
    }
    // the request never gets a response; nothing here waits for the client
    // to give up on it
    head_task.abort();
    drop(socket);

    let rendered = String::from_utf8_lossy(&request).to_lowercase();
    assert!(
        rendered.contains("authorization: aws4-hmac-sha256"),
        "the request went out unsigned, so no chain was consulted:\n{rendered}"
    );
    assert!(
        rendered.contains(&TEST_ACCESS_KEY.to_lowercase()),
        "the signature does not carry the environment key:\n{rendered}"
    );
}
