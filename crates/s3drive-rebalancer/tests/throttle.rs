//! Throttle tests: the byte budget under a paused clock, cancellation while a wait
//! is in flight, the concurrency bound and the op budget.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::Duration;

use s3drive_rebalancer::{Throttle, ThrottleConfig, ThrottleConfigError, ThrottleError};
use tokio_util::sync::CancellationToken;

// These tests drive governor off `tokio::time::Instant`, so `start_paused` moves
// the token bucket the same way it moves `tokio::time::sleep`: the test never waits
// in real time.

#[tokio::test(start_paused = true)]
async fn the_byte_budget_holds_back_the_second_request() {
    let throttle = Throttle::new(ThrottleConfig::new(4, 1000).with_burst(1000)).unwrap();
    let cancel = CancellationToken::new();

    let start = tokio::time::Instant::now();
    let first = throttle.acquire(1000, &cancel).await.unwrap();
    drop(first);
    let after_first = tokio::time::Instant::now();
    assert!(
        after_first - start < Duration::from_millis(1),
        "the burst covers the first 1000 bytes with no wait"
    );

    let second = throttle.acquire(1000, &cancel).await.unwrap();
    drop(second);
    let waited = tokio::time::Instant::now() - after_first;
    assert!(
        waited >= Duration::from_millis(900) && waited <= Duration::from_millis(1100),
        "the bucket lets the same 1000 bytes through again only after about a second, waited {waited:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_wait_in_progress_is_cancelled() {
    let throttle = Throttle::new(ThrottleConfig::new(4, 1000).with_burst(1000)).unwrap();
    let filler = CancellationToken::new();
    // spend the burst so the next acquire has to wait
    drop(throttle.acquire(1000, &filler).await.unwrap());

    let token = CancellationToken::new();
    let canceller = token.clone();
    let handle = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        canceller.cancel();
    });

    let start = tokio::time::Instant::now();
    let err = throttle.acquire(1000, &token).await.unwrap_err();
    assert_eq!(err, ThrottleError::Cancelled);
    assert!(
        tokio::time::Instant::now() - start < Duration::from_millis(900),
        "cancellation must cut the wait short, not let it finish"
    );
    handle.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_held_permit_takes_one_concurrency_slot() {
    let throttle = Throttle::new(ThrottleConfig::new(2, 1000).with_burst(1000)).unwrap();
    let cancel = CancellationToken::new();

    let permit = throttle.acquire(0, &cancel).await.unwrap();
    assert_eq!(throttle.available_permits(), 1);
    drop(permit);
    assert_eq!(throttle.available_permits(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_request_bigger_than_the_burst_is_unfillable() {
    let throttle = Throttle::new(ThrottleConfig::new(1, 1000).with_burst(512)).unwrap();
    let err = throttle
        .acquire(1000, &CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(
        err,
        ThrottleError::Unfillable {
            bytes: 1000,
            burst: 512
        }
    );
}

#[tokio::test(start_paused = true)]
async fn an_already_cancelled_token_never_waits() {
    let throttle = Throttle::new(ThrottleConfig::default()).unwrap();
    let cancel = CancellationToken::new();
    cancel.cancel();
    let err = throttle.acquire(1, &cancel).await.unwrap_err();
    assert_eq!(err, ThrottleError::Cancelled);
    assert_eq!(
        throttle.available_permits(),
        2,
        "a refused acquire takes no slot"
    );
}

#[test]
fn the_op_budget_is_finite() {
    let throttle = Throttle::new(ThrottleConfig::new(1, 1000).with_max_ops(2)).unwrap();
    assert_eq!(throttle.remaining_ops(), Some(2));
    throttle.take_op().unwrap();
    throttle.take_op().unwrap();
    assert_eq!(throttle.remaining_ops(), Some(0));
    assert_eq!(
        throttle.take_op().unwrap_err(),
        ThrottleError::BudgetExhausted
    );
}

#[test]
fn no_op_budget_means_unlimited() {
    let throttle = Throttle::new(ThrottleConfig::new(1, 1000)).unwrap();
    assert_eq!(throttle.remaining_ops(), None);
    for _ in 0..10 {
        throttle.take_op().unwrap();
    }
}

#[test]
fn bad_configs_are_refused() {
    assert_eq!(
        Throttle::new(ThrottleConfig::new(0, 1000)).unwrap_err(),
        ThrottleConfigError::ZeroConcurrency
    );
    assert!(matches!(
        Throttle::new(ThrottleConfig::new(1, 0)).unwrap_err(),
        ThrottleConfigError::RateOutOfRange { .. }
    ));
    assert!(matches!(
        Throttle::new(ThrottleConfig::new(1, 1000).with_burst(0)).unwrap_err(),
        ThrottleConfigError::BurstOutOfRange { .. }
    ));
}
