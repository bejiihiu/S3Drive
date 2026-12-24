//! Listing contract against a real endpoint: pagination is a loop the caller
//! drives, so it has to terminate, hand out every key exactly once, and keep
//! the truncation flag and the continuation token consistent with the walk.
//!
//! Same rules as the rest of the suite (`provider_it.rs` states them in full):
//! public `ObjectStore` only, skipped when `S3DRIVE_IT_ENDPOINT` is unset, no
//! weakened assertion and no sleep-and-retry.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use support::*;
// -- listing ----------------------------------------------------------------

/// Five objects are reachable across pages of two, each exactly once, with
/// the truncation flag and the continuation token agreeing with the walk.
#[tokio::test]
async fn listing_walks_every_page_of_two() {
    let Some(it) = It::new("list-pages") else {
        return;
    };
    let names = ["a.bin", "b.bin", "c.bin", "d.bin", "e.bin"];
    for name in names {
        it.store
            .put(
                PutRequest::new(it.key(name), Bytes::from(name.as_bytes())),
                it.token.clone(),
            )
            .await
            .expect("write a listing fixture");
    }

    let prefix = format!("{}/", it.prefix());
    let mut seen: Vec<ObjectKey> = Vec::new();
    let mut page_sizes: Vec<usize> = Vec::new();
    let mut continuation: Option<String> = None;
    let mut pages = 0usize;

    loop {
        let request = ListRequest {
            prefix: prefix.clone(),
            delimiter: None,
            max_keys: 2,
            continuation_token: continuation.clone(),
        };
        let page = it
            .store
            .list_page(request, it.token.clone())
            .await
            .expect("list one page");
        pages += 1;
        page_sizes.push(page.entries.len());
        seen.extend(page.entries.into_iter().map(|entry| entry.key));

        if page.is_truncated {
            let next = page.next_continuation_token.clone().unwrap_or_else(|| {
                panic!("page {pages} says it is truncated but hands out no continuation token")
            });
            assert_ne!(
                continuation.as_deref(),
                Some(next.as_str()),
                "page {pages} returned the continuation token it was given, so the walk cannot end"
            );
            continuation = Some(next);
        } else {
            assert!(
                page.next_continuation_token.is_none(),
                "a final page must not carry a continuation token"
            );
            break;
        }
        assert!(pages < 10, "listing did not terminate after {pages} pages");
    }

    assert_eq!(
        page_sizes,
        vec![2, 2, 1],
        "expected pages of two, two and one, got {page_sizes:?}"
    );

    let mut keys: Vec<String> = seen.iter().map(|key| key.as_str().to_owned()).collect();
    keys.sort();
    keys.dedup();
    assert_eq!(
        keys.len(),
        names.len(),
        "expected each object exactly once, walked {keys:?}"
    );
    for name in names {
        let expected = it.key(name);
        assert!(
            seen.contains(&expected),
            "listing never returned {expected}, got {:?}",
            seen.iter().map(|key| key.as_str()).collect::<Vec<_>>()
        );
    }

    it.cleanup().await;
}
