use crate::chunk_live_support::*;
use crate::*;

use bytes::Bytes;

use s3drive_gc::{GcCtx, GcLimits};
use s3drive_manifest::Protection;
use s3drive_storage::{
    ConditionalWriteSupport, DeleteRequest, HeadRequest, ObjectStore, PutRequest, StorageError,
};

// ---------------------------------------------------------------------------
// (e/f) conditional delete capability: guarded delete or GC deferral, no fake success
// ---------------------------------------------------------------------------

#[tokio::test]
async fn conditional_delete_and_gc_respect_the_provider_guard() {
    let Some(env) = LiveEnv::load() else {
        return;
    };
    let prefix = env.test_prefix("conditional-delete");
    let probe = probe_conditional_delete(&env, &prefix).await;
    let confirmed = probe.is_confirmed();
    println!(
        "LIVE conditional-delete probe [{}]: {}",
        env.describe(),
        probe.describe()
    );
    let support = if confirmed {
        ConditionalWriteSupport::Confirmed
    } else {
        ConditionalWriteSupport::Unavailable
    };
    let world = LiveWorld::open(
        env,
        "conditional-delete",
        &[("m0", "d0")],
        policy(Protection::Single),
        Some(support),
    )
    .await;

    const KEY: &str = "gc/file.bin";
    let len = CHUNK + 1_000;
    let data = content(31, len);
    let put = world.put_new(KEY, data).await;
    let rev = rev_etag(&put.revision);
    assert_eq!(world.count_chunk_rows(), 2);
    assert_eq!(world.count_piece_rows(), 2);
    assert_eq!(world.data_count("m0").await, 2);
    assert_eq!(world.indexed_used("m0"), len as u64);

    assert_eq!(world.member_store("m0").conditional_delete(), support);
    let deleter = world.store().gc_piece_deleter();
    assert_eq!(deleter.conditional_delete_support("m0"), support);

    // delete the file: tombstone; bytes stay for GC
    world.delete_cond(KEY, read_cond(&rev)).await.unwrap();
    assert_eq!(
        world.data_count("m0").await,
        2,
        "a file delete leaves bytes for GC"
    );
    assert_eq!(world.indexed_used("m0"), len as u64);

    let ctx = GcCtx {
        catalog: world.catalog(),
        pieces: deleter.clone(),
        control: world.plane(),
        control_store: world.fleet().control_store().unwrap(),
    };
    let now = now_ms();
    let plan = s3drive_gc::mark(&ctx, now, "live-gc", &token())
        .await
        .unwrap();
    assert_eq!(plan.candidates, 2, "both unreachable chunks are marked");
    assert_eq!(plan.bytes, len as u64);
    let report = s3drive_gc::sweep(&ctx, now + 60_000, 0, &GcLimits::default(), &token())
        .await
        .unwrap();

    if confirmed {
        // the endpoint really enforces If-Match on DeleteObject: a foreign etag
        // is refused and the object stays; its own etag deletes it.
        let store = world.member_store("m0");
        let guard_a = key("gc-probe/a.bin");
        let guard_b = key("gc-probe/b.bin");
        ObjectStore::put(
            store.as_ref(),
            PutRequest::new(guard_a.clone(), Bytes::from_static(b"guard a")),
            token(),
        )
        .await
        .unwrap();
        ObjectStore::put(
            store.as_ref(),
            PutRequest::new(guard_b.clone(), Bytes::from_static(b"guard b longer")),
            token(),
        )
        .await
        .unwrap();
        let etag_b = ObjectStore::head(store.as_ref(), HeadRequest::new(guard_b.clone()), token())
            .await
            .unwrap()
            .revision
            .etag
            .expect("etag of the second guard object");
        assert_precondition(
            ObjectStore::delete(
                store.as_ref(),
                DeleteRequest {
                    key: guard_a.clone(),
                    condition: read_cond(&etag_b),
                },
                token(),
            )
            .await,
            "a guarded delete with another object's etag",
        );
        assert!(
            ObjectStore::head(store.as_ref(), HeadRequest::new(guard_a.clone()), token())
                .await
                .is_ok(),
            "a refused guarded delete must leave the object"
        );
        for guard in [guard_a, guard_b] {
            ObjectStore::delete(store.as_ref(), DeleteRequest::new(guard), token())
                .await
                .unwrap();
        }

        assert_eq!(
            report.swept_chunks, 2,
            "confirmed guarded delete lets GC sweep both chunks: {report:?}"
        );
        assert_eq!(report.swept_pieces, 2);
        assert_eq!(report.bytes_freed, len as u64);
        assert_eq!(report.deferred, 0, "nothing was deferred: {report:?}");
        assert_eq!(report.errors, 0, "no hard failures: {report:?}");
        assert_eq!(world.count_chunk_rows(), 0);
        assert_eq!(world.count_piece_rows(), 0);
        assert_eq!(
            world.indexed_used("m0"),
            0,
            "confirmed piece deletes return the bytes to the ledger"
        );
        assert_eq!(
            world.data_count("m0").await,
            0,
            "GC removed both piece objects from the endpoint"
        );
        println!(
            "LIVE conditional-delete: confirmed -- guarded delete enforced, GC swept 2 chunks / \
             2 pieces, ledger back to 0"
        );
    } else {
        // No conditional delete on this endpoint: GC must defer, never delete blindly.
        assert_eq!(
            report.swept_chunks, 0,
            "GC must not sweep when the member cannot guard deletes: {report:?}"
        );
        assert_eq!(report.swept_pieces, 0);
        assert!(
            report.deferred > 0,
            "a candidate whose member cannot guard deletes must be deferred: {report:?}"
        );
        assert_eq!(
            report.errors, 0,
            "a deferral is not a hard error: {report:?}"
        );
        assert_eq!(
            world.count_chunk_rows(),
            2,
            "chunk rows stay while bytes remain"
        );
        assert_eq!(world.count_piece_rows(), 2);
        assert_eq!(
            world.indexed_used("m0"),
            len as u64,
            "bytes remain counted while they remain stored"
        );
        assert_eq!(
            world.data_count("m0").await,
            2,
            "GC left both objects on the endpoint"
        );

        // a conditioned delete through the adapter is refused, not downgraded to unconditional
        let store = world.member_store("m0");
        let guard = key("gc-probe/no-guard.bin");
        ObjectStore::put(
            store.as_ref(),
            PutRequest::new(guard.clone(), Bytes::from_static(b"no guard")),
            token(),
        )
        .await
        .unwrap();
        let etag = ObjectStore::head(store.as_ref(), HeadRequest::new(guard.clone()), token())
            .await
            .unwrap()
            .revision
            .etag
            .expect("etag of the guard object");
        let refused = ObjectStore::delete(
            store.as_ref(),
            DeleteRequest {
                key: guard.clone(),
                condition: read_cond(&etag),
            },
            token(),
        )
        .await;
        match refused {
            Err(StorageError::InvalidRequest(_)) => {}
            other => panic!(
                "an adapter without confirmed conditional deletes must refuse a guarded delete, \
                 got {other:?}"
            ),
        }
        assert!(
            ObjectStore::head(store.as_ref(), HeadRequest::new(guard.clone()), token())
                .await
                .is_ok(),
            "the refused guarded delete must not have removed the object"
        );
        ObjectStore::delete(store.as_ref(), DeleteRequest::new(guard), token())
            .await
            .unwrap();
        println!(
            "LIVE conditional-delete: unsupported -- GC deferred {} candidate(s), rows/bytes \
             stayed, guarded delete refused (no unconditional fallback)",
            report.deferred
        );
    }
    world.cleanup().await;
}
