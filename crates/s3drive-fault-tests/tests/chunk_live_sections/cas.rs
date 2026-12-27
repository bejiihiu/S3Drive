use crate::chunk_live_support::*;
use crate::*;

use s3drive_manifest::{FileRef, HEAD_FORMAT_VERSION, HeadRecord, Protection};
use s3drive_storage::StorageError;
use s3drive_transaction::ControlError;

// ---------------------------------------------------------------------------
// (d) conditional head CAS on the real control member + same-base put races
// ---------------------------------------------------------------------------

#[tokio::test]
async fn conditional_head_cas_has_exactly_one_winner() {
    let Some(env) = LiveEnv::load() else {
        return;
    };
    // The control member must confirm conditional writes; say it first, with
    // the remedy, instead of building a world on an unconfirmed profile.
    let probe = probe_conditional_put(&env, &env.test_prefix("conditional-head-cas")).await;
    assert!(
        probe.is_confirmed(),
        "the chunk control plane needs a control member that confirms conditional writes; this \
         endpoint answered: {}. Remediation: run the live contract against an endpoint that \
         honours If-None-Match/If-Match (Amazon S3, Cloudflare R2, SeaweedFS 4.59); the engine \
         refuses heads/manifests on an unconfirmed profile by design.",
        probe.describe()
    );
    println!(
        "LIVE conditional-put probe [{}]: {}",
        env.describe(),
        probe.describe()
    );

    let world = LiveWorld::open(
        env,
        "conditional-head-cas",
        &[("m0", "d0")],
        policy(Protection::Single),
        None,
    )
    .await;
    const KEY: &str = "cas/head.bin";
    let first = world.put_new(KEY, content(21, 128)).await;
    let rev1 = rev_etag(&first.revision);
    let file_ref = FileRef::of_key(KEY);
    let (head1, etag1) = world
        .plane()
        .read_head(&file_ref, token())
        .await
        .unwrap()
        .expect("head after the first put");
    assert_eq!(head1.generation, 1);
    assert_eq!(head1.manifest_sha256, {
        let row = world.file_row(KEY).unwrap();
        row.manifest_sha256.clone().unwrap()
    });
    let _ = rev1;

    // Two different generation-2 heads claiming the same base etag.
    let epoch = world.plane().epoch().to_owned();
    let manifest_key = world.plane().manifest_key(&file_ref, 2);
    let make_head = |sha_byte: u8| HeadRecord {
        format: HEAD_FORMAT_VERSION,
        epoch: epoch.clone(),
        file_ref: file_ref.clone(),
        generation: 2,
        manifest_key: manifest_key.clone(),
        manifest_sha256: format!("{sha_byte:02x}").repeat(32),
        size: head1.size,
        chunk_size: head1.chunk_size,
        deleted: false,
        committed_at_ms: head1.committed_at_ms + 1,
    };
    let rec_a = make_head(0xaa);
    let rec_b = make_head(0xbb);
    let (result_a, result_b) = tokio::join!(
        world.plane().publish_head(&rec_a, Some(&etag1), token()),
        world.plane().publish_head(&rec_b, Some(&etag1), token()),
    );
    let (winner_sha, loser) = match (result_a, result_b) {
        (Ok(_), Ok(_)) => {
            panic!("both conditional head publishes succeeded: the endpoint ignored If-Match")
        }
        (Ok(_), Err(error)) => (rec_a.manifest_sha256.clone(), error),
        (Err(error), Ok(_)) => (rec_b.manifest_sha256.clone(), error),
        (Err(a), Err(b)) => panic!("both conditional head publishes failed: a={a:?} b={b:?}"),
    };
    match &loser {
        ControlError::PreconditionFailed { .. } => {}
        other => panic!("the losing head publish must be PreconditionFailed, got {other:?}"),
    }
    let (head_after, etag_after) = world
        .plane()
        .read_head(&file_ref, token())
        .await
        .unwrap()
        .expect("head after the CAS race");
    assert_ne!(
        etag_after, etag1,
        "the winning publish must move the head etag"
    );
    assert_eq!(head_after.generation, 2);
    assert_eq!(
        head_after.manifest_sha256, winner_sha,
        "the head must hold the winner's record"
    );
    println!("LIVE conditional-head CAS: exactly one winner (gen 2), loser = {loser}");

    // Same base generation at the store/commit level, sequential: the second
    // write is a precondition failure and the winner's revision/bytes stand.
    const SEQ: &str = "cas/seq.bin";
    let base = world.put_new(SEQ, content(22, 64)).await;
    let base_rev = rev_etag(&base.revision);
    let v2 = world
        .put_cond(SEQ, content(23, 64), match_etag(&base_rev))
        .await
        .unwrap();
    assert_revision_generation(&v2.revision, 2);
    assert_precondition(
        world
            .put_cond(SEQ, content(24, 64), match_etag(&base_rev))
            .await,
        "a put against the superseded base generation",
    );
    let v2_etag = rev_etag(&v2.revision);
    assert_eq!(
        world.head_meta(SEQ).await.unwrap().revision.etag.as_ref(),
        Some(&v2_etag)
    );
    assert_eq!(world.get_full(SEQ).await.unwrap(), content(23, 64));

    // Concurrent same-base puts on one key: exactly one wins; the other is a
    // precondition failure or the catalog's active-transaction refusal (mapped
    // to Provider{code:"catalog"} today).
    const RACE: &str = "cas/race.bin";
    let base = world.put_new(RACE, content(25, 64)).await;
    let base_rev = rev_etag(&base.revision);
    let body_a = content(26, 64);
    let body_b = content(27, 64);
    let (put_a, put_b) = tokio::join!(
        world.put_cond(RACE, body_a.clone(), match_etag(&base_rev)),
        world.put_cond(RACE, body_b.clone(), match_etag(&base_rev)),
    );
    let (winner_body, loser) = match (put_a, put_b) {
        (Ok(_), Ok(_)) => panic!("two puts from one base generation both succeeded"),
        (Ok(_), Err(error)) => (body_a, error),
        (Err(error), Ok(_)) => (body_b, error),
        (Err(a), Err(b)) => panic!("both same-base puts failed: a={a:?} b={b:?}"),
    };
    match &loser {
        StorageError::PreconditionFailed => {}
        StorageError::Provider {
            code: Some(code), ..
        } if code == "catalog" => {
            println!(
                "NOTE live same-base put race: loser refused by the catalog active-transaction \
                 gate ({loser}), mapped to Provider{{catalog}} rather than PreconditionFailed"
            );
        }
        other => panic!(
            "the losing same-base put must be PreconditionFailed (or an active-transaction \
             conflict), got {other:?}"
        ),
    }
    assert_eq!(world.get_full(RACE).await.unwrap(), winner_body);

    // KEY's control head was deliberately moved to a synthetic generation 2
    // for the CAS proof (its catalog row is still generation 1): cleanup below
    // deletes objects directly, never through the store, so nothing else
    // touches KEY's disagreeing head.
    world.cleanup().await;
}
