//! A live capability probe for one endpoint: the measurement a mount's
//! `[capabilities]` table is supposed to record.
//!
//! The document defaults to honest-unknown, and an endpoint nobody confirmed
//! refuses every write a commit needs -- a volume that mounts and cannot save.
//! This module is how that answer gets measured instead of guessed: it talks to
//! the endpoint with the same client the adapter uses, asks the questions
//! the probe suite in `docs/research/provider-matrix.md` lists, and reports what the endpoint
//! actually answered.
//!
//! What it writes into the bucket is one scratch object under
//! `<prefix>/.s3drive/probe/<uuid>` (plus one two-part upload of 5 MiB parts
//! when the caller asked for the write-side checks). Everything it creates is
//! deleted again, and the unique key keeps two machines probing the same prefix
//! from mistaking each other's object for a leftover.
//!
//! Conditional delete is a write-side check of its own: the endpoint is asked
//! to delete the scratch object under `If-Match`. A delete under a *wrong*
//! etag has to fail (412) before a delete under the fresh one proves anything:
//! an endpoint that ignores the header answers 204 and deletes in both cases,
//! and answering 204 is not a confirmation. Without `--write` the question is
//! not asked (it deletes the scratch object under a condition) and the answer
//! stays `Unknown`.
//!
//! Three outcomes per capability, and the difference matters:
//!
//! - `Confirmed` -- the endpoint answered the way the capability says it should.
//! - `Unavailable` -- the endpoint answered something else (an ignored condition,
//!   a `501`, an explicit refusal). That is an answer, and it is safe to record:
//!   the engine will not send the header.
//! - `Unknown` -- the probe never got an answer it could use (permissions,
//!   transport, an unmapped code), so nothing is claimed. A transport failure is
//!   not even `Unknown`: it fails the whole call, because a profile written on
//!   the strength of a dead endpoint would be a guess with a timestamp.

use std::fmt;
use std::time::Duration;

use bytes::Bytes;
use s3drive_core::{
    ByteRange, Checksum, ChecksumAlgorithm, CompletedPart, Etag, ObjectKey, PartNumber,
    ReadCondition, WriteCondition,
};
use s3drive_storage::ObjectStore as _;
use s3drive_storage::StorageError;
use s3drive_storage::capabilities::{Capabilities, ConditionalWriteSupport};
use s3drive_storage::multipart::{
    AbortMultipartRequest, CompleteMultipartRequest, CreateMultipartRequest, UploadPartRequest,
};
use s3drive_storage::objects::{DeleteRequest, GetRangeRequest, PutRequest};
use tokio_util::sync::CancellationToken;

use crate::config::S3StoreConfig;
use crate::store::S3Store;

/// Where a probe leaves its scratch object: a dot-directory under the mount's
/// own prefix, so nothing outside this prefix is touched and a leftover is
/// obvious in a listing.
pub const PROBE_DIR: &str = ".s3drive/probe";

/// Smallest part any provider accepts (AWS 5 MiB; the last part of an upload is
/// exempt, the regular ones are not). The multipart probe uploads two of these.
pub const PROBE_PART_SIZE: usize = 5 * 1024 * 1024;

/// How long the whole probe may take. Long enough for a two-part upload on a
/// slow link, short enough that a black-holed endpoint fails while the operator
/// is still looking at the screen.
pub const PROBE_TIMEOUT: Duration = Duration::from_secs(90);

/// What one capability's answer was.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeState {
    /// The endpoint did what the capability promises.
    Confirmed,
    /// The endpoint answered, and it does not do this.
    Unavailable,
    /// No usable answer; nothing may be claimed.
    Unknown,
}

impl ProbeState {
    /// The word the `[capabilities]` table uses for this state.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Confirmed => "confirmed",
            Self::Unavailable => "unavailable",
            Self::Unknown => "unknown",
        }
    }
}

impl fmt::Display for ProbeState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// How one line of the probe came out, for the screen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Asked and answered as expected.
    Passed,
    /// Asked and answered "no".
    Absent,
    /// Not asked this run.
    Skipped,
}

/// One step of the probe, in the words it will be printed in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbeCheck {
    pub step: &'static str,
    pub outcome: Outcome,
    pub detail: String,
}

impl ProbeCheck {
    fn passed(step: &'static str, detail: impl Into<String>) -> Self {
        Self {
            step,
            outcome: Outcome::Passed,
            detail: detail.into(),
        }
    }

    fn absent(step: &'static str, detail: impl Into<String>) -> Self {
        Self {
            step,
            outcome: Outcome::Absent,
            detail: detail.into(),
        }
    }

    fn skipped(step: &'static str, detail: impl Into<String>) -> Self {
        Self {
            step,
            outcome: Outcome::Skipped,
            detail: detail.into(),
        }
    }
}

/// Signing keys the probe uses. Never printed: the `Debug` impl is redacted so a
/// caller can log the request it is about to run without leaking a secret.
#[derive(Clone)]
pub struct ProbeCredentials {
    pub access_key: String,
    pub secret_key: String,
}

impl fmt::Debug for ProbeCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ProbeCredentials { access_key: \"<redacted>\", secret_key: \"<redacted>\" }")
    }
}

/// What to probe: one bucket on one endpoint, and whether the caller is willing
/// to spend writes on the answer.
#[derive(Debug, Clone)]
pub struct ProbeRequest {
    pub endpoint: String,
    pub region: String,
    pub bucket: String,
    /// The mount's key prefix; the scratch object goes under it.
    pub prefix: String,
    /// `None` signs with the SDK's own chain, which is what a hand-configured
    /// machine does.
    pub credentials: Option<ProbeCredentials>,
    /// Also probe the write-side checks: a SHA256 round-trip and a two-part
    /// multipart upload (about 10 MiB written and deleted again).
    pub write: bool,
}

/// What the endpoint answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbeReport {
    pub endpoint: String,
    pub bucket: String,
    pub prefix: String,
    /// `If-None-Match: *` on a plain `PutObject`.
    pub conditional_writes: ProbeState,
    /// The same header on `CompleteMultipartUpload`.
    pub conditional_complete: ProbeState,
    /// `DeleteObject` guarded by `If-Match` (`--write` only): a delete under a
    /// wrong etag has to fail with 412, and the delete under the fresh etag has
    /// to remove the scratch object.
    pub conditional_delete: ProbeState,
    /// Multipart upload at all.
    pub multipart: ProbeState,
    /// Algorithms whose checksum the endpoint accepted on a write *and* whose
    /// bytes came back matching on a read.
    pub checksums: Vec<ChecksumAlgorithm>,
    /// Path-style addressing is the one that has to be used
    /// (`endpoint/bucket/key`); false means virtual-hosted works.
    pub path_style: bool,
    /// A ranged `GET` returned exactly the span that was asked for.
    pub range_reads: bool,
    pub checks: Vec<ProbeCheck>,
}

impl ProbeReport {
    /// The one answer a commit depends on. Everything else is a refinement.
    pub fn confirms_writes(&self) -> bool {
        self.conditional_writes == ProbeState::Confirmed
    }
}

/// Probe one endpoint. `Err` means the endpoint never gave an answer worth
/// recording (credentials, transport, a permission failure): the caller must not
/// write a profile from it.
pub async fn run(
    request: &ProbeRequest,
    cancel: &CancellationToken,
) -> Result<ProbeReport, StorageError> {
    match tokio::time::timeout(PROBE_TIMEOUT, measure(request, cancel)).await {
        Ok(result) => result,
        Err(_) => Err(StorageError::provider(
            Some("ProbeTimeout".to_owned()),
            format!(
                "the endpoint did not finish the probe within {} s; nothing was recorded",
                PROBE_TIMEOUT.as_secs()
            ),
        )),
    }
}

async fn measure(
    request: &ProbeRequest,
    cancel: &CancellationToken,
) -> Result<ProbeReport, StorageError> {
    let mut checks = Vec::new();

    // -- addressing: which style this endpoint answers -------------------
    let path_store = build(request, true)?;
    let auto_store = build(request, false)?;
    let path_ok = head_bucket(&path_store, cancel).await;
    let auto_ok = head_bucket(&auto_store, cancel).await;
    let Some(path_style) = choose_addressing(path_ok.is_ok(), auto_ok.is_ok()) else {
        // both failed: the endpoint is not answering this bucket at all, and
        // neither style is worth a profile
        return Err(StorageError::provider(
            Some("ProbeUnreachable".to_owned()),
            format!(
                "neither addressing style reached the bucket: path-style ({}) / \
                 virtual-hosted ({})",
                describe(&path_ok),
                describe(&auto_ok),
            ),
        ));
    };
    if path_style {
        checks.push(ProbeCheck::passed(
            "head bucket (path-style)",
            format!("answers; virtual-hosted does not ({})", describe(&auto_ok)),
        ));
    } else if auto_ok.is_ok() && path_ok.is_ok() {
        checks.push(ProbeCheck::passed(
            "head bucket",
            "path-style and virtual-hosted both answer",
        ));
    } else {
        checks.push(ProbeCheck::passed(
            "head bucket (virtual-hosted)",
            format!("answers; path-style does not ({})", describe(&path_ok)),
        ));
    }
    let store = if path_style { path_store } else { auto_store };

    // -- conditional create on a scratch key -----------------------------
    let key = scratch_key(&request.prefix)?;
    let seed = Bytes::from_static(b"s3drive capability probe");
    let mut conditional_writes = ProbeState::Unknown;
    let mut conditional_complete = ProbeState::Unknown;
    let mut conditional_delete = ProbeState::Unknown;
    let mut multipart = ProbeState::Unknown;
    let mut checksums = Vec::new();
    let mut range_reads = false;
    let mut upload: Option<s3drive_core::UploadId> = None;

    let outcome = async {
        let mut create = PutRequest::new(key.clone(), seed.clone());
        create.condition = WriteCondition::CreateNew;
        let first = store.put(create.clone(), cancel.clone()).await;
        match first {
            Ok(_) => {
                // the key exists now, so the same request must lose
                let verdict = conditional_verdict(
                    "conditional create",
                    store.put(create, cancel.clone()).await,
                )?;
                conditional_writes = verdict.0;
                if verdict.0 == ProbeState::Confirmed {
                    checks.push(ProbeCheck::passed("conditional create", verdict.1));
                } else {
                    checks.push(ProbeCheck::absent("conditional create", verdict.1));
                }
            }
            Err(StorageError::PreconditionFailed) => {
                // a unique key that already exists is somebody else's probe or
                // a very odd endpoint; either way this run cannot answer
                checks.push(ProbeCheck::absent(
                    "conditional create",
                    "the scratch key already exists, so this run cannot tell a \
                     conditional create from an unconditional one",
                ));
            }
            Err(error) => return Err(error),
        }

        // -- a real object for the read-side and the write-side checks ------
        let body = payload(64, 1);
        store
            .put(PutRequest::new(key.clone(), body.clone()), cancel.clone())
            .await?;

        let readable = match ByteRange::from_start_len(8, 16) {
            Ok(range) => range,
            Err(error) => return Err(StorageError::InvalidRequest(error.to_string())),
        };
        match store
            .get_range(GetRangeRequest::new(key.clone(), readable), cancel.clone())
            .await
        {
            Ok(got) if got.data == body.slice(8..24) => {
                range_reads = true;
                checks.push(ProbeCheck::passed(
                    "range get",
                    format!("bytes=8-23 returned {} bytes", got.data.len()),
                ));
            }
            Ok(got) => {
                checks.push(ProbeCheck::absent(
                    "range get",
                    format!(
                        "asked for bytes 8-23, came back with {} bytes",
                        got.data.len()
                    ),
                ));
            }
            Err(error) => match provider_refusal(&error) {
                Some(code) => checks.push(ProbeCheck::absent(
                    "range get",
                    format!("refused with {code}"),
                )),
                None => return Err(error),
            },
        }

        if !request.write {
            checks.push(ProbeCheck::skipped(
                "checksum round-trip",
                "needs --write: it uploads and deletes the scratch object",
            ));
            checks.push(ProbeCheck::skipped(
                "multipart",
                "needs --write: it uploads two 5 MiB parts and deletes them",
            ));
            checks.push(ProbeCheck::skipped(
                "conditional complete",
                "needs --write: a multipart upload is the only way to ask",
            ));
            checks.push(ProbeCheck::skipped(
                "conditional delete",
                "needs --write: it deletes the scratch object under an If-Match condition",
            ));
            return Ok(());
        }

        // -- checksum round-trip --------------------------------------------
        let checksum = sha256_checksum(&body)?;
        {
            let mut put = PutRequest::new(key.clone(), body.clone());
            put.checksum = Some(checksum.clone());
            match store.put(put, cancel.clone()).await {
                Ok(_) => {
                    let mut get = GetRangeRequest::new(key.clone(), ByteRange::open_ended(0));
                    get.expected_checksum = Some(checksum);
                    match store.get_range(get, cancel.clone()).await {
                        Ok(got) if got.data == body => {
                            checksums.push(ChecksumAlgorithm::Sha256);
                            checks.push(ProbeCheck::passed(
                                "checksum round-trip",
                                "SHA256 accepted on write and verified on read",
                            ));
                        }
                        Ok(got) => checks.push(ProbeCheck::absent(
                            "checksum round-trip",
                            format!(
                                "the object came back with {} bytes instead of {}",
                                got.data.len(),
                                body.len()
                            ),
                        )),
                        Err(error) => match provider_refusal(&error) {
                            Some(code) => checks.push(ProbeCheck::absent(
                                "checksum round-trip",
                                format!("the read was refused with {code}"),
                            )),
                            None => return Err(error),
                        },
                    }
                }
                Err(error) => match provider_refusal(&error) {
                    Some(code) => checks.push(ProbeCheck::absent(
                        "checksum round-trip",
                        format!("SHA256 refused with {code}"),
                    )),
                    None => return Err(error),
                },
            }
        }

        // -- multipart, two parts at the provider minimum --------------------
        let created = store
            .create_multipart(CreateMultipartRequest::new(key.clone()), cancel.clone())
            .await;
        let created = match created {
            Ok(created) => Some(created),
            Err(error) => match provider_refusal(&error) {
                Some(code) => {
                    multipart = ProbeState::Unavailable;
                    checks.push(ProbeCheck::absent(
                        "multipart",
                        format!("create_multipart_upload refused with {code}"),
                    ));
                    None
                }
                None => return Err(error),
            },
        };
        if let Some(created) = created {
            upload = Some(created.upload_id.clone());
            let mut parts = Vec::new();
            let mut failure = None;
            for number in 1..=2u8 {
                let part_number = match PartNumber::new(u32::from(number)) {
                    Ok(part) => part,
                    Err(error) => return Err(StorageError::InvalidRequest(error.to_string())),
                };
                let data = payload(PROBE_PART_SIZE, u64::from(number));
                let uploaded = store
                    .upload_part(
                        UploadPartRequest::new(
                            key.clone(),
                            created.upload_id.clone(),
                            part_number,
                            data,
                        ),
                        cancel.clone(),
                    )
                    .await;
                match uploaded {
                    Ok(part) => parts.push(CompletedPart::new(part_number, part.etag)),
                    Err(error) => {
                        failure = Some(error);
                        break;
                    }
                }
            }
            match failure {
                Some(error) => match provider_refusal(&error) {
                    Some(code) => {
                        checks.push(ProbeCheck::absent(
                            "multipart",
                            format!("upload_part refused with {code}"),
                        ));
                    }
                    None => return Err(error),
                },
                None => {
                    // the key exists from the checksum step, so a conditional
                    // complete over it is the question `conditional_complete`
                    // actually records
                    let mut complete = CompleteMultipartRequest::new(
                        key.clone(),
                        created.upload_id.clone(),
                        parts,
                    );
                    complete.condition = WriteCondition::CreateNew;
                    match store.complete_multipart(complete, cancel.clone()).await {
                        Ok(_) => {
                            multipart = ProbeState::Confirmed;
                            conditional_complete = ProbeState::Unavailable;
                            checks
                                .push(ProbeCheck::passed("multipart", "two 5 MiB parts completed"));
                            checks.push(ProbeCheck::absent(
                                "conditional complete",
                                "the endpoint completed over an existing key, so the condition \
                                 was ignored",
                            ));
                        }
                        Err(StorageError::PreconditionFailed) => {
                            multipart = ProbeState::Confirmed;
                            conditional_complete = ProbeState::Confirmed;
                            checks
                                .push(ProbeCheck::passed("multipart", "two 5 MiB parts uploaded"));
                            checks.push(ProbeCheck::passed(
                                "conditional complete",
                                "412 PreconditionFailed over an existing key",
                            ));
                        }
                        Err(error) => match provider_refusal(&error) {
                            Some(code) => {
                                multipart = ProbeState::Confirmed;
                                checks.push(ProbeCheck::passed(
                                    "multipart",
                                    "two 5 MiB parts uploaded",
                                ));
                                checks.push(ProbeCheck::absent(
                                    "conditional complete",
                                    format!("refused with {code}"),
                                ));
                            }
                            None => return Err(error),
                        },
                    }
                }
            }
        }

        // -- conditional delete: a wrong etag must fail, the fresh one delete --
        // a fresh put gives this run an etag nobody else can change (the key is
        // unique to the run). asking only with the right etag would not tell an
        // honoured condition from an ignored one -- both answer 204 and delete --
        // so the question is asked twice: first with an etag that cannot match
        // (412 = the endpoint checks it, 204 = it ignored the header), then with
        // the real one (204 = confirmed).
        let fresh = store
            .put(PutRequest::new(key.clone(), body.clone()), cancel.clone())
            .await?;
        if let Some(etag) = fresh.revision.etag.clone() {
            let wrong = mismatched_etag(&etag)?;
            let ignored_or_enforced =
                store
                    .delete(guarded_delete(key.clone(), wrong), cancel.clone())
                    .await;
            match wrong_etag_verdict(ignored_or_enforced)? {
                None => {
                    // the condition was enforced: the object survived, now delete
                    // it under the etag it actually carries
                    let (state, detail) =
                        real_etag_verdict(store.delete(guarded_delete(key.clone(), etag), cancel.clone()).await)?;
                    conditional_delete = state;
                    if state == ProbeState::Confirmed {
                        checks.push(ProbeCheck::passed("conditional delete", detail));
                    } else {
                        checks.push(ProbeCheck::absent("conditional delete", detail));
                    }
                }
                Some((state, detail)) => {
                    conditional_delete = state;
                    checks.push(ProbeCheck::absent("conditional delete", detail));
                }
            }
        } else {
            checks.push(ProbeCheck::absent(
                "conditional delete",
                "the endpoint returned no etag for the scratch object, so If-Match could not be asked",
            ));
        }
        Ok(())
    }
    .await;

    // whatever the checks concluded, the bucket does not keep the probe's mess
    if let Some(upload_id) = upload {
        let _ = store
            .abort_multipart(
                AbortMultipartRequest {
                    key: key.clone(),
                    upload_id,
                },
                cancel.clone(),
            )
            .await;
    }
    let _ = store.delete(DeleteRequest::new(key), cancel.clone()).await;

    outcome?;

    Ok(ProbeReport {
        endpoint: request.endpoint.clone(),
        bucket: request.bucket.clone(),
        prefix: request.prefix.clone(),
        conditional_writes,
        conditional_complete,
        conditional_delete,
        multipart,
        checksums,
        path_style,
        range_reads,
        checks,
    })
}

/// The store the probe talks through. The profile it carries is the *claim* the
/// probe is about to test: conditional writes and completes are marked confirmed
/// so the headers actually go out (the adapter refuses to send a condition it
/// was not told about), and the same goes for a guarded delete, so nothing else
/// is claimed.
fn build(request: &ProbeRequest, path_style: bool) -> Result<S3Store, StorageError> {
    let capabilities = Capabilities {
        conditional_writes: ConditionalWriteSupport::Confirmed,
        conditional_complete: ConditionalWriteSupport::Confirmed,
        multipart: true,
        checksums: vec![ChecksumAlgorithm::Sha256],
        path_style,
        versioning: false,
        copy: false,
        range_reads: true,
    };
    let mut builder = S3StoreConfig::new(&request.bucket)
        .with_region(&request.region)
        .with_endpoint_url(&request.endpoint)
        .with_force_path_style(path_style)
        .with_capabilities(capabilities)
        .with_conditional_delete(ConditionalWriteSupport::Confirmed)
        .with_max_concurrent_requests(4)
        // a probe reports what happened now, not what happened after three
        // retries; the SDK's own retry layer is already off
        .with_retry_policy(s3drive_utils::RetryPolicy {
            max_attempts: 2,
            ..s3drive_utils::RetryPolicy::default()
        });
    if let Some(credentials) = &request.credentials {
        builder = builder.with_static_credentials(
            credentials.access_key.clone(),
            credentials.secret_key.clone(),
            None,
        );
    }
    builder.build()
}

async fn head_bucket(store: &S3Store, cancel: &CancellationToken) -> Result<(), StorageError> {
    store.head_bucket(cancel.clone()).await
}

/// Which addressing style the endpoint answers, from two `HeadBucket` attempts.
///
/// `Some(true)` means path-style is the one that works and the mount has to be
/// told; `Some(false)` means virtual-hosted does (and path-style being fine too
/// is the `None`-style answer: leave the default alone). Nothing worked is
/// `None`, which is an unreachable endpoint rather than a profile fact.
fn choose_addressing(path_ok: bool, auto_ok: bool) -> Option<bool> {
    match (path_ok, auto_ok) {
        (true, true) => Some(false),
        (false, true) => Some(false),
        (true, false) => Some(true),
        (false, false) => None,
    }
}

/// The scratch key: unique per run, under the mount's own prefix.
fn scratch_key(prefix: &str) -> Result<ObjectKey, StorageError> {
    let name = format!("{PROBE_DIR}/{}", uuid::Uuid::now_v7().simple());
    let key = match prefix.trim_end_matches('/') {
        "" => name,
        prefix => format!("{prefix}/{name}"),
    };
    ObjectKey::new(key).map_err(|error| {
        StorageError::InvalidRequest(format!(
            "the probe could not build its scratch key: {error}"
        ))
    })
}

/// A delete of the probe's own scratch key guarded by an etag.
fn guarded_delete(key: ObjectKey, etag: Etag) -> DeleteRequest {
    let mut request = DeleteRequest::new(key);
    request.condition = ReadCondition::new(Some(etag), None);
    request
}

/// A well-formed etag that cannot equal the scratch object's real one: the
/// precondition has to be visibly checked before a matching delete says
/// anything.
fn mismatched_etag(etag: &Etag) -> Result<Etag, StorageError> {
    let raw = etag.as_str();
    let fake = match raw
        .strip_prefix('"')
        .and_then(|inner| inner.strip_suffix('"'))
    {
        Some(inner) => format!("\"s3drive-probe-{inner}\""),
        None => format!("\"s3drive-probe-{raw}\""),
    };
    Etag::new(fake).map_err(|error| {
        StorageError::InvalidRequest(format!("probe could not build a mismatched etag: {error}"))
    })
}

/// What a delete under a deliberately wrong etag says: `None` means the
/// endpoint refused with 412 (the condition is checked, the object survived,
/// ask with the real etag); `Some` is a final answer, already classified.
fn wrong_etag_verdict(
    result: Result<(), StorageError>,
) -> Result<Option<(ProbeState, String)>, StorageError> {
    match result {
        Ok(()) => Ok(Some((
            ProbeState::Unavailable,
            "the endpoint deleted the object under a wrong etag, so If-Match was ignored"
                .to_owned(),
        ))),
        Err(StorageError::PreconditionFailed) => Ok(None),
        Err(StorageError::ConditionalConflict) => Ok(Some((
            ProbeState::Unknown,
            "409 ConditionalRequestConflict on a wrong etag; nothing recorded".to_owned(),
        ))),
        Err(StorageError::NotFound { .. }) => Ok(Some((
            ProbeState::Unknown,
            "the scratch object was already gone before the guarded delete; nothing recorded"
                .to_owned(),
        ))),
        Err(error) => match provider_refusal(&error) {
            Some(code) => Ok(Some((
                ProbeState::Unavailable,
                format!("the endpoint refused If-Match on a delete with {code}"),
            ))),
            None => Err(error),
        },
    }
}

/// What the delete under the fresh etag says after the wrong-etag check
/// confirmed that the endpoint looks at the header.
fn real_etag_verdict(
    result: Result<(), StorageError>,
) -> Result<(ProbeState, String), StorageError> {
    match result {
        Ok(()) => Ok((
            ProbeState::Confirmed,
            "a wrong etag was refused with 412 and the fresh etag deleted the scratch object"
                .to_owned(),
        )),
        Err(StorageError::PreconditionFailed) => Ok((
            ProbeState::Unknown,
            "412 PreconditionFailed on the fresh etag: not recorded as confirmed".to_owned(),
        )),
        Err(StorageError::ConditionalConflict) => Ok((
            ProbeState::Unknown,
            "409 ConditionalRequestConflict on the fresh etag: not recorded as confirmed"
                .to_owned(),
        )),
        Err(StorageError::NotFound { .. }) => Ok((
            ProbeState::Unknown,
            "the scratch object disappeared before the guarded delete; nothing recorded".to_owned(),
        )),
        Err(error) => match provider_refusal(&error) {
            Some(code) => Ok((
                ProbeState::Unavailable,
                format!("the endpoint refused If-Match on a delete with {code}"),
            )),
            None => Err(error),
        },
    }
}

/// What one conditional request answered.
fn conditional_verdict(
    what: &str,
    result: Result<impl Sized, StorageError>,
) -> Result<(ProbeState, String), StorageError> {
    match result {
        Ok(_) => Ok((
            ProbeState::Unavailable,
            format!(
                "{what}: the endpoint accepted a create over an existing key, so the condition was ignored"
            ),
        )),
        Err(StorageError::PreconditionFailed) => Ok((
            ProbeState::Confirmed,
            format!("{what}: 412 PreconditionFailed"),
        )),
        Err(error) => match provider_refusal(&error) {
            Some(code) => Ok((
                ProbeState::Unavailable,
                format!("{what}: refused with {code}"),
            )),
            None => Err(error),
        },
    }
}

/// A provider code that *is* an answer to the question the probe asked.
///
/// `AccessDenied`, a bad signature and a missing bucket are not answers: they
/// say the probe was not allowed to ask. Our own synthetic transport codes say
/// the same. Everything else -- `501 NotImplemented`, `InvalidRequest`,
/// `EntityTooSmall`, ... -- is the endpoint telling us it will not do this.
fn provider_refusal(error: &StorageError) -> Option<String> {
    const NOT_AN_ANSWER: [&str; 9] = [
        "AccessDenied",
        "InvalidAccessKeyId",
        "SignatureDoesNotMatch",
        "403",
        "404",
        "NotFound",
        "NoSuchBucket",
        "NoSuchUpload",
        "SlowDown",
    ];
    let StorageError::Provider {
        code: Some(code), ..
    } = error
    else {
        return None;
    };
    if NOT_AN_ANSWER.contains(&code.as_str()) || code.starts_with("Sdk") {
        None
    } else {
        Some(code.clone())
    }
}

/// One word about a `HeadBucket` attempt, for a check that is allowed to fail
/// quietly.
fn describe(result: &Result<(), StorageError>) -> String {
    match result {
        Ok(()) => "answered".to_owned(),
        Err(StorageError::Provider {
            code: Some(code), ..
        }) => code.clone(),
        Err(other) => other.to_string(),
    }
}

/// SHA256 of `data`, in the one spelling a provider checksum has: base64.
fn sha256_checksum(data: &Bytes) -> Result<Checksum, StorageError> {
    use sha2::Digest as _;
    Checksum::from_digest(ChecksumAlgorithm::Sha256, &sha2::Sha256::digest(data))
        .map_err(|error| StorageError::InvalidRequest(format!("probe checksum: {error}")))
}

/// Deterministic, non-repeating payload: a shifted or zeroed body cannot pass a
/// byte comparison by accident.
fn payload(len: usize, seed: u64) -> Bytes {
    let mut state = seed | 1;
    let mut out = Vec::with_capacity(len);
    for _ in 0..len {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        out.push((state >> 24) as u8);
    }
    Bytes::from(out)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn request() -> ProbeRequest {
        ProbeRequest {
            endpoint: "https://s3.example.com".to_owned(),
            region: "auto".to_owned(),
            bucket: "b".to_owned(),
            prefix: "workspace".to_owned(),
            credentials: Some(ProbeCredentials {
                access_key: "AKIAEXAMPLE".to_owned(),
                secret_key: "shhh".to_owned(),
            }),
            write: false,
        }
    }

    #[test]
    fn the_request_never_prints_a_secret() {
        let text = format!("{:?}", request());
        assert!(!text.contains("shhh"), "{text}");
        assert!(!text.contains("AKIAEXAMPLE"), "{text}");
        assert!(text.contains("workspace"), "{text}");
    }

    #[test]
    fn the_scratch_key_sits_under_the_mount_prefix() {
        let key = scratch_key("workspace/").unwrap();
        assert!(
            key.as_str().starts_with("workspace/.s3drive/probe/"),
            "{key}"
        );
        let root = scratch_key("").unwrap();
        assert!(root.as_str().starts_with(".s3drive/probe/"), "{root}");
        // and two runs never collide: the conditional create needs a fresh key
        assert_ne!(
            scratch_key("").unwrap().as_str(),
            scratch_key("").unwrap().as_str()
        );
    }

    #[test]
    fn a_prefix_that_cannot_be_a_key_is_refused_not_smuggled() {
        // an object key never starts with '/', so this is a config bug the probe
        // must report instead of silently probing somewhere else
        assert!(scratch_key("/absolute").is_err());
    }

    #[test]
    fn permission_and_transport_errors_are_not_answers() {
        for code in [
            "AccessDenied",
            "SignatureDoesNotMatch",
            "NoSuchBucket",
            "SdkDispatchFailure",
            "SdkCredentialsNotLoaded",
        ] {
            let error = StorageError::provider(Some(code.to_owned()), "nope");
            assert!(provider_refusal(&error).is_none(), "{code}");
        }
        for code in [
            "NotImplemented",
            "MethodNotAllowed",
            "InvalidRequest",
            "EntityTooSmall",
        ] {
            let error = StorageError::provider(Some(code.to_owned()), "no");
            assert_eq!(provider_refusal(&error).as_deref(), Some(code));
        }
        assert!(provider_refusal(&StorageError::PreconditionFailed).is_none());
        assert!(provider_refusal(&StorageError::provider(None, "code-less")).is_none());
    }

    #[test]
    fn only_a_412_reads_as_a_confirmed_condition() {
        let (state, detail) =
            conditional_verdict("put", Err::<(), _>(StorageError::PreconditionFailed))
                .expect("412 is an answer");
        assert_eq!(state, ProbeState::Confirmed);
        assert!(detail.contains("412"), "{detail}");

        let (state, detail) =
            conditional_verdict("put", Ok::<(), _>(())).expect("an accepted create is an answer");
        assert_eq!(state, ProbeState::Unavailable);
        assert!(detail.contains("ignored"), "{detail}");

        let (state, _) = conditional_verdict(
            "put",
            Err::<(), _>(StorageError::provider(
                Some("NotImplemented".to_owned()),
                "no",
            )),
        )
        .expect("a refusal is an answer");
        assert_eq!(state, ProbeState::Unavailable);

        // a permission failure stops the probe instead of being recorded
        assert!(
            conditional_verdict(
                "put",
                Err::<(), _>(StorageError::provider(
                    Some("AccessDenied".to_owned()),
                    "no"
                ))
            )
            .is_err()
        );
    }

    #[test]
    fn the_addressing_choice_follows_what_answered() {
        // only path-style works: the mount has to be told
        assert_eq!(choose_addressing(true, false), Some(true));
        // both work: leave the default (virtual-hosted) alone
        assert_eq!(choose_addressing(true, true), Some(false));
        assert_eq!(choose_addressing(false, true), Some(false));
        // nothing answered: a dead endpoint, not a profile fact
        assert_eq!(choose_addressing(false, false), None);
    }

    #[test]
    fn the_states_speak_the_document_words() {
        for (state, word) in [
            (ProbeState::Confirmed, "confirmed"),
            (ProbeState::Unavailable, "unavailable"),
            (ProbeState::Unknown, "unknown"),
        ] {
            assert_eq!(state.to_string(), word);
        }
    }

    #[test]
    fn the_checksum_carries_the_base64_digest() {
        let body = payload(16, 7);
        let checksum = sha256_checksum(&body).unwrap();
        assert_eq!(checksum.clone().algorithm(), ChecksumAlgorithm::Sha256);
        // base64 of a 32-byte digest is 44 characters ending in '='
        assert_eq!(checksum.value().len(), 44, "{}", checksum.value());
        assert!(checksum.value().ends_with('='), "{}", checksum.value());
        // and it is the digest of the bytes, not of something else
        use sha2::Digest as _;
        let expected = aws_smithy_types::base64::encode(sha2::Sha256::digest(&body));
        assert_eq!(checksum.value(), expected);
    }

    #[test]
    fn the_mismatched_etag_cannot_match_the_real_one() {
        for raw in ["\"abc123\"", "abc123", "W/\"weak\""] {
            let real = Etag::new(raw).unwrap();
            let wrong = mismatched_etag(&real).unwrap();
            assert_ne!(wrong, real);
            assert!(!wrong.as_str().is_empty());
        }
    }

    #[test]
    fn a_wrong_etag_delete_is_enforced_only_on_a_412() {
        // 412: the condition is checked and the object survived -> ask with the
        // real etag next
        assert!(
            wrong_etag_verdict(Err(StorageError::PreconditionFailed))
                .unwrap()
                .is_none()
        );
        // 204 under a wrong etag: the endpoint ignored the header
        let (state, detail) = wrong_etag_verdict(Ok(())).unwrap().unwrap();
        assert_eq!(state, ProbeState::Unavailable);
        assert!(detail.contains("ignored"), "{detail}");
        // a refusal code is an answer ("does not do this")
        let (state, _) = wrong_etag_verdict(Err(StorageError::provider(
            Some("NotImplemented".to_owned()),
            "no",
        )))
        .unwrap()
        .unwrap();
        assert_eq!(state, ProbeState::Unavailable);
        // 409 on a wrong etag is not a usable answer
        let (state, _) = wrong_etag_verdict(Err(StorageError::ConditionalConflict))
            .unwrap()
            .unwrap();
        assert_eq!(state, ProbeState::Unknown);
        // permission/transport failures stop the probe
        assert!(
            wrong_etag_verdict(Err(StorageError::provider(
                Some("AccessDenied".to_owned()),
                "no"
            )))
            .is_err()
        );
    }

    #[test]
    fn the_fresh_etag_delete_confirms_only_on_success() {
        let (state, _) = real_etag_verdict(Ok(())).unwrap();
        assert_eq!(state, ProbeState::Confirmed);
        // 412 on the fresh etag is unexpected, not a confirmation
        let (state, detail) = real_etag_verdict(Err(StorageError::PreconditionFailed)).unwrap();
        assert_eq!(state, ProbeState::Unknown);
        assert!(detail.contains("not recorded"), "{detail}");
        let (state, _) = real_etag_verdict(Err(StorageError::ConditionalConflict)).unwrap();
        assert_eq!(state, ProbeState::Unknown);
        let (state, _) = real_etag_verdict(Err(StorageError::provider(
            Some("InvalidArgument".to_owned()),
            "no",
        )))
        .unwrap();
        assert_eq!(state, ProbeState::Unavailable);
        assert!(
            real_etag_verdict(Err(StorageError::provider(
                Some("AccessDenied".to_owned()),
                "no"
            )))
            .is_err()
        );
    }
}
