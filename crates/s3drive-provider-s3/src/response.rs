//! What the provider claims about a ranged response, checked before those
//! bytes reach the trait outcome.
//!
//! Provider headers are untrusted input. A provider that silently ignored
//! `Range` and shipped the whole object must not pass as "here is your
//! slice" -- that is wrong data with no error attached -- and a header that
//! is inverted or wider than the object it describes must be a typed refusal
//! rather than arithmetic that panics in debug and wraps in release.

use s3drive_storage::StorageError;

/// Parsed `Content-Range: bytes <start>-<end>/<total-or-*>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ContentRange {
    pub(crate) start: u64,
    pub(crate) end: u64,
    pub(crate) total: Option<u64>,
}

/// Synthetic provider code for a response body that outgrew the bound the
/// adapter set for the request. Permanent: retrying the same request against
/// the same endpoint would only stream the same too-large body again.
pub(crate) const CODE_RESPONSE_TOO_LARGE: &str = "ResponseTooLarge";

/// One spelling for every "the provider's range claim is unusable" refusal,
/// so a caller can tell a lying provider from a transport or auth failure.
fn mismatch(message: impl Into<String>) -> StorageError {
    StorageError::provider(Some("RangeHeaderMismatch".to_owned()), message)
}

/// The provider's response is larger than this call is allowed to
/// materialise. Refused while streaming, so the body never lands in memory up
/// to whatever size the provider chose.
pub(crate) fn response_too_large(limit: u64, detail: impl Into<String>) -> StorageError {
    StorageError::provider(
        Some(CODE_RESPONSE_TOO_LARGE.to_owned()),
        format!(
            "provider response exceeded the {limit}-byte body cap: {}",
            detail.into()
        ),
    )
}

/// Refuse a response whose declared length is already over `limit`, before a
/// single body byte is read. A chunked response has no declared length and is
/// caught by [`check_body_growth`] while it streams.
pub(crate) fn check_declared_length(
    content_length: Option<u64>,
    content_range: Option<ContentRange>,
    limit: u64,
) -> Result<(), StorageError> {
    if let Some(announced) = content_length
        && announced > limit
    {
        return Err(response_too_large(
            limit,
            format!("provider announced a {announced}-byte body"),
        ));
    }
    if let Some(cr) = content_range
        && let Some(span) = cr
            .end
            .checked_sub(cr.start)
            .and_then(|span| span.checked_add(1))
        && span > limit
    {
        return Err(response_too_large(
            limit,
            format!(
                "provider content-range {}-{} spans {span} bytes",
                cr.start, cr.end
            ),
        ));
    }
    Ok(())
}

/// Add one streamed chunk to what the body already holds, refusing as soon as
/// the result would cross `limit`. Checked arithmetic on purpose: a hostile
/// length must not be able to wrap the sum.
pub(crate) fn check_body_growth(
    held: usize,
    incoming: usize,
    limit: u64,
) -> Result<(), StorageError> {
    let held = u64::try_from(held)
        .map_err(|_| response_too_large(limit, "body length does not fit in u64"))?;
    let incoming = u64::try_from(incoming)
        .map_err(|_| response_too_large(limit, "chunk length does not fit in u64"))?;
    let total = held
        .checked_add(incoming)
        .ok_or_else(|| response_too_large(limit, "body length overflowed u64"))?;
    if total > limit {
        return Err(response_too_large(
            limit,
            format!("the body carried at least {total} bytes"),
        ));
    }
    Ok(())
}

/// Parse a provider `Content-Range` header.
///
/// A header that is present but cannot be read as a span is refused instead
/// of being dropped: dropping it would fall back to the weaker byte-count
/// check on a response the provider is already being creative about.
pub(crate) fn parse_content_range(raw: &str) -> Result<ContentRange, StorageError> {
    let malformed = || mismatch(format!("malformed content-range header {raw:?}"));
    let rest = raw.trim().strip_prefix("bytes ").ok_or_else(malformed)?;
    let (span, total) = rest.split_once('/').ok_or_else(malformed)?;
    let (start, end) = span.split_once('-').ok_or_else(malformed)?;
    let start: u64 = start.parse().map_err(|_| malformed())?;
    let end: u64 = end.parse().map_err(|_| malformed())?;
    if end < start {
        return Err(mismatch(format!(
            "provider content-range {start}-{end} ends before it starts"
        )));
    }
    let total = if total == "*" {
        None
    } else {
        Some(total.parse::<u64>().map_err(|_| malformed())?)
    };
    Ok(ContentRange { start, end, total })
}

/// Cross-check a ranged response against what was asked for. Returns the
/// total object size when the provider reported one.
///
/// The span is recomputed with checked arithmetic on purpose: `end < start`
/// would underflow a plain subtraction, and that panic (or, worse, the
/// wrapped length in a release build) is exactly what untrusted input must
/// never be able to reach.
pub(crate) fn check_range_response(
    requested_start: u64,
    requested_len: Option<u64>,
    data_len: u64,
    content_range: Option<ContentRange>,
) -> Result<Option<u64>, StorageError> {
    if let Some(cr) = content_range {
        if cr.start != requested_start {
            return Err(mismatch(format!(
                "provider returned a range starting at {} but {requested_start} was requested",
                cr.start
            )));
        }
        // providers may clamp to EOF, so a short span is legitimate; a span
        // that cannot be a length at all, or one that runs past the object
        // it claims to describe or past what was asked for, is not.
        let span_len = cr
            .end
            .checked_sub(cr.start)
            .and_then(|span| span.checked_add(1))
            .ok_or_else(|| {
                mismatch(format!(
                    "provider content-range {}-{} is not a usable span",
                    cr.start, cr.end
                ))
            })?;
        if let Some(total) = cr.total
            && cr.end >= total
        {
            return Err(mismatch(format!(
                "provider content-range {}-{} ends past the {total}-byte object",
                cr.start, cr.end
            )));
        }
        if let Some(want) = requested_len {
            let requested_end = requested_start
                .checked_add(want)
                .ok_or_else(|| mismatch("requested range overflows the offset space"))?;
            if cr.end >= requested_end {
                return Err(mismatch(format!(
                    "provider content-range {}-{} runs past the requested range (exclusive end {requested_end})",
                    cr.start, cr.end
                )));
            }
        }
        if data_len != span_len {
            return Err(mismatch(format!(
                "provider content-range claims {span_len} bytes but the body carried {data_len}"
            )));
        }
        return Ok(cr.total);
    }
    if let Some(want) = requested_len {
        if data_len > want {
            return Err(mismatch(format!(
                "provider returned {data_len} bytes for a {want}-byte range (Range header ignored?)"
            )));
        }
        if data_len < want {
            return Err(mismatch(format!(
                "provider returned only {data_len} bytes for a {want}-byte range without a \
                 content-range saying the object ended there"
            )));
        }
    }
    Ok(None)
}

/// Cross-check a whole-object response -- one that carried no `Range` header.
///
/// `Content-Length` is the object's size, and that is the only honest source
/// for it here: there is no `Content-Range` to read a total from. A body
/// shorter than the announced length is a truncated stream, not a short
/// object, so it is refused; when the provider announced no length at all the
/// answer stays "unknown" instead of inventing a size from the bytes that
/// happened to arrive. A `Content-Range` on a whole-object read means the
/// provider answered a *partial* read, so its span cannot stand for the
/// object.
pub(crate) fn check_whole_object_response(
    data_len: u64,
    content_length: Option<u64>,
    content_range: Option<ContentRange>,
) -> Result<Option<u64>, StorageError> {
    if let Some(cr) = content_range {
        return Err(mismatch(format!(
            "provider answered a whole-object read with a content-range of {}-{}",
            cr.start, cr.end
        )));
    }
    match content_length {
        Some(announced) if announced != data_len => Err(mismatch(format!(
            "provider announced {announced} bytes but the body carried {data_len}"
        ))),
        announced => Ok(announced),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn content_range_parses_and_checks() {
        let cr = parse_content_range("bytes 100-199/1234").unwrap();
        assert_eq!(
            cr,
            ContentRange {
                start: 100,
                end: 199,
                total: Some(1234)
            }
        );
        assert_eq!(parse_content_range("bytes 0-9/*").unwrap().total, None);
        assert!(parse_content_range("nonsense").is_err());
        assert!(parse_content_range("bytes 100-99/1234").is_err());

        // exact slice: fine, total surfaces
        assert_eq!(
            check_range_response(100, Some(100), 100, Some(cr)).unwrap(),
            Some(1234)
        );
        // provider shipped a different span than claimed: refuse
        assert!(check_range_response(100, Some(100), 50, Some(cr)).is_err());
        // wrong start: refuse
        assert!(check_range_response(0, Some(100), 100, Some(cr)).is_err());
        // no content-range and more bytes than asked: Range was ignored
        assert!(check_range_response(10, Some(5), 999, None).is_err());
        // no content-range and fewer bytes than asked: a truncated answer
        assert!(check_range_response(10, Some(5), 4, None).is_err());
        // same with a closed range that names its length
        assert!(check_range_response(0, Some(4096), 10, None).is_err());
        // open-ended range without headers: nothing to check against
        assert_eq!(check_range_response(10, None, 42, None).unwrap(), None);
    }

    #[test]
    fn declared_lengths_over_the_cap_are_refused_before_the_body() {
        assert!(check_declared_length(Some(4096), None, 4096).is_ok());
        assert!(check_declared_length(None, None, 4096).is_ok());
        let over = check_declared_length(Some(4097), None, 4096)
            .expect_err("a declared length over the cap must be refused");
        assert_eq!(
            match &over {
                StorageError::Provider { code, .. } => code.as_deref(),
                _ => None,
            },
            Some(CODE_RESPONSE_TOO_LARGE)
        );
        // a content-range wider than the cap is refused even without a
        // content-length header (a chunked answer can still claim a span)
        let wide = ContentRange {
            start: 0,
            end: 8191,
            total: Some(1024 * 1024),
        };
        assert!(check_declared_length(None, Some(wide), 4096).is_err());
        // an inverted span is left for check_range_response to refuse
        let inverted = ContentRange {
            start: 10,
            end: 9,
            total: None,
        };
        assert!(check_declared_length(None, Some(inverted), 4096).is_ok());
    }

    #[test]
    fn body_growth_is_checked_while_streaming() {
        assert!(check_body_growth(0, 4096, 4096).is_ok());
        assert!(check_body_growth(4096, 0, 4096).is_ok());
        let over =
            check_body_growth(4096, 1, 4096).expect_err("one byte past the cap must be refused");
        assert_eq!(
            match &over {
                StorageError::Provider { code, .. } => code.as_deref(),
                _ => None,
            },
            Some(CODE_RESPONSE_TOO_LARGE)
        );
        // a hostile chunk length cannot wrap the sum past the cap
        assert!(check_body_growth(usize::MAX, 2, u64::MAX - 1).is_err());
    }

    #[test]
    fn content_range_end_before_start_is_a_typed_error_not_an_underflow() {
        // a provider-supplied header is untrusted input: `end < start` used
        // to be subtracted before anything else, panicking in debug and
        // wrapping the span length in release. it has to be a refusal.
        let inverted = ContentRange {
            start: 100,
            end: 99,
            total: Some(1234),
        };
        let err = check_range_response(100, Some(100), 0, Some(inverted))
            .expect_err("an inverted span must be refused");
        assert!(
            matches!(err, StorageError::Provider { .. }),
            "expected a provider error, got {err:?}"
        );
    }

    #[test]
    fn content_range_end_past_the_object_is_refused() {
        // the provider says the object is 100 bytes and that it sent bytes
        // 0-500 of it: the two claims cannot both hold.
        let past_eof = ContentRange {
            start: 0,
            end: 500,
            total: Some(100),
        };
        let err = check_range_response(0, Some(501), 501, Some(past_eof))
            .expect_err("a span past the reported object size must be refused");
        assert!(
            matches!(err, StorageError::Provider { .. }),
            "expected a provider error, got {err:?}"
        );
    }

    #[test]
    fn content_range_end_past_the_requested_range_is_refused() {
        // asked for 100 bytes at offset 0, got a claim of 200: answering
        // that as "here is your slice" would hand the caller bytes it never
        // asked for.
        let too_wide = ContentRange {
            start: 0,
            end: 199,
            total: Some(1234),
        };
        let err = check_range_response(0, Some(100), 200, Some(too_wide))
            .expect_err("a span wider than the request must be refused");
        assert!(
            matches!(err, StorageError::Provider { .. }),
            "expected a provider error, got {err:?}"
        );
    }

    #[test]
    fn whole_object_response_is_checked_against_its_content_length() {
        // the empty object: nothing announced, nothing carried -> zero
        assert_eq!(
            check_whole_object_response(0, Some(0), None).unwrap(),
            Some(0)
        );
        // non-empty: the announced length *is* the object size
        assert_eq!(
            check_whole_object_response(64, Some(64), None).unwrap(),
            Some(64)
        );
        // a body shorter than the announced length is a truncated stream,
        // not a small object
        assert!(check_whole_object_response(10, Some(64), None).is_err());
        // no announced length: honest "unknown", never an invented size
        assert_eq!(check_whole_object_response(10, None, None).unwrap(), None);
        // a content-range on a whole-object read means a partial answer
        let partial = ContentRange {
            start: 0,
            end: 9,
            total: Some(10),
        };
        assert!(check_whole_object_response(10, Some(10), Some(partial)).is_err());
    }

    #[test]
    fn clamped_span_at_eof_still_passes() {
        // 20 bytes asked at offset 90 of a 100-byte object: the provider
        // clamps to 90-99, which is a legitimate short answer.
        let clamped = ContentRange {
            start: 90,
            end: 99,
            total: Some(100),
        };
        assert_eq!(
            check_range_response(90, Some(20), 10, Some(clamped)).unwrap(),
            Some(100)
        );
    }
}
