//! The base64 codec, in the crate that defines what a checksum's wire form is.
//!
//! S3 native checksums travel base64-encoded in an `x-amz-checksum-*` header, so
//! "is this value a checksum" and "how is a digest spelled" are one question, and
//! [`crate::Checksum`] has to answer it. One alphabet, one padding rule: a second
//! copy of either would be a second place to get them wrong.

/// Standard base64 with padding (`A-Za-z0-9+/`, `=` where the last group is
/// short). Tiny on purpose: a handful of digests per commit, never a hot path.
pub fn base64_encode(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = u32::from(*chunk.get(1).unwrap_or(&0));
        let b2 = u32::from(*chunk.get(2).unwrap_or(&0));
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(ALPHABET[(n >> 18) as usize & 63] as char);
        out.push(ALPHABET[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            ALPHABET[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            ALPHABET[n as usize & 63] as char
        } else {
            '='
        });
    }
    out
}

/// The inverse of [`base64_encode`]: standard alphabet, padding optional.
///
/// Two callers read a value back: the file engine keeps the checksum it sent with
/// each multipart part in its journal and a composite checksum is computed over
/// the *raw* digests those values encode, and [`crate::Checksum`] decodes a value
/// to prove it is the digest width its algorithm produces. A value that is not
/// base64 at all is an error, never a silently short digest.
pub fn base64_decode(text: &str) -> Result<Vec<u8>, String> {
    let mut out = Vec::with_capacity(text.len() / 4 * 3);
    let mut group = [0u8; 4];
    let mut filled = 0usize;
    for byte in text.bytes() {
        if byte == b'=' {
            // padding only ever closes a group, and nothing follows it
            break;
        }
        let value = match byte {
            b'A'..=b'Z' => byte - b'A',
            b'a'..=b'z' => byte - b'a' + 26,
            b'0'..=b'9' => byte - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return Err(format!("{byte:?} is not a base64 character")),
        };
        group[filled] = value;
        filled += 1;
        if filled == 4 {
            let n = (u32::from(group[0]) << 18)
                | (u32::from(group[1]) << 12)
                | (u32::from(group[2]) << 6)
                | u32::from(group[3]);
            out.push((n >> 16) as u8);
            out.push((n >> 8) as u8);
            out.push(n as u8);
            filled = 0;
        }
    }
    match filled {
        0 => {}
        2 => {
            let n = (u32::from(group[0]) << 18) | (u32::from(group[1]) << 12);
            out.push((n >> 16) as u8);
        }
        3 => {
            let n = (u32::from(group[0]) << 18)
                | (u32::from(group[1]) << 12)
                | (u32::from(group[2]) << 6);
            out.push((n >> 16) as u8);
            out.push((n >> 8) as u8);
        }
        // a lone trailing character cannot be a whole byte
        other => return Err(format!("{other} leftover base64 characters")),
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_what_it_encodes() {
        for case in [
            &b""[..],
            b"f",
            b"fo",
            b"foo",
            b"hello world",
            &[0u8; 32][..],
            &[255u8, 0, 128, 7][..],
        ] {
            assert_eq!(base64_decode(&base64_encode(case)).as_deref(), Ok(case));
        }
        assert_eq!(
            base64_decode("uU0nuZNNPgilLlLX2n2r+sSE7+N6U4DukIj3rOLvzek=").map(|bytes| bytes.len()),
            Ok(32)
        );
        // unpadded input is still base64
        assert_eq!(base64_decode("Zg").as_deref(), Ok(&b"f"[..]));
        assert!(base64_decode("****").is_err());
        assert!(base64_decode("Z").is_err(), "one character is no byte");
    }

    #[test]
    fn pads_to_a_multiple_of_four() {
        assert_eq!(base64_encode(b""), "");
        assert_eq!(base64_encode(b"f"), "Zg==");
        assert_eq!(base64_encode(b"fo"), "Zm8=");
        assert_eq!(base64_encode(b"foo"), "Zm9v");
        assert_eq!(base64_encode(b"hello world"), "aGVsbG8gd29ybGQ=");
        // a sha256 digest, the shape a provider checksum actually has
        assert_eq!(
            base64_encode(&[
                0xb9, 0x4d, 0x27, 0xb9, 0x93, 0x4d, 0x3e, 0x08, 0xa5, 0x2e, 0x52, 0xd7, 0xda, 0x7d,
                0xab, 0xfa, 0xc4, 0x84, 0xef, 0xe3, 0x7a, 0x53, 0x80, 0xee, 0x90, 0x88, 0xf7, 0xac,
                0xe2, 0xef, 0xcd, 0xe9
            ]),
            "uU0nuZNNPgilLlLX2n2r+sSE7+N6U4DukIj3rOLvzek="
        );
    }
}
