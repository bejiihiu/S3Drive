//! The keyed MAC chain primitive: [`MacKey`] and [`chain_mac`].
//!
//! The chunk control plane lives in `s3drive-transaction` and keeps its own
//! key families under `<reserved_prefix>/chunks/`; what it borrows from here
//! is the one keyed-hash recipe the whole pool control surface signs with.
//! Nothing else of the old object control area survives.

use std::fmt;

/// The key the control records are chained with, taken from the sealed
/// credential blob of the control member.
///
/// The `Debug` implementation prints nothing that could leave a log line,
/// because a leaked chain key is a bucket anyone can rewrite.
#[derive(PartialEq, Eq)]
pub struct MacKey([u8; 32]);

impl MacKey {
    /// The key, as the credential blob hands it over.
    #[must_use]
    pub const fn new(key: [u8; 32]) -> Self {
        Self(key)
    }

    /// Derive the chain key from the control member's own secret.
    ///
    /// The derivation string is the one the pool has always used; rotating the
    /// control member's secret starts a new chain (and changes the dedup key),
    /// and a restore says so instead of guessing.
    #[must_use]
    pub fn derive(secret: &[u8]) -> Self {
        Self(blake3::derive_key("s3drive pool control chain v1", secret))
    }

    /// The raw 32 chain-key bytes.
    ///
    /// Needed where the key bytes themselves are the input: the chunk store
    /// derives its dedup key from them, and the control plane is built from
    /// [`MacKey::new`] again.
    #[must_use]
    pub const fn to_bytes(&self) -> [u8; 32] {
        self.0
    }

    /// Keyed MAC over `parts`, lowercase hex.
    ///
    /// Feeds the pieces to one keyed blake3 hasher in order, so the result is
    /// `blake3::keyed_hash(key, concat(parts))`. This is the primitive every
    /// control object signs with; [`chain_mac`] is the record-chain recipe on
    /// top of it, and the chunk control plane adds its own domain-separated
    /// recipes without a second copy of the hasher.
    #[must_use]
    pub fn mac(&self, parts: &[&[u8]]) -> String {
        let mut hasher = blake3::Hasher::new_keyed(&self.0);
        for part in parts {
            hasher.update(part);
        }
        hasher.finalize().to_hex().to_string()
    }
}

impl fmt::Debug for MacKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("MacKey(<redacted>)")
    }
}

/// The MAC of one control record: `blake3::keyed_hash(key, prev_mac || seq_be ||
/// payload)`, fed to the hasher in those three pieces.
///
/// Public because the chunk control plane keeps the same recipe for its own
/// journal chain rather than spelling a second one.
#[must_use]
pub fn chain_mac(key: &MacKey, prev_mac: &str, seq: u64, payload: &[u8]) -> String {
    let mut hasher = blake3::Hasher::new_keyed(&key.0);
    hasher.update(prev_mac.as_bytes());
    hasher.update(&seq.to_be_bytes());
    hasher.update(payload);
    hasher.finalize().to_hex().to_string()
}
