//! The handful of values any volume -- a single mount or a pool -- hands to the
//! WinFsp adapter, with the endpoint-specific bits left behind.
//!
//! This is deliberately *not* [`crate::MountConfig`]: a pool has no single
//! endpoint, bucket or prefix, and a pool built by pretending it did would leak a
//! fake endpoint into logs, `doctor` and the support bundle. So both a mount
//! ([`MountConfig::shape`](crate::MountConfig::shape)) and a pool build one of
//! these, and the adapter reads only this.

/// Everything the adapter needs to stand a volume up, decoupled from the mount
/// configuration it came from.
///
/// It holds plain values and validates nothing: a shape is a carrier, not a
/// contract. Whatever put the numbers there (a mount document, a pool
/// document) is the layer that checks them.
///
/// The volume *label* is not a field here: it is the mount or pool name the
/// caller passes to `VolumeSettings::from_mount`/`from_parts`, because that name
/// is the table key in the document, not a value inside it. The serial number,
/// by contrast, is derived from [`serial_scope`](Self::serial_scope) and
/// [`serial_prefix`](Self::serial_prefix) so two volumes of different buckets
/// (or pools) never share one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeShape {
    /// Configured capacity claim, in bytes: what a fixed volume reports as both
    /// total and free until a live capacity source says otherwise.
    pub volume_size: u64,
    /// True when the volume writes nothing at all.
    pub read_only: bool,
    /// True when lookups are case-sensitive (a native namespace).
    pub case_sensitive: bool,
    /// First input hashed into the volume serial: a mount's bucket, a pool's
    /// name.
    pub serial_scope: String,
    /// Second input hashed into the volume serial: a mount's key prefix, empty
    /// for a pool.
    pub serial_prefix: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A shape is a carrier: it refuses nothing. A zero-byte volume with empty
    /// serial inputs is a legal value here -- the layer that built it is the one
    /// that decides whether those numbers make sense.
    #[test]
    fn a_shape_holds_whatever_it_is_given() {
        let shape = VolumeShape {
            volume_size: 0,
            read_only: false,
            case_sensitive: false,
            serial_scope: String::new(),
            serial_prefix: String::new(),
        };
        assert_eq!(shape.volume_size, 0);
        assert!(shape.serial_scope.is_empty());
        // equality is plain field-by-field, no normalisation
        assert_eq!(shape, shape.clone());
    }
}
