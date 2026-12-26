//! Pool and member identifiers.
//!
//! One shape for both: a short lower-case label that can be a map key, a
//! directory name and part of a physical key without escaping. The member id is
//! deliberately tight (`[a-z0-9._-]{1,32}`) because it travels inside catalog
//! ids and physical keys — a colon in a member id has to be impossible, not
//! merely refused somewhere later.
//!
//! A member id is also the name of that member's sealed credential file
//! (`<id>.dpapi`, built by `s3drive-credentials`), so it carries one rule the
//! pool alphabet alone would let through: Windows device names are refused,
//! because a file called `con.dpapi` cannot be created.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use thiserror::Error;

/// Longest pool name accepted, in bytes.
pub const MAX_POOL_ID_LEN: usize = 64;

/// Longest member id accepted, in bytes. The limit is small on purpose: the id
/// is embedded in a physical key and in an upload id.
pub const MAX_MEMBER_ID_LEN: usize = 32;

/// Why a pool or member id was refused.
/// `#[error]` carries the message; the enum is exempt from per-variant docs.
#[allow(missing_docs)]
#[derive(Debug, Error, PartialEq, Eq)]
pub enum IdError {
    #[error("identifier is empty")]
    Empty,
    #[error("identifier is {len} bytes, the limit is {max}")]
    TooLong { len: usize, max: usize },
    #[error("identifier may only contain a-z, 0-9, '.', '_' and '-': {raw:?}")]
    Char { raw: String },
    #[error("identifier cannot be a dot name: {raw:?}")]
    DotName { raw: String },
    #[error(
        "identifier {raw:?} is a reserved Windows device name; it is also the file name of the \
         member's credential blob, so it has to be a legal file name"
    )]
    DeviceName { raw: String },
}

fn check_id(raw: &str, max: usize) -> Result<(), IdError> {
    if raw.is_empty() {
        return Err(IdError::Empty);
    }
    if raw.len() > max {
        return Err(IdError::TooLong {
            len: raw.len(),
            max,
        });
    }
    if raw == "." || raw == ".." {
        return Err(IdError::DotName {
            raw: raw.to_owned(),
        });
    }
    let ok = raw
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-'));
    if !ok {
        return Err(IdError::Char {
            raw: raw.to_owned(),
        });
    }
    Ok(())
}

/// Device names Windows keeps for devices, with or without an extension.
///
/// The same list `s3drive-credentials` refuses in `validate_member_id`; keep the
/// two in sync if it ever moves. It lives here too because the pool must refuse
/// the id before a member is loaded, not leave the caller to discover that its
/// credentials file cannot be written.
const DEVICE_NAMES: [&str; 22] = [
    "con", "prn", "aux", "nul", "com1", "com2", "com3", "com4", "com5", "com6", "com7", "com8",
    "com9", "lpt1", "lpt2", "lpt3", "lpt4", "lpt5", "lpt6", "lpt7", "lpt8", "lpt9",
];

/// `CON`, `prn.txt`, `LPT1` — the stem before the first dot is a device name.
fn is_device_name(raw: &str) -> bool {
    let stem = raw.split('.').next().unwrap_or(raw);
    DEVICE_NAMES.contains(&stem)
}

fn check_pool_id(raw: &str) -> Result<(), IdError> {
    check_id(raw, MAX_POOL_ID_LEN)
}

fn check_member_id(raw: &str) -> Result<(), IdError> {
    check_id(raw, MAX_MEMBER_ID_LEN)?;
    if is_device_name(raw) {
        return Err(IdError::DeviceName {
            raw: raw.to_owned(),
        });
    }
    Ok(())
}

macro_rules! id_type {
    ($(#[$meta:meta])* $name:ident, $check:path) => {
        $(#[$meta])*
        #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name(String);

        impl $name {
            /// Validate and wrap a raw identifier.
            pub fn new(raw: impl Into<String>) -> Result<Self, IdError> {
                let raw = raw.into();
                $check(&raw)?;
                Ok(Self(raw))
            }

            /// The identifier as written.
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl FromStr for $name {
            type Err = IdError;

            fn from_str(raw: &str) -> Result<Self, Self::Err> {
                Self::new(raw)
            }
        }

        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(&self.0)
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let raw = String::deserialize(deserializer)?;
                Self::new(raw).map_err(de::Error::custom)
            }
        }
    };
}

id_type! {
    /// The name of a pool. This is the name a user types and the name of the
    /// pool's catalog file, so it must not collide with a mount name — the
    /// config layer owns that check, not this type.
    PoolId, check_pool_id
}

id_type! {
    /// The name of one member inside a pool. Stable for the life of the member:
    /// it is the catalog's foreign key and part of every physical key.
    ///
    /// It is also the file name of that member's sealed credential blob, so
    /// Windows device names (`con`, `prn`, `nul`, `com1`..`com9`, `lpt1`..`lpt9`,
    /// with or without an extension) are refused even though they fit the
    /// alphabet — a member that loads but cannot be handed keys is worse than a
    /// refused id.
    MemberId, check_member_id
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn member(raw: &str) -> Result<MemberId, IdError> {
        MemberId::new(raw)
    }

    #[test]
    fn member_ids_take_the_documented_alphabet() {
        for ok in ["a", "aws-primary", "r2_primary", "b2.archive", "0"] {
            assert!(member(ok).is_ok(), "{ok:?} should be a valid member id");
        }
        assert!(member(&"x".repeat(32)).is_ok());
        assert_eq!(member("aws-primary").unwrap().as_str(), "aws-primary");
    }

    #[test]
    fn member_ids_refuse_by_name() {
        assert_eq!(member(""), Err(IdError::Empty));
        assert_eq!(
            member(&"x".repeat(33)),
            Err(IdError::TooLong { len: 33, max: 32 })
        );
        assert_eq!(
            member("aws:primary"),
            Err(IdError::Char {
                raw: "aws:primary".into()
            })
        );
        assert_eq!(member("AWS"), Err(IdError::Char { raw: "AWS".into() }));
        assert_eq!(member(".."), Err(IdError::DotName { raw: "..".into() }));
        assert_eq!(member("."), Err(IdError::DotName { raw: ".".into() }));
        assert!(member("aws primary").is_err());
        assert!(member("aws/primary").is_err());
    }

    #[test]
    fn member_ids_refuse_windows_device_names() {
        // a member id becomes `<id>.dpapi`, so these never become a file
        for bad in [
            "con",
            "prn",
            "aux",
            "nul",
            "com1",
            "com9",
            "lpt1",
            "lpt9",
            "con.dpapi",
            "nul.txt",
        ] {
            assert!(
                matches!(member(bad), Err(IdError::DeviceName { .. })),
                "{bad:?} should be refused as a device name"
            );
        }
        // near misses are ordinary ids: only the exact device stems are reserved
        for ok in ["console", "com0", "com10", "lpt0", "primary", "con-1"] {
            assert!(
                member(ok).is_ok(),
                "{ok:?} should still be a valid member id"
            );
        }
    }

    #[test]
    fn pool_ids_are_longer_than_member_ids() {
        assert!(PoolId::new("x".repeat(64)).is_ok());
        assert!(PoolId::new("x".repeat(65)).is_err());
        assert!(PoolId::new("production").is_ok());
    }

    #[test]
    fn ids_sort_and_round_trip_through_serde() {
        let mut ids = ["z", "a", "m"]
            .into_iter()
            .map(|raw| MemberId::new(raw).unwrap())
            .collect::<Vec<_>>();
        ids.sort();
        assert_eq!(
            ids.iter().map(MemberId::as_str).collect::<Vec<_>>(),
            ["a", "m", "z"]
        );

        let id = MemberId::new("aws-primary").unwrap();
        let json = serde_json::to_string(&id).unwrap();
        assert_eq!(json, "\"aws-primary\"");
        assert_eq!(serde_json::from_str::<MemberId>(&json).unwrap(), id);
        assert!(serde_json::from_str::<MemberId>("\"AWS\"").is_err());
    }
}
