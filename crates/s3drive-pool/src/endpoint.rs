//! Member endpoint URLs, and the policy that decides which of them a pool is
//! allowed to talk to.
//!
//! The policy judges the URL *text*. It never resolves a name, never follows a
//! redirect and never asks DNS what an address is — so a hostile name that
//! happens to resolve to a metadata service is not caught here. What it does
//! guarantee is that the operator did not *write* one down: metadata addresses
//! and metadata names are refused outright, link-local is refused, and private
//! ranges are refused unless the policy says this pool really is a LAN pool.
//!
//! The refusals are load errors, not warnings. A pool member whose endpoint is
//! refused is a member that would otherwise send the machine's credentials
//! somewhere it must not go.

use std::fmt;
use std::net::Ipv6Addr;

use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use thiserror::Error;

/// Whether an endpoint may be plain `http`, and whether it may point into a
/// private network.
///
/// Both default to `false`: silence is the strict case, and a LAN pool of MinIO
/// members has to say so.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct HostPolicy {
    /// Allow `http`, but only to a loopback host. TLS is not optional over a
    /// network, and "we are on a LAN" is what `allow_private_addresses` is for.
    pub allow_insecure: bool,
    /// Allow RFC1918 and unique-local addresses. A MinIO on `192.168.1.20` is a
    /// legitimate member; it is also one typo away from something else, so it
    /// is opt-in.
    pub allow_private_addresses: bool,
}

impl HostPolicy {
    /// The default: https only, public hosts only.
    pub fn strict() -> Self {
        Self::default()
    }

    /// Allow plain `http` to a loopback host.
    pub fn with_insecure(self) -> Self {
        Self {
            allow_insecure: true,
            ..self
        }
    }

    /// Allow private and unique-local addresses.
    pub fn with_private_addresses(self) -> Self {
        Self {
            allow_private_addresses: true,
            ..self
        }
    }
}

/// Why a member endpoint was refused. Every variant names the cause; none of
/// them is a catch-all.
/// `#[error]` carries the message; the enum is exempt from per-variant docs.
#[allow(missing_docs)]
#[derive(Debug, Error, PartialEq, Eq)]
pub enum EndpointError {
    #[error("endpoint is empty")]
    Empty,
    #[error("endpoint must be an absolute URL such as https://s3.example.com: {path:?}")]
    NotAbsolute { path: String },
    #[error("endpoint scheme {scheme:?} is not supported; only https is accepted")]
    UnsupportedScheme { scheme: String },
    #[error(
        "plain http is refused: a member endpoint must be https (allow_insecure enables http \
         for a loopback host only)"
    )]
    InsecureScheme,
    #[error("http is only allowed to a loopback host, and {host:?} is not one")]
    InsecureHostNotLoopback { host: String },
    #[error(
        "endpoint carries userinfo (user:password@); credentials belong in the sealed key file"
    )]
    UserInfo,
    #[error("endpoint carries a query string; a member endpoint must not")]
    Query,
    #[error("endpoint carries a fragment; a member endpoint must not")]
    Fragment,
    #[error("endpoint has no host: {path:?}")]
    MissingHost { path: String },
    #[error("endpoint host is not a valid host name or address: {host:?}")]
    InvalidHost { host: String },
    #[error("endpoint port is not a number between 1 and 65535: {port:?}")]
    InvalidPort { port: String },
    #[error("endpoint contains a control character")]
    ControlChar,
    #[error("endpoint points at a cloud metadata service ({host}); that is never a member")]
    MetadataHost { host: String },
    #[error("endpoint points at a link-local address ({host}); that is never a member")]
    LinkLocal { host: String },
    #[error(
        "endpoint points at a private address ({host}); set allow_private_addresses if this pool \
         really is on that network"
    )]
    PrivateAddress { host: String },
    #[error("endpoint path has a '.' or '..' segment: {path:?}")]
    PathSegment { path: String },
}

/// Which class a host falls into, as far as the policy cares. Only loopback
/// matters beyond "allowed", because that is what unlocks plain `http`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HostClass {
    Loopback,
    Public,
}

const METADATA_NAMES: [&str; 3] = ["metadata", "metadata.google.internal", "instance-data"];

/// A validated member endpoint: an absolute `https` URL with a host, no
/// userinfo, no query and no fragment.
///
/// Equality is on the normalized form, so `https://host` and `https://host/`
/// are the same endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Endpoint {
    raw: String,
    secure: bool,
    host: String,
    v6: bool,
    port: Option<u16>,
    path: Option<String>,
}

impl Endpoint {
    /// Parse and validate an endpoint under `policy`.
    pub fn parse(raw: &str, policy: &HostPolicy) -> Result<Self, EndpointError> {
        let raw = raw.trim();
        if raw.is_empty() {
            return Err(EndpointError::Empty);
        }
        if raw.chars().any(char::is_control) {
            return Err(EndpointError::ControlChar);
        }
        let (scheme, rest) = raw
            .split_once("://")
            .ok_or_else(|| EndpointError::NotAbsolute {
                path: raw.to_owned(),
            })?;
        let scheme = scheme.to_ascii_lowercase();
        let secure = match scheme.as_str() {
            "https" => true,
            "http" => false,
            other => {
                return Err(EndpointError::UnsupportedScheme {
                    scheme: other.to_owned(),
                });
            }
        };
        if rest.is_empty() {
            return Err(EndpointError::MissingHost {
                path: raw.to_owned(),
            });
        }
        if rest.contains('#') {
            return Err(EndpointError::Fragment);
        }
        if rest.contains('?') {
            return Err(EndpointError::Query);
        }
        let (authority, path) = match rest.find('/') {
            Some(split) => (&rest[..split], Some(&rest[split..])),
            None => (rest, None),
        };
        if authority.contains('@') {
            return Err(EndpointError::UserInfo);
        }
        if authority.is_empty() {
            return Err(EndpointError::MissingHost {
                path: raw.to_owned(),
            });
        }
        let (host, v6, port) = split_authority(authority)?;
        let path = normalize_path(path)?;
        let endpoint = Self {
            raw: render(secure, &host, v6, port, path.as_deref()),
            secure,
            host,
            v6,
            port,
            path,
        };
        endpoint.revalidate(policy)?;
        Ok(endpoint)
    }

    /// Parse under the strict policy: https, public host.
    pub fn parse_strict(raw: &str) -> Result<Self, EndpointError> {
        Self::parse(raw, &HostPolicy::strict())
    }

    /// Re-apply the host policy to an endpoint that already exists.
    ///
    /// Public fields on a member can be changed after construction, so the
    /// policy is checked again at load, not only where the string was parsed.
    pub fn revalidate(&self, policy: &HostPolicy) -> Result<(), EndpointError> {
        if !self.secure && !policy.allow_insecure {
            return Err(EndpointError::InsecureScheme);
        }
        let class = classify(&self.host, self.v6, policy)?;
        if !self.secure && class != HostClass::Loopback {
            return Err(EndpointError::InsecureHostNotLoopback {
                host: self.host.clone(),
            });
        }
        Ok(())
    }

    /// The normalized form, as it would be written in a document.
    pub fn as_str(&self) -> &str {
        &self.raw
    }

    /// The host, lower-case and without IPv6 brackets.
    pub fn host(&self) -> &str {
        &self.host
    }

    /// The explicit port, if one was written.
    pub fn port(&self) -> Option<u16> {
        self.port
    }

    /// The base path, without a trailing slash, when the endpoint has one.
    pub fn path(&self) -> Option<&str> {
        self.path.as_deref()
    }

    /// Whether the scheme is `https`.
    pub fn is_secure(&self) -> bool {
        self.secure
    }
}

impl fmt::Display for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.raw)
    }
}

impl Serialize for Endpoint {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.raw)
    }
}

impl<'de> Deserialize<'de> for Endpoint {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::parse_strict(&raw).map_err(de::Error::custom)
    }
}

fn render(secure: bool, host: &str, v6: bool, port: Option<u16>, path: Option<&str>) -> String {
    let scheme = if secure { "https" } else { "http" };
    let mut out = String::with_capacity(host.len() + path.map_or(0, str::len) + 12);
    out.push_str(scheme);
    out.push_str("://");
    if v6 {
        out.push('[');
        out.push_str(host);
        out.push(']');
    } else {
        out.push_str(host);
    }
    if let Some(port) = port {
        out.push(':');
        out.push_str(&port.to_string());
    }
    if let Some(path) = path {
        out.push_str(path);
    }
    out
}

fn split_authority(authority: &str) -> Result<(String, bool, Option<u16>), EndpointError> {
    if let Some(rest) = authority.strip_prefix('[') {
        let (host, after) = rest
            .split_once(']')
            .ok_or_else(|| EndpointError::InvalidHost {
                host: authority.to_owned(),
            })?;
        if host.is_empty() {
            return Err(EndpointError::MissingHost {
                path: authority.to_owned(),
            });
        }
        // a bracketed host is an IPv6 literal or it is a typo. matching the
        // character set is not enough: `:::`, `a:b` and `..` are all hex/colon/
        // dot, load here, and only die on the first bucket call. parse it.
        let host = host.to_ascii_lowercase();
        if host.parse::<Ipv6Addr>().is_err() {
            return Err(EndpointError::InvalidHost { host });
        }
        let port = match after {
            "" => None,
            _ => Some(parse_port(after.strip_prefix(':').ok_or_else(|| {
                EndpointError::InvalidHost {
                    host: authority.to_owned(),
                }
            })?)?),
        };
        return Ok((host, true, port));
    }
    let (host, port) = match authority.rsplit_once(':') {
        Some((host, port)) => (host, Some(parse_port(port)?)),
        None => (authority, None),
    };
    if host.is_empty() {
        return Err(EndpointError::MissingHost {
            path: authority.to_owned(),
        });
    }
    let ok = host
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-' || b == b'_');
    if !ok || host.ends_with('.') {
        return Err(EndpointError::InvalidHost {
            host: host.to_owned(),
        });
    }
    Ok((host.to_ascii_lowercase(), false, port))
}

fn parse_port(raw: &str) -> Result<u16, EndpointError> {
    if raw.is_empty() || raw.len() > 5 || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return Err(EndpointError::InvalidPort {
            port: raw.to_owned(),
        });
    }
    match raw.parse::<u16>() {
        Ok(port) if port > 0 => Ok(port),
        _ => Err(EndpointError::InvalidPort {
            port: raw.to_owned(),
        }),
    }
}

fn normalize_path(path: Option<&str>) -> Result<Option<String>, EndpointError> {
    let Some(path) = path else {
        return Ok(None);
    };
    if path.chars().any(char::is_control) {
        return Err(EndpointError::ControlChar);
    }
    let body = path.trim_end_matches('/');
    if body.is_empty() {
        return Ok(None);
    }
    for segment in body.split('/') {
        if segment == "." || segment == ".." {
            return Err(EndpointError::PathSegment {
                path: path.to_owned(),
            });
        }
    }
    Ok(Some(body.to_owned()))
}

/// Judge one host. Metadata and link-local are refused whatever the policy
/// says; private ranges need the flag; plain `http` needs a loopback host.
fn classify(host: &str, v6: bool, policy: &HostPolicy) -> Result<HostClass, EndpointError> {
    if v6 {
        classify_v6(host, policy)
    } else {
        classify_v4_or_name(host, policy)
    }
}

fn classify_v4_or_name(host: &str, policy: &HostPolicy) -> Result<HostClass, EndpointError> {
    if METADATA_NAMES.contains(&host) {
        return Err(EndpointError::MetadataHost {
            host: host.to_owned(),
        });
    }
    if host == "localhost" || host.ends_with(".localhost") {
        return Ok(HostClass::Loopback);
    }
    let all_numeric = all_numeric_labels(host);
    if let Some(ip) = parse_ipv4(host) {
        return classify_ipv4(host, ip, policy);
    }
    if all_numeric {
        // "2130706433", "0x7f.0.0.1", "127.1" — shapes a resolver may read as
        // an address. Refuse instead of guessing which one it means.
        return Err(EndpointError::InvalidHost {
            host: host.to_owned(),
        });
    }
    Ok(HostClass::Public)
}

/// Every label is a decimal number or a `0x` hex literal, so the host is an
/// address written in some non-canonical way rather than a name.
fn all_numeric_labels(host: &str) -> bool {
    host.split('.').all(|label| {
        match label
            .strip_prefix("0x")
            .or_else(|| label.strip_prefix("0X"))
        {
            Some(hex) => !hex.is_empty() && hex.bytes().all(|b| b.is_ascii_hexdigit()),
            None => !label.is_empty() && label.bytes().all(|b| b.is_ascii_digit()),
        }
    })
}

fn classify_ipv4(host: &str, ip: [u8; 4], policy: &HostPolicy) -> Result<HostClass, EndpointError> {
    let private = |host: &str| {
        if policy.allow_private_addresses {
            Ok(HostClass::Public)
        } else {
            Err(EndpointError::PrivateAddress {
                host: host.to_owned(),
            })
        }
    };
    match ip {
        [127, ..] => Ok(HostClass::Loopback),
        [169, 254, 169, 254] => Err(EndpointError::MetadataHost {
            host: host.to_owned(),
        }),
        [169, 254, ..] => Err(EndpointError::LinkLocal {
            host: host.to_owned(),
        }),
        [10, ..] | [172, 16..=31, ..] | [192, 168, ..] | [0, ..] => private(host),
        _ => Ok(HostClass::Public),
    }
}

fn classify_v6(host: &str, policy: &HostPolicy) -> Result<HostClass, EndpointError> {
    if let Some(mapped) = host.strip_prefix("::ffff:") {
        let ip = parse_ipv4(mapped).ok_or_else(|| EndpointError::InvalidHost {
            host: host.to_owned(),
        })?;
        return classify_ipv4(host, ip, policy);
    }
    if host == "::1" {
        return Ok(HostClass::Loopback);
    }
    if host == "fd00:ec2::254" {
        return Err(EndpointError::MetadataHost {
            host: host.to_owned(),
        });
    }
    if host == "::" {
        return Err(EndpointError::InvalidHost {
            host: host.to_owned(),
        });
    }
    let first = host.split(':').next().unwrap_or_default();
    if let Ok(group) = u16::from_str_radix(first, 16)
        && (0xfe80..=0xfebf).contains(&group)
    {
        return Err(EndpointError::LinkLocal {
            host: host.to_owned(),
        });
    }
    if first.starts_with("fc") || first.starts_with("fd") {
        return if policy.allow_private_addresses {
            Ok(HostClass::Public)
        } else {
            Err(EndpointError::PrivateAddress {
                host: host.to_owned(),
            })
        };
    }
    Ok(HostClass::Public)
}

fn parse_ipv4(host: &str) -> Option<[u8; 4]> {
    let mut parts = [0u8; 4];
    let mut seen = 0;
    for part in host.split('.') {
        if seen == 4 || part.is_empty() || part.len() > 3 {
            return None;
        }
        if part.len() > 1 && part.starts_with('0') {
            // "010.1.1.1" is octal to some resolvers and decimal to others.
            return None;
        }
        parts[seen] = part.parse::<u8>().ok()?;
        seen += 1;
    }
    (seen == 4).then_some(parts)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn strict(raw: &str) -> Result<Endpoint, EndpointError> {
        Endpoint::parse(raw, &HostPolicy::strict())
    }

    #[test]
    fn a_plain_https_endpoint_is_accepted_and_normalized() {
        let endpoint = strict("  https://S3.Example.COM/  ").unwrap();
        assert_eq!(endpoint.host(), "s3.example.com");
        assert_eq!(endpoint.as_str(), "https://s3.example.com");
        assert!(endpoint.is_secure());
        assert_eq!(endpoint.port(), None);
        assert_eq!(endpoint.path(), None);

        let with_port = strict("https://minio.example.com:9000/s3/").unwrap();
        assert_eq!(with_port.host(), "minio.example.com");
        assert_eq!(with_port.port(), Some(9000));
        assert_eq!(with_port.path(), Some("/s3"));
        assert_eq!(with_port.as_str(), "https://minio.example.com:9000/s3");
    }

    #[test]
    fn host_survives_slash_and_whitespace_normalization() {
        let bare = strict("https://s3.example.com").unwrap();
        let slashed = strict("https://s3.example.com/").unwrap();
        let padded = strict("\t https://s3.example.com/ \n").unwrap();
        assert_eq!(bare.host(), "s3.example.com");
        assert_eq!(slashed.host(), "s3.example.com");
        assert_eq!(padded.host(), "s3.example.com");
        assert_eq!(bare, slashed);
        assert_eq!(bare, padded);
    }

    #[test]
    fn anything_but_https_is_refused_by_name() {
        assert_eq!(
            strict("ftp://example.com"),
            Err(EndpointError::UnsupportedScheme {
                scheme: "ftp".into()
            })
        );
        assert_eq!(
            strict("s3.example.com"),
            Err(EndpointError::NotAbsolute {
                path: "s3.example.com".into()
            })
        );
        assert_eq!(strict(""), Err(EndpointError::Empty));
        assert_eq!(
            strict("http://s3.example.com"),
            Err(EndpointError::InsecureScheme)
        );
    }

    #[test]
    fn plain_http_needs_the_opt_in_and_a_loopback_host() {
        let policy = HostPolicy::strict().with_insecure();
        assert_eq!(
            Endpoint::parse("http://localhost:9000", &policy)
                .unwrap()
                .host(),
            "localhost"
        );
        assert_eq!(
            Endpoint::parse("http://127.0.0.1:9000", &policy)
                .unwrap()
                .host(),
            "127.0.0.1"
        );
        assert_eq!(
            Endpoint::parse("http://[::1]:9000", &policy)
                .unwrap()
                .host(),
            "::1"
        );
        assert_eq!(
            Endpoint::parse("http://minio.example.com", &policy),
            Err(EndpointError::InsecureHostNotLoopback {
                host: "minio.example.com".into()
            })
        );
        let lan_and_insecure = HostPolicy::strict()
            .with_insecure()
            .with_private_addresses();
        assert_eq!(
            Endpoint::parse("http://192.168.1.20:9000", &lan_and_insecure),
            Err(EndpointError::InsecureHostNotLoopback {
                host: "192.168.1.20".into()
            })
        );
    }

    #[test]
    fn credentials_and_url_noise_are_refused() {
        assert_eq!(
            strict("https://user:pass@s3.example.com"),
            Err(EndpointError::UserInfo)
        );
        assert_eq!(
            strict("https://s3.example.com/?x=1"),
            Err(EndpointError::Query)
        );
        assert_eq!(
            strict("https://s3.example.com/#frag"),
            Err(EndpointError::Fragment)
        );
        assert_eq!(
            strict("https:///bucket"),
            Err(EndpointError::MissingHost {
                path: "https:///bucket".into()
            })
        );
        assert_eq!(
            strict("https://s3.example.com:0"),
            Err(EndpointError::InvalidPort { port: "0".into() })
        );
        assert_eq!(
            strict("https://s3.example.com:http"),
            Err(EndpointError::InvalidPort {
                port: "http".into()
            })
        );
        assert!(matches!(
            strict("https://s3.exam\u{7}ple.com"),
            Err(EndpointError::ControlChar)
        ));
        assert!(matches!(
            strict("https://s3.example.com/../etc"),
            Err(EndpointError::PathSegment { .. })
        ));
    }

    #[test]
    fn metadata_services_are_never_a_member() {
        for raw in [
            "https://169.254.169.254",
            "https://169.254.169.254/latest/meta-data/",
        ] {
            assert_eq!(
                strict(raw),
                Err(EndpointError::MetadataHost {
                    host: "169.254.169.254".into()
                }),
                "{raw}"
            );
        }
        // plain http is refused too, though the scheme is named first
        assert!(strict("http://169.254.169.254").is_err());
        assert_eq!(
            Endpoint::parse(
                "http://169.254.169.254",
                &HostPolicy::strict().with_insecure()
            ),
            Err(EndpointError::MetadataHost {
                host: "169.254.169.254".into()
            })
        );
        for name in ["metadata", "metadata.google.internal", "instance-data"] {
            assert_eq!(
                strict(&format!("https://{name}")),
                Err(EndpointError::MetadataHost {
                    host: name.to_owned()
                })
            );
        }
        assert_eq!(
            strict("https://[fd00:ec2::254]"),
            Err(EndpointError::MetadataHost {
                host: "fd00:ec2::254".into()
            })
        );
        assert_eq!(
            strict("https://[::ffff:169.254.169.254]"),
            Err(EndpointError::MetadataHost {
                host: "::ffff:169.254.169.254".into()
            })
        );
        // and no opt-in unlocks them
        let everything = HostPolicy::strict()
            .with_insecure()
            .with_private_addresses();
        assert!(Endpoint::parse("https://169.254.169.254", &everything).is_err());
        assert!(Endpoint::parse("https://metadata.google.internal", &everything).is_err());
    }

    #[test]
    fn link_local_is_refused_even_with_every_flag() {
        let everything = HostPolicy::strict()
            .with_insecure()
            .with_private_addresses();
        for raw in [
            "https://169.254.1.1",
            "https://[fe80::1]",
            "https://[febf::2]",
        ] {
            assert!(
                matches!(
                    Endpoint::parse(raw, &everything),
                    Err(EndpointError::LinkLocal { .. })
                ),
                "{raw} should be link-local"
            );
        }
    }

    #[test]
    fn a_bracketed_address_keeps_its_metadata_and_lan_verdict() {
        // the shape check is `Ipv6Addr` now, and these still classify by address
        assert_eq!(
            strict("https://[::ffff:169.254.169.254]"),
            Err(EndpointError::MetadataHost {
                host: "::ffff:169.254.169.254".into()
            })
        );
        assert_eq!(
            strict("https://[fd00:ec2::254]"),
            Err(EndpointError::MetadataHost {
                host: "fd00:ec2::254".into()
            })
        );
        let everything = HostPolicy::strict()
            .with_insecure()
            .with_private_addresses();
        assert!(matches!(
            Endpoint::parse("https://[fe80::1]", &everything),
            Err(EndpointError::LinkLocal { .. })
        ));
        // and a real public address still loads
        assert!(Endpoint::parse("https://[2606:4700::1111]", &HostPolicy::strict()).is_ok());
    }

    #[test]
    fn private_ranges_need_the_flag() {
        for raw in [
            "https://10.0.0.5",
            "https://172.20.0.1",
            "https://192.168.1.10",
            "https://[fd12::1]",
            "https://[fc00::1]",
        ] {
            assert!(
                matches!(strict(raw), Err(EndpointError::PrivateAddress { .. })),
                "{raw} should need allow_private_addresses"
            );
        }
        let lan = HostPolicy::strict().with_private_addresses();
        for raw in [
            "https://10.0.0.5",
            "https://172.20.0.1:9000",
            "https://192.168.1.10",
            "https://[fd12::1]",
        ] {
            let endpoint = Endpoint::parse(raw, &lan).unwrap();
            assert!(endpoint.is_secure(), "{raw}");
        }
        assert!(strict("https://172.32.0.1").is_ok());
    }

    #[test]
    fn numeric_hosts_that_are_not_an_address_are_refused() {
        assert!(matches!(
            strict("https://2130706433"),
            Err(EndpointError::InvalidHost { .. })
        ));
        assert!(matches!(
            strict("https://0x7f.0.0.1"),
            Err(EndpointError::InvalidHost { .. })
        ));
        assert!(matches!(
            strict("https://010.0.0.1"),
            Err(EndpointError::InvalidHost { .. })
        ));
    }

    #[test]
    fn revalidate_catches_a_policy_change() {
        let lan = HostPolicy::strict().with_private_addresses();
        let endpoint = Endpoint::parse("https://192.168.1.10", &lan).unwrap();
        assert_eq!(
            endpoint.revalidate(&HostPolicy::strict()),
            Err(EndpointError::PrivateAddress {
                host: "192.168.1.10".into()
            })
        );
        assert!(endpoint.revalidate(&lan).is_ok());
    }

    #[test]
    fn the_serde_shape_is_the_strict_string() {
        let endpoint = strict("https://minio.example.com:9000/s3").unwrap();
        let json = serde_json::to_string(&endpoint).unwrap();
        assert_eq!(json, "\"https://minio.example.com:9000/s3\"");
        assert_eq!(serde_json::from_str::<Endpoint>(&json).unwrap(), endpoint);
        // a stored endpoint cannot smuggle an insecure or private host in
        assert!(serde_json::from_str::<Endpoint>("\"http://localhost\"").is_err());
        assert!(serde_json::from_str::<Endpoint>("\"https://10.0.0.1\"").is_err());
    }
}
