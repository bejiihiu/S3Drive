//! `s3drive doctor` -- the pre-flight check before someone blames the mount.
//!
//! Every probe is injected so the checks can be exercised without a network,
//! a real drive map or an admin token. The one thing doctor does on its own is
//! read the config document, because that is the document it is reporting on.
//!
//! On the endpoint check: it opens a TCP connection to the endpoint's host and
//! port with a timeout. A full `HEAD` would need an HTTP client and a TLS
//! stack in the CLI crate, i.e. the provider's dependency tree in a `--help`
//! program; reachability is what this check can honestly answer today.

use std::net::{TcpStream, ToSocketAddrs};
use std::path::Path;
use std::time::{Duration, Instant};

use s3drive_config::Config;

/// One line of the report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Check {
    pub name: String,
    pub detail: String,
    pub ok: bool,
}

/// What a connectivity probe found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndpointProbe {
    pub ok: bool,
    pub detail: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Report {
    pub checks: Vec<Check>,
}

impl Report {
    pub fn failures(&self) -> usize {
        self.checks.iter().filter(|check| !check.ok).count()
    }

    pub fn all_ok(&self) -> bool {
        self.failures() == 0
    }

    pub fn render(&self) -> String {
        let mut out = String::new();
        for check in &self.checks {
            let mark = if check.ok { "ok  " } else { "FAIL" };
            out.push_str(&format!("{mark} {}: {}\n", check.name, check.detail));
        }
        out.push_str(&format!(
            "{} checks, {} failed\n",
            self.checks.len(),
            self.failures()
        ));
        out
    }
}

/// The probes doctor needs from the outside world.
pub struct Probes<'a> {
    /// `true` when this drive letter is not taken on this machine.
    pub drive_letter_free: &'a dyn Fn(&str) -> bool,
    /// Reach out to an endpoint and say what happened.
    pub probe_endpoint: &'a dyn Fn(&str) -> EndpointProbe,
}

pub fn run(config_path: &Path, probes: &Probes<'_>) -> Report {
    let mut checks = Vec::new();
    checks.push(Check {
        name: "version".to_owned(),
        detail: env!("CARGO_PKG_VERSION").to_owned(),
        ok: true,
    });

    let config = match Config::load(config_path) {
        Ok(config) => {
            checks.push(Check {
                name: "config".to_owned(),
                detail: format!("{} ({} mounts)", config_path.display(), config.mounts.len()),
                ok: true,
            });
            Some(config)
        }
        Err(error) => {
            checks.push(Check {
                name: "config".to_owned(),
                detail: format!("{}: {error}", config_path.display()),
                ok: false,
            });
            None
        }
    };

    let Some(config) = config else {
        return Report { checks };
    };

    for (name, mount) in &config.mounts {
        let letter = mount.normalized_drive_letter();
        let free = (probes.drive_letter_free)(&letter);
        checks.push(Check {
            name: format!("drive letter {letter} ({name})"),
            detail: if free {
                "free".to_owned()
            } else {
                "already in use on this machine".to_owned()
            },
            ok: free,
        });
    }

    for (name, mount) in &config.mounts {
        let probe = (probes.probe_endpoint)(&mount.endpoint);
        checks.push(Check {
            name: format!("endpoint ({name})"),
            detail: format!("{}: {}", mount.endpoint, probe.detail),
            ok: probe.ok,
        });
    }

    Report { checks }
}

/// Default drive-letter probe: a drive root that resolves is a letter in use.
pub fn drive_letter_in_use(letter: &str) -> bool {
    Path::new(&format!("{letter}\\")).exists()
}

/// Default endpoint probe: TCP connect with a timeout.
pub fn probe_endpoint(endpoint: &str, timeout: Duration) -> EndpointProbe {
    let Some((host, port)) = host_port(endpoint) else {
        return EndpointProbe {
            ok: false,
            detail: "could not read a host and port out of the endpoint".to_owned(),
        };
    };
    let addresses = match (host.as_str(), port).to_socket_addrs() {
        Ok(addresses) => addresses.collect::<Vec<_>>(),
        Err(error) => {
            return EndpointProbe {
                ok: false,
                detail: format!("could not resolve {host}: {error}"),
            };
        }
    };
    if addresses.is_empty() {
        return EndpointProbe {
            ok: false,
            detail: format!("{host} did not resolve to any address"),
        };
    }
    let mut last_error = None;
    for address in addresses {
        let started = Instant::now();
        match TcpStream::connect_timeout(&address, timeout) {
            Ok(_) => {
                return EndpointProbe {
                    ok: true,
                    detail: format!(
                        "{host}:{port} reachable in {} ms",
                        started.elapsed().as_millis()
                    ),
                };
            }
            Err(error) => last_error = Some(error),
        }
    }
    EndpointProbe {
        ok: false,
        detail: match last_error {
            Some(error) => format!("{host}:{port} did not answer within {timeout:?}: {error}"),
            None => format!("{host}:{port} did not answer"),
        },
    }
}

/// Host and port out of an endpoint URL, with the scheme's default port when
/// none is written. Bracket-less IPv6 literals are not supported -- the config
/// validator does not accept them either.
pub fn host_port(endpoint: &str) -> Option<(String, u16)> {
    let (rest, default_port) = endpoint
        .strip_prefix("https://")
        .map(|rest| (rest, 443))
        .or_else(|| endpoint.strip_prefix("http://").map(|rest| (rest, 80)))?;
    let authority = rest.split(['/', '?', '#']).next()?;
    if authority.is_empty() {
        return None;
    }
    match authority.rsplit_once(':') {
        Some((host, port)) if !host.is_empty() => Some((host.to_owned(), port.parse().ok()?)),
        Some(_) => None,
        None => Some((authority.to_owned(), default_port)),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use std::path::PathBuf;

    fn temp_config(name: &str, text: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("s3drive-cli-doctor-{name}"));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.toml");
        std::fs::write(&path, text).unwrap();
        path
    }

    const ONE_MOUNT: &str = r#"
[mounts.production]
endpoint = "https://s3.example.com"
bucket = "b"
drive_letter = "S:"
"#;

    fn free_letters(_: &str) -> bool {
        true
    }

    fn taken_letters(_: &str) -> bool {
        false
    }

    fn reachable(_: &str) -> EndpointProbe {
        EndpointProbe {
            ok: true,
            detail: "reachable".to_owned(),
        }
    }

    fn unreachable(_: &str) -> EndpointProbe {
        EndpointProbe {
            ok: false,
            detail: "timed out".to_owned(),
        }
    }

    #[test]
    fn a_healthy_machine_passes_every_check() {
        let path = temp_config("healthy", ONE_MOUNT);
        let report = run(
            &path,
            &Probes {
                drive_letter_free: &free_letters,
                probe_endpoint: &reachable,
            },
        );
        assert!(report.all_ok(), "{}", report.render());
        assert_eq!(report.checks.len(), 4);
        assert!(
            report
                .render()
                .contains("drive letter S: (production): free")
        );
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn a_taken_letter_and_a_dead_endpoint_are_both_reported() {
        let path = temp_config("taken", ONE_MOUNT);
        let report = run(
            &path,
            &Probes {
                drive_letter_free: &taken_letters,
                probe_endpoint: &unreachable,
            },
        );
        assert!(!report.all_ok());
        assert_eq!(report.failures(), 2);
        let text = report.render();
        assert!(text.contains("FAIL drive letter S:"), "{text}");
        assert!(text.contains("timed out"), "{text}");
        assert!(text.contains("4 checks, 2 failed"), "{text}");
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn a_broken_config_stops_before_the_mount_checks() {
        let path = temp_config(
            "broken",
            "[mounts.bad]\nendpoint = \"ftp://x\"\nbucket = \"b\"\n",
        );
        let report = run(
            &path,
            &Probes {
                drive_letter_free: &free_letters,
                probe_endpoint: &reachable,
            },
        );
        assert!(!report.all_ok());
        assert_eq!(report.failures(), 1);
        assert_eq!(report.checks.len(), 2);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn host_and_port_come_out_of_http_and_https() {
        assert_eq!(
            host_port("https://s3.example.com"),
            Some(("s3.example.com".to_owned(), 443))
        );
        assert_eq!(
            host_port("http://127.0.0.1:9000/base"),
            Some(("127.0.0.1".to_owned(), 9000))
        );
        assert_eq!(
            host_port("https://minio.local:8443"),
            Some(("minio.local".to_owned(), 8443))
        );
        assert_eq!(host_port("ftp://x"), None);
        assert_eq!(host_port("https://"), None);
    }

    #[test]
    fn a_loopback_listener_probes_as_reachable() {
        use std::net::TcpListener;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let probe = probe_endpoint(
            &format!("http://127.0.0.1:{port}"),
            Duration::from_millis(500),
        );
        assert!(probe.ok, "{}", probe.detail);
        assert!(probe.detail.contains("reachable"), "{}", probe.detail);
    }

    #[test]
    fn a_closed_port_probes_as_unreachable() {
        // a port the OS just handed out can be handed to somebody else in the
        // same breath; port 1 is privileged, so nothing on a normal machine
        // listens there and the probe answers "closed" every time
        let probe = probe_endpoint("http://127.0.0.1:1", Duration::from_millis(500));
        assert!(!probe.ok, "{}", probe.detail);
        assert!(!probe.detail.is_empty());
    }
}
