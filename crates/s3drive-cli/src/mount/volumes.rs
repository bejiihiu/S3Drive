//! What counts as a configured volume, and what a mount name resolves to.
//!
//! A document holds `[mounts.<name>]` tables and at most one `[pool]`, and the
//! two cannot collide: the config layer refuses a pool name that a mount table
//! already uses, and a pool whose drive letter a mount already took. That is why
//! one flat list is enough here -- `mount --all`, `unmount --all`, `mounts` and
//! the presence probe all mean "every configured volume", whichever table it
//! lives in.
//!
//! Resolution is mounts first, then the pool, exactly as the design says: a name
//! that is a mount table is a mount, and a name that is the pool is the pool.
//! Anything else is refused with both lists, because "no such volume" is not
//! something a person can act on.

use std::path::Path;

use s3drive_config::{Config, MountConfig, PoolConfig};

use crate::error::CliError;

/// One configured volume, as the commands that do not care what it is see it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct VolumeRef {
    /// The `[mounts.<name>]` key, or the pool's name.
    pub name: String,
    /// The drive letter it takes, normalized.
    pub letter: String,
    /// Whether `mount --all` starts it.
    pub enabled: bool,
}

/// Every configured volume: the mounts in document order, then the pool.
pub(crate) fn volumes(config: &Config) -> Vec<VolumeRef> {
    let mut out: Vec<VolumeRef> = config
        .mounts
        .iter()
        .map(|(name, mount)| VolumeRef {
            name: name.clone(),
            letter: mount.normalized_drive_letter(),
            enabled: mount.enabled,
        })
        .collect();
    if let Some(pool) = &config.pool {
        out.push(VolumeRef {
            name: pool.name.clone(),
            letter: pool.normalized_drive_letter(),
            enabled: pool.enabled,
        });
    }
    out
}

/// What a mount name is about.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Target<'a> {
    /// One `[mounts.<name>]`.
    Mount(&'a MountConfig),
    /// The pool.
    Pool(&'a PoolConfig),
}

impl<'a> Target<'a> {
    /// The drive letter it takes.
    pub(crate) fn letter(&self) -> String {
        match self {
            Self::Mount(mount) => mount.normalized_drive_letter(),
            Self::Pool(pool) => pool.normalized_drive_letter(),
        }
    }

    /// Whether it is the pool.
    pub(crate) fn is_pool(&self) -> bool {
        matches!(self, Self::Pool(_))
    }
}

/// A resolved volume: the name it was called by, and what that name is.
#[derive(Clone, Debug)]
pub(crate) struct Resolved<'a> {
    /// The `[mounts.<name>]` key, or the pool's name.
    pub name: String,
    /// The table it resolved to.
    pub target: Target<'a>,
}

impl Resolved<'_> {
    /// The drive letter it takes.
    pub(crate) fn letter(&self) -> String {
        self.target.letter()
    }

    /// Whether it is the pool.
    pub(crate) fn is_pool(&self) -> bool {
        self.target.is_pool()
    }
}

/// The volume a single-volume command is about: the named one, or the only one
/// there is.
pub(crate) fn resolve<'a>(
    config: &'a Config,
    config_path: &Path,
    name: Option<&str>,
) -> Result<Resolved<'a>, CliError> {
    let Some(name) = name else {
        return default_target(config, config_path);
    };
    if let Some(mount) = config.mounts.get(name) {
        return Ok(Resolved {
            name: name.to_owned(),
            target: Target::Mount(mount),
        });
    }
    if let Some(pool) = &config.pool
        && pool.name == name
    {
        return Ok(Resolved {
            name: name.to_owned(),
            target: Target::Pool(pool),
        });
    }
    Err(CliError::message(format!(
        "no volume named {name:?} in {}; configured: {}",
        config_path.display(),
        names(config)
    )))
}

/// The volume to use when no name was given: the only one there is.
fn default_target<'a>(config: &'a Config, config_path: &Path) -> Result<Resolved<'a>, CliError> {
    let pool = config.pool.as_ref();
    match (config.mounts.len(), pool) {
        (0, None) => Err(CliError::message(format!(
            "{} has no mounts and no [pool] configured",
            config_path.display()
        ))),
        (0, Some(pool)) => Ok(Resolved {
            name: pool.name.clone(),
            target: Target::Pool(pool),
        }),
        (1, None) => {
            let (name, mount) = config.mounts.iter().next().ok_or_else(|| {
                // unreachable: the length above is one
                CliError::message(format!(
                    "{} lists one mount and nothing to mount it from",
                    config_path.display()
                ))
            })?;
            Ok(Resolved {
                name: name.clone(),
                target: Target::Mount(mount),
            })
        }
        _ => Err(CliError::message(format!(
            "{} holds {}; name one or pass --all",
            config_path.display(),
            names(config)
        ))),
    }
}

/// Every volume's name, for a refusal that has to say what there is.
pub(crate) fn names(config: &Config) -> String {
    volumes(config)
        .into_iter()
        .map(|volume| volume.name)
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    const TWO_MOUNTS_AND_A_POOL: &str = r#"
[mounts.production]
endpoint = "https://s3.example.com"
bucket = "b1"
drive_letter = "S:"
namespace = "native"

[mounts.archive]
endpoint = "https://s3.example.com"
bucket = "b2"
drive_letter = "T:"
enabled = false
namespace = "native"

[pool]
name = "bulk"
drive_letter = "U:"
consistency = "exclusive"
[pool.metadata]
member = "aws"

[[pool.members]]
id = "aws"
provider = "s3"
endpoint = "https://s3.example.com"
bucket = "pool-aws"
capacity_limit = "1TB"
[pool.members.capabilities]
conditional_writes = "confirmed"
"#;

    fn document() -> Config {
        Config::from_toml_str(TWO_MOUNTS_AND_A_POOL).unwrap()
    }

    /// The one flat list every command reads: mounts in document order, then
    /// the pool, each with the letter it takes.
    #[test]
    fn every_configured_volume_is_listed_once() {
        let volumes = volumes(&document());
        let seen: Vec<(&str, &str, bool)> = volumes
            .iter()
            .map(|volume| (volume.name.as_str(), volume.letter.as_str(), volume.enabled))
            .collect();
        assert_eq!(
            seen,
            vec![
                ("archive", "T:", false),
                ("production", "S:", true),
                ("bulk", "U:", true)
            ]
        );
    }

    /// Mounts first, then the pool: a name that is one of them is that thing.
    #[test]
    fn a_name_resolves_to_the_mount_before_the_pool() {
        let config = document();
        let path = Path::new("C:/config.toml");
        assert!(
            !resolve(&config, path, Some("production"))
                .unwrap()
                .is_pool()
        );
        assert!(resolve(&config, path, Some("bulk")).unwrap().is_pool());
        let error = resolve(&config, path, Some("nope")).unwrap_err();
        assert!(error.to_string().contains("production"), "{error}");
        assert!(error.to_string().contains("bulk"), "{error}");
    }

    /// A pool and nothing else is one volume: no name needed.
    #[test]
    fn a_pool_alone_is_the_default_target() {
        let config = Config::from_toml_str(
            "[pool]\nname = \"bulk\"\ndrive_letter = \"U:\"\n[pool.metadata]\nmember = \"aws\"\n\n\
             [[pool.members]]\nid = \"aws\"\nprovider = \"s3\"\n\
             endpoint = \"https://s3.example.com\"\nbucket = \"pool-aws\"\n\
             capacity_limit = \"1TB\"\n\
             [pool.members.capabilities]\nconditional_writes = \"confirmed\"\n",
        )
        .unwrap();
        let target = resolve(&config, Path::new("C:/config.toml"), None).unwrap();
        assert!(target.is_pool());
        assert_eq!(target.letter(), "U:");
    }

    /// Two mounts and a pool cannot pick one for the operator.
    #[test]
    fn several_volumes_need_a_name() {
        let config = document();
        let error = resolve(&config, Path::new("C:/config.toml"), None).unwrap_err();
        assert!(error.to_string().contains("name one"), "{error}");
    }
}
