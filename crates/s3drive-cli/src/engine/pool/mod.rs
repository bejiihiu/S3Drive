//! A pool, assembled into the two things a mount needs: one `ObjectStore` and
//! the total/free numbers Windows asks for.
//!
//! The pool volume is a chunk volume: files are immutable manifest generations
//! over chunk ids, the bytes are pieces on the members, the catalog (schema v3)
//! is the local authority and the control plane on the pinned control member is
//! the off-machine one. There is no whole-object store in this path.
//!
//! Three pieces, and each has exactly one reason to exist:
//!
//! * [`fleet`] turns `[[pool.members]]` plus the sealed key files into one
//!   adapter per member and refuses a control member that cannot sign the
//!   control plane (missing sealed credentials, unconfirmed conditional writes);
//! * [`Capacity`] is the pool's four numbers over the chunk ledger, turned into
//!   the allocation numbers Windows shows under the default protection;
//! * [`IndexPaths`] answers the pool's directory rules: a logical path for a
//!   managed key, from the mount's own index.
//!
//! Nothing here reads a clock or starts a thread: `now_ms` is an argument and
//! the ledger is read when somebody asks.
//!
//! ## One assembly, two callers
//!
//! A mount and a pool verb open the same store the same way: [`open`] builds the
//! catalog, one adapter per member, the fleet, the control plane and the chunk
//! store over them, and hands back an [`Assembly`]. There is no second builder
//! for the command line -- a verb that reported different free space than the
//! mount enforces would be a lie with a good exit code.
//!
//! The one thing a caller may replace is where the member adapters come from
//! ([`Adapters`]): production signs with each member's sealed keys, a test hands
//! in a fake fleet. Nothing above that trait can tell the difference.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use s3drive_capacity::{CapacityPolicy, PoolLimits};
use s3drive_catalog::pool::control::MacKey;
use s3drive_catalog::pool::{PoolCatalog, PoolMeta};
use s3drive_chunk::{ChunkPolicy, ChunkStore, ChunkStoreBuilder, LogicalPathResolver};
use s3drive_config::pool::PoolMember as MemberEntry;
use s3drive_config::{Config, PoolConfig, RetryConfig};
use s3drive_fleet::{Fleet as MemberFleet, FleetDocument, FleetError, PoolReloader};
use s3drive_placement::PlacementEngine;
use s3drive_pool::{MemberId, MemberSpec, PiecePlacement, PlacementError, Pool};
use s3drive_storage::ObjectStore;
use s3drive_transaction::ChunkControlPlane;

use crate::error::CliError;
use crate::provider;

mod capacity;
mod paths;

pub(crate) use capacity::{Capacity, declared_domains};
pub(crate) use paths::IndexPaths;

/// How old the numbers Explorer sees may be before a query goes back to the
/// ledger.
///
/// The same window the adapter lets Windows cache volume info for: a burst of
/// `GetVolumeInfo` calls inside one refresh answers from memory, and the first
/// one after it costs one local sqlite read. No timer, no thread.
const REFRESH_MS: u64 = s3drive_winfsp::volume::POOL_VOLUME_INFO_TIMEOUT_MS as u64;

/// The managed service prefix a pool's file tree lives under.
///
/// Deliberately *not* `.s3drive`: that is the prefix the pool reserves for its
/// own control objects (the lock, the chunk control plane), and the pool's own
/// rules route every key under it to the pinned control member. Put the file
/// tree there and placement decides nothing -- every object of every pool would
/// land on one member.
pub(crate) const POOL_SERVICE_PREFIX: &str = "s3drive";

/// The `pool_state.format_version` a chunk catalog carries: the catalog crate's
/// own [`FORMAT_VERSION`](s3drive_catalog::pool::FORMAT_VERSION), aliased here so
/// fresh creates and migrated pools agree on one number.
pub(crate) const CHUNK_FORMAT_VERSION: u32 = s3drive_catalog::pool::FORMAT_VERSION;

/// The meta a chunk-model catalog is opened with.
pub(crate) fn catalog_meta(name: &str) -> PoolMeta {
    PoolMeta {
        name: name.to_owned(),
        format_version: CHUNK_FORMAT_VERSION,
    }
}

/// The namespace a pool mount runs in: managed (the catalog addresses the
/// objects, not the path), under [`POOL_SERVICE_PREFIX`].
pub(crate) fn pool_namespace() -> Result<s3drive_namespace::ManagedConfig, CliError> {
    s3drive_namespace::ManagedConfig::new(POOL_SERVICE_PREFIX).map_err(|error| {
        CliError::PoolMount(format!(
            "the pool's namespace prefix {POOL_SERVICE_PREFIX:?} is not usable: {error}"
        ))
    })
}

/// One member of the pool with the adapter that serves it.
pub(crate) struct Member {
    /// The pool's own description of the member; the fleet validates it again.
    pub spec: MemberSpec,
    /// The bucket client, already signed with this member's keys.
    pub store: Arc<dyn ObjectStore>,
}

/// Where a caller gets its member adapters and the control member's chain secret.
///
/// Production is [`Providers`]: one bucket client per member, signed with the
/// keys the installer sealed, and the chain key derived from the control
/// member's own sealed secret. A test hands in a fake fleet, because "this
/// member lost a piece" has to be exercisable without a network, and a chain
/// secret because the control plane signs every manifest and head with it.
pub(crate) trait Adapters: Send + Sync {
    /// The store that talks to one member's bucket.
    ///
    /// # Errors
    ///
    /// whatever the adapter could not open: a key file that is missing or
    /// belongs to another member, an endpoint the client refuses.
    fn store(
        &self,
        entry: &MemberEntry,
        config: &Config,
        data_dir: &Path,
    ) -> Result<Arc<dyn ObjectStore>, CliError>;

    /// The control member's sealed secret, the input the chain key is derived
    /// from.
    ///
    /// `Ok(None)` means the member signs with the SDK's own chain and holds no
    /// sealed secret; the caller turns that into a typed refusal because the
    /// chunk control plane cannot sign without a key. `Err` is a missing or
    /// unreadable key file, worded for the operator.
    ///
    /// # Errors
    ///
    /// a key file that does not exist or does not open for this member and
    /// endpoint.
    fn chain_secret(
        &self,
        entry: &MemberEntry,
        data_dir: &Path,
    ) -> Result<Option<Vec<u8>>, String> {
        read_sealed_secret(entry, data_dir)
    }
}

/// The real adapters: one bucket client per member, configured exactly the way a
/// single mount configures its own (`super::bucket_client`).
pub(crate) struct Providers;

impl Adapters for Providers {
    fn store(
        &self,
        entry: &MemberEntry,
        config: &Config,
        data_dir: &Path,
    ) -> Result<Arc<dyn ObjectStore>, CliError> {
        let retry = RetryConfig::default().to_policy();
        // the same options a single mount gets, filled from the member's row
        let mut builder = super::bucket_client(
            config,
            &entry.bucket,
            &entry.region,
            &entry.endpoint,
            entry.addressing.is_path_style(),
            provider::capabilities(&entry.capabilities),
            retry,
        );
        // the pool has no deadlines table of its own; the adapter's own 60 s
        // request timeout is the ceiling for one member attempt
        builder = builder.with_request_timeout(s3drive_provider_s3::DEFAULT_REQUEST_TIMEOUT);
        // conditional deletes are a separate axis from the put conditions:
        // only an explicit opt-in in the document overrides the adapter default
        // (Amazon S3 confirmed, every other endpoint unknown until probed)
        if let Some(support) = provider::conditional_delete(&entry.capabilities) {
            builder = builder.with_conditional_delete(support);
        }
        if entry.use_installer_credentials {
            // the keys this member was set up with; a missing file is an error
            // and never a quiet fall back to whatever the SDK chain finds --
            // signing as somebody else is a data-loss bug, not a convenience
            let path = member_key_file(data_dir, &entry.id, entry.credentials_file.as_ref())?;
            let keys = s3drive_credentials::read_member_file(&path, &entry.id, &entry.endpoint)
                .map_err(|error| {
                    CliError::PoolMount(format!(
                        "pool member {:?} reads its keys from {}, and they could not be used: \
                         {error}. Seal them again with `s3drive pool member add --write-config`, \
                         or set `use_installer_credentials = false` to sign with the SDK's default \
                         chain",
                        entry.id,
                        path.display()
                    ))
                })?;
            builder = builder.with_static_credentials(keys.access_key(), keys.secret_key(), None);
        }
        let store = builder.build().map_err(|error| {
            CliError::PoolMount(format!(
                "pool member {:?} ({}) could not be configured: {error}",
                entry.id, entry.endpoint
            ))
        })?;
        Ok(Arc::new(store))
    }
}

/// The member's sealed key file: `credentials_file`, or the one the pool CLI
/// wrote under the data directory.
fn member_key_file(
    data_dir: &Path,
    id: &str,
    named: Option<&PathBuf>,
) -> Result<PathBuf, CliError> {
    if let Some(named) = named {
        return Ok(named.clone());
    }
    s3drive_credentials::member_file_path(data_dir, id).map_err(|error| {
        CliError::PoolMount(format!(
            "member {id:?} has no usable key file name: {error}"
        ))
    })
}

/// Read the control member's sealed secret for the chain key.
fn read_sealed_secret(entry: &MemberEntry, data_dir: &Path) -> Result<Option<Vec<u8>>, String> {
    if !entry.use_installer_credentials {
        return Ok(None);
    }
    let path = entry.credentials_file.clone().unwrap_or_else(|| {
        s3drive_credentials::member_file_path(data_dir, &entry.id).unwrap_or_default()
    });
    let keys = s3drive_credentials::read_member_file(&path, &entry.id, &entry.endpoint).map_err(
        |error| {
            format!(
                "pool member {:?} reads its keys from {}, and they could not be used: {error}. \
                 Seal them again with `s3drive pool member add --write-config`",
                entry.id,
                path.display()
            )
        },
    )?;
    Ok(Some(keys.secret_key().as_bytes().to_vec()))
}

/// One adapter per `[[pool.members]]` table, in the order the document writes
/// them.
///
/// # Errors
///
/// A member the pool crate would not have (it cannot happen for a document that
/// loaded, and is an error rather than a skip), and whatever the caller's
/// [`Adapters`] refuses.
pub(crate) fn members(
    document: &PoolConfig,
    pool: &Pool,
    config: &Config,
    data_dir: &Path,
    adapters: &dyn Adapters,
) -> Result<Vec<Member>, CliError> {
    let mut fleet = Vec::with_capacity(document.members.len());
    for entry in &document.members {
        let id = MemberId::new(&entry.id)
            .map_err(|error| CliError::PoolMount(format!("pool member {:?}: {error}", entry.id)))?;
        let spec = pool
            .member(&id)
            .ok_or_else(|| {
                CliError::PoolMount(format!(
                    "the pool document and the pool model disagree: member {id} is in one and \
                     not the other"
                ))
            })?
            .clone();
        fleet.push(Member {
            spec,
            store: adapters.store(entry, config, data_dir)?,
        });
    }
    Ok(fleet)
}

/// Why a pool store could not be assembled.
///
/// The variants are typed because the two callers answer them with different
/// exit codes: the document's fault is a `pool` verb's 20 and a mount's 4,
/// "it cannot be built on this machine" is a verb's 3, and a runtime config
/// refusal (no control credentials, unconfirmed conditional writes, a v2
/// catalog, an invalid chunk policy) is `pool`'s 26 (chunk refusal) and a
/// mount's 4. Both carry the sentence the operator reads, and neither invents
/// one.
#[derive(Debug)]
pub(crate) enum AssemblyError {
    /// `[pool]` does not resolve into a pool model; the text names the key.
    Document(String),
    /// The store cannot be opened here: catalog, keys, placement or namespace.
    Unavailable(String),
    /// A chunk-model precondition refuses the pool: missing control
    /// credentials, no confirmed conditional writes, a v2 catalog, an invalid
    /// chunk policy or domain shortfall.
    Refused(String),
}

impl std::fmt::Display for AssemblyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Document(text) | Self::Unavailable(text) | Self::Refused(text) => {
                f.write_str(text)
            }
        }
    }
}

impl std::error::Error for AssemblyError {}

/// The pool catalog on disk: `pools/<name>/catalog.db`.
///
/// A chunk pool needs schema v3. A v2 (whole-object) catalog is refused here
/// The catalog's own open refuses a whole-object (v1/v2) file with
/// [`CatalogError::NeedsChunkMigration`] and a newer schema with
/// [`CatalogError::SchemaTooNew`]; a fresh path is created straight at v3 with the
/// chunk format stamp.
///
/// # Errors
///
/// [`AssemblyError::Refused`] for a v1/v2 catalog (with the migration hint),
/// [`AssemblyError::Unavailable`] for a file that does not open.
pub(crate) fn open_catalog(
    path: &Path,
    name: &str,
    now_ms: u64,
) -> Result<Arc<Mutex<PoolCatalog>>, AssemblyError> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|error| {
            AssemblyError::Unavailable(format!(
                "the pool catalog directory {} could not be created: {error}",
                parent.display()
            ))
        })?;
    }
    let catalog = match PoolCatalog::open(path, catalog_meta(name), now_ms) {
        Ok(catalog) => catalog,
        Err(s3drive_catalog::pool::CatalogError::NeedsChunkMigration { found }) => {
            return Err(AssemblyError::Refused(migration_hint(path, name, found)));
        }
        Err(s3drive_catalog::pool::CatalogError::SchemaTooNew { found, supported }) => {
            return Err(AssemblyError::Refused(format!(
                "the pool catalog at {} is schema v{found}, newer than the chunk schema v{supported} \
                 this build reads; upgrade S3Drive to open it",
                path.display()
            )));
        }
        Err(error) => {
            return Err(AssemblyError::Unavailable(format!(
                "the pool catalog at {} could not be opened: {error}. `s3drive pool status` reads \
                 the same file without a mount, and `s3drive pool catalog restore` is how a \
                 damaged one comes back from a snapshot",
                path.display()
            )));
        }
    };
    Ok(Arc::new(Mutex::new(catalog)))
}

/// The refusal a v1/v2 catalog gets: chunks need v3, and `pool migrate` is the
/// one converter.
fn migration_hint(path: &Path, name: &str, version: i64) -> String {
    match version {
        2 => format!(
            "the pool catalog at {} is schema v2 (whole-object); chunk storage needs schema v3. \
             Run `s3drive pool migrate {name}` once, offline and with no mount running, to convert \
             it; then mount the pool again",
            path.display()
        ),
        1 => format!(
            "the pool catalog at {} is schema v1. First create a v2 backup with the 0.1.0 build, \
             then run `s3drive pool migrate {name}` to convert it to the chunk catalog (v3)",
            path.display()
        ),
        other => format!(
            "the pool catalog at {} is schema v{other}; chunk storage needs schema v3. Run \
             `s3drive pool migrate {name}` once, offline, after making sure the file is a v2 \
             catalog",
            path.display()
        ),
    }
}

/// How many chunk operations an earlier process left unfinished.
///
/// Read before a `--readonly` mount: a read-only volume on top of a half-settled
/// piece journal or chunk transaction shows sizes nobody can back up, and
/// settling it is a write this mount is not allowed to make.
///
/// It counts rows rather than reading them, so there is no row to map, and it
/// uses a plain read-only connection (the shape `pool status` uses) instead of
/// the catalog handle: nothing here may create, migrate or write.
pub(crate) fn open_intents(path: &Path) -> Result<usize, CliError> {
    let conn =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(|error| {
                CliError::PoolMount(format!(
                    "the pool catalog at {} could not be read: {error}",
                    path.display()
                ))
            })?;
    conn.busy_timeout(std::time::Duration::from_secs(5))
        .map_err(|error| {
            CliError::PoolMount(format!(
                "the pool catalog at {} could not be read: {error}",
                path.display()
            ))
        })?;
    let schema: i64 = conn
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .map_err(|error| {
            CliError::PoolMount(format!(
                "the pool catalog at {} could not be read: {error}",
                path.display()
            ))
        })?;
    if schema < i64::from(s3drive_catalog::pool::SCHEMA_VERSION) {
        // the open that follows refuses a v1/v2 catalog with the migrate hint;
        // there is no chunk journal to count here
        return Ok(0);
    }
    let count = |sql: &str| -> Result<i64, CliError> {
        conn.query_row(sql, [], |row| row.get(0)).map_err(|error| {
            CliError::PoolMount(format!(
                "the pool journal at {} could not be read: {error}; nothing was mounted",
                path.display()
            ))
        })
    };
    let intents =
        count("SELECT COUNT(*) FROM piece_journal WHERE state NOT IN ('committed', 'abandoned')")?;
    let txns = count(
        "SELECT COUNT(*) FROM chunk_transactions WHERE state NOT IN ('complete', 'aborted')",
    )?;
    let uploads = count("SELECT COUNT(*) FROM chunk_uploads WHERE state = 'open'")?;
    let open = intents.saturating_add(txns).saturating_add(uploads);
    usize::try_from(open).map_err(|error| {
        CliError::PoolMount(format!(
            "the pool journal at {} reports a row count this build cannot hold: {error}",
            path.display()
        ))
    })
}

/// The pool's model, the real fleet, the member adapters and the control
/// member's chain key -- everything a pool is made of before its catalog opens.
///
/// [`open`] builds it and then opens the catalog; a restore from the bucket
/// builds it first so the control member's adapter can read the snapshot and
/// records before the restored file exists. One construction, two callers: a
/// second builder would be a second way to read a member's keys.
pub(crate) struct PoolFleet {
    /// The pool's own model of the document.
    pub(crate) pool: Pool,
    /// One adapter per member, in document order.
    pub(crate) members: Vec<Member>,
    /// The real fleet over those adapters, with the pinned control member.
    pub(crate) fleet: Arc<MemberFleet>,
    /// The raw control chain key (32 bytes): the control plane signs with
    /// `MacKey::new(key)` and the store derives its dedup key from the same.
    pub(crate) chain_key: [u8; 32],
    /// The pinned control member's adapter.
    pub(crate) control_store: Arc<dyn ObjectStore>,
}

/// Build the fleet a pool's document describes: the pool model, one adapter per
/// member, the pinned control member and the chain key from its sealed secret.
///
/// # Errors
///
/// [`AssemblyError::Document`] when the document does not resolve into a pool,
/// [`AssemblyError::Unavailable`] for a member adapter that will not configure,
/// [`AssemblyError::Refused`] when the control member has no sealed credentials,
/// its adapter does not confirm conditional writes, or the fleet refuses the
/// member set.
pub(crate) fn fleet(
    document: &PoolConfig,
    config: &Config,
    layout: &crate::engine::Layout,
    adapters: &dyn Adapters,
) -> Result<PoolFleet, AssemblyError> {
    let pool = document
        .to_pool()
        .map_err(|error| AssemblyError::Document(error.to_string()))?;
    let members = members(document, &pool, config, layout.root(), adapters)
        .map_err(|error| AssemblyError::Unavailable(error.to_string()))?;
    let control = pool.metadata.control_member.clone();
    let built = MemberFleet::builder(pool.clone(), control.clone())
        .members(
            members
                .iter()
                .map(|member| (member.spec.clone(), Arc::clone(&member.store))),
        )
        .build()
        .map_err(|error| match error {
            FleetError::Pool(pool_error) => AssemblyError::Document(pool_error.to_string()),
            other => AssemblyError::Refused(format!("the pool fleet cannot be built: {other}")),
        })?;
    let fleet = Arc::new(built);
    let control_store = fleet.control_store().ok_or_else(|| {
        AssemblyError::Refused(format!(
            "the pinned control member {control:?} has no usable adapter; the chunk control plane \
             needs one that confirms conditional writes"
        ))
    })?;
    // expose the fleet's prefix-applied member views, never the raw adapters:
    // every pool verb (mover, import, verify, gc) talks pool keys, and a
    // missing view would silently route one member around its prefix
    let members: Vec<Member> = members
        .into_iter()
        .map(|mut member| {
            let view = fleet.member(&member.spec.id).ok_or_else(|| {
                AssemblyError::Refused(format!(
                    "the pool fleet holds no view for member {:?}; refusing to use its raw \
                     adapter without the member prefix",
                    member.spec.id
                ))
            })?;
            member.store = Arc::clone(view.store());
            Ok(member)
        })
        .collect::<Result<Vec<_>, AssemblyError>>()?;
    let chain_key = control_chain_key(document, &pool, layout.root(), adapters)?;
    Ok(PoolFleet {
        pool,
        members,
        fleet,
        chain_key,
        control_store,
    })
}

/// The control chain key derived from the control member's sealed secret.
///
/// The chunk control plane signs every manifest, head and journal record with
/// it, and the store derives its dedup key from the same bytes, so a missing
/// sealed secret is a typed refusal with the remedy and never a fallback to an
/// unsigned plane.
pub(crate) fn control_chain_key(
    document: &PoolConfig,
    pool: &Pool,
    data_dir: &Path,
    adapters: &dyn Adapters,
) -> Result<[u8; 32], AssemblyError> {
    let id = pool.metadata.control_member.as_str();
    let entry = document
        .members
        .iter()
        .find(|entry| entry.id == id)
        .ok_or_else(|| {
            AssemblyError::Refused(format!(
                "the pool pins member {id:?} as its control member and the document does not \
                 describe it"
            ))
        })?;
    let secret = match adapters.chain_secret(entry, data_dir) {
        Ok(Some(secret)) if !secret.is_empty() => secret,
        Ok(Some(_)) => {
            return Err(AssemblyError::Refused(format!(
                "the control member {id:?} has an empty sealed secret, so no control chain key can \
                 be derived; re-seal its keys with `s3drive pool member add --write-config`"
            )));
        }
        Ok(None) => {
            return Err(AssemblyError::Refused(format!(
                "the control member {id:?} signs with the SDK's own chain (`use_installer_credentials \
                 = false`), so there is no sealed secret to derive the pool's control chain key \
                 from. Chunk manifests, heads, journal records and dedup are keyed from it: set \
                 `use_installer_credentials = true` on the control member and seal its keys with \
                 `s3drive pool member add --write-config` (or point `credentials_file` at them)"
            )));
        }
        Err(message) => return Err(AssemblyError::Refused(message)),
    };
    // one derivation: the raw bytes are also what
    // `ChunkStoreBuilder::with_chain_key` takes for the dedup key
    Ok(MacKey::derive(secret.as_slice()).to_bytes())
}

/// Everything one pool store is made of.
///
/// Built once by [`open`], for a mount and for a verb alike. The pieces a mount
/// puts a volume on ([`store`](Self::store), [`capacity`](Self::capacity),
/// [`paths`](Self::paths)) and the pieces a verb drives the members with
/// ([`catalog`](Self::catalog), [`members`](Self::members),
/// [`fleet`](Self::fleet)) come out of the same assembly, so a CLI that moves
/// pieces and a volume Explorer writes to cannot disagree about the catalog,
/// the fleet or the numbers.
pub(crate) struct Assembly {
    catalog: Arc<Mutex<PoolCatalog>>,
    pool: Pool,
    members: Vec<Member>,
    fleet: Arc<MemberFleet>,
    control_store: Arc<dyn ObjectStore>,
    store: Arc<ChunkStore>,
    capacity: Arc<Capacity>,
    paths: Arc<IndexPaths>,
    limits: PoolLimits,
}

impl Assembly {
    /// The pool's own model of the document.
    pub(crate) fn pool(&self) -> &Pool {
        &self.pool
    }

    /// The one catalog connection this pool has while the caller is open.
    pub(crate) fn catalog(&self) -> &Arc<Mutex<PoolCatalog>> {
        &self.catalog
    }

    /// The adapters the store was built from, one per member.
    pub(crate) fn members(&self) -> &[Member] {
        &self.members
    }

    /// The real fleet: member adapters, health, capabilities, control pin.
    pub(crate) fn fleet(&self) -> &Arc<MemberFleet> {
        &self.fleet
    }

    /// The pinned control member's adapter (the pool lock lives here too).
    pub(crate) fn control_store(&self) -> Arc<dyn ObjectStore> {
        Arc::clone(&self.control_store)
    }

    /// The live total/free view: the same numbers a mount shows Windows.
    pub(crate) fn capacity(&self) -> &Arc<Capacity> {
        &self.capacity
    }

    /// The capacity limits the document states, in the arithmetic's shape.
    pub(crate) fn limits(&self) -> &PoolLimits {
        &self.limits
    }

    /// The directory rules' source of truth: the mount's own index.
    pub(crate) fn paths(&self) -> &Arc<IndexPaths> {
        &self.paths
    }

    /// The chunk store over the fleet and the catalog.
    pub(crate) fn store(&self) -> &Arc<ChunkStore> {
        &self.store
    }
}

/// Assemble the chunk store over the catalog at `catalog_path`, from a fleet
/// the caller already built.
///
/// # Errors
///
/// [`AssemblyError::Unavailable`] for a catalog that will not open or register
/// its members, [`AssemblyError::Document`] for a placement policy the engine
/// will not take, [`AssemblyError::Refused`] for what the chunk store builder
/// refuses: no control adapter or conditional writes, a v2 catalog, schema or
/// epoch/name mismatch, an invalid `[pool.chunks]` policy.
pub(crate) fn assemble(
    name: &str,
    document: &PoolConfig,
    catalog_path: PathBuf,
    built: PoolFleet,
    now_ms: u64,
) -> Result<Assembly, AssemblyError> {
    let catalog = open_catalog(&catalog_path, name, now_ms)?;
    // the members table is the piece rows' foreign key and the provenance
    // derivation's source; register the document's members before the store
    // writes anything
    {
        let mut guard = catalog.lock().unwrap_or_else(PoisonError::into_inner);
        guard
            .sync_members(&built.pool.members, now_ms)
            .map_err(|error| {
                AssemblyError::Unavailable(format!(
                    "the pool catalog at {} could not register the members: {error}",
                    catalog_path.display()
                ))
            })?;
    }
    let (epoch, membership_epoch) = {
        let guard = catalog.lock().unwrap_or_else(PoisonError::into_inner);
        let state = guard.pool_state().map_err(|error| {
            AssemblyError::Unavailable(format!(
                "the pool catalog at {} has no usable state row: {error}",
                catalog_path.display()
            ))
        })?;
        (guard.epoch().to_owned(), state.membership_epoch)
    };
    let managed =
        pool_namespace().map_err(|error| AssemblyError::Unavailable(error.to_string()))?;
    let policy = ChunkPolicy::from_section(&document.chunks);
    let limits = limits_of(document);
    let capacity = Arc::new(Capacity::new(
        Arc::clone(&catalog),
        &built.pool,
        limits.clone(),
        policy.protection,
    ));
    let paths = Arc::new(IndexPaths::new(&managed));
    let placement: Arc<dyn PiecePlacement> = Arc::new(
        placement_of(&built.pool, membership_epoch).map_err(|error| {
            AssemblyError::Document(format!(
                "the pool's placement rules cannot be used: {error}"
            ))
        })?,
    );
    let plane = Arc::new(
        ChunkControlPlane::new(
            Arc::clone(&built.control_store),
            &built.pool.reserved_prefix,
            epoch,
            MacKey::new(built.chain_key),
        )
        .map_err(|error| {
            AssemblyError::Refused(format!(
                "the pool's chunk control plane cannot be built: {error}"
            ))
        })?
        .with_max_manifest_bytes(policy.max_manifest_bytes),
    );
    // `pools/<pool>/chunks/spool`: the catalog sits in `pools/<pool>/catalog.db`
    let spool_dir = catalog_path
        .parent()
        .map(|dir| dir.join("chunks").join("spool"))
        .unwrap_or_else(|| PathBuf::from("chunks").join("spool"));
    let store = ChunkStoreBuilder::new(
        Arc::clone(&built.fleet),
        Arc::clone(&catalog),
        plane,
        placement,
        limits.clone(),
        policy.clone(),
        spool_dir,
        now_ms,
    )
    .with_chain_key(built.chain_key)
    .with_paths(Arc::clone(&paths) as Arc<dyn LogicalPathResolver>)
    .build()
    .map_err(|error| {
        AssemblyError::Refused(format!(
            "the pool's chunk store could not be built: {error}"
        ))
    })?;

    Ok(Assembly {
        catalog,
        limits,
        pool: built.pool,
        members: built.members,
        fleet: built.fleet,
        control_store: built.control_store,
        store,
        capacity,
        paths,
    })
}

/// Assemble a pool's chunk store: the catalog, one adapter per member, the
/// fleet, the control plane, the capacity view, the index resolver and the
/// chunk store over them.
///
/// This is the only door. A mount calls it and puts a volume on the result; a
/// `pool` verb calls it and drives the members through the same store and the
/// same catalog. Anything the two need differently (a read-only mount's
/// refusal to settle, a verb's report connection) is decided by the caller, not
/// by a second assembly.
///
/// # Errors
///
/// [`AssemblyError::Document`] when the document does not resolve into a pool,
/// [`AssemblyError::Unavailable`] for everything the machine refuses, and
/// [`AssemblyError::Refused`] for the chunk-model preconditions.
pub(crate) fn open(
    name: &str,
    document: &PoolConfig,
    config: &Config,
    layout: &crate::engine::Layout,
    now_ms: u64,
    adapters: &dyn Adapters,
) -> Result<Assembly, AssemblyError> {
    let built = fleet(document, config, layout, adapters)?;
    assemble(name, document, layout.pool_catalog(name), built, now_ms)
}

/// The piece placement engine for one pool description: the policy, the
/// reserved prefix, the pinned control member and the epoch, in one place.
pub(crate) fn placement_of(pool: &Pool, epoch: u64) -> Result<PlacementEngine, PlacementError> {
    Ok(PlacementEngine::new(pool.placement.clone())?
        .with_reserved_prefix(&pool.reserved_prefix)?
        .with_control_member(pool.metadata.control_member.clone())
        .with_epoch(epoch))
}

/// The reloader a running mount attaches to its fleet.
///
/// It reads the configuration document off disk when the reload window opens,
/// and only when the text differs from the last look: parsing and building a
/// fleet of clients costs, and a mount should pay that only when somebody
/// edited the file.
pub(crate) struct DocumentReloader {
    config_path: PathBuf,
    pool_name: String,
    layout: crate::engine::Layout,
    adapters: Arc<dyn Adapters>,
    last_text: Mutex<Option<String>>,
}

impl DocumentReloader {
    /// A reloader for one pool in one document.
    pub(crate) fn new(
        config_path: PathBuf,
        pool_name: &str,
        layout: crate::engine::Layout,
        adapters: Arc<dyn Adapters>,
    ) -> Self {
        // the text the mount was opened from: the first window compares against it
        let last_text = std::fs::read_to_string(&config_path).ok();
        Self {
            config_path,
            pool_name: pool_name.to_owned(),
            layout,
            adapters,
            last_text: Mutex::new(last_text),
        }
    }
}

impl PoolReloader for DocumentReloader {
    fn reload(&self) -> Result<Option<FleetDocument>, String> {
        let raw = std::fs::read_to_string(&self.config_path).map_err(|error| {
            format!(
                "the configuration at {} could not be read: {error}",
                self.config_path.display()
            )
        })?;
        {
            let last = self
                .last_text
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if last.as_deref() == Some(raw.as_str()) {
                return Ok(None);
            }
        }
        let config = Config::from_toml_str(&raw).map_err(|error| {
            format!(
                "the document at {} is not a valid configuration: {error}",
                self.config_path.display()
            )
        })?;
        let Some(pool_document) = config.pool.as_ref() else {
            return Err(format!(
                "the document at {} no longer has a [pool] table; this mount serves pool {:?} \
                 and needs a remount",
                self.config_path.display(),
                self.pool_name
            ));
        };
        if pool_document.name != self.pool_name {
            return Err(format!(
                "the document now describes pool {:?}, and this mount serves {:?}; a rename \
                 needs a remount",
                pool_document.name, self.pool_name
            ));
        }
        let pool = pool_document
            .to_pool()
            .map_err(|error| format!("the document's pool is not valid: {error}"))?;
        let members = members(
            pool_document,
            &pool,
            &config,
            self.layout.root(),
            self.adapters.as_ref(),
        )
        .map_err(|error| error.to_string())?;
        let pairs = members
            .into_iter()
            .map(|member| (member.spec, member.store))
            .collect();
        // only a document that turned into a fleet counts as "seen": a broken one
        // is tried again on the next window (a missing key file may appear)
        *self
            .last_text
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(raw);
        Ok(Some(FleetDocument::new(pool, pairs)))
    }

    fn announce(&self, note: &str) {
        use std::io::Write as _;
        print!("{note}");
        let _ = std::io::stdout().flush();
    }
}

/// The limits a pool document states, in the shape the arithmetic takes.
///
/// One conversion for everybody who has the document in hand: the report verbs,
/// the mount's assembly and the store's admission budget. The pool-wide reserve
/// is the document's `[pool.capacity] reserve`; a member's own `reserve_floor`
/// still applies on top through the catalog, and the arithmetic takes the
/// larger of the two.
pub(crate) fn limits_of(document: &PoolConfig) -> PoolLimits {
    PoolLimits::new(CapacityPolicy {
        mode: document.capacity.mode,
        limit: document
            .capacity
            .limit
            .map(s3drive_config::ByteSize::as_bytes),
        allow_overcommit: document.capacity.allow_overcommit,
    })
    .with_reserve(document.capacity.reserve_bytes())
}

#[cfg(test)]
mod tests;
