//! Translating between logical paths and bucket keys, in two modes.
//!
//! ## Native mode
//!
//! The bucket key *is* the path, optionally under a configured prefix:
//! path `projects/game/src/main.rs` with prefix `workspace/` maps to key
//! `workspace/projects/game/src/main.rs`, and back. Nothing is rewritten,
//! so keys that windows cannot represent (`CON.txt`, trailing dots, ...)
//! surface as typed errors instead of being mangled. Directories are pure
//! key prefixes; a key ending in `/` is a directory placeholder and maps to
//! the directory path without the slash.
//!
//! ## Managed mode
//!
//! The index is authoritative. User-visible paths live in the index, and
//! *file data objects are addressed by stable entry id*, not by path:
//! `.s3drive/data/<entry-id>`. Directory index records live at
//! `.s3drive/directory-index/<entry-id>`. That is the whole point of managed
//! mode: renaming a directory rewrites index entries only — no object
//! copies, no multi-object non-atomic move, no window where half the tree
//! still sits under the old key. Empty directories are just index entries
//! with no children, which S3 on its own cannot express.
//!
//! the price (documented in the architecture doc): a managed bucket is not
//! transparent to random S3 clients. data objects are opaque blobs named by
//! id, and the tree only exists where the index says it does.

use serde::{Deserialize, Serialize};

use crate::case::CasePolicy;
use crate::error::{MappingError, ValidationError};
use crate::index::{EntryId, EntryKind};
use crate::path::{LogicalPath, validate_segment};

/// Maximum bucket key length in UTF-8 bytes (the S3 limit, all providers
/// that claim S3 compatibility honour it).
pub const MAX_KEY_BYTES: usize = 1024;

/// Default managed-mode service prefix.
pub const DEFAULT_SERVICE_PREFIX: &str = ".s3drive";

/// Sub-prefix (under the service prefix) holding file data objects.
pub const SERVICE_DATA_DIR: &str = "data";

/// Sub-prefix (under the service prefix) holding directory index records.
pub const SERVICE_INDEX_DIR: &str = "directory-index";

/// Sub-prefix (under the service prefix) holding the catalog: one small JSON
/// record per entry, plus a snapshot of the whole tree.
///
/// The catalog is what keeps a managed tree recoverable: data objects are
/// id-named blobs, so without it a lost local index means a lost tree. See
/// [`ManagedConfig::catalog_entry_key`].
pub const SERVICE_CATALOG_DIR: &str = "catalog";

/// Sub-prefix (under the catalog) holding one record per entry.
pub const SERVICE_CATALOG_ENTRIES_DIR: &str = "entries";

/// Name of the whole-tree snapshot under the catalog prefix.
pub const SERVICE_CATALOG_SNAPSHOT: &str = "snapshot.json";

fn check_key_len(key: &str) -> Result<(), MappingError> {
    if key.len() > MAX_KEY_BYTES {
        return Err(MappingError::KeyTooLong {
            len: key.len(),
            max: MAX_KEY_BYTES,
        });
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Native mode
// ---------------------------------------------------------------------------

/// Native-mode configuration: a bucket prefix and a case policy.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeConfig {
    /// Normalized prefix: `""`, or segments joined by `/` with a trailing `/`.
    prefix: String,
    case_policy: CasePolicy,
}

impl NativeConfig {
    /// Create a native config from a raw prefix (`""`, `"workspace"`, or
    /// `"workspace/"` — trailing slash is normalized in).
    ///
    /// defaults to [`CasePolicy::Sensitive`] because S3 keys are.
    ///
    /// # Errors
    ///
    /// [`MappingError`] wrapping [`ValidationError`] if any prefix segment
    /// is not a usable name, or the prefix is absolute. a backslash in the
    /// prefix is an error too: prefixes are S3-key-shaped, `/`-separated.
    /// the prefix itself is invisible to users (it sits above the volume
    /// root), but `..`/empty segments would corrupt every mapping, so they
    /// are rejected like anywhere else.
    pub fn new(prefix: &str) -> Result<Self, MappingError> {
        let normalized = normalize_native_prefix(prefix)?;
        Ok(Self {
            prefix: normalized,
            case_policy: CasePolicy::Sensitive,
        })
    }

    /// Override the case policy (default: sensitive).
    #[must_use]
    pub fn with_case_policy(mut self, case_policy: CasePolicy) -> Self {
        self.case_policy = case_policy;
        self
    }

    /// The normalized prefix: empty, or ending in `/`.
    #[must_use]
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// The case policy in effect.
    #[must_use]
    pub fn case_policy(&self) -> CasePolicy {
        self.case_policy
    }
}

fn normalize_native_prefix(prefix: &str) -> Result<String, MappingError> {
    if prefix.is_empty() {
        return Ok(String::new());
    }
    if prefix.starts_with('/') || prefix.starts_with('\\') {
        return Err(ValidationError::AbsolutePath {
            path: prefix.to_owned(),
        }
        .into());
    }
    let bytes = prefix.as_bytes();
    if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        return Err(ValidationError::AbsolutePath {
            path: prefix.to_owned(),
        }
        .into());
    }
    // one trailing slash is fine (and normalized away below); two in a row
    // produce an empty segment and get rejected by validate_segment.
    let trimmed = prefix.strip_suffix('/').unwrap_or(prefix);
    if trimmed.is_empty() {
        return Err(ValidationError::EmptySegment.into());
    }
    let mut segments = Vec::new();
    for seg in trimmed.split('/') {
        segments.push(validate_segment(seg)?.to_owned());
    }
    let mut out = segments.join("/");
    out.push('/');
    Ok(out)
}

/// Native mapper: logical path <-> bucket key, 1:1 under a prefix.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeMapper {
    config: NativeConfig,
}

impl NativeMapper {
    /// Wrap a config.
    #[must_use]
    pub fn new(config: NativeConfig) -> Self {
        Self { config }
    }

    /// The underlying config.
    #[must_use]
    pub fn config(&self) -> &NativeConfig {
        &self.config
    }

    /// Case policy of the underlying config.
    #[must_use]
    pub fn case_policy(&self) -> CasePolicy {
        self.config.case_policy()
    }

    /// Map a logical path to its bucket key.
    ///
    /// the root path maps to the prefix itself (`""` when no prefix).
    ///
    /// # Errors
    ///
    /// [`MappingError::KeyTooLong`] when the key would exceed 1024 bytes.
    pub fn path_to_key(&self, path: &LogicalPath) -> Result<String, MappingError> {
        let key = format!("{}{}", self.config.prefix(), path.to_posix());
        check_key_len(&key)?;
        Ok(key)
    }

    /// Map a bucket key back to a logical path.
    ///
    /// the prefix key itself maps to the root; a key ending in `/` is a
    /// directory placeholder and maps to the directory path sans slash.
    /// every remaining segment must be a legal windows name — a bucket can
    /// contain keys windows cannot show, and pretending otherwise loses
    /// data silently. backslash inside a key is an invalid character, not
    /// a separator: S3 keys only know `/`.
    ///
    /// # Errors
    ///
    /// [`MappingError::KeyOutsidePrefix`] if the key is not under the
    /// configured prefix (exact match, case included), or
    /// [`MappingError::Validation`] if a segment is not windows-safe.
    pub fn key_to_path(&self, key: &str) -> Result<LogicalPath, MappingError> {
        check_key_len(key)?;
        let prefix = self.config.prefix();
        let Some(rest) = key.strip_prefix(prefix) else {
            return Err(MappingError::KeyOutsidePrefix {
                key: key.to_owned(),
                prefix: prefix.to_owned(),
            });
        };
        if rest == "/" {
            // "/" or "workspace//": a bare slash is an empty segment, not root
            return Err(ValidationError::EmptySegment.into());
        }
        if rest.is_empty() {
            if key.is_empty() && prefix.is_empty() {
                return Err(MappingError::EmptyKey);
            }
            return Ok(LogicalPath::root());
        }
        // directory placeholder: exactly one trailing slash is stripped
        let body = rest.strip_suffix('/').unwrap_or(rest);
        let segments: Vec<String> = body.split('/').map(str::to_owned).collect();
        Ok(LogicalPath::from_segments(segments)?)
    }

    /// Key for an index entry: files use [`NativeMapper::path_to_key`],
    /// directories get a trailing `/` (placeholder form; the root keeps the
    /// bare prefix). renaming in native mode changes these keys, which is
    /// the honest signal that the caller must copy objects in S3.
    ///
    /// # Errors
    ///
    /// [`MappingError::KeyTooLong`] if the key would exceed 1024 bytes.
    pub fn entry_key(
        &self,
        path: &LogicalPath,
        kind: EntryKind,
        _id: EntryId,
    ) -> Result<String, MappingError> {
        let mut key = self.path_to_key(path)?;
        if kind == EntryKind::Directory && !path.is_root() {
            key.push('/');
        }
        Ok(key)
    }
}

// ---------------------------------------------------------------------------
// Managed mode
// ---------------------------------------------------------------------------

/// Managed-mode configuration: the service prefix and a case policy.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManagedConfig {
    /// Normalized service prefix, `/`-joined, no trailing slash.
    service_prefix: String,
    case_policy: CasePolicy,
}

impl Default for ManagedConfig {
    /// `.s3drive` prefix, case-insensitive (the windows default).
    fn default() -> Self {
        Self {
            service_prefix: DEFAULT_SERVICE_PREFIX.to_owned(),
            case_policy: CasePolicy::Insensitive,
        }
    }
}

impl ManagedConfig {
    /// Create a managed config with a custom service prefix, e.g.
    /// `"sys/s3drive"`. defaults to case-insensitive.
    ///
    /// # Errors
    ///
    /// [`MappingError`] wrapping [`ValidationError`] if the prefix is not a
    /// usable relative path.
    pub fn new(service_prefix: &str) -> Result<Self, MappingError> {
        let parsed = LogicalPath::parse_nonempty(service_prefix)?;
        Ok(Self {
            service_prefix: parsed.to_posix(),
            case_policy: CasePolicy::Insensitive,
        })
    }

    /// Override the case policy (default: insensitive).
    #[must_use]
    pub fn with_case_policy(mut self, case_policy: CasePolicy) -> Self {
        self.case_policy = case_policy;
        self
    }

    /// The normalized service prefix (no trailing slash).
    #[must_use]
    pub fn service_prefix(&self) -> &str {
        &self.service_prefix
    }

    /// The case policy in effect.
    #[must_use]
    pub fn case_policy(&self) -> CasePolicy {
        self.case_policy
    }

    fn service_segments(&self) -> Vec<String> {
        self.service_prefix.split('/').map(str::to_owned).collect()
    }

    /// `<prefix>/data/` — where file data objects live.
    #[must_use]
    pub fn data_prefix(&self) -> String {
        format!("{}/{}/", self.service_prefix, SERVICE_DATA_DIR)
    }

    /// `<prefix>/directory-index/` — where directory index records live.
    #[must_use]
    pub fn directory_index_prefix(&self) -> String {
        format!("{}/{}/", self.service_prefix, SERVICE_INDEX_DIR)
    }

    /// The data object key for a file entry id.
    #[must_use]
    pub fn data_key(&self, id: EntryId) -> String {
        format!("{}{}", self.data_prefix(), id)
    }

    /// The index record key for a directory entry id.
    #[must_use]
    pub fn directory_index_key(&self, id: EntryId) -> String {
        format!("{}{}", self.directory_index_prefix(), id)
    }

    /// `<prefix>/catalog/` — where the namespace catalog lives.
    #[must_use]
    pub fn catalog_prefix(&self) -> String {
        format!("{}/{}/", self.service_prefix, SERVICE_CATALOG_DIR)
    }

    /// `<prefix>/catalog/entries/` — one JSON record per entry.
    #[must_use]
    pub fn catalog_entries_prefix(&self) -> String {
        format!("{}{}/", self.catalog_prefix(), SERVICE_CATALOG_ENTRIES_DIR)
    }

    /// The catalog record key for one entry id.
    #[must_use]
    pub fn catalog_entry_key(&self, id: EntryId) -> String {
        format!("{}{}.json", self.catalog_entries_prefix(), id)
    }

    /// `<prefix>/catalog/snapshot.json` — the whole tree, written when a mount
    /// lets go.
    #[must_use]
    pub fn catalog_snapshot_key(&self) -> String {
        format!("{}{}", self.catalog_prefix(), SERVICE_CATALOG_SNAPSHOT)
    }

    /// Is this key a catalog object (an entry record or the snapshot)?
    #[must_use]
    pub fn is_catalog_key(&self, key: &str) -> bool {
        let prefix = self.catalog_prefix();
        match self.case_policy {
            CasePolicy::Sensitive => key.starts_with(&prefix),
            CasePolicy::Insensitive => key.to_lowercase().starts_with(&prefix.to_lowercase()),
        }
    }

    /// The entry id a catalog record key names (`…/entries/<id>.json`).
    ///
    /// # Errors
    ///
    /// [`MappingError::InvalidServiceKey`] for the snapshot object, a key
    /// outside the catalog, or a name that carries no valid id.
    pub fn entry_id_from_catalog_key(&self, key: &str) -> Result<EntryId, MappingError> {
        if !self.is_catalog_key(key) {
            return Err(MappingError::InvalidServiceKey {
                key: key.to_owned(),
                reason: format!("expected a key under {}", self.catalog_prefix()),
            });
        }
        let tail = key.rsplit('/').next().unwrap_or_default();
        let stem = tail
            .strip_suffix(".json")
            .ok_or_else(|| MappingError::InvalidServiceKey {
                key: key.to_owned(),
                reason: "catalog records end in .json".to_owned(),
            })?;
        stem.parse::<EntryId>()
            .map_err(|e| MappingError::InvalidServiceKey {
                key: key.to_owned(),
                reason: e.to_string(),
            })
    }

    /// Does this key sit under the service prefix (compared per policy)?
    #[must_use]
    pub fn is_service_key(&self, key: &str) -> bool {
        let prefix_slash = format!("{}/", self.service_prefix);
        match self.case_policy {
            CasePolicy::Sensitive => key == self.service_prefix || key.starts_with(&prefix_slash),
            CasePolicy::Insensitive => {
                let lowered = key.to_lowercase();
                lowered == self.service_prefix.to_lowercase()
                    || lowered.starts_with(&prefix_slash.to_lowercase())
            }
        }
    }

    /// Extract the entry id from a data or directory-index service key.
    ///
    /// # Errors
    ///
    /// [`MappingError::InvalidServiceKey`] when the key is not under the
    /// service prefix, names an unknown sub-prefix, or carries no valid id.
    pub fn entry_id_from_service_key(&self, key: &str) -> Result<EntryId, MappingError> {
        for (dir,) in [(SERVICE_DATA_DIR,), (SERVICE_INDEX_DIR,)] {
            let expected = format!("{}/{}/", self.service_prefix, dir);
            let matches = match self.case_policy {
                CasePolicy::Sensitive => key.starts_with(&expected),
                CasePolicy::Insensitive => key.to_lowercase().starts_with(&expected.to_lowercase()),
            };
            if matches {
                // split at the last '/' instead of slicing by the expected
                // prefix length: under an insensitive policy the key's
                // prefix may differ in case (and exotic unicode foldings
                // can even change byte length), so byte-slicing could land
                // mid-character. the tail after the last '/' is the id.
                let rest = key.rsplit('/').next().unwrap_or("");
                return rest
                    .parse::<EntryId>()
                    .map_err(|e| MappingError::InvalidServiceKey {
                        key: key.to_owned(),
                        reason: e.to_string(),
                    });
            }
        }
        Err(MappingError::InvalidServiceKey {
            key: key.to_owned(),
            reason: format!(
                "expected {}<entry-id> or {}<entry-id>",
                self.data_prefix(),
                self.directory_index_prefix()
            ),
        })
    }

    /// Reject a user path that would shadow the service prefix.
    ///
    /// comparison is per-segment under the case policy; only a leading
    /// collision matters (`a/.s3drive` is a perfectly fine user dir).
    ///
    /// # Errors
    ///
    /// [`MappingError::ReservedServicePath`] on collision.
    pub fn check_user_path(&self, path: &LogicalPath) -> Result<(), MappingError> {
        let service = self.service_segments();
        let user = path.segments();
        let collides = service.len() <= user.len()
            && service
                .iter()
                .zip(user.iter())
                .all(|(s, u)| self.case_policy.names_equal(s, u));
        if collides {
            return Err(MappingError::ReservedServicePath {
                path: path.to_posix(),
                service_prefix: self.service_prefix.clone(),
            });
        }
        Ok(())
    }
}

/// Managed mapper: entries are addressed by id under the service prefix.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ManagedMapper {
    config: ManagedConfig,
}

impl ManagedMapper {
    /// Wrap a config.
    #[must_use]
    pub fn new(config: ManagedConfig) -> Self {
        Self { config }
    }

    /// The underlying config.
    #[must_use]
    pub fn config(&self) -> &ManagedConfig {
        &self.config
    }

    /// Case policy of the underlying config.
    #[must_use]
    pub fn case_policy(&self) -> CasePolicy {
        self.config.case_policy()
    }

    /// The bucket key for an entry: data key for files, directory-index key
    /// for directories. keyed by *id*, so it does not change on rename —
    /// that invariance is the managed-mode rename guarantee.
    ///
    /// # Errors
    ///
    /// [`MappingError::ReservedServicePath`] if the user path collides with
    /// the service prefix (the root path never does).
    pub fn entry_key(
        &self,
        path: &LogicalPath,
        kind: EntryKind,
        id: EntryId,
    ) -> Result<String, MappingError> {
        self.config.check_user_path(path)?;
        let key = match kind {
            EntryKind::File => self.config.data_key(id),
            EntryKind::Directory => self.config.directory_index_key(id),
        };
        check_key_len(&key)?;
        Ok(key)
    }

    /// Managed keys do not encode user paths, so there is nothing to map
    /// back: service keys resolve through the index by id
    /// ([`ManagedConfig::entry_id_from_service_key`]), and any other key in
    /// a managed bucket is a foreign object.
    ///
    /// # Errors
    ///
    /// always: [`MappingError::ServiceKey`] for service keys,
    /// [`MappingError::NotManagedKey`] for everything else.
    pub fn key_to_path(&self, key: &str) -> Result<LogicalPath, MappingError> {
        if self.config.is_service_key(key) {
            Err(MappingError::ServiceKey {
                key: key.to_owned(),
            })
        } else {
            Err(MappingError::NotManagedKey {
                key: key.to_owned(),
                service_prefix: self.config.service_prefix().to_owned(),
            })
        }
    }

    /// Is this a managed service key?
    #[must_use]
    pub fn is_service_key(&self, key: &str) -> bool {
        self.config.is_service_key(key)
    }

    /// The data object key for a file entry id.
    #[must_use]
    pub fn data_key(&self, id: EntryId) -> String {
        self.config.data_key(id)
    }

    /// The index record key for a directory entry id.
    #[must_use]
    pub fn directory_index_key(&self, id: EntryId) -> String {
        self.config.directory_index_key(id)
    }
}

// ---------------------------------------------------------------------------
// Mode + unified mapper
// ---------------------------------------------------------------------------

/// Which namespace mode a mount runs in.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum NamespaceMode {
    /// Direct key<->path mapping under a prefix. Case-sensitive by default.
    Native(NativeConfig),
    /// Index-authoritative namespace under a service prefix. Case-insensitive
    /// by default (the windows default).
    Managed(ManagedConfig),
}

impl NamespaceMode {
    /// The case policy this mode uses (unless overridden in its config).
    #[must_use]
    pub fn case_policy(&self) -> CasePolicy {
        match self {
            Self::Native(c) => c.case_policy(),
            Self::Managed(c) => c.case_policy(),
        }
    }

    /// True for managed mode.
    #[must_use]
    pub fn is_managed(&self) -> bool {
        matches!(self, Self::Managed(_))
    }
}

/// Mode-dispatched mapper, the one entry point the index talks to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NamespaceMapper {
    /// Native mapping.
    Native(NativeMapper),
    /// Managed mapping.
    Managed(ManagedMapper),
}

impl NamespaceMapper {
    /// Build the mapper for a mode.
    #[must_use]
    pub fn from_mode(mode: &NamespaceMode) -> Self {
        match mode {
            NamespaceMode::Native(c) => Self::Native(NativeMapper::new(c.clone())),
            NamespaceMode::Managed(c) => Self::Managed(ManagedMapper::new(c.clone())),
        }
    }

    /// Case policy of the underlying mode.
    #[must_use]
    pub fn case_policy(&self) -> CasePolicy {
        match self {
            Self::Native(m) => m.case_policy(),
            Self::Managed(m) => m.case_policy(),
        }
    }

    /// Bucket key for an entry (see the mode-specific mappers for rules).
    ///
    /// # Errors
    ///
    /// [`MappingError`] if the path is reserved or the key too long.
    pub fn entry_key(
        &self,
        path: &LogicalPath,
        kind: EntryKind,
        id: EntryId,
    ) -> Result<String, MappingError> {
        match self {
            Self::Native(m) => m.entry_key(path, kind, id),
            Self::Managed(m) => m.entry_key(path, kind, id),
        }
    }

    /// Map a bucket key back to a user path.
    ///
    /// # Errors
    ///
    /// native: [`MappingError`] on outside-prefix or windows-unsafe keys.
    /// managed: always an error (see [`ManagedMapper::key_to_path`]).
    pub fn key_to_path(&self, key: &str) -> Result<LogicalPath, MappingError> {
        match self {
            Self::Native(m) => m.key_to_path(key),
            Self::Managed(m) => m.key_to_path(key),
        }
    }

    /// Is this key a managed service key? (Always false in native mode —
    /// native has no service objects; a `.s3drive` key there is user data.)
    #[must_use]
    pub fn is_service_key(&self, key: &str) -> bool {
        match self {
            Self::Native(_) => false,
            Self::Managed(m) => m.is_service_key(key),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(s: &str) -> LogicalPath {
        LogicalPath::parse(s).expect("test path must parse")
    }

    #[test]
    fn native_round_trip_with_and_without_prefix() {
        let bare = NativeMapper::new(NativeConfig::new("").unwrap());
        for path in ["a.txt", "projects/game/src/main.rs", "weird name (1).bin"] {
            let key = bare.path_to_key(&p(path)).unwrap();
            assert_eq!(key, path.replace('\\', "/"));
            assert_eq!(bare.key_to_path(&key).unwrap(), p(path));
        }
        let prefixed = NativeMapper::new(NativeConfig::new("workspace").unwrap());
        assert_eq!(prefixed.config().prefix(), "workspace/");
        assert_eq!(
            NativeConfig::new("workspace/").unwrap().prefix(),
            "workspace/"
        );
        let key = prefixed.path_to_key(&p("src/main.rs")).unwrap();
        assert_eq!(key, "workspace/src/main.rs");
        assert_eq!(prefixed.key_to_path(&key).unwrap(), p("src/main.rs"));
        assert_eq!(
            prefixed.key_to_path("workspace/").unwrap(),
            LogicalPath::root()
        );
        assert_eq!(prefixed.key_to_path("workspace/src/").unwrap(), p("src"));
    }

    #[test]
    fn native_rejects_unsafe_or_outside_keys() {
        let m = NativeMapper::new(NativeConfig::new("ws").unwrap());
        assert!(matches!(
            m.key_to_path("elsewhere/a.txt"),
            Err(MappingError::KeyOutsidePrefix { .. })
        ));
        for bad in [
            "ws/CON.txt",
            "ws/a/b.txt ",
            "ws/a//b.txt",
            "ws/../escape",
            "ws/back\\slash.txt",
        ] {
            assert!(m.key_to_path(bad).is_err(), "{bad:?} must be rejected");
        }
    }

    #[test]
    fn managed_keys_are_id_shaped_and_reserved_paths_fail() {
        let cfg = ManagedConfig::default();
        let m = ManagedMapper::new(cfg.clone());
        let id = EntryId::new();
        assert_eq!(m.data_key(id), format!(".s3drive/data/{id}"));
        assert_eq!(
            m.directory_index_key(id),
            format!(".s3drive/directory-index/{id}")
        );
        assert_eq!(cfg.entry_id_from_service_key(&m.data_key(id)).unwrap(), id);
        assert_eq!(
            cfg.entry_id_from_service_key(&m.directory_index_key(id))
                .unwrap(),
            id
        );
        assert!(m.is_service_key(".s3drive/data/whatever"));
        assert!(m.is_service_key(".S3DRIVE/data/x"));
        assert!(!m.is_service_key("projects/main.rs"));

        assert!(matches!(
            m.entry_key(&p(".s3drive/evil.txt"), EntryKind::File, id),
            Err(MappingError::ReservedServicePath { .. })
        ));
        assert!(matches!(
            m.entry_key(&p(".S3DRIVE"), EntryKind::Directory, id),
            Err(MappingError::ReservedServicePath { .. })
        ));
        // deeper same-name dirs are fine
        assert!(
            m.entry_key(&p("a/.s3drive/f.txt"), EntryKind::File, id)
                .is_ok()
        );
        assert!(matches!(
            m.key_to_path(&m.data_key(id)),
            Err(MappingError::ServiceKey { .. })
        ));
        assert!(matches!(
            m.key_to_path("plain.txt"),
            Err(MappingError::NotManagedKey { .. })
        ));
    }

    #[test]
    fn catalog_keys_are_service_objects_the_snapshot_included() {
        let cfg = ManagedConfig::default();
        let id = EntryId::new();
        assert_eq!(
            cfg.catalog_entry_key(id),
            format!(".s3drive/catalog/entries/{id}.json")
        );
        assert_eq!(cfg.catalog_snapshot_key(), ".s3drive/catalog/snapshot.json");
        assert!(cfg.is_service_key(&cfg.catalog_entry_key(id)));
        assert!(cfg.is_catalog_key(&cfg.catalog_snapshot_key()));
        assert_eq!(
            cfg.entry_id_from_catalog_key(&cfg.catalog_entry_key(id))
                .unwrap(),
            id
        );

        // the snapshot is not an entry record, and a foreign key is not catalog
        assert!(
            cfg.entry_id_from_catalog_key(&cfg.catalog_snapshot_key())
                .is_err()
        );
        assert!(cfg.entry_id_from_catalog_key("projects/a.json").is_err());
        // a custom service prefix moves the catalog with it
        let nested = ManagedConfig::new("sys/s3drive").unwrap();
        assert_eq!(
            nested.catalog_entry_key(id),
            format!("sys/s3drive/catalog/entries/{id}.json")
        );
    }
}
