//! One cached block as the index knows it, and the text sidecar that
//! outlives the process.
//!
//! The sidecar is the only thing that survives a restart, so it has to be
//! enough on its own: key, length, BLAKE3 hex, dirty and pinned flags. Parsing
//! is strict about the hash and the uuid -- a sidecar that does not make sense
//! is treated as "no block here", never as a guess.

use std::collections::HashMap;

use cachegirl::FileResource;
use s3drive_core::{Etag, FileId};

use crate::key::BlockKey;

#[derive(Debug, Clone)]
pub(super) struct DiskEntry {
    pub(super) len: u64,
    pub(super) blake3_hex: String,
    pub(super) dirty: bool,
    pub(super) pinned: bool,
    pub(super) last_access: u64,
    /// cachegirl handle for a block this run registered. Adopted blocks
    /// (indexed from a previous run's sidecar) have none: the crate mints
    /// handles only in its own create path, and re-creating over an
    /// existing file is refused by design.
    pub(super) resource: Option<FileResource>,
}

#[derive(Debug, Default)]
pub(super) struct DiskIndex {
    pub(super) map: HashMap<BlockKey, DiskEntry>,
    pub(super) total_bytes: u64,
}

impl DiskIndex {
    /// Insert an entry, keeping the byte total honest on overwrite.
    pub(super) fn insert(&mut self, key: BlockKey, entry: DiskEntry) {
        self.total_bytes = self.total_bytes.saturating_add(entry.len);
        if let Some(previous) = self.map.insert(key, entry) {
            self.total_bytes = self.total_bytes.saturating_sub(previous.len);
        }
    }

    /// Remove an entry and take its bytes off the total.
    pub(super) fn take(&mut self, key: &BlockKey) -> Option<DiskEntry> {
        let entry = self.map.remove(key)?;
        self.total_bytes = self.total_bytes.saturating_sub(entry.len);
        Some(entry)
    }
}

/// What a parsed sidecar says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ParsedMeta {
    pub(super) key: BlockKey,
    pub(super) len: u64,
    pub(super) blake3_hex: String,
    pub(super) dirty: bool,
    pub(super) pinned: bool,
}

pub(super) fn format_sidecar(
    key: &BlockKey,
    len: u64,
    blake3_hex: &str,
    dirty: bool,
    pinned: bool,
) -> String {
    let flags = match (dirty, pinned) {
        (true, true) => "dirty,pinned",
        (true, false) => "dirty",
        (false, true) => "pinned",
        (false, false) => "-",
    };
    format!(
        "v=1\nfile_id={}\netag={}\nversion_id={}\nblock_index={}\nlen={len}\nblake3={blake3_hex}\nflags={flags}\n",
        key.file_id(),
        key.etag().map_or("", |e| e.as_str()),
        key.version_id().unwrap_or(""),
        key.block_index(),
    )
}

pub(super) fn parse_sidecar(text: &str) -> Option<ParsedMeta> {
    let mut file_id = None;
    let mut etag: Option<Option<Etag>> = None;
    let mut version_id: Option<Option<String>> = None;
    let mut block_index = None;
    let mut len = None;
    let mut blake3_hex: Option<String> = None;
    let mut dirty = false;
    let mut pinned = false;
    for line in text.lines() {
        let Some((name, value)) = line.split_once('=') else {
            continue;
        };
        match name {
            "file_id" => {
                file_id = Some(FileId::from_uuid(uuid::Uuid::parse_str(value).ok()?));
            }
            "etag" => {
                etag = Some(if value.is_empty() {
                    None
                } else {
                    Some(Etag::new(value).ok()?)
                });
            }
            "version_id" => {
                version_id = Some(if value.is_empty() {
                    None
                } else {
                    Some(value.to_owned())
                });
            }
            "block_index" => block_index = Some(value.parse::<u64>().ok()?),
            "len" => len = Some(value.parse::<u64>().ok()?),
            "blake3" => {
                let hex = value.trim().to_ascii_lowercase();
                if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                    return None;
                }
                blake3_hex = Some(hex);
            }
            "flags" => {
                for flag in value.split(',') {
                    match flag {
                        "dirty" => dirty = true,
                        "pinned" => pinned = true,
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    Some(ParsedMeta {
        key: BlockKey::new(
            file_id?,
            s3drive_core::Revision {
                etag: etag?,
                version_id: version_id?,
            },
            block_index?,
        ),
        len: len?,
        blake3_hex: blake3_hex?,
        dirty,
        pinned,
    })
}
