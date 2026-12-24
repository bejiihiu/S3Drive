//! The on-disk layout: which block size the files in a cache root were
//! written with.
//!
//! A block file is named after its key -- `(file, revision, block index)` --
//! and the index only means an offset once you know the block size. A 4 KiB
//! block 0 and a 256 KiB block 0 have the same name and different bytes, so a
//! cache directory is only readable with the size it was written with.
//!
//! The answer is a marker file in the cache root, read before the cachegirl
//! manager opens (and possibly reclaims) the instance directory. A marker that
//! names a different size -- or a directory old enough to have no marker at all
//! -- costs the cache its blocks: everything in it is re-downloadable, and a
//! cache that lies about offsets is worse than a cold one. Nothing else in the
//! tree is touched, so a root shared with other files stays whole.

use std::path::Path;

use crate::error::CacheError;

use super::INSTANCE_ID;

/// Marker file in the cache root. Deliberately *outside* the cachegirl
/// instance directory: it has to be readable before that directory is opened.
const LAYOUT_FILE: &str = "layout";

/// Bumped when the meaning of a block file changes in a way that a block size
/// does not describe.
const LAYOUT_VERSION: u32 = 1;

/// What a cache root was written with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Layout {
    version: u32,
    block_size: u64,
}

impl Layout {
    fn render(self) -> String {
        format!("version={}\nblock_size={}\n", self.version, self.block_size)
    }

    fn parse(text: &str) -> Option<Self> {
        let mut version = None;
        let mut block_size = None;
        for line in text.lines() {
            let (key, value) = line.split_once('=')?;
            match key.trim() {
                "version" => version = value.trim().parse().ok(),
                "block_size" => block_size = value.trim().parse().ok(),
                _ => {}
            }
        }
        Some(Self {
            version: version?,
            block_size: block_size?,
        })
    }
}

/// Make `root` ready for a cache written with `block_size` bytes per block,
/// wiping a directory that was written with a different layout.
pub(super) async fn prepare(root: &Path, block_size: u64) -> Result<(), CacheError> {
    let wanted = Layout {
        version: LAYOUT_VERSION,
        block_size,
    };
    tokio::fs::create_dir_all(root).await?;
    let marker = root.join(LAYOUT_FILE);
    let found = match tokio::fs::read_to_string(&marker).await {
        Ok(text) => Layout::parse(&text),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(CacheError::Io(error)),
    };
    if found == Some(wanted) {
        return Ok(());
    }
    let instance = root.join(INSTANCE_ID);
    let had_blocks = tokio::fs::try_exists(&instance).await?;
    if had_blocks {
        // no marker at all means a directory from before this file existed,
        // and its block size is a guess -- not worth risking a wrong offset
        match found {
            Some(previous) => tracing::warn!(
                root = %root.display(),
                was = previous.block_size,
                now = block_size,
                "the block cache was written with a different block size: dropping its blocks"
            ),
            None => tracing::warn!(
                root = %root.display(),
                now = block_size,
                "the block cache has no layout marker: dropping its blocks"
            ),
        }
        tokio::fs::remove_dir_all(&instance).await?;
    }
    tokio::fs::write(&marker, wanted.render()).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn root() -> std::path::PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        std::env::temp_dir().join(format!(
            "s3drive-layout-test-{nanos}-{}",
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ))
    }

    #[tokio::test]
    async fn a_marker_roundtrips_and_a_mismatch_wipes_the_instance_dir() {
        let root = root();
        prepare(&root, 4096).await.unwrap();
        let marker = std::fs::read_to_string(root.join(LAYOUT_FILE)).unwrap();
        assert_eq!(
            Layout::parse(&marker),
            Some(Layout {
                version: 1,
                block_size: 4096
            })
        );
        // something to lose
        let blocks = root.join(INSTANCE_ID).join("blocks");
        std::fs::create_dir_all(&blocks).unwrap();
        std::fs::write(blocks.join("x.bin"), b"bytes").unwrap();

        // same size: untouched
        prepare(&root, 4096).await.unwrap();
        assert!(blocks.join("x.bin").is_file());

        // different size: the blocks go, the marker follows the new size
        prepare(&root, 8192).await.unwrap();
        assert!(!root.join(INSTANCE_ID).exists());
        let marker = std::fs::read_to_string(root.join(LAYOUT_FILE)).unwrap();
        assert_eq!(
            Layout::parse(&marker),
            Some(Layout {
                version: 1,
                block_size: 8192
            })
        );

        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn a_directory_without_a_marker_is_not_trusted() {
        let root = root();
        let blocks = root.join(INSTANCE_ID).join("blocks");
        std::fs::create_dir_all(&blocks).unwrap();
        std::fs::write(blocks.join("old.bin"), b"bytes").unwrap();

        prepare(&root, 4096).await.unwrap();

        assert!(
            !root.join(INSTANCE_ID).exists(),
            "an unmarked layout is a guess"
        );
        assert!(root.join(LAYOUT_FILE).is_file());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn a_marker_that_does_not_parse_reads_as_no_marker() {
        assert_eq!(Layout::parse(""), None);
        assert_eq!(Layout::parse("version=1\n"), None);
        assert_eq!(Layout::parse("block_size=4096\n"), None);
        assert_eq!(Layout::parse("garbage"), None);
    }
}
