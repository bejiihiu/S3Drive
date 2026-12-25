//! Renaming and moving inside the index.
//!
//! managed mode is the reason this is cheap: object keys are id-shaped, so a
//! rename or a move touches names and parent links and nothing else. the
//! index does the whole thing in one sqlite transaction, which is what makes
//! it atomic from the outside: either the new name resolves or the old one
//! still does, never neither.
//!
//! native mode is refused on purpose. keys there are path-shaped, so a move
//! is a copy-and-delete over as many objects as the subtree holds, with a
//! window where the tree sits under two keys at once. that is a different
//! feature with a different durability story, and pretending it is here
//! would be the lie managed mode exists to avoid.
//!
//! every rule a caller cares about already lives in the index
//! (`CannotModifyRoot`, `CyclicMove`, the case-fold collision, the frozen
//! delete-pending entry), so this module adds the mode gate and the clock,
//! not a second copy of the rules.

use std::time::SystemTime;

use s3drive_namespace::{EntryId, EntryRecord};

use crate::engine::Inner;
use crate::error::{FsError, Result};

impl Inner {
    /// Move `id` under `new_parent` and call it `new_name`.
    ///
    /// # Errors
    ///
    /// [`FsError::Unsupported`] on a native mount, [`FsError::Index`] for the
    /// root, a cyclic move, a name collision or a delete-pending entry.
    pub(crate) async fn rename_entry(
        &self,
        id: EntryId,
        new_parent: EntryId,
        new_name: &str,
    ) -> Result<EntryRecord> {
        let renamed = {
            let mut index = self.index.lock().await;
            if !index.mode().is_managed() {
                return Err(FsError::Unsupported(
                    "rename on a native mount: keys follow the path, so moving a subtree is \
                     a multi-object copy this engine does not do yet"
                        .to_owned(),
                ));
            }
            index.move_to(id, new_parent, new_name, SystemTime::now())?
        };
        // the record keeps its id, so the catalog object is the same one,
        // rewritten with the new name and path
        self.mirror_entry(renamed.id).await;
        Ok(renamed)
    }
}
