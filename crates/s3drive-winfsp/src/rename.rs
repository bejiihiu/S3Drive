//! Rename and move.
//!
//! managed mounts rename by moving the index entry: no object is copied, the
//! object key is id-shaped and does not change, and the whole thing is one
//! index transaction. native mounts cannot do that in this wave because the
//! key *is* the path, so a rename would be a multi-object copy with no atomic
//! story; they refuse with a status the user can read instead of half-doing it.
//!
//! `replace_if_exists` is the `MOVEFILE_REPLACE_EXISTING` case, and it is the
//! shape "save as over an existing file" takes. windows replaces a *file* and
//! refuses a *directory* — `MoveFileEx` has no meaning for a target with
//! children — so the decision is a small table over (target present, replace
//! asked) and it is the only part of this module worth testing without a mount.
//!
//! the root cannot be renamed at all: the index says so, and that maps to an
//! access denial.

use std::sync::Arc;

use s3drive_config::NamespaceMode;
use s3drive_fs::FsError;
use s3drive_namespace::EntryKind;
use windows::Win32::Foundation::{
    STATUS_ACCESS_DENIED, STATUS_NOT_SUPPORTED, STATUS_OBJECT_NAME_COLLISION,
};
use winfsp::U16CStr;

use crate::context::{FileContext, Semantics};
use crate::names;
use crate::ntstatus::{self, fsp};
use crate::state::{METADATA_DEADLINE, STORE_DEADLINE};

/// What to do about the name the entry is being moved to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Target {
    /// Nothing answers to the name: move.
    Free,
    /// A file is there and the caller allowed replacing it: delete, then move.
    Replace,
    /// A file is there and the caller did not allow it.
    Collision,
    /// Replace was asked for a directory: Windows has no meaning for that.
    Refused,
}

/// Windows' `MOVEFILE_REPLACE_EXISTING` table.
pub(crate) fn target_policy(replace_if_exists: bool, existing: Option<EntryKind>) -> Target {
    match (existing, replace_if_exists) {
        (None, _) => Target::Free,
        (Some(_), false) => Target::Collision,
        (Some(EntryKind::File), true) => Target::Replace,
        (Some(EntryKind::Directory), true) => Target::Refused,
    }
}

impl Semantics {
    /// Rename or move one entry.
    ///
    /// `file_name` is the name the handle already has; the entry is identified
    /// by the handle, so only the destination matters here.
    pub(crate) fn rename(
        &self,
        context: &FileContext,
        _file_name: &U16CStr,
        new_file_name: &U16CStr,
        replace_if_exists: bool,
    ) -> winfsp::Result<()> {
        if matches!(self.state.config().namespace, NamespaceMode::Native) {
            // keys are path-shaped there: a move is a multi-object copy this
            // wave does not do, and half-doing it is worse than refusing
            tracing::debug!("rename refused: native mount");
            return Err(fsp(STATUS_NOT_SUPPORTED));
        }
        let target = names::parse(new_file_name)?;
        let (Some(name), Some(parent)) = (target.file_name(), target.parent()) else {
            // "\" is the root: there is nothing to move it into
            return Err(fsp(STATUS_ACCESS_DENIED));
        };
        let name = name.to_owned();
        let parent = parent.to_posix();

        let existing = self.entry_if_present(&target.posix())?;
        match target_policy(
            replace_if_exists,
            existing.as_ref().map(|record| record.kind),
        ) {
            Target::Free => {}
            Target::Replace => {
                // the target goes first: the index refuses two entries with one
                // name, and windows' replace is "the old file disappears"
                self.remove(&target.posix())?;
            }
            Target::Collision => {
                tracing::debug!(path = %target.posix(), "rename onto an existing name");
                return Err(fsp(STATUS_OBJECT_NAME_COLLISION));
            }
            Target::Refused => {
                tracing::debug!(
                    path = %target.posix(),
                    "replace asked for a directory target"
                );
                return Err(fsp(STATUS_ACCESS_DENIED));
            }
        }

        let destination = self.entry_at(&parent)?;
        if !destination.is_directory() {
            return Err(ntstatus::fsp_from_fs(&FsError::NotADirectory {
                id: destination.id,
            }));
        }
        let engine = Arc::clone(self.state.engine());
        let id = context.entry_id();
        self.call("rename", METADATA_DEADLINE, async move {
            engine.rename(id, destination.id, &name).await
        })?;
        Ok(())
    }

    /// Delete one entry outright, for the replace step.
    fn remove(&self, path: &str) -> winfsp::Result<()> {
        let engine = Arc::clone(self.state.engine());
        let path = path.to_owned();
        self.call("remove", STORE_DEADLINE, async move {
            engine.remove(&path).await
        })
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use s3drive_namespace::NamespaceMode as IndexMode;
    use winfsp::U16CString;

    use crate::dir::FILE_DIRECTORY_FILE;
    use crate::fileinfo::tests::Volume;

    use super::*;

    #[test]
    fn the_replace_table_matches_windows() {
        assert_eq!(target_policy(false, None), Target::Free);
        assert_eq!(target_policy(true, None), Target::Free);
        assert_eq!(
            target_policy(false, Some(EntryKind::File)),
            Target::Collision
        );
        assert_eq!(
            target_policy(false, Some(EntryKind::Directory)),
            Target::Collision
        );
        assert_eq!(target_policy(true, Some(EntryKind::File)), Target::Replace);
        // MoveFileEx has no meaning for a directory target
        assert_eq!(
            target_policy(true, Some(EntryKind::Directory)),
            Target::Refused
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_rename_keeps_the_id_and_changes_the_name() {
        let volume = Volume::new().await;
        let file = volume.create_file("a.txt").await;
        let context = volume
            .semantics
            .context_for(
                &file,
                &volume.path("\\a.txt"),
                0,
                s3drive_fs::Access::ReadWrite,
            )
            .unwrap();
        let before = U16CString::from_str("\\a.txt").unwrap();
        let after = U16CString::from_str("\\b.txt").unwrap();

        volume
            .semantics
            .rename(&context, before.as_ucstr(), after.as_ucstr(), false)
            .expect("rename");

        let renamed = volume.semantics.entry_at("b.txt").unwrap();
        assert_eq!(renamed.id, file.id, "the id survives");
        assert_eq!(renamed.name, "b.txt");
        assert!(volume.semantics.entry_at("a.txt").is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_move_lands_the_entry_in_another_directory() {
        let volume = Volume::new().await;
        volume.engine.create_dir("", "docs").await.unwrap();
        let file = volume.create_file("a.txt").await;
        let context = volume
            .semantics
            .context_for(
                &file,
                &volume.path("\\a.txt"),
                0,
                s3drive_fs::Access::ReadWrite,
            )
            .unwrap();
        let before = U16CString::from_str("\\a.txt").unwrap();
        let after = U16CString::from_str("\\docs\\a.txt").unwrap();

        volume
            .semantics
            .rename(&context, before.as_ucstr(), after.as_ucstr(), false)
            .expect("move");

        let moved = volume.semantics.entry_at("docs/a.txt").unwrap();
        assert_eq!(moved.id, file.id);
        assert_eq!(
            moved.parent_id,
            Some(volume.semantics.entry_at("docs").unwrap().id)
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_taken_name_collides_unless_the_caller_allows_replacing_it() {
        let volume = Volume::new().await;
        let file = volume.create_file("a.txt").await;
        let target = volume.create_file("b.txt").await;
        let context = volume
            .semantics
            .context_for(
                &file,
                &volume.path("\\a.txt"),
                0,
                s3drive_fs::Access::ReadWrite,
            )
            .unwrap();
        let before = U16CString::from_str("\\a.txt").unwrap();
        let after = U16CString::from_str("\\b.txt").unwrap();

        let collision = volume
            .semantics
            .rename(&context, before.as_ucstr(), after.as_ucstr(), false)
            .expect_err("no replace asked for");
        assert_eq!(collision.to_ntstatus(), STATUS_OBJECT_NAME_COLLISION.0);
        // nothing moved, nothing was deleted
        assert_eq!(volume.semantics.entry_at("a.txt").unwrap().id, file.id);
        assert_eq!(volume.semantics.entry_at("b.txt").unwrap().id, target.id);

        volume
            .semantics
            .rename(&context, before.as_ucstr(), after.as_ucstr(), true)
            .expect("replace");
        let replaced = volume.semantics.entry_at("b.txt").unwrap();
        assert_eq!(replaced.id, file.id, "the source took the name");
        // the old target is gone (its empty object had no revision to protect)
        assert!(volume.semantics.entry_at("a.txt").is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn replacing_a_directory_target_is_refused() {
        let volume = Volume::new().await;
        volume.engine.create_dir("", "docs").await.unwrap();
        let file = volume.create_file("a.txt").await;
        let context = volume
            .semantics
            .context_for(
                &file,
                &volume.path("\\a.txt"),
                0,
                s3drive_fs::Access::ReadWrite,
            )
            .unwrap();
        let before = U16CString::from_str("\\a.txt").unwrap();
        let after = U16CString::from_str("\\docs").unwrap();
        let error = volume
            .semantics
            .rename(&context, before.as_ucstr(), after.as_ucstr(), true)
            .expect_err("a directory target cannot be replaced");
        assert_eq!(error.to_ntstatus(), STATUS_ACCESS_DENIED.0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_root_cannot_be_renamed() {
        let volume = Volume::new().await;
        let root = volume.semantics.entry_at("").unwrap();
        let context = volume
            .semantics
            .context_for(
                &root,
                &volume.path("\\"),
                FILE_DIRECTORY_FILE,
                s3drive_fs::Access::Read,
            )
            .unwrap();
        let before = U16CString::from_str("\\").unwrap();
        let after = U16CString::from_str("\\renamed").unwrap();
        let error = volume
            .semantics
            .rename(&context, before.as_ucstr(), after.as_ucstr(), false)
            .expect_err("the root is not movable");
        assert_eq!(error.to_ntstatus(), STATUS_ACCESS_DENIED.0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_native_mount_refuses_rename_out_loud() {
        let volume = Volume::in_mode(IndexMode::Native(
            s3drive_namespace::NativeConfig::new("").expect("an empty prefix is a native config"),
        ))
        .await;
        let file = volume.create_file("a.txt").await;
        let context = volume
            .semantics
            .context_for(
                &file,
                &volume.path("\\a.txt"),
                0,
                s3drive_fs::Access::ReadWrite,
            )
            .unwrap();
        let before = U16CString::from_str("\\a.txt").unwrap();
        let after = U16CString::from_str("\\b.txt").unwrap();
        let error = volume
            .semantics
            .rename(&context, before.as_ucstr(), after.as_ucstr(), false)
            .expect_err("native keys follow the path");
        assert_eq!(error.to_ntstatus(), STATUS_NOT_SUPPORTED.0);
    }
}
