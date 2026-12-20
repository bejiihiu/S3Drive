//! The journal state machine: the lifecycle states and what may follow what.

use std::fmt;

/// Lifecycle state of one journal operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum JournalState {
    /// Row exists, nothing staged yet.
    Pending,
    /// Staged bytes are on local disk, ready to upload.
    Staged,
    /// Upload in flight (or interrupted mid-flight).
    Uploading,
    /// Remote object confirmed; entry revision already updated if the
    /// caller used `commit_file`.
    Committed,
    /// Staging bytes cleaned up. terminal — recovery ignores these.
    Cleaned,
}

impl JournalState {
    /// The only legal next state, or `None` for the terminal state.
    #[must_use]
    pub fn next(self) -> Option<Self> {
        match self {
            Self::Pending => Some(Self::Staged),
            Self::Staged => Some(Self::Uploading),
            Self::Uploading => Some(Self::Committed),
            Self::Committed => Some(Self::Cleaned),
            Self::Cleaned => None,
        }
    }

    /// Stored text form.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Staged => "staged",
            Self::Uploading => "uploading",
            Self::Committed => "committed",
            Self::Cleaned => "cleaned",
        }
    }

    pub(crate) fn from_db(text: &str) -> Option<Self> {
        match text {
            "pending" => Some(Self::Pending),
            "staged" => Some(Self::Staged),
            "uploading" => Some(Self::Uploading),
            "committed" => Some(Self::Committed),
            "cleaned" => Some(Self::Cleaned),
            _ => None,
        }
    }
}

impl fmt::Display for JournalState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What kind of remote work a journal row tracks.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum JournalOpType {
    /// Write file content to its object key.
    Put,
    /// Remove the entry's object.
    Delete,
}

impl JournalOpType {
    /// Stored text form.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Put => "put",
            Self::Delete => "delete",
        }
    }

    pub(crate) fn from_db(text: &str) -> Option<Self> {
        match text {
            "put" => Some(Self::Put),
            "delete" => Some(Self::Delete),
            _ => None,
        }
    }
}
