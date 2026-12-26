//! The move context and the move vocabulary: what the piece mover needs to read
//! and write one piece, and every way that can refuse.

mod types;

pub use types::{
    DEFAULT_PART_SIZE, DEFAULT_READ_BUFFER, LandedCopy, MoveCtx, MoveError, MoveKind, MoveOptions,
    MoveOutcome, Verification, VerifyMode,
};
