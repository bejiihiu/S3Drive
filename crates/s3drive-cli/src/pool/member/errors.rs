//! The refusals of the member verbs, each naming the document key it is about.

use crate::error::CliError;
use crate::pool::error::PoolError;

/// A refusal that means "the pool document is invalid", naming the key.
pub(super) fn document_error(message: impl std::fmt::Display) -> CliError {
    CliError::Pool(PoolError::Document(message.to_string()))
}

/// A `ConfigError` from the document layer, which always names a key.
pub(super) fn config_error(error: s3drive_config::ConfigError) -> CliError {
    document_error(error)
}

/// A document refusal that is a chunk-model precondition (a protection needing
/// more declared failure domains than the pool has) is exit 26, not 20: the
/// document itself is readable, the pool just cannot promise that durability.
pub(super) fn validation_error(error: s3drive_config::ConfigError) -> CliError {
    let text = error.to_string();
    if text.contains("domain") && text.contains("pool.chunks") {
        CliError::Pool(PoolError::ChunkRefusal(text))
    } else {
        document_error(error)
    }
}

/// A member-level refusal that names the document key it is about.
pub(super) fn member_error(id: &str, field: &str, message: &dyn std::fmt::Display) -> CliError {
    document_error(format!("pool.members.{id}.{field}: {message}"))
}
