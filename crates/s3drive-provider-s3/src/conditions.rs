//! Conditions are only ever *sent* when the endpoint profile confirms
//! conditional writes. `Unknown`/`Unavailable` means the provider may
//! ignore the headers, and a write that looks conditional but is not loses
//! other clients' data silently -- so we refuse loudly instead.

use s3drive_storage::{StorageError, capabilities::Capabilities};

use crate::convert::invalid;

pub(crate) fn require_write_condition(
    caps: &Capabilities,
    condition: &s3drive_core::WriteCondition,
    what: &str,
) -> Result<(), StorageError> {
    if caps.supports_condition(condition) {
        Ok(())
    } else {
        Err(invalid(format!(
            "{what} carries a write condition but conditional writes are not \
             confirmed for this endpoint (capabilities.conditional_writes is not Confirmed)"
        )))
    }
}

/// The same gate for a multipart complete, which has its own capability: an
/// endpoint may honour the condition on a put and ignore it here.
pub(crate) fn require_complete_condition(
    caps: &Capabilities,
    condition: &s3drive_core::WriteCondition,
    what: &str,
) -> Result<(), StorageError> {
    if caps.supports_complete_condition(condition) {
        Ok(())
    } else {
        Err(invalid(format!(
            "{what} carries a write condition but conditional completes are not \
             confirmed for this endpoint (capabilities.conditional_complete is not Confirmed)"
        )))
    }
}

pub(crate) fn require_read_condition(
    caps: &Capabilities,
    condition: &s3drive_core::ReadCondition,
    what: &str,
) -> Result<(), StorageError> {
    if condition.is_unconditional() || caps.conditional_writes.is_confirmed() {
        Ok(())
    } else {
        Err(invalid(format!(
            "{what} carries a read condition but conditional writes are not \
             confirmed for this endpoint (capabilities.conditional_writes is not Confirmed)"
        )))
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use s3drive_core::Etag;
    use s3drive_storage::capabilities::ConditionalWriteSupport;

    fn caps_confirmed() -> Capabilities {
        Capabilities {
            conditional_writes: ConditionalWriteSupport::Confirmed,
            ..Capabilities::default()
        }
    }

    #[test]
    fn condition_gates_refuse_unconfirmed_endpoints() {
        let unknown = Capabilities::default();
        let confirmed = caps_confirmed();
        let create_new = s3drive_core::WriteCondition::CreateNew;
        assert!(require_write_condition(&unknown, &create_new, "put").is_err());
        assert!(require_write_condition(&confirmed, &create_new, "put").is_ok());
        // unconditional always passes, confirmed or not
        assert!(
            require_write_condition(
                &unknown,
                &s3drive_core::WriteCondition::Unconditional,
                "put"
            )
            .is_ok()
        );
        let read = s3drive_core::ReadCondition::new(Some(Etag::new("\"a\"").unwrap()), None);
        assert!(require_read_condition(&unknown, &read, "head").is_err());
        assert!(require_read_condition(&confirmed, &read, "head").is_ok());
    }

    #[test]
    fn a_complete_carries_its_own_answer() {
        let create_new = s3drive_core::WriteCondition::CreateNew;
        let inherited = caps_confirmed();
        assert!(require_complete_condition(&inherited, &create_new, "complete_multipart").is_ok());

        let ignored = Capabilities {
            conditional_complete: ConditionalWriteSupport::Unavailable,
            ..caps_confirmed()
        };
        let error = require_complete_condition(&ignored, &create_new, "complete_multipart")
            .expect_err("an endpoint that drops the condition on complete must be refused");
        assert!(
            error.to_string().contains("conditional_complete"),
            "{error}"
        );
        // unconditional never needs the capability at all
        assert!(
            require_complete_condition(
                &ignored,
                &s3drive_core::WriteCondition::Unconditional,
                "complete_multipart"
            )
            .is_ok()
        );
    }
}
