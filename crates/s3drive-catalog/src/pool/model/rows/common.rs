//! Small mapping helpers shared by the row mappers: sqlite hands back `i64` and
//! `TEXT`, the rows speak `u64`, enums and escaped errors.

use super::super::vocabulary::{Checksum, validate_key, validate_member_id};
use crate::federation::{FederationError, Result};
// ---------------------------------------------------------------------------
// mapping helpers: a value sqlite handed back that the row cannot interpret is
// always the typed CorruptRow, never a bare sqlite type error or a panic
// ---------------------------------------------------------------------------

pub(super) fn corrupt(table: &'static str, id: &str, reason: String) -> FederationError {
    FederationError::CorruptRow {
        table,
        id: id.to_owned(),
        reason,
    }
}

pub(super) fn checksum_of(text: String, table: &'static str, id: &str) -> Result<Checksum> {
    Checksum::parse(&text).map_err(|error| corrupt(table, id, error.to_string()))
}

pub(super) fn opt_key(field: &'static str, value: &Option<String>) -> Result<()> {
    if let Some(value) = value {
        validate_key(field, value)?;
    }
    Ok(())
}

pub(super) fn opt_member(value: &Option<String>) -> Result<()> {
    if let Some(value) = value {
        validate_member_id(value)?;
    }
    Ok(())
}

pub(super) fn u64_of(value: i64, table: &'static str, id: &str, column: &str) -> Result<u64> {
    u64::try_from(value).map_err(|_| corrupt(table, id, format!("negative {column}: {value}")))
}

pub(super) fn opt_u64_of(
    value: Option<i64>,
    table: &'static str,
    id: &str,
    column: &str,
) -> Result<Option<u64>> {
    value
        .map(|inner| u64_of(inner, table, id, column))
        .transpose()
}

pub(super) fn u32_of(value: i64, table: &'static str, id: &str, column: &str) -> Result<u32> {
    u32::try_from(value)
        .map_err(|_| corrupt(table, id, format!("{column} does not fit u32: {value}")))
}

pub(super) fn u8_of(value: i64, table: &'static str, id: &str, column: &str) -> Result<u8> {
    u8::try_from(value)
        .map_err(|_| corrupt(table, id, format!("{column} does not fit u8: {value}")))
}

pub(super) fn bool_of(value: i64, table: &'static str, id: &str, column: &str) -> Result<bool> {
    match value {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(corrupt(
            table,
            id,
            format!("{column} is not 0 or 1: {value}"),
        )),
    }
}
