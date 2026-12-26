//! What this crate refuses, by name.
//!
//! Two of these are the point of the crate rather than an accident: a figure whose
//! source does not allow the addition ([`AnalyticsError::MixedSources`]) and a pool
//! whose prices are in two currencies ([`AnalyticsError::MixedCurrencies`]). Both
//! are answers, not crashes — a report that cannot say a number is allowed to say
//! why.

use s3drive_pool::Currency;

use crate::figure::FigureSource;

/// Everything a chunk rollup, a chunk view or a prune may refuse.
#[derive(Debug, thiserror::Error)]
pub enum AnalyticsError {
    /// The database would not answer. The catalog's own connection problems land
    /// here too, which is why the variant is transparent rather than wrapped.
    #[error("catalog database: {0}")]
    Sqlite(#[from] rusqlite::Error),
    /// The catalog read a row this build cannot interpret (a bad enum spelling, a
    /// sign error, an unparseable checksum).
    #[error("catalog row: {0}")]
    Catalog(#[from] s3drive_catalog::pool::CatalogError),
    /// Two figures that answer different questions were about to be added.
    ///
    /// The refusal exists so that "our ledger says 10 GiB" and "the provider bills
    /// for 40 GiB" can never become 50 GiB somewhere downstream.
    #[error("a {left} figure cannot be added to a {right} figure: they answer different questions")]
    MixedSources {
        /// The source of the figure on the left of the addition.
        left: FigureSource,
        /// The source of the figure on the right of the addition.
        right: FigureSource,
    },
    /// Two members' prices are denominated in different currencies, so a pool total
    /// would be a made-up number.
    #[error(
        "the pool holds prices in {left} and {right}; a single cost total would be an invented number"
    )]
    MixedCurrencies {
        /// The currency of the first priced member.
        left: Currency,
        /// The currency of the second priced member.
        right: Currency,
    },
    /// A retention window that keeps nothing would delete the whole history.
    #[error("retention keeps at least one day, not zero")]
    ZeroRetentionWindow,
    /// A string that is not a `YYYY-MM-DD` day.
    #[error("{raw:?} is not a day of the form YYYY-MM-DD")]
    InvalidDay {
        /// The value that was offered.
        raw: String,
    },
    /// A date the calendar does not have.
    #[error("{year:04}-{month:02}-{day:02} does not exist on the calendar")]
    ImpossibleDay {
        /// The year that was offered.
        year: i32,
        /// The month that was offered.
        month: u8,
        /// The day of the month that was offered.
        day: u8,
    },
    /// An id the pool crate would not accept, found in a catalog column.
    #[error("{raw:?} is not a valid pool member id")]
    InvalidMemberId {
        /// The value the catalog holds.
        raw: String,
    },
    /// A numeric column holding a value this crate cannot read as a size or a
    /// count: negative, or past `u64`.
    ///
    /// Named so a `doctor` pass can point at the table instead of printing a
    /// sqlite type error.
    #[error("column {table}.{column} holds a value this build cannot read")]
    UnreadableColumn {
        /// The table the column belongs to.
        table: &'static str,
        /// The column itself.
        column: &'static str,
    },
    /// A figure too large for the column that would store it.
    ///
    /// sqlite integers are signed, so a byte count past `i64::MAX` cannot be
    /// written. The rollup refuses instead of storing a clamped sample: a wrong
    /// sample is worse than a loud failure.
    #[error("column {table}.{column} cannot hold {value}")]
    ValueTooLarge {
        /// The table that would hold the value.
        table: &'static str,
        /// The column that would hold the value.
        column: &'static str,
        /// The value itself.
        value: u64,
    },
}

/// What this crate returns.
pub type Result<T> = std::result::Result<T, AnalyticsError>;
