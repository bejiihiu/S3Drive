//! A number with its provenance, and money with a currency.
//!
//! The whole reason this module exists: a pool report is full of numbers that look
//! alike and mean different things. "10 GiB" is our catalog's logical usage; "20
//! GiB" is the sum of the copies we wrote; "40 GiB" is what AWS will bill for,
//! which includes versions, delete markers and half-finished uploads. Adding the
//! first and the third is how a product starts lying, so a [`Figure`] carries where
//! it came from and refuses to be added to a figure that answers a different
//! question.
//!
//! There is no `std::ops::Add` here on purpose. The only way to combine two
//! figures is [`Figure::checked_add`], which is where the rule lives; `a + b` on
//! two figures does not compile.

use std::fmt;

use s3drive_pool::Currency;
use serde::Serialize;

use crate::error::AnalyticsError;

/// Where a number came from, and therefore what it may be added to.
///
/// The first four are the honesty table; [`FigureSource::Local`] is the
/// one number from outside the catalog (the cache's own accounting, which is per
/// mount and never added to pool numbers).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FigureSource {
    /// A number the operator configured (a member's capacity limit).
    ///
    /// A claim about what the pool may use, not a measurement, so it is a source
    /// of its own and adds only to itself.
    Configured,
    /// Our catalog's logical record: Σ `chunk_files.size` over live files.
    Catalog,
    /// Our own accounting of the copies we wrote: piece bytes of the reachable
    /// chunks (raw copies × size, EC six shards at the even-rounded shard size).
    Indexed,
    /// A provider's own figure for a bucket, measured by the provider.
    Reported,
    /// Bytes promised to a write that has not landed: reservations and the parts
    /// of unfinished multipart uploads.
    Reserved,
    /// The local cache's ledger. Per mount, so it is a figure of its own.
    Local,
}

impl FigureSource {
    /// The label used in reports and in refusals.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Catalog => "catalog",
            Self::Configured => "configured",
            Self::Indexed => "indexed",
            Self::Reported => "reported",
            Self::Reserved => "reserved",
            Self::Local => "local-cache",
        }
    }
}

impl fmt::Display for FigureSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A number, where it came from, and when it was measured.
///
/// `at_ms` is milliseconds since the unix epoch. For a sum it is the *oldest* part,
/// because a combined figure is only as fresh as its least fresh piece.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Figure {
    /// The number itself.
    pub value: u64,
    /// Which question it answers.
    pub source: FigureSource,
    /// When it was measured, in milliseconds since the unix epoch. A figure read
    /// back from a stored sample carries the start of its day: the catalog records
    /// the day, not the second.
    pub at_ms: u64,
}

impl Figure {
    /// A figure of any source. Prefer the constructors below, which cannot be
    /// paired with the wrong source by accident.
    #[must_use]
    pub const fn new(value: u64, source: FigureSource, at_ms: u64) -> Self {
        Self {
            value,
            source,
            at_ms,
        }
    }

    /// Logical bytes: what the catalog says the files are.
    #[must_use]
    pub const fn catalog(value: u64, at_ms: u64) -> Self {
        Self::new(value, FigureSource::Catalog, at_ms)
    }

    /// A number the operator configured: a capacity limit, not a measurement.
    #[must_use]
    pub const fn configured(value: u64, at_ms: u64) -> Self {
        Self::new(value, FigureSource::Configured, at_ms)
    }

    /// Bytes the pool stores for its chunks, counted from piece rows.
    #[must_use]
    pub const fn indexed(value: u64, at_ms: u64) -> Self {
        Self::new(value, FigureSource::Indexed, at_ms)
    }

    /// A provider's own figure for its bucket.
    #[must_use]
    pub const fn reported(value: u64, at_ms: u64) -> Self {
        Self::new(value, FigureSource::Reported, at_ms)
    }

    /// Bytes promised but not landed yet.
    #[must_use]
    pub const fn reserved(value: u64, at_ms: u64) -> Self {
        Self::new(value, FigureSource::Reserved, at_ms)
    }

    /// The local cache's own accounting.
    #[must_use]
    pub const fn local(value: u64, at_ms: u64) -> Self {
        Self::new(value, FigureSource::Local, at_ms)
    }

    /// Add two figures, when the table allows it.
    ///
    /// Allowed: two figures of the same source (a pool's members' reported figures
    /// add up to the pool's reported figure, if every member reported), and
    /// `Indexed` + `Reserved` — "what we wrote" plus "what we promised" is the
    /// number a ledger shows as claimed. Everything else is
    /// [`AnalyticsError::MixedSources`].
    ///
    /// The value saturates at [`u64::MAX`]; a report that has to invent a number to
    /// avoid a wrap is worse than a report that says "more than fits".
    ///
    /// # Errors
    ///
    /// [`AnalyticsError::MixedSources`] for a pair that answers different questions.
    pub fn checked_add(self, other: Self) -> Result<Self, AnalyticsError> {
        let source = match (self.source, other.source) {
            (left, right) if left == right => left,
            (FigureSource::Indexed, FigureSource::Reserved)
            | (FigureSource::Reserved, FigureSource::Indexed) => FigureSource::Indexed,
            (left, right) => return Err(AnalyticsError::MixedSources { left, right }),
        };
        Ok(Self {
            value: self.value.saturating_add(other.value),
            source,
            at_ms: self.at_ms.min(other.at_ms),
        })
    }

    /// Add up a whole sequence, `None` when there is nothing to add.
    ///
    /// `None` rather than zero: "no member reported" and "every member reported
    /// zero" are different answers, and only the second one is a number.
    ///
    /// # Errors
    ///
    /// [`AnalyticsError::MixedSources`] as [`Figure::checked_add`].
    pub fn total(figures: impl IntoIterator<Item = Self>) -> Result<Option<Self>, AnalyticsError> {
        let mut total: Option<Self> = None;
        for figure in figures {
            total = Some(match total {
                None => figure,
                Some(sum) => sum.checked_add(figure)?,
            });
        }
        Ok(total)
    }
}

/// An amount of money in integer micro-units of one currency.
///
/// A millionth of a currency unit, so `$0.1188` is `118_800`. Integers because a
/// float in a cost comparison is a tie-break that is not reproducible, and because
/// a bill is not the place to discover that `0.1 + 0.2` is not `0.3`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Money {
    /// Micro-units of [`Money::currency`]: one millionth of one unit.
    pub micros: i64,
    /// What the micro-units are denominated in.
    pub currency: Currency,
}

impl Money {
    /// An amount in the given currency.
    #[must_use]
    pub fn new(micros: i64, currency: Currency) -> Self {
        Self { micros, currency }
    }

    /// Add two amounts, when they are in the same currency.
    ///
    /// Saturating at [`i64::MAX`]: a modelled cost that has to wrap is a modelled
    /// cost nobody should read.
    ///
    /// # Errors
    ///
    /// [`AnalyticsError::MixedCurrencies`] naming both currencies — a pool of mixed
    /// currencies sums nothing, and says so.
    pub fn checked_add(self, other: Self) -> Result<Self, AnalyticsError> {
        if self.currency != other.currency {
            return Err(AnalyticsError::MixedCurrencies {
                left: self.currency,
                right: other.currency,
            });
        }
        Ok(Self {
            micros: self.micros.saturating_add(other.micros),
            currency: self.currency,
        })
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    const NOW: u64 = 1_798_156_800_000;

    #[test]
    fn our_own_numbers_add_up() {
        let used = Figure::indexed(10, NOW);
        let reserved = Figure::reserved(5, NOW - 1_000);
        let claimed = used.checked_add(reserved).unwrap();
        assert_eq!(claimed.value, 15);
        assert_eq!(
            claimed.source,
            FigureSource::Indexed,
            "used plus reserved is a claimed figure, and it is ours"
        );
        assert_eq!(
            claimed.at_ms,
            NOW - 1_000,
            "a sum is as fresh as its oldest part"
        );
    }

    #[test]
    fn a_reported_figure_is_never_added_to_an_indexed_one() {
        let used = Figure::indexed(10, NOW);
        let billed = Figure::reported(40, NOW);
        let refused = used.checked_add(billed).unwrap_err();
        assert!(
            matches!(
                refused,
                AnalyticsError::MixedSources {
                    left: FigureSource::Indexed,
                    right: FigureSource::Reported,
                }
            ),
            "the refusal names both sides: {refused}"
        );
        assert!(refused.to_string().contains("indexed"));
        assert!(refused.to_string().contains("reported"));

        // and the other way round, because a caller may write it backwards
        assert!(billed.checked_add(used).is_err());
        assert!(
            Figure::catalog(1, NOW)
                .checked_add(Figure::reserved(1, NOW))
                .is_err(),
            "logical usage is not a byte we may promise"
        );
        assert!(
            Figure::local(1, NOW)
                .checked_add(Figure::indexed(1, NOW))
                .is_err(),
            "cached bytes are per mount and answer their own question"
        );
    }

    #[test]
    fn the_same_source_adds_across_members() {
        let a = Figure::reported(20, NOW);
        let b = Figure::reported(30, NOW - 5);
        let sum = a.checked_add(b).unwrap();
        assert_eq!(sum.value, 50);
        assert_eq!(sum.source, FigureSource::Reported);
        assert_eq!(sum.at_ms, NOW - 5);
    }

    #[test]
    fn a_total_of_nothing_is_none_not_zero() {
        assert_eq!(Figure::total([]).unwrap(), None);
        let only = Figure::catalog(3, NOW);
        assert_eq!(Figure::total([only]).unwrap(), Some(only));
        let refused = Figure::total([Figure::indexed(1, NOW), Figure::reported(1, NOW)]);
        assert!(refused.is_err());
    }

    #[test]
    fn a_sum_cannot_wrap() {
        let almost = Figure::indexed(u64::MAX, NOW);
        let one = Figure::indexed(1, NOW);
        assert_eq!(almost.checked_add(one).unwrap().value, u64::MAX);
        assert_eq!(
            Figure::indexed(u64::MAX, NOW)
                .checked_add(Figure::indexed(u64::MAX, NOW))
                .unwrap()
                .value,
            u64::MAX
        );
    }

    #[test]
    fn money_of_one_currency_adds_and_two_do_not() {
        let usd = Money::new(118_800, Currency::new("usd").unwrap());
        let also_usd = Money::new(1_200, Currency::new("USD").unwrap());
        assert_eq!(usd.clone().checked_add(also_usd).unwrap().micros, 120_000);

        let eur = Money::new(1, Currency::new("EUR").unwrap());
        let refused = usd.checked_add(eur).unwrap_err();
        assert!(
            matches!(refused, AnalyticsError::MixedCurrencies { .. }),
            "{refused}"
        );
        assert!(refused.to_string().contains("USD"));
        assert!(refused.to_string().contains("EUR"));
    }

    #[test]
    fn money_saturates_rather_than_wrapping() {
        let big = Money::new(i64::MAX, Currency::new("USD").unwrap());
        assert_eq!(big.clone().checked_add(big).unwrap().micros, i64::MAX);
    }

    #[test]
    fn a_figure_and_a_price_serialize_with_their_labels() {
        let figure = Figure::reported(40, NOW);
        let json = serde_json::to_string(&figure).unwrap();
        assert!(json.contains("\"source\":\"reported\""), "{json}");
        assert!(json.contains("\"value\":40"), "{json}");
    }
}
