//! The operator's prices, applied to our own counters: a model, never a bill.
//!
//! `[pool.members.cost]` is a table of stated prices — storage per GiB-month,
//! per-thousand class-A and class-B requests, egress per GiB — each in a currency.
//! This crate multiplies them by what it measured: the physical bytes a member
//! holds, the puts and gets of the day, the bytes read. It never fetches a price,
//! never reads an invoice, and the number it produces is labelled a model wherever
//! it is printed.
//!
//! Two rules the module keeps, because a cost report is where invented numbers cost
//! the most:
//!
//! - **a member with no stated price has no cost** ([`CostModel::day`] answers
//!   `None`), never zero. "Free" and "unknown" are opposite answers.
//! - **a pool of mixed currencies sums nothing** ([`Money::checked_add`] refuses),
//!   so a total can never quietly convert one currency into another.

use std::collections::BTreeMap;

use s3drive_pool::{Cost, MemberId};

use crate::error::AnalyticsError;
use crate::figure::Money;
use crate::traffic::Traffic;

/// The number of days a monthly storage price is spread over.
///
/// A convention, stated: providers bill by the calendar month and by
/// byte-seconds; a daily rollup needs one number, and thirty is the one every
/// `per GiB-month` price is written against. A model built on it is off by up to
/// a day's worth of storage in a long month, which is why it is called a model.
const DAYS_PER_MONTH: u128 = 30;

/// One GiB, the unit every price table in the survey is written in.
const GIB: u128 = 1 << 30;

/// What each member costs, as the operator stated it.
///
/// Built from the configuration document (`[pool.members.cost]` per member) and
/// handed to [`crate::chunk_rollup`] and [`crate::chunk_history`]. It holds only
/// what the operator said: no price list ships with this crate, and a member
/// missing from it is a member with an unknown price.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CostModel {
    prices: BTreeMap<MemberId, Cost>,
}

impl CostModel {
    /// A model with no prices in it: every cost question answers `None`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The same model with this member's stated prices.
    ///
    /// A second call for the same member replaces the first, the way re-reading a
    /// document would.
    #[must_use]
    pub fn with_price(mut self, member: MemberId, cost: Cost) -> Self {
        self.prices.insert(member, cost);
        self
    }

    /// The price stated for this member, when there is one that says anything.
    ///
    /// `None` for a member the operator did not price, and `None` for a member
    /// whose table is all zeros — the pool crate's own rule
    /// ([`Cost::has_figures`]): a row of zeroes is a table nobody filled in, not a
    /// promise of free storage.
    #[must_use]
    pub fn price(&self, member: &str) -> Option<&Cost> {
        let id = MemberId::new(member).ok()?;
        self.prices.get(&id).filter(|cost| cost.has_figures())
    }

    /// Whether any member is priced at all.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.prices.values().all(|cost| !cost.has_figures())
    }

    /// One member's modelled cost for one day, `None` when it has no price.
    ///
    /// `stored_bytes` is what the member holds (our piece bytes, replication
    /// included): a bill counts stored bytes, not logical ones. `traffic` is that
    /// day's own counters.
    ///
    /// # Errors
    ///
    /// [`AnalyticsError::MixedCurrencies`] is not possible here — one member, one
    /// currency — so this only fails if a caller's price table could not be built,
    /// which it cannot. The `Result` is there because summing these does fail.
    pub fn day(
        &self,
        member: &str,
        stored_bytes: u64,
        traffic: &Traffic,
    ) -> Result<Option<Money>, AnalyticsError> {
        let Some(price) = self.price(member) else {
            return Ok(None);
        };
        // storage: a monthly rate spread over the days of the month
        let storage = micros(
            price.storage_per_gib_month_micros,
            stored_bytes,
            GIB * DAYS_PER_MONTH,
        );
        // class A is the write/listing class: one charge per thousand writes
        let class_a = micros(price.class_a_per_1k_micros, traffic.puts, 1_000);
        // class B is the read class
        let class_b = micros(price.class_b_per_1k_micros, traffic.gets, 1_000);
        // egress is per byte read, and zero is a real answer (R2, B2)
        let egress = micros(price.egress_per_gib_micros, traffic.bytes_read, GIB);
        let total = storage
            .saturating_add(class_a)
            .saturating_add(class_b)
            .saturating_add(egress);
        Ok(Some(Money::new(total, price.currency.clone())))
    }
}

/// `rate × units / divisor`, floored, saturating at [`i64::MAX`].
///
/// `u128` in the middle so `u64::MAX` units at `u64::MAX` per unit cannot wrap, and
/// `i64::try_from` at the end because money is `i64` micro-units. Flooring loses at
/// most one micro-unit per term, which is a millionth of a currency unit: a model
/// is allowed that, a bill is not.
fn micros(rate_per_unit: u64, units: u64, divisor: u128) -> i64 {
    let product = u128::from(rate_per_unit) * u128::from(units);
    i64::try_from(product / divisor).unwrap_or(i64::MAX)
}

/// Add up per-member costs, and refuse to call a partial sum a total.
///
/// `None` when there are no members at all, and `None` as soon as one member has no
/// price: a partial cost is not a total, for the same reason a partial sum of
/// reported usage is not one. `Err` when the priced members disagree on the
/// currency.
///
/// # Errors
///
/// [`AnalyticsError::MixedCurrencies`] naming both currencies.
pub(crate) fn total_cost<'a>(
    costs: impl IntoIterator<Item = Option<&'a Money>>,
) -> Result<Option<Money>, AnalyticsError> {
    let mut total: Option<Money> = None;
    let mut seen = false;
    for cost in costs {
        seen = true;
        let Some(cost) = cost else {
            return Ok(None);
        };
        total = Some(match total {
            None => cost.clone(),
            Some(sum) => sum.checked_add(cost.clone())?,
        });
    }
    Ok(if seen { total } else { None })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use s3drive_pool::Currency;

    fn member(raw: &str) -> MemberId {
        MemberId::new(raw).unwrap()
    }

    fn usd_prices() -> Cost {
        Cost {
            storage_per_gib_month_micros: 23_000,
            class_a_per_1k_micros: 5_000,
            class_b_per_1k_micros: 400,
            egress_per_gib_micros: 90_000,
            currency: Currency::new("USD").unwrap(),
        }
    }

    #[test]
    fn a_day_of_storage_and_traffic_costs_what_the_prices_say() {
        // 30 GiB stored at $0.023/GiB-month = exactly one day's worth at 30 days
        let model = CostModel::new().with_price(member("aws"), usd_prices());
        let traffic = Traffic {
            puts: 1_000,         // $0.005
            gets: 2_000,         // $0.0008
            deletes: 7,          // not charged by any provider in the survey
            bytes_written: 1,    // not a priced unit: writes are charged per request
            bytes_read: 1 << 30, // 1 GiB egress = $0.09
        };
        let cost = model.day("aws", 30u64 << 30, &traffic).unwrap().unwrap();
        assert_eq!(
            cost.micros,
            23_000 + 5_000 + 800 + 90_000,
            "storage 0.023 + puts 0.005 + gets 0.0008 + egress 0.09"
        );
        assert_eq!(cost.currency.as_str(), "USD");
    }

    #[test]
    fn a_member_without_a_price_costs_nothing_known() {
        let model = CostModel::new();
        assert_eq!(model.day("aws", 1 << 40, &Traffic::ZERO).unwrap(), None);
        assert!(model.is_empty());

        // a row of zeroes is a table nobody filled in, not free storage
        let zeroed = CostModel::new().with_price(member("aws"), Cost::default());
        assert_eq!(zeroed.day("aws", 1 << 40, &Traffic::ZERO).unwrap(), None);
    }

    #[test]
    fn an_id_the_pool_would_refuse_has_no_price() {
        let model = CostModel::new().with_price(member("aws"), usd_prices());
        assert!(model.price("AWS").is_none(), "ids are case-sensitive");
        assert!(model.price("not a member id").is_none());
        assert!(model.price("").is_none());
    }

    #[test]
    fn a_month_of_storage_is_spread_over_thirty_days() {
        let model = CostModel::new().with_price(member("aws"), usd_prices());
        // one GiB-month in one day is 1/30 of the monthly rate
        let cost = model.day("aws", 1 << 30, &Traffic::ZERO).unwrap().unwrap();
        assert_eq!(cost.micros, 766, "23000 / 30, floored");
    }

    #[test]
    fn the_multiplication_cannot_wrap() {
        let model = CostModel::new().with_price(
            member("aws"),
            Cost {
                storage_per_gib_month_micros: u64::MAX,
                class_a_per_1k_micros: u64::MAX,
                class_b_per_1k_micros: u64::MAX,
                egress_per_gib_micros: u64::MAX,
                currency: Currency::new("USD").unwrap(),
            },
        );
        let traffic = Traffic {
            puts: u64::MAX,
            gets: u64::MAX,
            deletes: 0,
            bytes_written: 0,
            bytes_read: u64::MAX,
        };
        let cost = model.day("aws", u64::MAX, &traffic).unwrap().unwrap();
        assert_eq!(cost.micros, i64::MAX, "saturated, not wrapped");
    }
}
