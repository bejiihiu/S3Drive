//! What a member costs, in the operator's own numbers.
//!
//! Prices are integer micro-units of a currency label: a millionth of one
//! currency unit, so `$0.023` per GiB-month is `23_000`. Integers because a
//! float in a cost comparison is a tie-break that is not reproducible, and this
//! model feeds a strategy that must decide the same way twice.
//!
//! Nothing here fetches a price. A member with no figures says so, and the
//! cost-aware strategy refuses to guess rather than treating "unknown" as
//! "free".

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::member::MemberError;

/// A currency label: three ASCII letters, upper-cased on the way in.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Currency(String);

impl Currency {
    /// Validate a currency label such as `USD`.
    pub fn new(raw: impl Into<String>) -> Result<Self, MemberError> {
        let raw = raw.into().trim().to_ascii_uppercase();
        let ok = raw.len() == 3 && raw.bytes().all(|b| b.is_ascii_uppercase());
        if !ok {
            return Err(MemberError::Currency { raw });
        }
        Ok(Self(raw))
    }

    /// The label.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Default for Currency {
    fn default() -> Self {
        Self("USD".to_owned())
    }
}

impl fmt::Display for Currency {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Serialize for Currency {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for Currency {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::new(raw).map_err(serde::de::Error::custom)
    }
}

/// What the operator says this member costs, in integer micro-units of
/// [`Currency`] (a millionth of one currency unit).
///
/// It is a model, not a bill: nothing here scrapes a price page.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cost {
    /// storage per GiB-month.
    pub storage_per_gib_month_micros: u64,
    /// each thousand class-A (write) requests.
    pub class_a_per_1k_micros: u64,
    /// each thousand class-B (read) requests.
    pub class_b_per_1k_micros: u64,
    /// egress per GiB. Zero is a real answer for R2 and B2.
    pub egress_per_gib_micros: u64,
    /// what the numbers above are denominated in.
    pub currency: Currency,
}

impl Cost {
    /// Whether the operator stated any figure at all. A cost-aware placement
    /// refuses to guess for a member that did not.
    pub fn has_figures(&self) -> bool {
        self.storage_per_gib_month_micros > 0
            || self.class_a_per_1k_micros > 0
            || self.class_b_per_1k_micros > 0
            || self.egress_per_gib_micros > 0
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn a_currency_is_three_letters_uppercased() {
        assert_eq!(Currency::new("usd").unwrap().as_str(), "USD");
        assert_eq!(Currency::new(" eur ").unwrap().as_str(), "EUR");
        assert_eq!(Currency::default().to_string(), "USD");
        assert!(Currency::new("US").is_err());
        assert!(Currency::new("US1").is_err());
        assert!(Currency::new("").is_err());
        assert_eq!(
            serde_json::from_str::<Currency>("\"gbp\"")
                .unwrap()
                .as_str(),
            "GBP"
        );
        assert!(serde_json::from_str::<Currency>("\"pounds\"").is_err());
    }

    #[test]
    fn a_member_without_figures_says_so() {
        let mut cost = Cost::default();
        assert!(
            !cost.has_figures(),
            "zero is not a price the operator stated"
        );
        cost.egress_per_gib_micros = 1;
        assert!(cost.has_figures());
    }
}
