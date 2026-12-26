//! Which filters removed a candidate.
//!
//! "Nothing fits" is not an answer anybody can act on. The mask says which hard
//! filters fired across the candidates that were considered, so the CLI can
//! print "every member is full" instead of "no candidate".

use std::fmt;

/// One hard filter a candidate can fail. Filters are never scored: a member
/// that fails one is not a worse choice, it is not a choice.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Filter {
    /// health is offline, read-only or full.
    Health,
    /// lifecycle is not `attached`.
    Lifecycle,
    /// the free budget is smaller than the object.
    Capacity,
    /// the object is bigger than the member's ceiling.
    ObjectSize,
    /// the write needs a condition the member never confirmed.
    Condition,
    /// the member's failure domain already holds a copy.
    Domain,
    /// the member's failure domain is in the request's excluded domains: a
    /// mirror replica or an EC shard must not share a domain with its siblings.
    DomainExcluded,
    /// an affinity rule names another member.
    Affinity,
    /// the member's mode takes no new objects.
    Mode,
}

impl Filter {
    /// Every filter, in a stable order.
    pub const ALL: [Filter; 9] = [
        Filter::Health,
        Filter::Lifecycle,
        Filter::Capacity,
        Filter::ObjectSize,
        Filter::Condition,
        Filter::Domain,
        Filter::DomainExcluded,
        Filter::Affinity,
        Filter::Mode,
    ];

    fn bit(self) -> u16 {
        1 << self as u16
    }

    /// The label used in a refusal message.
    pub fn as_str(self) -> &'static str {
        match self {
            Filter::Health => "health",
            Filter::Lifecycle => "lifecycle",
            Filter::Capacity => "capacity",
            Filter::ObjectSize => "object size",
            Filter::Condition => "condition",
            Filter::Domain => "failure domain",
            Filter::DomainExcluded => "domain excluded",
            Filter::Affinity => "affinity",
            Filter::Mode => "mode",
        }
    }
}

impl fmt::Display for Filter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A set of filters that fired.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FilterMask(u16);

impl FilterMask {
    /// No filter fired.
    pub const EMPTY: FilterMask = FilterMask(0);

    /// A mask with exactly one filter in it.
    pub fn of(filter: Filter) -> Self {
        Self(filter.bit())
    }

    /// Union with another filter.
    pub fn with(self, filter: Filter) -> Self {
        Self(self.0 | filter.bit())
    }

    /// Union with another mask.
    pub fn union(self, other: FilterMask) -> Self {
        Self(self.0 | other.0)
    }

    /// Whether this filter fired.
    pub fn contains(self, filter: Filter) -> bool {
        self.0 & filter.bit() != 0
    }

    /// Whether nothing fired, which means "no candidate for a reason nobody
    /// recorded" — a caller bug, not a full pool.
    pub fn is_empty(self) -> bool {
        self.0 == 0
    }

    /// The filters that fired, in a stable order.
    pub fn iter(self) -> impl Iterator<Item = Filter> {
        Filter::ALL
            .into_iter()
            .filter(move |filter| self.contains(*filter))
    }
}

impl fmt::Display for FilterMask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_empty() {
            return f.write_str("none");
        }
        let names: Vec<&str> = self.iter().map(|filter| filter.as_str()).collect();
        f.write_str(&names.join(", "))
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn a_mask_remembers_what_fired() {
        let mask = FilterMask::of(Filter::Health)
            .with(Filter::Capacity)
            .union(FilterMask::of(Filter::Domain));
        assert!(mask.contains(Filter::Health));
        assert!(mask.contains(Filter::Capacity));
        assert!(mask.contains(Filter::Domain));
        assert!(!mask.contains(Filter::Affinity));
        assert!(!mask.is_empty());
        assert_eq!(mask.to_string(), "health, capacity, failure domain");
        assert_eq!(FilterMask::EMPTY.to_string(), "none");
        assert_eq!(mask.iter().count(), 3);
    }

    #[test]
    fn an_excluded_domain_is_its_own_named_filter() {
        let mask = FilterMask::of(Filter::DomainExcluded).with(Filter::Domain);
        assert!(mask.contains(Filter::DomainExcluded));
        assert!(mask.contains(Filter::Domain));
        assert_eq!(mask.to_string(), "failure domain, domain excluded");
        assert_eq!(
            Filter::DomainExcluded.as_str(),
            "domain excluded",
            "the mask has to name it so the refusal is actionable"
        );
        assert_eq!(FilterMask::of(Filter::DomainExcluded).iter().count(), 1);
    }

    #[test]
    fn every_filter_has_its_own_bit() {
        let all = Filter::ALL
            .into_iter()
            .fold(FilterMask::EMPTY, FilterMask::with);
        assert_eq!(all.iter().count(), Filter::ALL.len());
    }
}
