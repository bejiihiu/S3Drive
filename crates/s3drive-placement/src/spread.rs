//! Spreading without remembering anything: a hash of the key and the epoch.
//!
//! `balanced` and `round-robin` are the two strategies whose promise is "share
//! the work", and sharing normally means keeping a counter. A counter is wrong
//! here for two reasons: a retried decision would land on a different member
//! than the first attempt (so "the write failed, try again" would move a file
//! that is already half-way), and two hosts would disagree (so a CLI command and
//! a mounted volume would pick differently). The decision has to be a function of
//! its inputs, so the spread is a hash:
//!
//! ```text
//! hash(key, epoch) -> a slot in the cumulative weights, in member-id order
//! ```
//!
//! `blake3` and not `rand`: `StdRng`'s algorithm is allowed to change between
//! versions of the crate, which would make "same input, same member" a property
//! of today's dependency tree. `blake3` is a fixed function, so the same bytes
//! hash the same on every host and every version.
//!
//! The epoch is part of the input so that a re-encoded pool (`epoch` bumped by a
//! membership change) may legitimately spread differently — the decision records
//! which epoch it was taken under, and a stale decision is refused by
//! `Pool::accepts_decision` rather than silently reused.

use s3drive_pool::{MemberId, SpreadAxis};

use crate::score::CandidateFacts;

/// The most `balanced` may add to a score to break a tie.
///
/// It has to stay smaller than the smallest coefficient in [`crate::score`]
/// (150), so one single unit of any norm — one millionth of its range — always
/// outweighs the jitter. 128 leaves 128 distinct tie-breaks, which is plenty to
/// spread a homogeneous pool.
pub(crate) const JITTER_SPAN: u64 = 128;

/// A stable 64-bit value for `(key, epoch, member)`.
///
/// Without `member` it is the spread of the key itself, which is what
/// `round-robin` walks; with it, it is that member's tie-break jitter, so two
/// members with identical numbers still take turns. The `0x1f` separator keeps
/// `("a", "bc")` and `("ab", "c")` apart, exactly like a key prefix must not
/// swallow a longer segment.
pub fn spread_hash(key: &str, epoch: u64, member: Option<&str>) -> u64 {
    let mut hasher = blake3::Hasher::new();
    hasher.update(key.as_bytes());
    hasher.update(&[0x1f]);
    hasher.update(&epoch.to_le_bytes());
    if let Some(member) = member {
        hasher.update(&[0x1f]);
        hasher.update(member.as_bytes());
    }
    let digest = hasher.finalize();
    digest
        .as_bytes()
        .first_chunk::<8>()
        .map(|head| u64::from_le_bytes(*head))
        .unwrap_or_default()
}

/// This member's tie-break jitter, `0..JITTER_SPAN`.
pub(crate) fn jitter(key: &str, epoch: u64, member: &MemberId) -> u64 {
    spread_hash(key, epoch, Some(member.as_str())) % JITTER_SPAN
}

/// What one member is worth in the `round-robin` walk.
///
/// `capacity` counts bytes and `count` counts objects (the policy's `spread`
/// axis). Bytes are the default because a pool of a hundred thousand 1 KiB files
/// and one 40 GiB file is not balanced by object count. Free space is floored at
/// one byte so a member with no headroom left still gets its turn in the walk
/// instead of making the slot arithmetic skip it silently — it would have been
/// removed by the capacity filter anyway.
fn weight<C: CandidateFacts>(candidate: &C, spread: SpreadAxis) -> u128 {
    match spread {
        SpreadAxis::Capacity => u128::from(candidate.free().max(1)),
        SpreadAxis::Count => 1,
    }
}

/// Which member owns the slot the hash lands in.
///
/// The caller passes the survivors **in member-id order**, which is what makes
/// the walk independent of the order the candidate list arrived in: the same set
/// of members always produces the same bands.
pub(crate) fn pick<'a, C: CandidateFacts>(
    order: &[&'a C],
    spread: SpreadAxis,
    hash: u64,
) -> Option<&'a C> {
    let total: u128 = order
        .iter()
        .copied()
        .map(|candidate| weight(candidate, spread))
        .sum();
    if total == 0 {
        return None;
    }
    let mut slot = u128::from(hash) % total;
    for candidate in order.iter().copied() {
        let band = weight(candidate, spread);
        if slot < band {
            return Some(candidate);
        }
        slot -= band;
    }
    None
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::tests_support::candidate;

    #[test]
    fn the_same_bytes_hash_the_same_way() {
        assert_eq!(
            spread_hash("objects/a", 7, None),
            spread_hash("objects/a", 7, None)
        );
        assert_ne!(
            spread_hash("objects/a", 7, None),
            spread_hash("objects/a", 8, None)
        );
        assert_ne!(
            spread_hash("objects/a", 7, None),
            spread_hash("objects/b", 7, None)
        );
        assert_ne!(
            spread_hash("objects/a", 7, Some("aaa")),
            spread_hash("objects/a", 7, Some("bbb"))
        );
    }

    #[test]
    fn a_separator_keeps_the_pieces_apart() {
        assert_ne!(
            spread_hash("a", 0, Some("bc")),
            spread_hash("ab", 0, Some("c"))
        );
    }

    #[test]
    fn the_jitter_stays_under_the_smallest_score_step() {
        for index in 0..500 {
            let key = format!("objects/{index}");
            for member in ["aaa", "bbb", "ccc"] {
                let member = MemberId::new(member).unwrap();
                assert!(jitter(&key, 0, &member) < JITTER_SPAN);
            }
        }
    }

    #[test]
    fn the_walk_lands_inside_the_cumulative_weights() {
        let a = candidate("aaa", 10);
        let b = candidate("bbb", 30);
        let order = [&a, &b];
        // capacity: 10 + 30 = 40 slots, a owns 0..10, b owns 10..40
        for hash in 0..40u64 {
            let picked = pick(&order, SpreadAxis::Capacity, hash).unwrap();
            let expected = if hash < 10 { "aaa" } else { "bbb" };
            assert_eq!(picked.id.as_str(), expected, "hash {hash}");
        }
        // count: half each, whatever the free space says
        let picked: Vec<&str> = (0..40u64)
            .map(|hash| pick(&order, SpreadAxis::Count, hash).unwrap().id.as_str())
            .collect();
        assert_eq!(picked.iter().filter(|id| **id == "aaa").count(), 20);
        assert_eq!(picked.iter().filter(|id| **id == "bbb").count(), 20);
    }
}
