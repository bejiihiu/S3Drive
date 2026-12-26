//! Chunk capacity numbers: footprints, usage sums and the allocation view.
//!
//! Every number here has one source and the table pins it: a footprint is the
//! bytes one chunk writes under a protection, usage sums come from the catalog
//! rows (a live file row or a distinct reachable chunk row), and the allocation
//! numbers are the pool's own total/free passed through the protection factor.
//! Nothing invents a total a provider never stated, and a protection whose
//! domains are not declared allocates nothing.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use s3drive_capacity::{
    CapacityError, CapacityPolicy, ChunkCapacity, ChunkEncoding, ChunkUsage, ChunkUsageRow,
    MAX_CHUNK_BYTES, MemberCapacity, PoolLimits, PoolMember, PoolTotals, Protection, allocation_of,
    allocation_of_with_domains, footprint, free_alloc, pool_totals, protection_footprint,
    shard_size_for, total_alloc, usage_of,
};
use s3drive_pool::{MemberHealth, MemberId, MemberLifecycle};

const MIB: u64 = 1024 * 1024;

fn ec(rows: &[ChunkUsageRow]) -> ChunkUsage {
    usage_of(rows.iter().copied())
}

#[test]
fn protection_spells_its_name_and_its_domain_demand() {
    assert_eq!(Protection::Single.as_str(), "single");
    assert_eq!(Protection::Mirror2.as_str(), "mirror-2");
    assert_eq!(Protection::Ec42.as_str(), "ec-4-2");

    assert_eq!(Protection::Single.pieces(), 1);
    assert_eq!(Protection::Mirror2.pieces(), 2);
    assert_eq!(Protection::Ec42.pieces(), 6);

    assert_eq!(Protection::Single.required_domains(), 1);
    assert_eq!(Protection::Mirror2.required_domains(), 2);
    assert_eq!(Protection::Ec42.required_domains(), 6);

    assert_eq!(ChunkEncoding::Raw.as_str(), "raw");
    assert_eq!(ChunkEncoding::Ec42.as_str(), "ec-4-2");
}

#[test]
fn shard_size_is_a_quarter_rounded_up_to_an_even_number() {
    let table: &[(u64, u32)] = &[
        (0, 0),
        (1, 2),
        (2, 2),
        (3, 2),
        (4, 2),
        (5, 2),
        (8, 2),
        (9, 4),
        (15, 4),
        (16, 4),
        (17, 6),
        (4 * MIB, MIB as u32),
        (4 * MIB + 1, MIB as u32 + 2),
        (16 * MIB, 4 * MIB as u32),
        (MAX_CHUNK_BYTES, 16 * MIB as u32),
    ];
    for (len, expected) in table {
        assert_eq!(shard_size_for(*len), *expected, "content of {len} bytes");
    }
}

#[test]
fn single_stores_the_content_once() {
    let f = footprint(16 * MIB, Protection::Single).unwrap();
    assert_eq!(f.logical, 16 * MIB);
    assert_eq!(f.stored, 16 * MIB);
    assert_eq!(f.data_stored, 16 * MIB);
    assert_eq!(f.parity_stored, 0);
    assert_eq!(f.overhead, 0);
    assert_eq!(f.shard_size, None);
    assert_eq!(f.piece_sizes(), &[16 * MIB]);
    assert_eq!(f.piece_count(), 1);
    assert_eq!(f.piece_size(0), Some(16 * MIB));
    assert_eq!(f.piece_size(1), None);
}

#[test]
fn mirror_2_stores_two_copies_of_the_whole_content() {
    let f = footprint(16 * MIB, Protection::Mirror2).unwrap();
    assert_eq!(f.logical, 16 * MIB);
    assert_eq!(f.stored, 32 * MIB, "mirror-2 is exactly 2x");
    assert_eq!(f.data_stored, 32 * MIB);
    assert_eq!(f.parity_stored, 0);
    assert_eq!(f.overhead, 16 * MIB);
    assert_eq!(f.shard_size, None);
    assert_eq!(f.piece_sizes(), &[16 * MIB, 16 * MIB]);
    assert_eq!(f.piece_count(), 2);
}

#[test]
fn ec_4_2_stores_six_shards_at_one_and_a_half_for_aligned_content() {
    let f = footprint(16 * MIB, Protection::Ec42).unwrap();
    assert_eq!(f.logical, 16 * MIB);
    assert_eq!(f.shard_size, Some(4 * MIB as u32));
    assert_eq!(f.stored, 24 * MIB, "6 shards of 4 MiB");
    assert_eq!(f.data_stored, 16 * MIB, "4 data shards");
    assert_eq!(f.parity_stored, 8 * MIB, "2 parity shards");
    assert_eq!(f.overhead, 8 * MIB);
    assert_eq!(f.stored * 2, f.logical * 3, "overhead is 1.5x");
    assert_eq!(f.piece_sizes(), &[4 * MIB; 6]);
    assert_eq!(f.piece_count(), 6);
    for index in 0..6 {
        assert_eq!(f.piece_size(index), Some(4 * MIB));
    }
    assert_eq!(f.piece_size(6), None);
}

#[test]
fn ec_pads_a_short_last_chunk_up_to_the_even_shard_size() {
    // 1 byte -> ceil(1/4) = 1 -> rounded even = 2; six shards of 2 = 12 bytes
    let one = footprint(1, Protection::Ec42).unwrap();
    assert_eq!(one.shard_size, Some(2));
    assert_eq!(one.stored, 12);
    assert_eq!(one.data_stored, 8);
    assert_eq!(one.parity_stored, 4);
    assert_eq!(one.overhead, 11);
    assert_eq!(one.piece_sizes(), &[2; 6]);

    // 4 MiB + 1 -> ceil = 1 MiB + 1 -> rounded even = 1 MiB + 2
    let odd = footprint(4 * MIB + 1, Protection::Ec42).unwrap();
    let shard = MIB + 2;
    assert_eq!(odd.shard_size, Some(shard as u32));
    assert_eq!(odd.stored, 6 * shard);
    assert_eq!(odd.overhead, 6 * shard - (4 * MIB + 1));
    assert_eq!(odd.piece_sizes(), &[shard; 6]);
}

#[test]
fn zero_byte_content_is_a_zero_footprint_for_every_protection() {
    for protection in [Protection::Single, Protection::Mirror2, Protection::Ec42] {
        let f = footprint(0, protection).unwrap();
        assert_eq!(f.logical, 0);
        assert_eq!(f.stored, 0);
        assert_eq!(f.overhead, 0);
        assert_eq!(f.piece_count(), protection.pieces());
        assert!(f.piece_sizes().iter().all(|size| *size == 0));
    }
}

#[test]
fn the_chunk_ceiling_is_64_mib_and_a_bigger_chunk_is_refused_with_numbers() {
    for protection in [Protection::Single, Protection::Mirror2, Protection::Ec42] {
        assert!(footprint(MAX_CHUNK_BYTES, protection).is_ok());
        assert_eq!(
            footprint(MAX_CHUNK_BYTES + 1, protection),
            Err(CapacityError::ChunkTooLarge {
                bytes: MAX_CHUNK_BYTES + 1,
                limit: MAX_CHUNK_BYTES
            })
        );
        assert_eq!(
            footprint(u64::MAX, protection),
            Err(CapacityError::ChunkTooLarge {
                bytes: u64::MAX,
                limit: MAX_CHUNK_BYTES
            })
        );
        assert!(protection_footprint(MAX_CHUNK_BYTES + 1, protection).is_err());
    }
}

#[test]
fn protection_footprint_is_the_stored_bytes_of_the_footprint() {
    for protection in [Protection::Single, Protection::Mirror2, Protection::Ec42] {
        for len in [0u64, 1, 7, 1_000_003, 16 * MIB, MAX_CHUNK_BYTES] {
            let f = footprint(len, protection).unwrap();
            assert_eq!(protection_footprint(len, protection).unwrap(), f.stored);
            assert_eq!(f.data_stored + f.parity_stored, f.stored);
            assert_eq!(f.overhead, f.stored - f.logical);
            assert_eq!(f.piece_sizes().iter().sum::<u64>(), f.stored);
        }
    }
}

#[test]
fn usage_sums_logical_from_files_and_unique_and_storage_from_distinct_chunks() {
    let rows = [
        ChunkUsageRow::file(1_000),
        ChunkUsageRow::file(2_000),
        // raw single: 1x size
        ChunkUsageRow::chunk(1_000, ChunkEncoding::Raw, 1),
        // raw mirror-2: 2x size
        ChunkUsageRow::chunk(500, ChunkEncoding::Raw, 2),
        // ec-4-2: 100 -> ceil(25) even 26 -> data 104, parity 52
        ChunkUsageRow::chunk(100, ChunkEncoding::Ec42, 1),
    ];
    assert_eq!(
        ec(&rows),
        ChunkUsage {
            logical: 3_000,
            unique: 1_600,
            data_stored: 1_000 + 1_000 + 104,
            parity_stored: 52,
            physical: 2_156,
        }
    );
}

#[test]
fn usage_of_nothing_is_zero() {
    assert_eq!(ec(&[]), ChunkUsage::default());
}

#[test]
fn usage_saturates_instead_of_panicking_on_extreme_rows() {
    let rows = [
        ChunkUsageRow::file(u64::MAX),
        ChunkUsageRow::file(u64::MAX),
        ChunkUsageRow::chunk(u64::MAX, ChunkEncoding::Raw, 2),
        ChunkUsageRow::chunk(u64::MAX, ChunkEncoding::Ec42, 1),
        ChunkUsageRow::chunk(u64::MAX, ChunkEncoding::Raw, 0),
    ];
    let usage = ec(&rows);
    assert_eq!(usage.logical, u64::MAX);
    assert_eq!(usage.unique, u64::MAX);
    assert_eq!(usage.physical, u64::MAX);
    assert_eq!(
        usage.physical,
        usage.data_stored.saturating_add(usage.parity_stored)
    );
}

#[test]
fn allocation_turns_free_bytes_into_usable_bytes_per_protection() {
    let table: &[(u64, u64, u64, u64)] = &[
        // (free, single, mirror-2, ec-4-2)
        (0, 0, 0, 0),
        (1, 1, 0, 0),
        (2, 2, 1, 1),
        (3, 3, 1, 2),
        (5, 5, 2, 3),
        (6, 6, 3, 4),
        (100, 100, 50, 66),
        (16 * MIB, 16 * MIB, 8 * MIB, 16 * MIB * 4 / 6),
    ];
    for (free, single, mirror, ec42) in table {
        assert_eq!(allocation_of(*free, Protection::Single), *single);
        assert_eq!(allocation_of(*free, Protection::Mirror2), *mirror);
        assert_eq!(allocation_of(*free, Protection::Ec42), *ec42);
    }
}

#[test]
fn allocation_of_never_overflows_at_u64_max() {
    assert_eq!(allocation_of(u64::MAX, Protection::Single), u64::MAX);
    assert_eq!(allocation_of(u64::MAX, Protection::Mirror2), u64::MAX / 2);
    assert_eq!(
        allocation_of(u64::MAX, Protection::Ec42),
        12_297_829_382_473_034_410,
        "exact floor(4 * u64::MAX / 6), not a saturated multiply"
    );
}

#[test]
fn a_protection_short_of_domains_allocates_nothing() {
    assert_eq!(
        allocation_of_with_domains(1_000, Protection::Single, 1),
        1_000
    );
    assert_eq!(allocation_of_with_domains(1_000, Protection::Single, 0), 0);

    assert_eq!(
        allocation_of_with_domains(1_000, Protection::Mirror2, 2),
        500
    );
    assert_eq!(allocation_of_with_domains(1_000, Protection::Mirror2, 1), 0);

    assert_eq!(allocation_of_with_domains(1_000, Protection::Ec42, 6), 666);
    assert_eq!(allocation_of_with_domains(1_000, Protection::Ec42, 5), 0);
}

#[test]
fn total_and_free_allocation_do_not_invent_a_total() {
    assert_eq!(total_alloc(None, Protection::Single), 0);
    assert_eq!(total_alloc(None, Protection::Ec42), 0);
    assert_eq!(total_alloc(Some(600), Protection::Ec42), 400);
    assert_eq!(free_alloc(600, Protection::Mirror2), 300);
    assert_eq!(free_alloc(600, Protection::Single), 600);
}

#[test]
fn the_chunk_capacity_view_keeps_each_number_with_its_source() {
    let id = MemberId::new("a").unwrap();
    let mut capacity = MemberCapacity::new(id);
    capacity.limit = Some(10_000);
    capacity.indexed_used = 1_000;
    let members = [PoolMember::new(
        capacity,
        MemberHealth::Healthy,
        MemberLifecycle::Attached,
    )];
    let totals = pool_totals(&PoolLimits::new(CapacityPolicy::quota()), &members, 1).unwrap();
    let usage = ec(&[
        ChunkUsageRow::file(4_000),
        ChunkUsageRow::chunk(4_000, ChunkEncoding::Ec42, 1),
    ]);

    let with_domains = ChunkCapacity::of(&totals, usage, Protection::Ec42, 6);
    assert_eq!(with_domains.pool_total, Some(10_000));
    assert_eq!(with_domains.pool_free, 9_000);
    assert_eq!(with_domains.total_alloc, 6_666);
    assert_eq!(with_domains.free_alloc, 6_000);
    assert_eq!(with_domains.usage.logical, 4_000);
    assert_eq!(with_domains.usage.unique, 4_000);
    assert_eq!(with_domains.usage.physical, 6_000);

    let short = ChunkCapacity::of(&totals, usage, Protection::Ec42, 5);
    assert_eq!(
        short.pool_total,
        Some(10_000),
        "the total is still reported"
    );
    assert_eq!(short.total_alloc, 0, "but no allocation is promised");
    assert_eq!(short.free_alloc, 0);

    // provider mode with no stated total: total stays None, allocation is zero
    let provider = PoolTotals {
        total: None,
        used: 0,
        reserved: 0,
        pending_uploads: 0,
        free: 0,
        reachable_bytes: 0,
        reported_usage: None,
        members_without_limit: Vec::new(),
        confidence: s3drive_capacity::Confidence::Unknown,
    };
    let none = ChunkCapacity::of(&provider, usage, Protection::Single, 1);
    assert_eq!(none.pool_total, None);
    assert_eq!(none.pool_free, 0);
    assert_eq!(none.total_alloc, 0);
    assert_eq!(none.free_alloc, 0);
}
