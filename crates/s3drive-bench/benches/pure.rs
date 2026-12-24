//! Micro-benchmarks of the pure paths: no io, no network, no locks.
//!
//! These are the functions called once (or several times) per filesystem
//! operation, so their cost is paid on every single WinFsp callback: key and
//! path validation, case folding, the small conversions, the config parser
//! and the retry delay arithmetic. Anything here measured in microseconds is
//! a problem, because a metadata call stacks a dozen of them.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::hint::black_box;
use std::time::Duration;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use s3drive_core::{ByteRange, Etag, ObjectKey, Revision};
use s3drive_namespace::{CasePolicy, LogicalPath, validate_segment};
use s3drive_utils::RetryPolicy;

const SHALLOW_KEY: &str = "projects/game/src/main.rs";
const DEEP_KEY: &str = "projects/game/assets/textures/blocks/stone/variant/normal_01.png";
const WINDOWS_NAME: &str = "My Important File.TXT";

fn object_keys(c: &mut Criterion) {
    let mut group = c.benchmark_group("object_key");
    for (id, raw) in [
        ("shallow_4_segments", SHALLOW_KEY.to_owned()),
        ("deep_8_segments", DEEP_KEY.to_owned()),
    ] {
        group.bench_with_input(BenchmarkId::from_parameter(id), &raw, |b, raw| {
            b.iter(|| ObjectKey::new(black_box(raw.clone())).unwrap());
        });
    }
    group.bench_function("derived_parts", |b| {
        let key = ObjectKey::new(DEEP_KEY).unwrap();
        b.iter(|| {
            let parent = key.parent();
            let name = key.file_name();
            (parent, name)
        });
    });
    group.finish();
}

fn segment_validation(c: &mut Criterion) {
    let mut group = c.benchmark_group("validate_segment");
    for (id, name) in [
        ("plain", "main.rs".to_owned()),
        ("spaces_and_dots", WINDOWS_NAME.to_owned()),
    ] {
        group.bench_with_input(BenchmarkId::from_parameter(id), &name, |b, name| {
            b.iter(|| validate_segment(black_box(name.as_str())).unwrap());
        });
    }
    group.finish();
}

fn logical_paths(c: &mut Criterion) {
    let mut group = c.benchmark_group("logical_path");
    for (id, raw) in [
        ("parse_4_segments", SHALLOW_KEY.to_owned()),
        ("parse_8_segments", DEEP_KEY.to_owned()),
    ] {
        group.bench_with_input(BenchmarkId::from_parameter(id), &raw, |b, raw| {
            b.iter(|| LogicalPath::parse(black_box(raw.as_str())).unwrap());
        });
    }
    let deep = LogicalPath::parse(DEEP_KEY).unwrap();
    group.bench_function("to_posix_8_segments", |b| {
        b.iter(|| black_box(&deep).to_posix());
    });
    group.bench_function("parent_and_join", |b| {
        let parent = LogicalPath::parse("projects/game/assets").unwrap();
        b.iter(|| parent.join(black_box("normal_01.png")).unwrap());
    });
    group.finish();
}

fn case_fold(c: &mut Criterion) {
    let mut group = c.benchmark_group("case_fold");
    let insensitive = CasePolicy::Insensitive;
    group.bench_function("comparison_key_insensitive", |b| {
        b.iter(|| insensitive.comparison_key(black_box(WINDOWS_NAME)));
    });
    group.bench_function("names_equal_insensitive", |b| {
        b.iter(|| insensitive.names_equal(black_box("File.TXT"), black_box("file.txt")));
    });
    group.bench_function("comparison_key_sensitive", |b| {
        b.iter(|| CasePolicy::Sensitive.comparison_key(black_box(WINDOWS_NAME)));
    });
    group.finish();
}

fn conversions(c: &mut Criterion) {
    let mut group = c.benchmark_group("conversions");
    group.bench_function("revision_from_etag", |b| {
        let etag = Etag::new("\"d41d8cd98f00b204e9800998ecf8427e\"").unwrap();
        b.iter(|| Revision::from_etag(black_box(etag.clone())));
    });
    group.bench_function("revision_with_version", |b| {
        let etag = Etag::new("\"d41d8cd98f00b204e9800998ecf8427e\"").unwrap();
        b.iter(|| {
            Revision::new(
                black_box(Some(etag.clone())),
                black_box(Some(
                    "3HL4kqtJlcpXroDTDmJ+rmSpXd3dIbrHY+MTRCxf3vjVBH40Nr8X8gdRQBpUMLUo".to_owned(),
                )),
            )
            .unwrap()
        });
    });
    group.bench_function("revision_matches_etag", |b| {
        let etag = Etag::new("\"v1\"").unwrap();
        let revision = Revision::from_etag(etag.clone());
        b.iter(|| black_box(&revision).matches_etag(black_box(&etag)));
    });
    group.bench_function("byte_range_from_start_len", |b| {
        b.iter(|| ByteRange::from_start_len(black_box(4 << 20), black_box(1 << 20)).unwrap());
    });
    group.bench_function("byte_range_to_header", |b| {
        let range = ByteRange::from_start_len(4 << 20, 1 << 20).unwrap();
        b.iter(|| black_box(range).to_header_value());
    });
    group.bench_function("byte_range_contains", |b| {
        let range = ByteRange::from_start_len(4 << 20, 1 << 20).unwrap();
        b.iter(|| black_box(range).contains(black_box(4 << 20)));
    });
    group.finish();
}

fn sizes(c: &mut Criterion) {
    let mut group = c.benchmark_group("parse_byte_size");
    for raw in [
        "512".to_owned(),
        "32MiB".to_owned(),
        "100GB".to_owned(),
        "1.5GiB".to_owned(),
    ] {
        group.bench_with_input(BenchmarkId::from_parameter(&raw), &raw, |b, raw| {
            b.iter(|| s3drive_utils::parse_byte_size(black_box(raw.as_str())).unwrap());
        });
    }
    group.finish();
}

fn retry_delays(c: &mut Criterion) {
    let policy = RetryPolicy::default();
    let mut group = c.benchmark_group("retry_backoff");
    group.bench_function("capped_exponential", |b| {
        let mut attempt = 1u32;
        b.iter(|| {
            attempt = attempt % 8 + 1;
            policy.backoff_for_attempt(black_box(attempt))
        });
    });
    group.bench_function("equal_jitter", |b| {
        let mut attempt = 1u32;
        b.iter(|| {
            attempt = attempt % 8 + 1;
            policy.backoff_with_jitter(black_box(attempt), black_box(0.37))
        });
    });
    // the policy whose cap sits below the growth curve: the walk hits the
    // ceiling on the second attempt and must stop there.
    let tight = RetryPolicy::new(5, Duration::from_millis(250), Duration::from_secs(1), 2).unwrap();
    group.throughput(Throughput::Elements(5));
    group.bench_function("five_attempts_budget", |b| {
        b.iter(|| {
            let mut total = Duration::ZERO;
            for attempt in 1..=5 {
                total += tight.backoff_for_attempt(black_box(attempt));
            }
            total
        });
    });
    group.finish();
}

criterion_group!(
    benches,
    object_keys,
    segment_validation,
    logical_paths,
    case_fold,
    conversions,
    sizes,
    retry_delays
);
criterion_main!(benches);
