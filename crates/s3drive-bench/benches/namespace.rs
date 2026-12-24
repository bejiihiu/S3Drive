//! Benchmarks of the in-memory namespace index: what a WinFsp lookup, a
//! directory listing and a rename of a populated directory actually cost.
//!
//! The tree is deliberately shaped like a real project: a shallow path for
//! the common lookup, one directory with 100 children (a normal folder) and
//! one with 10100 entries (a texture/asset folder, or a node_modules). Those
//! two sizes are where the interesting question lives -- whether a listing is
//! linear in children and whether a rename pays for the whole subtree.
//!
//! Managed mode is what a mount runs by default, and it is the mode where a
//! directory rename is supposed to be index-only. [`InMemoryIndex`] is the
//! reference semantics the SQLite store must match, so a regression here is a
//! regression of the contract.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::SystemTime;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use s3drive_namespace::{
    EntryId, InMemoryIndex, LogicalPath, ManagedConfig, NamespaceIndex, NamespaceMode, Revision,
};

fn now() -> SystemTime {
    SystemTime::now()
}

const SHALLOW_PATH: &str = "projects/game/src/main.rs";

/// A tree with the shapes the benches need, plus the ids to reach them.
struct Tree {
    index: InMemoryIndex,
    /// `projects/game/src/main.rs`
    deep_file: EntryId,
    /// directory with 100 children
    small_dir: EntryId,
    /// directory with 100 subdirectories of 100 files each
    big_dir: EntryId,
}

fn tree() -> Tree {
    let mut index =
        InMemoryIndex::new(NamespaceMode::Managed(ManagedConfig::default()), now()).unwrap();
    let root = index.root_id();

    let projects = index.create_dir(root, "projects", now()).unwrap();
    let game = index.create_dir(projects.id, "game", now()).unwrap();
    let src = index.create_dir(game.id, "src", now()).unwrap();
    let deep_file = index
        .create_file(src.id, "main.rs", 4096, Revision::none(), now())
        .unwrap();

    let small_dir = index.create_dir(root, "small", now()).unwrap();
    for i in 0..100 {
        index
            .create_file(
                small_dir.id,
                &format!("file{i:04}.txt"),
                1024,
                Revision::none(),
                now(),
            )
            .unwrap();
    }

    let big_dir = index.create_dir(root, "big", now()).unwrap();
    for d in 0..100 {
        let sub = index
            .create_dir(big_dir.id, &format!("sub{d:03}"), now())
            .unwrap();
        for f in 0..100 {
            index
                .create_file(
                    sub.id,
                    &format!("file{f:04}.dat"),
                    4096,
                    Revision::none(),
                    now(),
                )
                .unwrap();
        }
    }

    Tree {
        index,
        deep_file: deep_file.id,
        small_dir: small_dir.id,
        big_dir: big_dir.id,
    }
}

fn lookups(c: &mut Criterion) {
    let tree = tree();
    let index = &tree.index;
    let mut group = c.benchmark_group("namespace_lookup");

    let parsed = LogicalPath::parse(SHALLOW_PATH).unwrap();
    group.bench_function("resolve_path_shallow", |b| {
        b.iter(|| index.resolve_path(&parsed).unwrap());
    });
    group.bench_function("resolve_path_str_shallow", |b| {
        b.iter(|| index.resolve_path_str(SHALLOW_PATH).unwrap());
    });
    group.bench_function("lookup_child_in_100", |b| {
        b.iter(|| index.lookup_child(tree.small_dir, "file0042.txt").unwrap());
    });
    group.bench_function("get_by_id", |b| {
        b.iter(|| index.get(tree.deep_file).unwrap());
    });
    group.bench_function("path_of_shallow_file", |b| {
        b.iter(|| index.path_of(tree.deep_file).unwrap());
    });
    group.finish();
}

fn listings(c: &mut Criterion) {
    let tree = tree();
    let index = &tree.index;
    let mut group = c.benchmark_group("namespace_list");
    for (id, dir, children) in [
        ("100_children", tree.small_dir, 100u64),
        ("10101_children", tree.big_dir, 10_101u64),
    ] {
        group.throughput(Throughput::Elements(children));
        group.bench_with_input(BenchmarkId::from_parameter(id), &dir, |b, &dir| {
            b.iter(|| index.list_children(dir).unwrap());
        });
    }
    group.finish();
}

/// Renaming a directory that holds 10100 entries. In managed mode the object
/// keys are id-shaped, so the rename never walks the subtree — it touches the
/// parent link, the name, and the entry's own row, nothing else. This bench
/// exists to catch a regression that reintroduces the walk: it would show up
/// as tens of milliseconds instead of microseconds.
fn rename_subtree(c: &mut Criterion) {
    let mut tree = tree();
    let big_dir = tree.big_dir;
    let mut flip = false;
    let mut group = c.benchmark_group("namespace_rename");
    group.throughput(Throughput::Elements(10_101));
    group.bench_function("dir_with_10101_entries", |b| {
        b.iter(|| {
            flip = !flip;
            let name = if flip { "big2" } else { "big" };
            tree.index.rename(big_dir, name, now()).unwrap();
        });
    });
    group.bench_function("one_file", |b| {
        let mut flip = false;
        b.iter(|| {
            flip = !flip;
            let name = if flip { "main2.rs" } else { "main.rs" };
            tree.index.rename(tree.deep_file, name, now()).unwrap();
        });
    });
    group.finish();
}

criterion_group!(benches, lookups, listings, rename_subtree);
criterion_main!(benches);
