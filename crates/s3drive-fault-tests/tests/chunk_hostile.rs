//! Hostile/security tests for the chunk stack (C1-C12): a real catalog,
//! control plane, fleet and `ChunkStore` over fake members that lie, refuse,
//! redirect and corrupt. Each section is a module; the fixture lives in
//! `support`.

#![allow(clippy::unwrap_used, clippy::expect_used)]

#[path = "chunk_hostile_support/mod.rs"]
mod support;

#[path = "chunk_hostile_sections/read.rs"]
mod read;

#[path = "chunk_hostile_sections/keys.rs"]
mod keys;

#[path = "chunk_hostile_sections/control.rs"]
mod control;

#[path = "chunk_hostile_sections/gc.rs"]
mod gc;

#[path = "chunk_hostile_sections/dedup_multipart.rs"]
mod dedup_multipart;

#[path = "chunk_hostile_sections/restore.rs"]
mod restore;

#[path = "chunk_hostile_sections/limits_secrets.rs"]
mod limits_secrets;
