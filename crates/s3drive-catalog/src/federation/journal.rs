//! The intent journal: the row written *before* bytes go to a member.
//!
//! Written before the PUT and finished after it, so a crash in the window leaves a
//! question recovery can settle by asking the member ("is this physical key
//! there?") instead of a lost file or a lost location. This file owns
//! `NewIntent`, `begin_intent`, `finish_intent`, `open_intents` and the legal
//! state transitions — a wrong transition is a typed refusal, `committed` and
//! `abandoned` are terminal, and the recovery scan reads only what is not.
//!
//! `dst_physical` is required at intent time for `place`, `move` and `replicate`:
//! recovery must never recompute a physical key from an object key that may have
//! been overwritten since. A `move` writes the destination checksum into `detail`
//! as it computes it, and a resume that finds a partial `detail` discards the
//! destination rather than adopting bytes it cannot vouch for.
//!
//! The rows are in [`crate::federation::model`] (`JournalRow`, `JournalOp`,
//! `JournalState`). Empty on purpose: the schema and the row types are settled,
//! the intent paths are not written yet.
