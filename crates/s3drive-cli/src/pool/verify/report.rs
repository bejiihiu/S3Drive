//! The report `pool verify` prints and its `--json` shape.

use serde::Serialize;

pub(super) const SCHEMA: u32 = 1;

/// One disagreement found by the verify pass.
#[derive(Debug, Clone, Serialize)]
pub(super) struct Finding {
    pub(super) kind: String,
    pub(super) file: Option<String>,
    pub(super) chunk: Option<String>,
    pub(super) member: Option<String>,
    pub(super) detail: String,
}

/// The verify report, text and `--json` alike.
#[derive(Debug, Clone, Serialize)]
pub(super) struct VerifyReport {
    pub(super) schema: u32,
    pub(super) pool: String,
    pub(super) scope: Scope,
    pub(super) clean: bool,
    pub(super) summary: Summary,
    pub(super) findings: Vec<Finding>,
}

#[derive(Debug, Clone, Serialize)]
pub(super) struct Scope {
    pub(super) deep: bool,
    pub(super) sample: Option<u32>,
    pub(super) chunk: Option<String>,
    pub(super) member: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub(super) struct Summary {
    pub(super) files: u64,
    pub(super) generations: u64,
    pub(super) manifests_verified: u64,
    pub(super) refs: u64,
    pub(super) chunks: u64,
    pub(super) pieces: u64,
    pub(super) snapshots: u64,
    pub(super) ledger_members: u64,
    pub(super) deep_chunks: u64,
    pub(super) deep_pieces: u64,
}

impl VerifyReport {
    pub(super) fn finding(
        &mut self,
        kind: &str,
        file: Option<&str>,
        chunk: Option<&str>,
        member: Option<&str>,
        detail: impl Into<String>,
    ) {
        self.findings.push(Finding {
            kind: kind.to_owned(),
            file: file.map(str::to_owned),
            chunk: chunk.map(str::to_owned),
            member: member.map(str::to_owned),
            detail: detail.into(),
        });
    }
}
