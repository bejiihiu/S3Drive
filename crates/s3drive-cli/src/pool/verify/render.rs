//! The text report of `pool verify`.

use super::report::VerifyReport;

pub(super) fn render(report: &VerifyReport) -> String {
    let mut out = format!(
        "pool:      {}\nscope:     {}",
        report.pool,
        if report.scope.deep { "deep" } else { "local" }
    );
    if let Some(chunk) = &report.scope.chunk {
        out.push_str(&format!(", chunk {chunk}"));
    }
    if let Some(sample) = report.scope.sample {
        out.push_str(&format!(", sample {sample}"));
    }
    if let Some(member) = &report.scope.member {
        out.push_str(&format!(", member {member}"));
    }
    out.push('\n');
    out.push_str(&format!(
        "checked:   {} files, {} generations ({} manifests verified), {} refs, {} chunks, {} \
         pieces, {} snapshots, {} ledger member(s)\n",
        report.summary.files,
        report.summary.generations,
        report.summary.manifests_verified,
        report.summary.refs,
        report.summary.chunks,
        report.summary.pieces,
        report.summary.snapshots,
        report.summary.ledger_members
    ));
    if report.scope.deep {
        out.push_str(&format!(
            "deep:      {} chunk(s), {} piece(s) read and verified\n",
            report.summary.deep_chunks, report.summary.deep_pieces
        ));
    }
    if report.clean {
        out.push_str("result:    clean; no findings\n");
    } else {
        out.push_str(&format!(
            "result:    {} finding(s)\n",
            report.findings.len()
        ));
        for finding in &report.findings {
            out.push_str(&format!("  [{}] ", finding.kind));
            if let Some(file) = &finding.file {
                out.push_str(&format!("file {file} "));
            }
            if let Some(chunk) = &finding.chunk {
                out.push_str(&format!("chunk {chunk} "));
            }
            if let Some(member) = &finding.member {
                out.push_str(&format!("member {member} "));
            }
            out.push_str(&format!("- {}\n", finding.detail));
        }
    }
    out
}
