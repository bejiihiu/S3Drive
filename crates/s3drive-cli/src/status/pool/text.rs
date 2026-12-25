//! The pool block as a screen, not as a document: one line per fact, every
//! number next to where it came from, and words where a number does not exist.
//!
//! Nothing here decides anything -- [`super::block`] did that. This module only
//! keeps the three rendering rules in one place: an absent figure prints as
//! `not measured` rather than `0 B`, a provider figure prints with its age, and
//! no object key ever reaches the screen (a key is somebody's file name, and a
//! `status` screen ends up in a support ticket).

use crate::cache::human_bytes;
use crate::engine_state::human_age;

use super::facts::INTENT_GRACE_MS;
use super::{Figure, HEALTHY, MemberLine, PoolBlock, free_formula};
/// The text screen, indented like the other blocks `status` prints.
pub fn render(block: &PoolBlock) -> String {
    let mut out = format!(
        "pool:     {} ({} {}, {}, {} mode, {}, control on {})\n",
        block.name,
        block.members.len(),
        if block.members.len() == 1 {
            "member"
        } else {
            "members"
        },
        block.drive_letter,
        block.mode,
        block.consistency,
        block.control_member
    );
    if block.state == HEALTHY {
        out.push_str("          state:     healthy\n");
    } else {
        out.push_str(&format!("          state:     {}\n", block.state));
        for reason in &block.reasons {
            out.push_str(&format!("                     {reason}\n"));
        }
    }
    out.push_str(&format!("          catalog:   {}\n", catalog_text(block)));
    out.push_str(&capacity_text(block));
    out.push_str(&members_text(block));
    out.push_str(&format!("          journal:   {}\n", journal_text(block)));
    out.push_str(&format!("          copies:    {}\n", copies_text(block)));
    out
}

fn catalog_text(block: &PoolBlock) -> String {
    let catalog = &block.catalog;
    if let Some(problem) = &catalog.problem {
        return format!("{} (unreadable: {problem})", catalog.path);
    }
    if !catalog.present {
        return format!(
            "{} (not created yet: this machine has never mounted the pool)",
            catalog.path
        );
    }
    format!(
        "{} (schema {}, seq {}, {} live {})",
        catalog.path,
        catalog.schema.unwrap_or(0),
        catalog.seq.unwrap_or(0),
        catalog.live_objects.unwrap_or(0),
        if catalog.live_objects == Some(1) {
            "object"
        } else {
            "objects"
        }
    )
}

fn capacity_text(block: &PoolBlock) -> String {
    let capacity = &block.capacity;
    let mut out = String::new();
    if let Some(refusal) = &capacity.refusal {
        out.push_str(&format!(
            "          capacity:  total {} ({}), and the pool refuses a total: {refusal}\n",
            capacity.total.as_ref().map_or_else(
                || "not stated".to_owned(),
                |figure| human_bytes(figure.bytes)
            ),
            capacity.source_detail
        ));
        return out;
    }
    let mut source = capacity.source.clone();
    if let Some(age) = capacity.source_age_ms {
        source.push_str(&format!(", read {}", human_age(age / 1_000)));
    } else if capacity.source_at_ms.is_none() {
        source.push_str("; a claim in the document, so it has no age");
    }
    out.push_str(&format!(
        "          capacity:  total {} ({source})\n",
        figure_text(capacity.total.as_ref())
    ));
    out.push_str(&format!(
        "                     used {}, reserved {}, free {}\n",
        figure_text(capacity.used.as_ref()),
        figure_text(capacity.reserved.as_ref()),
        figure_text(capacity.free.as_ref())
    ));
    out.push_str(&format!(
        "                     free is {}\n",
        free_formula()
    ));
    out.push_str(&format!(
        "                     provider figures: {}\n",
        match &capacity.provider {
            Some(figure) => format!(
                "{} ({}; {})",
                human_bytes(figure.value),
                figure.source,
                age_text(figure.age_ms)
            ),
            None => "none, no member reported one".to_owned(),
        }
    ));
    out.push_str(&format!(
        "                     confidence {}{}\n",
        capacity.confidence,
        if capacity.members_without_limit.is_empty() {
            String::new()
        } else {
            format!(
                "; {} state no capacity_limit and admit nothing until one is set: {}",
                capacity.members_without_limit.len(),
                capacity.members_without_limit.join(", ")
            )
        }
    ));
    out
}

fn members_text(block: &PoolBlock) -> String {
    if block.members.is_empty() {
        return "          members:   (none)\n".to_owned();
    }
    let mut out = String::from("          members:\n");
    for member in &block.members {
        out.push_str(&format!(
            "            {:<14} {:<22} used {:>10} ({})  reserved {:>10}  free {:>10}{notes}\n",
            member.id,
            format!(
                "{}/{}",
                member.health.as_deref().unwrap_or("unknown"),
                member.lifecycle.as_deref().unwrap_or("unknown")
            ),
            figure_text(member.used.as_ref()),
            member
                .used
                .as_ref()
                .map_or_else(|| "not measured".to_owned(), |figure| figure.source.clone()),
            figure_text(member.reserved.as_ref()),
            member
                .free
                .map_or_else(|| "not measured".to_owned(), human_bytes),
            notes = member_notes(member)
        ));
    }
    out
}

fn member_notes(member: &MemberLine) -> String {
    let mut notes = Vec::new();
    match member.limit {
        Some(limit) => notes.push(format!("limit {}", human_bytes(limit))),
        None => notes.push("no limit".to_owned()),
    }
    if let Some(indexed) = member.indexed_used
        && Some(indexed) != member.used.as_ref().map(|figure| figure.bytes)
    {
        notes.push(format!("our ledger says {}", human_bytes(indexed)));
    }
    if let Some(figure) = &member.provider {
        notes.push(format!(
            "provider {} ({})",
            human_bytes(figure.value),
            age_text(figure.age_ms)
        ));
    }
    if !member.write_eligible {
        notes.push("takes no new objects".to_owned());
    }
    if !member.documented {
        notes.push("no longer in the document".to_owned());
    }
    format!("  ({})", notes.join("; "))
}

fn journal_text(block: &PoolBlock) -> String {
    let journal = &block.journal;
    if !block.catalog.measured {
        return "not measured (no catalog)".to_owned();
    }
    if journal.open == 0 {
        return format!(
            "no open {} of {} (seq {})",
            if journal.rows == 1 { "row" } else { "rows" },
            journal.rows,
            journal.seq
        );
    }
    let mut text = format!(
        "{} open {} of {} (seq {}, watermark)",
        journal.open,
        if journal.open == 1 { "row" } else { "rows" },
        journal.rows,
        journal.seq
    );
    if let Some(age) = journal.oldest_open_age_ms {
        text.push_str(&format!(", oldest {}", human_age(age.div_ceil(1_000))));
    }
    if journal.stale > 0 {
        text.push_str(&format!(
            "; {} older than the {} grace a recovery pass settles",
            journal.stale,
            human_age(INTENT_GRACE_MS / 1_000)
        ));
    }
    text
}

fn copies_text(block: &PoolBlock) -> String {
    if !block.catalog.measured {
        return "not measured (no catalog)".to_owned();
    }
    let replication = &block.replication;
    if replication.objects == 0 {
        return "every object holds the copies its write promised".to_owned();
    }
    let mut text = format!(
        "{} {} fewer copies than promised ({})",
        replication.objects,
        if replication.objects == 1 {
            "object holds"
        } else {
            "objects hold"
        },
        human_bytes(replication.bytes)
    );
    for missing in &replication.members_missing {
        text.push_str(&format!(
            "; {} lost {}",
            missing.member,
            human_bytes(missing.bytes)
        ));
    }
    text
}

fn figure_text(figure: Option<&Figure>) -> String {
    figure.map_or_else(
        || "not measured".to_owned(),
        |figure| human_bytes(figure.bytes),
    )
}

fn age_text(age: Option<u64>) -> String {
    age.map_or_else(
        || "age not recorded".to_owned(),
        |ms| format!("{} old", human_age(ms / 1_000)),
    )
}
