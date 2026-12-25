//! What a scenario reports back: one line per step, with the state it ended in.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    /// The step did what it is named after.
    Done,
    /// The step found something broken and put it right.
    Repaired,
    /// There was nothing to do; the desired state already held.
    Skipped,
    /// The step holds, but the state it left has a catch the user has to know.
    Warn,
    /// The step could not reach the desired state.
    Failed,
}

impl State {
    const fn mark(self) -> &'static str {
        match self {
            Self::Done => "ok  ",
            Self::Repaired => "fix ",
            Self::Skipped => "skip",
            Self::Warn => "warn",
            Self::Failed => "FAIL",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Line {
    pub name: String,
    pub detail: String,
    pub state: State,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Report {
    lines: Vec<Line>,
}

impl Report {
    pub fn push(&mut self, state: State, name: impl Into<String>, detail: impl Into<String>) {
        self.lines.push(Line {
            name: name.into(),
            detail: detail.into(),
            state,
        });
    }

    pub fn lines(&self) -> &[Line] {
        &self.lines
    }

    pub fn failed(&self) -> usize {
        self.lines
            .iter()
            .filter(|line| line.state == State::Failed)
            .count()
    }

    pub fn all_ok(&self) -> bool {
        self.failed() == 0
    }

    pub fn render(&self) -> String {
        let mut out = String::new();
        for line in &self.lines {
            out.push_str(&format!(
                "{} {}: {}\n",
                line.state.mark(),
                line.name,
                line.detail
            ));
        }
        out
    }

    /// Lines of one kind, for a test or a summary that only cares about fixes.
    pub fn state_of(&self, name: &str) -> Option<State> {
        self.lines
            .iter()
            .find(|line| line.name == name)
            .map(|line| line.state)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    #[test]
    fn a_report_counts_only_failures_against_it() {
        let mut report = Report::default();
        report.push(State::Done, "binary", "copied");
        report.push(State::Skipped, "service", "already installed");
        report.push(State::Repaired, "config", "rewritten");
        assert!(report.all_ok());
        assert_eq!(report.state_of("service"), Some(State::Skipped));
        report.push(State::Failed, "credentials", "cannot be decrypted");
        assert!(!report.all_ok());
        assert_eq!(report.failed(), 1);
        let text = report.render();
        assert!(text.contains("FAIL credentials"), "{text}");
        assert!(text.contains("skip service"), "{text}");
    }
}
