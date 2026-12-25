//! The call log and the injection timeline: what a member was asked, in what
//! order, and what the test had scheduled to happen on the way.
//!
//! The timeline is shared through an `Arc<Mutex<..>>` on purpose: a test clones
//! the member into an `Arc<dyn ObjectStore>`, hands it to the code under test,
//! and still holds the same timeline to arm faults and read the log back. A
//! `Timeline` clone is another handle on the same schedule, never a copy.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::{Arc, Mutex};

use super::Fault;

/// The `ObjectStore` method a call was made through. Kept separate from the
/// trait so a log entry stays readable and comparable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Method {
    GetRange,
    Put,
    Head,
    ListPage,
    Delete,
    Copy,
    CreateMultipart,
    UploadPart,
    CompleteMultipart,
    AbortMultipart,
    ListParts,
    ListUploads,
}

impl Method {
    /// The method's name as it appears in the trait.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::GetRange => "get_range",
            Self::Put => "put",
            Self::Head => "head",
            Self::ListPage => "list_page",
            Self::Delete => "delete",
            Self::Copy => "copy",
            Self::CreateMultipart => "create_multipart",
            Self::UploadPart => "upload_part",
            Self::CompleteMultipart => "complete_multipart",
            Self::AbortMultipart => "abort_multipart",
            Self::ListParts => "list_parts",
            Self::ListUploads => "list_uploads",
        }
    }

    /// Whether this call can put object bytes on the member. This is the set a
    /// placement test means by "a write for key X": starting an upload creates
    /// nothing, and a delete is not a placement.
    #[must_use]
    pub fn writes_object_bytes(self) -> bool {
        matches!(
            self,
            Self::Put | Self::UploadPart | Self::CompleteMultipart | Self::Copy
        )
    }
}

/// One call a member answered, after the fact.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Call {
    /// 1-based sequence number within this member. Deterministic per member.
    pub seq: u64,
    pub method: Method,
    /// The object key the call named, when it named one.
    pub key: Option<String>,
    /// Bytes the caller offered (the body of a put or part).
    pub bytes_in: u64,
    /// Bytes the caller got back (the body of a range read).
    pub bytes_out: u64,
    /// Whether the call answered `Ok`.
    pub ok: bool,
    /// The error code recorded for a failed call, `None` on success.
    pub code: Option<String>,
    /// The logical clock instant this call started at.
    pub clock_ms: u64,
}

impl Call {
    /// A one-line rendering, for an assertion message that has to say what
    /// actually happened.
    #[must_use]
    pub fn summary(&self) -> String {
        format!(
            "#{} {} {} -> {} ({}->{}b @{}ms)",
            self.seq,
            self.method.as_str(),
            self.key.as_deref().unwrap_or("-"),
            self.code.as_deref().unwrap_or("ok"),
            self.bytes_in,
            self.bytes_out,
            self.clock_ms,
        )
    }
}

/// When a scheduled fault fires.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Trigger {
    /// On the `n`-th call this member answers, whatever the method.
    Call(u64),
    /// On the first call whose offered bytes take the member past `n` accepted
    /// bytes -- the write that crosses a quota.
    AfterBytes(u64),
}

#[derive(Debug, Clone, Copy)]
struct Scheduled {
    trigger: Trigger,
    fault: Fault,
    fired: bool,
}

#[derive(Debug, Default)]
struct Inner {
    next_seq: u64,
    calls: Vec<Call>,
    scheduled: Vec<Scheduled>,
}

/// A shared, seedable fault schedule plus the log of calls it was consulted on.
#[derive(Debug, Clone, Default)]
pub struct Timeline {
    inner: Arc<Mutex<Inner>>,
}

impl Timeline {
    /// A timeline with nothing scheduled.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Fire `fault` on the `n`-th call this member answers. `n` is 1-based.
    /// Says nothing about the method: the caller picks a call whose method it
    /// knows, e.g. `at_call(2, Fault::Vanish)` right before a second read.
    #[must_use]
    pub fn at_call(self, n: u64, fault: Fault) -> Self {
        self.arm_at_call(n, fault);
        self
    }

    /// Fire `fault` on the first call that takes the member past `n` accepted
    /// bytes. A read offers no bytes, so this fires on a write (or on the first
    /// call after a write already crossed the mark).
    #[must_use]
    pub fn after_bytes(self, n: u64, fault: Fault) -> Self {
        self.arm_after_bytes(n, fault);
        self
    }

    /// Same as [`Timeline::at_call`], armable through a shared handle.
    pub fn arm_at_call(&self, n: u64, fault: Fault) {
        assert!(n >= 1, "call numbers are 1-based");
        self.push(Trigger::Call(n), fault);
    }

    /// Same as [`Timeline::after_bytes`], armable through a shared handle.
    pub fn arm_after_bytes(&self, n: u64, fault: Fault) {
        self.push(Trigger::AfterBytes(n), fault);
    }

    fn push(&self, trigger: Trigger, fault: Fault) {
        self.inner.lock().unwrap().scheduled.push(Scheduled {
            trigger,
            fault,
            fired: false,
        });
    }

    /// Open a call: assign its sequence number and, when `claim` is set, take
    /// the first scheduled fault that matches it. `projected_bytes` is the
    /// member's accepted bytes plus this call's offer, which is what
    /// `after_bytes` compares against.
    pub(crate) fn open(&self, projected_bytes: u64, claim: bool) -> (u64, Option<Fault>) {
        let mut inner = self.inner.lock().unwrap();
        inner.next_seq += 1;
        let seq = inner.next_seq;
        if !claim {
            return (seq, None);
        }
        let found = inner.scheduled.iter().position(|entry| {
            !entry.fired
                && match entry.trigger {
                    Trigger::Call(n) => n == seq,
                    Trigger::AfterBytes(n) => projected_bytes > n,
                }
        });
        match found {
            Some(index) => {
                inner.scheduled[index].fired = true;
                (seq, Some(inner.scheduled[index].fault))
            }
            None => (seq, None),
        }
    }

    /// Record a finished call.
    pub(crate) fn record(&self, call: Call) {
        self.inner.lock().unwrap().calls.push(call);
    }

    /// Every call this member has answered, in order.
    #[must_use]
    pub fn calls(&self) -> Vec<Call> {
        self.inner.lock().unwrap().calls.clone()
    }

    /// How many calls this member has answered so far.
    #[must_use]
    pub fn call_count(&self) -> u64 {
        self.inner.lock().unwrap().next_seq
    }

    /// Scheduled faults that never fired. A test that armed something the
    /// member never reached should say so rather than pass quietly.
    #[must_use]
    pub fn pending(&self) -> Vec<Fault> {
        self.inner
            .lock()
            .unwrap()
            .scheduled
            .iter()
            .filter(|entry| !entry.fired)
            .map(|entry| entry.fault)
            .collect()
    }
}
