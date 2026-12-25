//! A multi-member fake provider fleet.
//!
//! The federation layer stands a virtual volume over several independent
//! S3-compatible providers. Before any of it exists, the tests it will need
//! have to be able to say "this member ignores conditional writes", "that one
//! has an object ceiling", "this listing never ends", and get a deterministic
//! answer with no network and no wall clock.
//!
//! The pieces:
//!
//! * [`FakeMember`] -- one provider bucket implementing
//!   `s3drive_storage::ObjectStore` in full, including the multipart lifecycle
//!   and `list_uploads`, with its own capability matrix, limits and faults;
//! * [`Fault`] and [`LiveFaults`] -- the ways it lies, scheduled once or
//!   standing;
//! * [`Timeline`] -- the injection schedule and the per-member call log;
//! * [`Fleet`] -- an ordered set of members on one logical clock, with
//!   per-member counters and provider/account domains;
//! * [`LogicalClock`] -- the only notion of time in here.
//!
//! A fixture and the placement helper live on [`Fleet`]: [`Fleet::example_four`]
//! mirrors the plan's AWS/R2/B2/MinIO example, and
//! [`Fleet::assert_no_writes_for`] is the "no member got bytes for this key"
//! check a placement test ends with.
//!
//! ## a federation test, end to end
//!
//! ```text
//! let fleet = Fleet::example_four(7);
//! let b2 = fleet.handle("b2"); // the member that ignores conditions
//! let store: Arc<dyn ObjectStore> = b2.clone();
//! let key = ObjectKey::new(".s3drive/locks/exclusive.json")?;
//!
//! // first writer creates the lock
//! store.put(PutRequest::new(key.clone(), Bytes::from_static(b"a")), token.clone()).await?;
//! // second writer asks for create-new; b2 accepts the header and overwrites
//! store.put(PutRequest::new(key.clone(), Bytes::from_static(b"b")), token).await?;
//! assert_eq!(&b2.object(key.as_str()).unwrap()[..], b"b");
//! ```
//!
//! The snippet is illustrative; the real proof -- with assertions on the exact
//! error class each fault produces -- lives in `tests/fleet_harness.rs`.

pub mod clock;
pub mod faults;
mod group;
pub mod member;
pub mod timeline;

pub use clock::{EPOCH_MS, LogicalClock};
pub use faults::{
    CODE_NOT_IMPLEMENTED, CODE_RATE_LIMITED, CODE_TIMEOUT, CODE_TOO_LARGE, CODE_TOO_MANY_PARTS,
    CODE_UNAVAILABLE, Fault, LiveFaults,
};
pub use group::{Fleet, FleetBuilder, GIB, TIB, example_members, gib, tib};
pub use member::{FakeMember, Limits, MemberProfile};
pub use timeline::{Call, Method, Timeline, Trigger};
