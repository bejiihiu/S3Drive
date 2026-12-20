//! Single-flight block fetch: the first caller for a key becomes the leader
//! and talks to the fetcher; concurrent callers wait and share the outcome.
//!
//! The membership decision and the wait are deliberately separate: the
//! `inflight` guard is dropped before anybody awaits, otherwise a follower
//! would sit on the map lock for the whole network fetch and every miss on
//! every *other* key would queue behind it.

use bytes::Bytes;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::engine::CacheEngine;
use crate::error::CacheError;
use crate::fetcher::BlockFetchError;
use crate::key::BlockKey;

/// Cloneable flight payload -- `CacheError` itself is not `Clone` (it wraps
/// io errors), so the flight carries this lossy-but-typed mirror and each
/// waiter rebuilds a fresh `CacheError` from it.
#[derive(Debug, Clone)]
pub(crate) enum FlightFailure {
    Cancelled,
    Fetch(BlockFetchError),
    Io(String),
    InvalidFetchSize {
        expected: u64,
        got: usize,
    },
    BlockTooLarge {
        key: BlockKey,
        len: usize,
        limit: u64,
    },
    InvalidRequest(String),
}

impl From<&FlightFailure> for CacheError {
    fn from(f: &FlightFailure) -> Self {
        match f {
            FlightFailure::Cancelled => CacheError::Cancelled,
            FlightFailure::Fetch(e) => CacheError::Fetch(e.clone()),
            FlightFailure::Io(m) => CacheError::InvalidRequest(format!("io error: {m}")),
            FlightFailure::InvalidFetchSize { expected, got } => CacheError::InvalidFetchSize {
                expected: *expected,
                got: *got,
            },
            FlightFailure::BlockTooLarge { key, len, limit } => CacheError::BlockTooLarge {
                key: key.clone(),
                len: *len,
                limit: *limit,
            },
            FlightFailure::InvalidRequest(m) => CacheError::InvalidRequest(m.clone()),
        }
    }
}

impl From<&CacheError> for FlightFailure {
    fn from(e: &CacheError) -> Self {
        match e {
            CacheError::Cancelled => FlightFailure::Cancelled,
            CacheError::Fetch(f) => FlightFailure::Fetch(f.clone()),
            CacheError::Io(io) => FlightFailure::Io(io.to_string()),
            CacheError::InvalidFetchSize { expected, got } => FlightFailure::InvalidFetchSize {
                expected: *expected,
                got: *got,
            },
            CacheError::BlockTooLarge { key, len, limit } => FlightFailure::BlockTooLarge {
                key: key.clone(),
                len: *len,
                limit: *limit,
            },
            other => FlightFailure::InvalidRequest(other.to_string()),
        }
    }
}

pub(crate) type FlightPayload = Result<Bytes, FlightFailure>;
pub(crate) type Flights = std::collections::HashMap<BlockKey, watch::Sender<Option<FlightPayload>>>;

/// Who the caller of a single-flight fetch turned out to be.
enum FlightRole {
    /// First caller for the key: owns the map entry and talks to the
    /// fetcher, then publishes the outcome.
    Leader(watch::Sender<Option<FlightPayload>>),
    /// Somebody is already fetching this key: wait for their outcome.
    Follower(watch::Receiver<Option<FlightPayload>>),
}

/// Single-flight fetch: the first caller for a key becomes the leader
/// and talks to the fetcher; concurrent callers wait and share the
/// outcome. Store happens in the leader before publishing, so a caller
/// arriving after the flight was removed hits L1/L2 instead of
/// refetching.
pub(crate) async fn fetch_single_flight(
    engine: &CacheEngine,
    key: &BlockKey,
    token: &CancellationToken,
) -> Result<Bytes, CacheError> {
    let role = {
        let mut map = engine.inflight.lock().await;
        match map.get(key) {
            Some(existing) => FlightRole::Follower(existing.subscribe()),
            None => {
                let (tx, _rx) = watch::channel::<Option<FlightPayload>>(None);
                map.insert(key.clone(), tx.clone());
                FlightRole::Leader(tx)
            }
        }
    };
    let tx = match role {
        FlightRole::Follower(rx) => return await_flight(rx, token).await,
        FlightRole::Leader(tx) => tx,
    };
    let result = engine.fetch_and_store(key, token, true).await;
    let payload: FlightPayload = match &result {
        Ok(data) => Ok(data.clone()),
        Err(e) => Err(FlightFailure::from(e)),
    };
    let _ = tx.send(Some(payload));
    engine.inflight.lock().await.remove(key);
    result
}

async fn await_flight(
    mut rx: watch::Receiver<Option<FlightPayload>>,
    token: &CancellationToken,
) -> Result<Bytes, CacheError> {
    loop {
        if let Some(payload) = rx.borrow().clone() {
            return payload.map_err(|f| CacheError::from(&f));
        }
        tokio::select! {
            () = token.cancelled() => return Err(CacheError::Cancelled),
            changed = rx.changed() => {
                if changed.is_err() {
                    return Err(CacheError::Fetch(BlockFetchError::Permanent(
                        "fetch leader dropped without a result".into(),
                    )));
                }
            }
        }
    }
}
