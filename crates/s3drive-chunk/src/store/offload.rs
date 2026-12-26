//! Running the two catalog-exclusive jobs (`publish` and T21 `recover`) without
//! making the store's futures non-`Send`.
//!
//! Both take `&mut PoolCatalog` across awaits. The catalog is a single SQLite
//! connection behind a `std::sync::Mutex`; its guard is `!Send`, so holding it
//! across an await inside an `ObjectStore` method would make the boxed future
//! non-`Send`. The job runs on a blocking worker with a private current-thread
//! runtime: the guard never leaves that thread, the future inside is free to
//! be `!Send`, and only the `Send` output travels back. The private runtime is
//! created and dropped per job; a file commit does several network round trips,
//! so the millisecond it costs is noise, and recovery runs once per mount.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};

use s3drive_catalog::pool::PoolCatalog;

use crate::errors::ChunkError;

/// Run `job` with exclusive access to the catalog on a blocking worker.
///
/// # Errors
///
/// Whatever `job` returns, plus a runtime/worker failure (a store called
/// outside a Tokio runtime).
pub(super) async fn with_exclusive_catalog<T, F>(
    catalog: Arc<Mutex<PoolCatalog>>,
    job: F,
) -> Result<T, ChunkError>
where
    T: Send + 'static,
    F: for<'a> FnOnce(
            &'a mut PoolCatalog,
        ) -> Pin<Box<dyn Future<Output = Result<T, ChunkError>> + Send + 'a>>
        + Send
        + 'static,
{
    if tokio::runtime::Handle::try_current().is_err() {
        return Err(ChunkError::Operation(
            "the chunk store needs a Tokio runtime to reach the catalog worker".to_owned(),
        ));
    }
    let joined = tokio::task::spawn_blocking(move || -> Result<T, ChunkError> {
        let mut guard = catalog.lock().unwrap_or_else(PoisonError::into_inner);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| {
                ChunkError::Operation(format!("cannot start the catalog worker runtime: {error}"))
            })?;
        runtime.block_on(job(&mut guard))
    })
    .await;
    match joined {
        Ok(result) => result,
        Err(error) => Err(ChunkError::Operation(format!(
            "the catalog worker task failed: {error}"
        ))),
    }
}
