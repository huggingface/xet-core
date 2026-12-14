use std::future::Future;
use std::pin::Pin;

use bytes::Bytes;
use xet_client::cas_types::FileRange;
use xet_runtime::utils::adjustable_semaphore::AdjustableSemaphorePermit;

use super::super::Result;

/// A future that produces data bytes and the original lengths of their constituent chunks.
///
/// A term that starts inside a chunk does not report that chunk; the term covering the bytes
/// before it reports it in full. Concatenating the lengths across a file's terms therefore yields
/// each chunk exactly once, which is what makes them usable as the file's chunk boundaries. A term
/// that ends inside a chunk still reports it in full, so the lengths can cover more bytes than the
/// returned data when the requested range ends mid-chunk.
#[cfg(not(target_family = "wasm"))]
pub type DataFuture = Pin<Box<dyn Future<Output = Result<(Bytes, Vec<u32>)>> + Send + 'static>>;
#[cfg(target_family = "wasm")]
pub type DataFuture = Pin<Box<dyn Future<Output = Result<(Bytes, Vec<u32>)>> + 'static>>;

#[cfg_attr(not(target_family = "wasm"), async_trait::async_trait)]
#[cfg_attr(target_family = "wasm", async_trait::async_trait(?Send))]
pub trait DataWriter: Send + 'static {
    /// Sets the data source for the next sequential term.
    ///
    /// The byte range must be sequential - its start must match the end of the
    /// previous range (or 0 for the first call). The data future will be spawned
    /// as a task and its result will be written when ready.
    ///
    /// SequentialWriter will ensure that the actual writes happen in order.
    ///
    /// An optional semaphore permit can be passed for rate limiting. The permit
    /// will be released by the background writer after the data has been written.
    async fn set_next_term_data_source(
        &mut self,
        byte_range: FileRange,
        permit: Option<AdjustableSemaphorePermit>,
        data_future: DataFuture,
    ) -> Result<()>;

    /// Consumes the writer, waits until all data has been written, and returns the
    /// number of bytes written. Dropping the writer without calling `finish` cancels
    /// the reconstruction via the shared run state.
    async fn finish(mut self: Box<Self>) -> Result<u64>;
}
