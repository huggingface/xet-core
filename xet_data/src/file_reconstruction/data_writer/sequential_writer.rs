use std::collections::VecDeque;
use std::io::{IoSlice, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::sync::oneshot;
use tokio::task::{JoinHandle, JoinSet};
#[cfg(target_family = "wasm")]
use tokio_with_wasm::alias as tokio;
use xet_client::cas_types::FileRange;
use xet_runtime::core::XetContext;
use xet_runtime::utils::adjustable_semaphore::AdjustableSemaphorePermit;

use super::super::data_writer::{DataFuture, DataWriter};
use super::super::run_state::RunState;
use super::super::{FileReconstructionError, Result};
#[cfg(not(target_family = "wasm"))]
use super::resume_metadata::ResumeMetadataWriter;
use crate::progress_tracking::ItemProgressUpdater;

// On macOS and Linux, writev(int fildes, const struct iovec *iov, int iovcnt) may return EINVAL if
// - the sum of the iov_len values in the iov array overflows a 32-bit integer (macOS) or an ssize_t value (Linux);
// - iovcnt is less than or equal to 0, or greater than UIO_MAXIOV (POSIX standard IOV_MAX, value 1024); and
//  specially on Linux, the glibc wrapper functions do some extra work if they detect that the underlying kernel
//  system call failed because this limit was exceeded. The wrapper function would allocate a temporary buffer large
//  enough for all of the items specified by iov, copies data from iov to this buffer, and passes the buffer in a
//  call to write().
// To avoid these potential syscall failures or performance degradation, we limit iovcnt to 24. Given our max Xorb size
// 64 MiB, this effectively limits total number of bytes in iov to 64 MiB * 24 = 1.5 GiB.
const WRITEV_MAX_SLICE: usize = 24;

/// Items sent through the sequential writer queue. Each item is either data
/// (with a oneshot receiver that resolves to bytes and original chunk lengths)
/// or a finish marker indicating no more items will follow.
pub(crate) enum SequentialRetrievalItem {
    Data {
        receiver: oneshot::Receiver<(Bytes, Vec<u32>)>,
        permit: Option<AdjustableSemaphorePermit>,
    },
    Finish,
}

/// Pending write data, its original chunk lengths, and the associated permit.
#[cfg(not(target_family = "wasm"))]
struct PendingWrite {
    data: Bytes,
    chunk_lengths: Vec<u32>,
    permit: Option<AdjustableSemaphorePermit>,
}

/// Background writer thread that processes queue items and dispatches data
/// to an output sink (a `Write` impl or a stream function).
#[cfg(not(target_family = "wasm"))]
struct SyncWriterThread {
    ctx: XetContext,
    rx: UnboundedReceiver<SequentialRetrievalItem>,
    bytes_written: Arc<AtomicU64>,
    progress_updater: Option<Arc<ItemProgressUpdater>>,
    run_state: Arc<RunState>,
    pending: Option<SequentialRetrievalItem>,
    resume_metadata_writer: Option<ResumeMetadataWriter>,
    finished: bool,
}

#[cfg(not(target_family = "wasm"))]
impl SyncWriterThread {
    fn new(
        ctx: XetContext,
        rx: UnboundedReceiver<SequentialRetrievalItem>,
        bytes_written: Arc<AtomicU64>,
        progress_updater: Option<Arc<ItemProgressUpdater>>,
        run_state: Arc<RunState>,
        resume_metadata_writer: Option<ResumeMetadataWriter>,
    ) -> Self {
        Self {
            ctx,
            rx,
            bytes_written,
            progress_updater,
            run_state,
            pending: None,
            resume_metadata_writer,
            finished: false,
        }
    }

    /// Get the next write data, optionally blocking to receive it.
    /// Returns the data, chunk lengths, and permit if available, or None if finished or the channel closed.
    /// Sets self.finished = true when Finish is received.
    ///
    /// If should_block is false and data isn't ready yet, the QueueItem is put back
    /// in pending and None is returned.
    #[inline]
    fn next_write(&mut self, should_block: bool) -> Result<Option<PendingWrite>> {
        // First, check if we have a pending item.
        if self.pending.is_none() {
            // Try to get from channel.
            self.pending = if should_block {
                self.rx.blocking_recv()
            } else {
                self.rx.try_recv().ok()
            };
        }

        // Process the pending item if we have one.
        match self.pending.take() {
            Some(SequentialRetrievalItem::Data { mut receiver, permit }) => {
                if should_block {
                    let (data, chunk_lengths) = match receiver.blocking_recv() {
                        Ok(data) => data,
                        Err(_) => {
                            self.run_state.check_error()?;
                            return Err(FileReconstructionError::InternalWriterError(
                                "Data sender was dropped before sending data.".to_string(),
                            ));
                        },
                    };
                    Ok(Some(PendingWrite {
                        data,
                        chunk_lengths,
                        permit,
                    }))
                } else {
                    // Non-blocking: try to receive data.
                    match receiver.try_recv() {
                        Ok((data, chunk_lengths)) => Ok(Some(PendingWrite {
                            data,
                            chunk_lengths,
                            permit,
                        })),
                        Err(oneshot::error::TryRecvError::Empty) => {
                            // Data not ready - put the item back in pending.
                            self.pending = Some(SequentialRetrievalItem::Data { receiver, permit });
                            Ok(None)
                        },
                        Err(oneshot::error::TryRecvError::Closed) => {
                            self.run_state.check_error()?;
                            Err(FileReconstructionError::InternalWriterError(
                                "Data sender was dropped before sending data.".to_string(),
                            ))
                        },
                    }
                }
            },
            Some(SequentialRetrievalItem::Finish) => {
                self.finished = true;
                Ok(None)
            },
            None => Ok(None),
        }
    }

    fn write_chunk_lengths(&mut self, chunk_lengths: &[u32]) {
        if let Some(writer) = self.resume_metadata_writer.as_mut()
            && !chunk_lengths.is_empty()
        {
            writer.write_chunk_lengths(chunk_lengths).unwrap_or_else(|e| {
                tracing::warn!(error = ?e, "Failed to write resume metadata, abort writing metadata");
                self.resume_metadata_writer = None;
            });
        }
    }

    /// Run the non-vectorized writer loop.
    fn run(mut self, mut writer: impl Write) -> Result<()> {
        while let Some(write) = self.next_write(true)? {
            let len = write.data.len() as u64;
            writer.write_all(&write.data)?;
            self.write_chunk_lengths(&write.chunk_lengths);

            self.bytes_written.fetch_add(len, Ordering::Relaxed);
            if let Some(ref updater) = self.progress_updater {
                updater.report_bytes_completed(len);
            }
            drop(write.permit);

            if self.finished {
                break;
            }

            self.ctx.check_sigint_shutdown()?;
        }

        debug_assert!(self.finished);

        writer.flush()?;
        Ok(())
    }

    /// Run the vectorized writer loop.
    fn run_vectorized(mut self, mut writer: impl Write) -> Result<()> {
        let mut pending_writes: VecDeque<PendingWrite> = VecDeque::new();
        let mut completed_chunk_lengths: Vec<u32> = Vec::new();

        while !self.finished || !pending_writes.is_empty() {
            self.ctx.check_sigint_shutdown()?;

            // If no pending writes, block to get at least one.
            if pending_writes.is_empty() {
                let Some(write) = self.next_write(true)? else {
                    break;
                };

                pending_writes.push_back(write);
            }

            // Try to get more data non-blocking to batch writes.
            while let Some(write) = self.next_write(false)? {
                pending_writes.push_back(write);
            }

            // Build IoSlice vector from all pending writes.
            let io_slices: Vec<IoSlice<'_>> = pending_writes
                .iter()
                .take(WRITEV_MAX_SLICE)
                .map(|write| IoSlice::new(&write.data))
                .collect();

            // Call write_vectored.
            let written = match writer.write_vectored(&io_slices) {
                Ok(0) if !io_slices.is_empty() => {
                    return Err(FileReconstructionError::IoError(Arc::new(std::io::Error::new(
                        std::io::ErrorKind::WriteZero,
                        "write_vectored returned 0 with non-empty buffers",
                    ))));
                },
                Ok(n) => n,
                Err(ref e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(FileReconstructionError::IoError(Arc::new(e))),
            };

            self.bytes_written.fetch_add(written as u64, Ordering::Relaxed);
            if let Some(ref updater) = self.progress_updater {
                updater.report_bytes_completed(written as u64);
            }

            // Pop completed writes, collecting their chunk lengths and releasing permits.
            // For partial writes, slice the Bytes and retain the lengths until the term completes.
            completed_chunk_lengths.clear();
            let mut remaining = written;
            while remaining > 0 && !pending_writes.is_empty() {
                let front_len = pending_writes.front().unwrap().data.len();
                if remaining >= front_len {
                    remaining -= front_len;
                    let completed = pending_writes.pop_front().unwrap();
                    completed_chunk_lengths.extend_from_slice(&completed.chunk_lengths);
                    drop(completed.permit);
                } else {
                    let front = pending_writes.front_mut().unwrap();
                    front.data = front.data.slice(remaining..);
                    remaining = 0;
                }
            }

            self.write_chunk_lengths(&completed_chunk_lengths);
        }

        writer.flush()?;
        Ok(())
    }
}

/// Writes data sequentially to an output stream from async data futures.
/// Spawns async tasks to resolve futures and a background thread to perform
/// blocking writes, allowing out-of-order future resolution with in-order writes.
pub struct SequentialWriter {
    sender: UnboundedSender<SequentialRetrievalItem>,
    next_position: u64,
    background_handle: Option<JoinHandle<()>>,
    run_state: Arc<RunState>,
    bytes_written: Arc<AtomicU64>,
    active_tasks: JoinSet<Result<()>>,
    finished: bool,
}

impl Drop for SequentialWriter {
    fn drop(&mut self) {
        if !self.finished {
            self.run_state.cancel();
        }
    }
}

#[cfg_attr(not(target_family = "wasm"), async_trait::async_trait)]
#[cfg_attr(target_family = "wasm", async_trait::async_trait(?Send))]
impl DataWriter for SequentialWriter {
    /// Sets the source for the next block of data; this is a future that
    /// can be executing in the background.  This must be the next one sequentially,
    /// otherwise it will error out.
    async fn set_next_term_data_source(
        &mut self,
        byte_range: FileRange,
        permit: Option<AdjustableSemaphorePermit>,
        data_future: DataFuture,
    ) -> Result<()> {
        self.run_state.check_error()?;

        while let Some(result) = self.active_tasks.try_join_next() {
            result.map_err(|e| FileReconstructionError::InternalError(format!("Task join error: {e}")))??;
        }

        if self.finished {
            return Err(FileReconstructionError::InternalWriterError("Writer has already finished".to_string()));
        }

        if byte_range.start != self.next_position {
            return Err(FileReconstructionError::InternalWriterError(format!(
                "Byte range not sequential: expected start at {}, got {}",
                self.next_position, byte_range.start
            )));
        }

        let expected_size = byte_range.end - byte_range.start;
        self.next_position = byte_range.end;

        let (sender, receiver) = oneshot::channel();

        if self.sender.send(SequentialRetrievalItem::Data { receiver, permit }).is_err() {
            self.run_state.check_error()?;
            return Err(FileReconstructionError::InternalWriterError("Background writer channel closed".to_string()));
        }

        let run_state = self.run_state.clone();
        let task = async move {
            let result = async {
                run_state.check_error()?;

                let (data, chunk_lengths) = data_future.await?;

                if data.len() as u64 != expected_size {
                    return Err(FileReconstructionError::InternalWriterError(format!(
                        "Data size mismatch: expected {} bytes, got {} bytes",
                        expected_size,
                        data.len()
                    )));
                }

                if sender.send((data, chunk_lengths)).is_err() {
                    run_state.check_error()?;
                    return Err(FileReconstructionError::InternalWriterError(
                        "Failed to send data: receiver dropped".to_string(),
                    ));
                }

                Ok(())
            }
            .await;

            if let Err(ref e) = result {
                run_state.set_error(e.clone());
            }
            result
        };

        self.active_tasks.spawn(task);

        Ok(())
    }

    /// Wait for the background writer to finish and all tasks to complete.
    /// Returns the number of bytes written.
    async fn finish(mut self: Box<Self>) -> Result<u64> {
        self.run_state.check_error()?;

        if self.finished {
            return Err(FileReconstructionError::InternalWriterError("Writer has already finished".to_string()));
        }

        self.finished = true;

        if self.sender.send(SequentialRetrievalItem::Finish).is_err() {
            self.run_state.check_error()?;
            return Err(FileReconstructionError::InternalWriterError("Background writer channel closed".to_string()));
        }

        let expected_bytes = self.next_position;

        while let Some(result) = self.active_tasks.join_next().await {
            result.map_err(|e| FileReconstructionError::InternalError(format!("Task join error: {e}")))??;
        }

        match self.background_handle.take() {
            Some(handle) => {
                handle.await.map_err(|e| {
                    FileReconstructionError::InternalWriterError(format!("Background writer task failed: {e}"))
                })?;

                self.run_state.check_error()?;

                let actual_bytes = self.bytes_written.load(Ordering::Relaxed);
                if actual_bytes != expected_bytes {
                    return Err(FileReconstructionError::InternalWriterError(format!(
                        "Bytes written mismatch: expected {} bytes, but wrote {} bytes",
                        expected_bytes, actual_bytes
                    )));
                }

                Ok(actual_bytes)
            },
            None => {
                // Streaming mode: no background writer thread. The consumer
                // (DownloadStream) reads items directly from the channel.
                Ok(expected_bytes)
            },
        }
    }
}

impl SequentialWriter {
    /// Creates a streaming sequential writer that exposes its internal queue.
    ///
    /// Unlike other constructors, this does **not** spawn a background writer
    /// thread.  The returned `UnboundedReceiver` yields `SequentialRetrievalItem`
    /// values that the caller (typically a `DownloadStream`) consumes directly.
    pub(crate) fn new_streaming(
        run_state: Arc<RunState>,
    ) -> (Box<dyn DataWriter>, UnboundedReceiver<SequentialRetrievalItem>) {
        let (tx, rx) = unbounded_channel::<SequentialRetrievalItem>();

        let writer = Self {
            sender: tx,
            next_position: 0,
            background_handle: None,
            run_state,
            bytes_written: Arc::new(AtomicU64::new(0)),
            active_tasks: JoinSet::new(),
            finished: false,
        };

        (Box::new(writer), rx)
    }

    /// Creates a sequential writer backed by the given `Write` impl.
    ///
    /// When `use_vectorized` is true, the background thread batches pending
    /// writes and uses `write_vectored` for fewer syscalls. The writer is
    /// moved to a background thread for blocking I/O operations.
    #[cfg(not(target_family = "wasm"))]
    #[allow(clippy::new_ret_no_self)]
    pub(crate) fn new<W: Write + Send + 'static>(
        ctx: &XetContext,
        writer: W,
        use_vectorized: bool,
        run_state: Arc<RunState>,
        resume_metadata_writer: Option<ResumeMetadataWriter>,
    ) -> Box<dyn DataWriter> {
        let (tx, rx) = unbounded_channel::<SequentialRetrievalItem>();
        let bytes_written = Arc::new(AtomicU64::new(0));

        let run_state_clone = run_state.clone();
        let run_state_thread = run_state.clone();
        let bytes_written_clone = bytes_written.clone();
        let progress_updater = run_state.progress_updater().cloned();
        let ctx_thread = ctx.clone();

        let handle = ctx.runtime.spawn_blocking(move || {
            let writer_thread = SyncWriterThread::new(
                ctx_thread,
                rx,
                bytes_written_clone,
                progress_updater,
                run_state_thread,
                resume_metadata_writer,
            );
            let result = if use_vectorized {
                writer_thread.run_vectorized(writer)
            } else {
                writer_thread.run(writer)
            };
            if let Err(err) = result {
                run_state_clone.set_error(err);
            }
        });

        Box::new(Self {
            sender: tx,
            next_position: 0,
            background_handle: Some(handle),
            run_state,
            bytes_written,
            active_tasks: JoinSet::new(),
            finished: false,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::time::Duration;

    use tempfile::tempdir;
    use xet_core_structures::merklehash::MerkleHash;
    use xet_runtime::core::XetContext;
    use xet_runtime::utils::adjustable_semaphore::AdjustableSemaphore;

    use super::super::resume_metadata::{RESUME_METADATA_PREFIX, RESUME_METADATA_VERSION};
    use super::*;

    fn test_context() -> XetContext {
        XetContext::default().unwrap()
    }

    struct SharedBuffer(Arc<std::sync::Mutex<Vec<u8>>>);

    impl Write for SharedBuffer {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// Configuration for the TestWriter behavior.
    #[derive(Clone, Default)]
    struct TestWriterConfig {
        /// Maximum bytes to write per write call, a call exceeding this limit triggers partial writes.
        max_write_size: Option<usize>,
        /// Maximum bytes to write per write_vectored call, a call exceeding this limit triggers partial writes.
        max_vectored_write_size: Option<usize>,
        /// Hard limit maximum number of slices per write_vectored call, a call exceeding this limit returns
        /// InvalidInput error.
        hard_limit_vectored_write_slice: Option<usize>,
        /// If true, occasionally return Interrupted error.
        simulate_interrupts: bool,
        /// Counter for how many writes before an interrupt (cycles).
        interrupt_frequency: usize,
    }

    impl TestWriterConfig {
        fn vectorized() -> Self {
            Self::default()
        }

        fn vectorized_partial(max_size: usize) -> Self {
            Self {
                max_vectored_write_size: Some(max_size),
                ..Default::default()
            }
        }

        fn vectorized_hard_limit(max_slice: usize) -> Self {
            Self {
                hard_limit_vectored_write_slice: Some(max_slice),
                ..Default::default()
            }
        }

        fn partial(max_size: usize) -> Self {
            Self {
                max_write_size: Some(max_size),
                ..Default::default()
            }
        }

        fn vectorized_with_interrupts() -> Self {
            Self {
                simulate_interrupts: true,
                interrupt_frequency: 2,
                ..Default::default()
            }
        }
    }

    /// A test writer that can simulate various behaviors for testing.
    ///
    /// Features:
    /// - Configurable partial writes (max bytes per call)
    /// - Configurable interrupt simulation
    struct TestWriter {
        buffer: Arc<std::sync::Mutex<Vec<u8>>>,
        config: TestWriterConfig,
        write_count: Arc<AtomicU64>,
        vectored_write_count: Arc<AtomicU64>,
        interrupt_counter: Arc<AtomicU64>,
    }

    impl TestWriter {
        fn new(config: TestWriterConfig) -> Self {
            Self {
                buffer: Arc::new(std::sync::Mutex::new(Vec::new())),
                config,
                write_count: Arc::new(AtomicU64::new(0)),
                vectored_write_count: Arc::new(AtomicU64::new(0)),
                interrupt_counter: Arc::new(AtomicU64::new(0)),
            }
        }

        fn should_interrupt(&self) -> bool {
            if !self.config.simulate_interrupts {
                return false;
            }
            let count = self.interrupt_counter.fetch_add(1, Ordering::Relaxed);
            count % self.config.interrupt_frequency as u64 == 0
        }
    }

    impl Write for TestWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            if self.should_interrupt() {
                return Err(io::Error::new(io::ErrorKind::Interrupted, "simulated interrupt"));
            }

            self.write_count.fetch_add(1, Ordering::Relaxed);

            let bytes_to_write = match self.config.max_write_size {
                Some(max) => buf.len().min(max),
                None => buf.len(),
            };

            self.buffer.lock().unwrap().extend_from_slice(&buf[..bytes_to_write]);
            Ok(bytes_to_write)
        }

        fn write_vectored(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
            if self.should_interrupt() {
                return Err(io::Error::new(io::ErrorKind::Interrupted, "simulated interrupt"));
            }

            if let Some(max_slice) = self.config.hard_limit_vectored_write_slice
                && bufs.len() > max_slice
            {
                return Err(io::Error::new(io::ErrorKind::InvalidInput, "simulated iovcnt EINVAL"));
            }

            self.vectored_write_count.fetch_add(1, Ordering::Relaxed);

            let total_len: usize = bufs.iter().map(|b| b.len()).sum();
            let max_write = self.config.max_vectored_write_size.unwrap_or(total_len);
            let bytes_to_write = total_len.min(max_write);

            let mut remaining = bytes_to_write;
            let mut buffer = self.buffer.lock().unwrap();

            for buf in bufs {
                if remaining == 0 {
                    break;
                }
                let to_write = buf.len().min(remaining);
                buffer.extend_from_slice(&buf[..to_write]);
                remaining -= to_write;
            }

            Ok(bytes_to_write)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn immediate_future(data: Bytes) -> DataFuture {
        let chunk_lengths = vec![data.len() as u32];
        Box::pin(async move { Ok((data, chunk_lengths)) })
    }

    #[tokio::test]
    async fn test_sequential_writes() {
        let buffer = Arc::new(std::sync::Mutex::new(Vec::new()));
        let buffer_clone = buffer.clone();

        let mut writer = SequentialWriter::new(
            &test_context(),
            Box::new(SharedBuffer(buffer_clone)),
            false,
            RunState::new_for_test(),
            None,
        );

        writer
            .set_next_term_data_source(FileRange::new(0, 5), None, immediate_future(Bytes::from("Hello")))
            .await
            .unwrap();
        writer
            .set_next_term_data_source(FileRange::new(5, 6), None, immediate_future(Bytes::from(" ")))
            .await
            .unwrap();
        writer
            .set_next_term_data_source(FileRange::new(6, 11), None, immediate_future(Bytes::from("World")))
            .await
            .unwrap();

        writer.finish().await.unwrap();

        let result = buffer.lock().unwrap();
        assert_eq!(&*result, b"Hello World");
    }

    #[tokio::test]
    async fn test_resume_metadata_writer() {
        for use_vectorized in [false, true] {
            let temp = tempdir().unwrap();
            let metadata_path = temp.path().join("resume.metadata");
            let xet_hash = MerkleHash::from([42; 32]);
            let writer = ResumeMetadataWriter::open(&metadata_path, xet_hash).unwrap();
            let buffer = Arc::new(std::sync::Mutex::new(Vec::new()));

            let mut writer = if use_vectorized {
                let test_writer = TestWriter {
                    buffer: buffer.clone(),
                    ..TestWriter::new(TestWriterConfig::vectorized_partial(3))
                };
                SequentialWriter::new(
                    &test_context(),
                    Box::new(test_writer),
                    true,
                    RunState::new_for_test(),
                    Some(writer),
                )
            } else {
                SequentialWriter::new(
                    &test_context(),
                    Box::new(SharedBuffer(buffer.clone())),
                    false,
                    RunState::new_for_test(),
                    Some(writer),
                )
            };

            writer
                .set_next_term_data_source(FileRange::new(0, 5), None, immediate_future(Bytes::from("Hello")))
                .await
                .unwrap();
            writer
                .set_next_term_data_source(FileRange::new(5, 6), None, immediate_future(Bytes::from(" ")))
                .await
                .unwrap();
            writer
                .set_next_term_data_source(FileRange::new(6, 11), None, immediate_future(Bytes::from("World")))
                .await
                .unwrap();
            writer.finish().await.unwrap();

            assert_eq!(&*buffer.lock().unwrap(), b"Hello World");

            let mut expected = RESUME_METADATA_PREFIX.to_vec();
            expected.push(RESUME_METADATA_VERSION);
            expected.extend_from_slice(xet_hash.as_bytes());
            for length in [5u32, 1, 5] {
                expected.extend_from_slice(&length.to_ne_bytes());
            }
            assert_eq!(std::fs::read(metadata_path).unwrap(), expected);
        }
    }

    #[tokio::test]
    async fn test_delayed_future() {
        let buffer = Arc::new(std::sync::Mutex::new(Vec::new()));
        let buffer_clone = buffer.clone();

        let mut writer = SequentialWriter::new(
            &test_context(),
            Box::new(SharedBuffer(buffer_clone)),
            false,
            RunState::new_for_test(),
            None,
        );

        // Create futures that resolve with delays
        let f0: DataFuture = Box::pin(async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            Ok((Bytes::from("Hello"), vec![5]))
        });
        let f1: DataFuture = Box::pin(async {
            tokio::time::sleep(Duration::from_millis(10)).await;
            Ok((Bytes::from(" "), vec![1]))
        });
        let f2: DataFuture = Box::pin(async { Ok((Bytes::from("World"), vec![5])) });

        writer.set_next_term_data_source(FileRange::new(0, 5), None, f0).await.unwrap();
        writer.set_next_term_data_source(FileRange::new(5, 6), None, f1).await.unwrap();
        writer.set_next_term_data_source(FileRange::new(6, 11), None, f2).await.unwrap();

        writer.finish().await.unwrap();

        let result = buffer.lock().unwrap();
        assert_eq!(&*result, b"Hello World");
    }

    #[tokio::test]
    async fn test_size_mismatch_error() {
        let buffer = std::io::Cursor::new(Vec::new());
        let mut writer =
            SequentialWriter::new(&test_context(), Box::new(buffer), false, RunState::new_for_test(), None);

        writer
            .set_next_term_data_source(FileRange::new(0, 10), None, immediate_future(Bytes::from("Hello")))
            .await
            .unwrap();

        let result = writer.finish().await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_background_writer_error_propagates() {
        struct FailingWriter;
        impl Write for FailingWriter {
            fn write(&mut self, _buf: &[u8]) -> io::Result<usize> {
                Err(io::Error::new(io::ErrorKind::Other, "Simulated write failure"))
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let mut writer =
            SequentialWriter::new(&test_context(), Box::new(FailingWriter), false, RunState::new_for_test(), None);

        writer
            .set_next_term_data_source(FileRange::new(0, 4), None, immediate_future(Bytes::from("Test")))
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(200)).await;

        let result = writer
            .set_next_term_data_source(FileRange::new(4, 8), None, immediate_future(Bytes::from("More")))
            .await;

        assert!(result.is_err());
        assert!(matches!(result, Err(FileReconstructionError::IoError(_))));
    }

    #[tokio::test]
    async fn test_flush_error_propagates() {
        struct FlushFailingWriter;
        impl Write for FlushFailingWriter {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                Ok(buf.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Err(io::Error::new(io::ErrorKind::Other, "Simulated flush failure"))
            }
        }

        let writer =
            SequentialWriter::new(&test_context(), Box::new(FlushFailingWriter), false, RunState::new_for_test(), None);
        let result = writer.finish().await;
        assert!(result.is_err());
        assert!(matches!(result, Err(FileReconstructionError::IoError(_))));
    }

    #[tokio::test]
    async fn test_future_error_propagates() {
        let buffer = Arc::new(std::sync::Mutex::new(Vec::new()));
        let buffer_clone = buffer.clone();

        let mut writer = SequentialWriter::new(
            &test_context(),
            Box::new(SharedBuffer(buffer_clone)),
            false,
            RunState::new_for_test(),
            None,
        );

        let failing_future: DataFuture =
            Box::pin(async { Err(FileReconstructionError::InternalError("Simulated future error".to_string())) });

        writer
            .set_next_term_data_source(FileRange::new(0, 5), None, failing_future)
            .await
            .unwrap();

        let result = writer.finish().await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_size_mismatch_too_small() {
        let buffer = std::io::Cursor::new(Vec::new());
        let mut writer =
            SequentialWriter::new(&test_context(), Box::new(buffer), false, RunState::new_for_test(), None);

        writer
            .set_next_term_data_source(FileRange::new(0, 10), None, immediate_future(Bytes::from("Hi")))
            .await
            .unwrap();

        let result = writer.finish().await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_size_mismatch_too_large() {
        let buffer = std::io::Cursor::new(Vec::new());
        let mut writer =
            SequentialWriter::new(&test_context(), Box::new(buffer), false, RunState::new_for_test(), None);

        writer
            .set_next_term_data_source(FileRange::new(0, 2), None, immediate_future(Bytes::from("Hello World")))
            .await
            .unwrap();

        let result = writer.finish().await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_bytes_written_tracking() {
        let buffer = Arc::new(std::sync::Mutex::new(Vec::new()));
        let buffer_clone = buffer.clone();

        let mut writer = SequentialWriter::new(
            &test_context(),
            Box::new(SharedBuffer(buffer_clone)),
            false,
            RunState::new_for_test(),
            None,
        );

        writer
            .set_next_term_data_source(FileRange::new(0, 5), None, immediate_future(Bytes::from("Hello")))
            .await
            .unwrap();
        writer
            .set_next_term_data_source(FileRange::new(5, 11), None, immediate_future(Bytes::from(" World")))
            .await
            .unwrap();
        writer
            .set_next_term_data_source(FileRange::new(11, 16), None, immediate_future(Bytes::from("!!!!!")))
            .await
            .unwrap();

        writer.finish().await.unwrap();

        let result = buffer.lock().unwrap();
        assert_eq!(&*result, b"Hello World!!!!!");
        assert_eq!(result.len(), 16);
    }

    #[tokio::test]
    async fn test_non_sequential_range_returns_error() {
        let buffer = std::io::Cursor::new(Vec::new());
        let mut writer =
            SequentialWriter::new(&test_context(), Box::new(buffer), false, RunState::new_for_test(), None);

        writer
            .set_next_term_data_source(FileRange::new(0, 5), None, immediate_future(Bytes::from("Hello")))
            .await
            .unwrap();

        let result = writer
            .set_next_term_data_source(FileRange::new(10, 15), None, immediate_future(Bytes::from("World")))
            .await;
        assert!(result.is_err());
        assert!(matches!(result, Err(FileReconstructionError::InternalWriterError(_))));
    }

    #[tokio::test]
    async fn test_first_range_must_start_at_zero() {
        let buffer = std::io::Cursor::new(Vec::new());
        let mut writer =
            SequentialWriter::new(&test_context(), Box::new(buffer), false, RunState::new_for_test(), None);

        let result = writer
            .set_next_term_data_source(FileRange::new(5, 10), None, immediate_future(Bytes::from("Hello")))
            .await;
        assert!(result.is_err());
        assert!(matches!(result, Err(FileReconstructionError::InternalWriterError(_))));
    }

    #[tokio::test]
    async fn test_semaphore_permit_released_after_write() {
        let buffer = Arc::new(std::sync::Mutex::new(Vec::new()));
        let buffer_clone = buffer.clone();
        let semaphore = AdjustableSemaphore::new(2, (0, 2));

        let mut writer = SequentialWriter::new(
            &test_context(),
            Box::new(SharedBuffer(buffer_clone)),
            false,
            RunState::new_for_test(),
            None,
        );

        let permit1 = semaphore.acquire().await.unwrap();
        let permit2 = semaphore.acquire().await.unwrap();

        assert_eq!(semaphore.available_permits(), 0);

        writer
            .set_next_term_data_source(FileRange::new(0, 5), Some(permit1), immediate_future(Bytes::from("Hello")))
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(semaphore.available_permits(), 1);

        writer
            .set_next_term_data_source(FileRange::new(5, 6), Some(permit2), immediate_future(Bytes::from(" ")))
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(semaphore.available_permits(), 2);

        writer.finish().await.unwrap();

        let result = buffer.lock().unwrap();
        assert_eq!(&*result, b"Hello ");
    }

    // ==================== Vectorized Writer Tests ====================

    #[tokio::test]
    async fn test_vectorized_basic_writes() {
        let test_writer = TestWriter::new(TestWriterConfig::vectorized());
        let buffer = test_writer.buffer.clone();
        let vectored_count = test_writer.vectored_write_count.clone();

        let mut writer =
            SequentialWriter::new(&test_context(), Box::new(test_writer), true, RunState::new_for_test(), None);

        writer
            .set_next_term_data_source(FileRange::new(0, 5), None, immediate_future(Bytes::from("Hello")))
            .await
            .unwrap();
        writer
            .set_next_term_data_source(FileRange::new(5, 6), None, immediate_future(Bytes::from(" ")))
            .await
            .unwrap();
        writer
            .set_next_term_data_source(FileRange::new(6, 11), None, immediate_future(Bytes::from("World")))
            .await
            .unwrap();

        writer.finish().await.unwrap();

        let result = buffer.lock().unwrap();
        assert_eq!(&*result, b"Hello World");
        assert!(vectored_count.load(Ordering::Relaxed) > 0);
    }

    #[tokio::test]
    async fn test_vectorized_partial_writes() {
        let test_writer = TestWriter::new(TestWriterConfig::vectorized_partial(3));
        let buffer = test_writer.buffer.clone();

        let mut writer =
            SequentialWriter::new(&test_context(), Box::new(test_writer), true, RunState::new_for_test(), None);

        writer
            .set_next_term_data_source(FileRange::new(0, 5), None, immediate_future(Bytes::from("Hello")))
            .await
            .unwrap();
        writer
            .set_next_term_data_source(FileRange::new(5, 6), None, immediate_future(Bytes::from(" ")))
            .await
            .unwrap();
        writer
            .set_next_term_data_source(FileRange::new(6, 11), None, immediate_future(Bytes::from("World")))
            .await
            .unwrap();
        writer
            .set_next_term_data_source(FileRange::new(11, 12), None, immediate_future(Bytes::from("!")))
            .await
            .unwrap();

        writer.finish().await.unwrap();

        let result = buffer.lock().unwrap();
        assert_eq!(&*result, b"Hello World!");
    }

    #[tokio::test]
    async fn test_vectorized_with_delays() {
        let test_writer = TestWriter::new(TestWriterConfig::vectorized());
        let buffer = test_writer.buffer.clone();

        let mut writer =
            SequentialWriter::new(&test_context(), Box::new(test_writer), true, RunState::new_for_test(), None);

        // Create futures that resolve with different delays
        let f0: DataFuture = Box::pin(async {
            tokio::time::sleep(Duration::from_millis(30)).await;
            Ok((Bytes::from("A"), vec![1]))
        });
        let f1: DataFuture = Box::pin(async {
            tokio::time::sleep(Duration::from_millis(10)).await;
            Ok((Bytes::from("B"), vec![1]))
        });
        let f2: DataFuture = Box::pin(async { Ok((Bytes::from("C"), vec![1])) });

        writer.set_next_term_data_source(FileRange::new(0, 1), None, f0).await.unwrap();
        writer.set_next_term_data_source(FileRange::new(1, 2), None, f1).await.unwrap();
        writer.set_next_term_data_source(FileRange::new(2, 3), None, f2).await.unwrap();

        writer.finish().await.unwrap();

        let result = buffer.lock().unwrap();
        assert_eq!(&*result, b"ABC");
    }

    #[tokio::test]
    async fn test_vectorized_many_small_writes() {
        let expected: Vec<u8> = (0..100u8).collect();
        let test_writer = TestWriter::new(TestWriterConfig::vectorized());
        let buffer = test_writer.buffer.clone();
        let vectored_count = test_writer.vectored_write_count.clone();

        let mut writer =
            SequentialWriter::new(&test_context(), Box::new(test_writer), true, RunState::new_for_test(), None);

        // Write 100 single-byte chunks
        for i in 0..100u8 {
            writer
                .set_next_term_data_source(
                    FileRange::new(i as u64, i as u64 + 1),
                    None,
                    immediate_future(Bytes::from(vec![i])),
                )
                .await
                .unwrap();
        }

        writer.finish().await.unwrap();

        let result = buffer.lock().unwrap();
        assert_eq!(&*result, &expected);

        // Should have batched writes (fewer vectored calls than individual writes)
        let vectored_calls = vectored_count.load(Ordering::Relaxed);
        assert!(vectored_calls < 100);
    }

    #[tokio::test]
    async fn test_vectorized_with_interrupts() {
        let test_writer = TestWriter::new(TestWriterConfig::vectorized_with_interrupts());
        let buffer = test_writer.buffer.clone();

        let mut writer =
            SequentialWriter::new(&test_context(), Box::new(test_writer), true, RunState::new_for_test(), None);

        writer
            .set_next_term_data_source(FileRange::new(0, 5), None, immediate_future(Bytes::from("Hello")))
            .await
            .unwrap();
        writer
            .set_next_term_data_source(FileRange::new(5, 6), None, immediate_future(Bytes::from(" ")))
            .await
            .unwrap();
        writer
            .set_next_term_data_source(FileRange::new(6, 11), None, immediate_future(Bytes::from("World")))
            .await
            .unwrap();

        writer.finish().await.unwrap();

        let result = buffer.lock().unwrap();
        assert_eq!(&*result, b"Hello World");
    }

    #[tokio::test]
    async fn test_vectorized_permit_release() {
        let test_writer = TestWriter::new(TestWriterConfig::vectorized());
        let buffer = test_writer.buffer.clone();
        let semaphore = AdjustableSemaphore::new(2, (0, 2));

        let mut writer =
            SequentialWriter::new(&test_context(), Box::new(test_writer), true, RunState::new_for_test(), None);

        let permit1 = semaphore.acquire().await.unwrap();
        let permit2 = semaphore.acquire().await.unwrap();

        assert_eq!(semaphore.available_permits(), 0);

        writer
            .set_next_term_data_source(FileRange::new(0, 5), Some(permit1), immediate_future(Bytes::from("Hello")))
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(semaphore.available_permits(), 1);

        writer
            .set_next_term_data_source(FileRange::new(5, 6), Some(permit2), immediate_future(Bytes::from(" ")))
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(semaphore.available_permits(), 2);

        writer.finish().await.unwrap();

        let result = buffer.lock().unwrap();
        assert_eq!(&*result, b"Hello ");
    }

    #[tokio::test]
    async fn test_vectorized_partial_permit_release() {
        let test_writer = TestWriter::new(TestWriterConfig::vectorized_partial(2));
        let buffer = test_writer.buffer.clone();
        let semaphore = AdjustableSemaphore::new(3, (0, 3));

        let mut writer =
            SequentialWriter::new(&test_context(), Box::new(test_writer), true, RunState::new_for_test(), None);

        let permit1 = semaphore.acquire().await.unwrap();
        let permit2 = semaphore.acquire().await.unwrap();
        let permit3 = semaphore.acquire().await.unwrap();

        assert_eq!(semaphore.available_permits(), 0);

        writer
            .set_next_term_data_source(FileRange::new(0, 5), Some(permit1), immediate_future(Bytes::from("Hello")))
            .await
            .unwrap();
        writer
            .set_next_term_data_source(FileRange::new(5, 11), Some(permit2), immediate_future(Bytes::from(" World")))
            .await
            .unwrap();
        writer
            .set_next_term_data_source(FileRange::new(11, 12), Some(permit3), immediate_future(Bytes::from("!")))
            .await
            .unwrap();

        writer.finish().await.unwrap();

        assert_eq!(semaphore.available_permits(), 3);

        let result = buffer.lock().unwrap();
        assert_eq!(&*result, b"Hello World!");
    }

    #[tokio::test]
    async fn test_non_vectorized_basic_writes() {
        let test_writer = TestWriter::new(TestWriterConfig::default());
        let buffer = test_writer.buffer.clone();
        let write_count = test_writer.write_count.clone();
        let vectored_count = test_writer.vectored_write_count.clone();

        let mut writer =
            SequentialWriter::new(&test_context(), Box::new(test_writer), false, RunState::new_for_test(), None);

        writer
            .set_next_term_data_source(FileRange::new(0, 5), None, immediate_future(Bytes::from("Hello")))
            .await
            .unwrap();
        writer
            .set_next_term_data_source(FileRange::new(5, 6), None, immediate_future(Bytes::from(" ")))
            .await
            .unwrap();
        writer
            .set_next_term_data_source(FileRange::new(6, 11), None, immediate_future(Bytes::from("World")))
            .await
            .unwrap();

        writer.finish().await.unwrap();

        let result = buffer.lock().unwrap();
        assert_eq!(&*result, b"Hello World");
        assert!(write_count.load(Ordering::Relaxed) > 0);
        assert_eq!(vectored_count.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn test_non_vectorized_partial_writes() {
        let test_writer = TestWriter::new(TestWriterConfig::partial(3));
        let buffer = test_writer.buffer.clone();

        let mut writer =
            SequentialWriter::new(&test_context(), Box::new(test_writer), false, RunState::new_for_test(), None);

        writer
            .set_next_term_data_source(FileRange::new(0, 5), None, immediate_future(Bytes::from("Hello")))
            .await
            .unwrap();
        writer
            .set_next_term_data_source(FileRange::new(5, 6), None, immediate_future(Bytes::from(" ")))
            .await
            .unwrap();
        writer
            .set_next_term_data_source(FileRange::new(6, 11), None, immediate_future(Bytes::from("World")))
            .await
            .unwrap();
        writer
            .set_next_term_data_source(FileRange::new(11, 12), None, immediate_future(Bytes::from("!")))
            .await
            .unwrap();

        writer.finish().await.unwrap();

        let result = buffer.lock().unwrap();
        assert_eq!(&*result, b"Hello World!");
    }

    #[tokio::test]
    async fn test_vectorized_single_byte_partial() {
        let test_writer = TestWriter::new(TestWriterConfig::vectorized_partial(1));
        let buffer = test_writer.buffer.clone();

        let mut writer =
            SequentialWriter::new(&test_context(), Box::new(test_writer), true, RunState::new_for_test(), None);

        writer
            .set_next_term_data_source(FileRange::new(0, 5), None, immediate_future(Bytes::from("ABCDE")))
            .await
            .unwrap();
        writer
            .set_next_term_data_source(FileRange::new(5, 10), None, immediate_future(Bytes::from("FGHIJ")))
            .await
            .unwrap();

        writer.finish().await.unwrap();

        let result = buffer.lock().unwrap();
        assert_eq!(&*result, b"ABCDEFGHIJ");
    }

    #[tokio::test]
    async fn test_vectorized_large_data() {
        let expected: Vec<u8> = (0..10000).map(|i| (i % 256) as u8).collect();
        let test_writer = TestWriter::new(TestWriterConfig::vectorized());
        let buffer = test_writer.buffer.clone();

        let mut writer =
            SequentialWriter::new(&test_context(), Box::new(test_writer), true, RunState::new_for_test(), None);

        // Write in chunks of 1000 bytes
        for i in 0..10 {
            let start = i * 1000;
            let end = start + 1000;
            let chunk: Vec<u8> = (start..end).map(|j| (j % 256) as u8).collect();
            writer
                .set_next_term_data_source(
                    FileRange::new(start as u64, end as u64),
                    None,
                    immediate_future(Bytes::from(chunk)),
                )
                .await
                .unwrap();
        }

        writer.finish().await.unwrap();

        let result = buffer.lock().unwrap();
        assert_eq!(&*result, &expected);
    }

    #[tokio::test]
    async fn test_vectorized_large_data_partial() {
        let expected: Vec<u8> = (0..5000).map(|i| (i % 256) as u8).collect();
        let test_writer = TestWriter::new(TestWriterConfig::vectorized_partial(100));
        let buffer = test_writer.buffer.clone();

        let mut writer =
            SequentialWriter::new(&test_context(), Box::new(test_writer), true, RunState::new_for_test(), None);

        // Write in chunks of 500 bytes
        for i in 0..10 {
            let start = i * 500;
            let end = start + 500;
            let chunk: Vec<u8> = (start..end).map(|j| (j % 256) as u8).collect();
            writer
                .set_next_term_data_source(
                    FileRange::new(start as u64, end as u64),
                    None,
                    immediate_future(Bytes::from(chunk)),
                )
                .await
                .unwrap();
        }

        writer.finish().await.unwrap();

        let result = buffer.lock().unwrap();
        assert_eq!(&*result, &expected);
    }

    #[tokio::test]
    async fn test_vectorized_exceeded_max_slice() {
        let test_writer = TestWriter::new(TestWriterConfig::vectorized_hard_limit(2)); // hard limit set to 2 slices at a time

        let mut writer =
            SequentialWriter::new(&test_context(), Box::new(test_writer), true, RunState::new_for_test(), None); // controlled writev at max 24 slices at a time

        // Write in slices of 10 bytes, creating in total 1000 slices
        for i in 0..1000 {
            let start = i * 10;
            let end = start + 10;
            let chunk: Vec<u8> = (start..end).map(|j| (j % 256) as u8).collect();
            if writer
                .set_next_term_data_source(
                    FileRange::new(start as u64, end as u64),
                    None,
                    immediate_future(Bytes::from(chunk)),
                )
                .await
                .is_err()
            {
                break;
            }
        }

        let ret = writer.finish().await;
        assert!(ret.is_err());
        if let Err(FileReconstructionError::IoError(inner_err)) = ret {
            assert_eq!(inner_err.kind(), std::io::ErrorKind::InvalidInput);
        };
    }

    #[tokio::test]
    async fn test_vectorized_controlled_max_slice() {
        let expected: Vec<u8> = (0..10000).map(|i| (i % 256) as u8).collect();
        let test_writer = TestWriter::new(TestWriterConfig::vectorized_hard_limit(40)); // hard limit set to 40 slices at a time
        let buffer = test_writer.buffer.clone();

        let mut writer =
            SequentialWriter::new(&test_context(), Box::new(test_writer), true, RunState::new_for_test(), None); // controlled writev at max 24 slices at a time

        // Write in slices of 10 bytes, creating in total 1000 slices
        for i in 0..1000 {
            let start = i * 10;
            let end = start + 10;
            let chunk: Vec<u8> = (start..end).map(|j| (j % 256) as u8).collect();
            writer
                .set_next_term_data_source(
                    FileRange::new(start as u64, end as u64),
                    None,
                    immediate_future(Bytes::from(chunk)),
                )
                .await
                .unwrap();
        }

        writer.finish().await.unwrap();

        let result = buffer.lock().unwrap();
        assert_eq!(&*result, &expected);
    }
}
