#[cfg(not(target_family = "wasm"))]
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::task::{Context, Poll};
#[cfg(not(target_family = "wasm"))]
use std::time::Duration;

use bytes::Bytes;
use futures::Stream;
use more_asserts::debug_assert_le;
#[cfg(not(target_family = "wasm"))]
use tokio::time::{Instant, Sleep};
#[cfg(not(target_family = "wasm"))]
use tracing::warn;

/// Progress callback receiving (delta, completed, total) in bytes.
pub type ProgressCallback = Arc<dyn Fn(u64, u64, u64) + Send + Sync + 'static>;

/// Helper for progress reporting with reset/resume semantics. When a stream is
/// cloned or recreated (e.g. on retry), progress is only reported for bytes
/// beyond the previous high-water mark, avoiding double-counting.
///
/// Use the builder pattern: `StreamProgressReporter::new(transfer_total_bytes)`
/// `.with_progress_callback(callback)` for user progress and/or
/// `.with_adaptive_concurrency_reporter(permit.get_partial_completion_reporting_function())`.
/// Both callbacks receive (delta, completed, total) in transfer/stream bytes.
#[derive(Clone)]
pub struct StreamProgressReporter {
    /// Total size in transfer/stream bytes.
    total_if_known: u64,
    bytes_reported: Arc<AtomicUsize>,
    progress_callback: Option<ProgressCallback>,
    adaptive_concurrency_reporter: Option<ProgressCallback>,
}

impl StreamProgressReporter {
    /// Creates a reporter for a transfer of `transfer_total_bytes` (stream/transfer units).
    /// Use `0` when total size is unknown (e.g. download).
    pub fn new(total_if_known: u64) -> Self {
        Self {
            total_if_known,
            bytes_reported: Arc::new(AtomicUsize::new(0)),
            progress_callback: None,
            adaptive_concurrency_reporter: None,
        }
    }

    /// User progress callback; receives (delta, completed, total) in transfer/stream bytes.
    pub fn with_progress_callback(mut self, callback: ProgressCallback) -> Self {
        self.progress_callback = Some(callback);
        self
    }

    /// Connection permit reporter; receives (delta, completed, total). Pass the result of
    /// [crate::adaptive_concurrency::ConnectionPermit::get_partial_completion_reporting_function].
    pub fn with_adaptive_concurrency_reporter(mut self, reporter: ProgressCallback) -> Self {
        self.adaptive_concurrency_reporter = Some(reporter);
        self
    }

    /// Reports progress only if `new_completed` exceeds the previous high-water
    /// mark. Invokes both callbacks with (delta, completed, total).
    pub fn report_progress(&self, new_completed: usize) {
        let old_completed = self
            .bytes_reported
            .fetch_max(new_completed, std::sync::atomic::Ordering::Relaxed);

        if old_completed >= new_completed {
            return;
        }

        let delta = (new_completed - old_completed) as u64;
        let completed = new_completed as u64;
        let total = self.total_if_known.max(completed);

        if let Some(cb) = self.progress_callback.as_ref() {
            cb(delta, completed, total);
        }
        if let Some(cb) = self.adaptive_concurrency_reporter.as_ref() {
            cb(delta, completed, total);
        }
    }
}

pub struct UploadProgressStream {
    data: Bytes,
    block_size: usize,
    bytes_sent: usize,
    reporter: StreamProgressReporter,
}

impl Stream for UploadProgressStream {
    type Item = std::result::Result<Bytes, std::io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        debug_assert_le!(self.bytes_sent, self.data.len());

        if self.bytes_sent == self.data.len() {
            return Poll::Ready(None);
        }

        if self.bytes_sent != 0 {
            self.reporter.report_progress(self.bytes_sent);
        }

        let slice_start = self.bytes_sent;
        let slice_end = (self.bytes_sent + self.block_size).min(self.data.len());

        self.bytes_sent = slice_end;

        Poll::Ready(Some(Ok(self.data.slice(slice_start..slice_end))))
    }
}

impl Drop for UploadProgressStream {
    /// `poll_next` only reports a chunk once the *next* chunk is requested (so a chunk is
    /// counted "sent" only once the caller has moved past it), which means the last chunk is
    /// never reported that way -- there's no subsequent poll before the terminal `None`. Flush
    /// it here instead; `report_progress`'s high-water-mark dedup makes this a no-op if
    /// everything was somehow already reported.
    fn drop(&mut self) {
        self.reporter.report_progress(self.bytes_sent);
    }
}

impl UploadProgressStream {
    pub fn new(data: impl Into<Bytes>, block_size: usize) -> Self {
        let data = data.into();
        let total = data.len() as u64;
        Self::wrap_bytes_as_stream(data, block_size, StreamProgressReporter::new(total))
    }

    /// Wraps `data` as a stream that yields chunks of size at most `block_size`,
    /// reporting progress via `reporter`. Create the reporter outside the retry loop
    /// and pass `reporter.clone()` on each attempt so progress is not double-counted.
    pub fn wrap_bytes_as_stream(data: impl Into<Bytes>, block_size: usize, reporter: StreamProgressReporter) -> Self {
        Self {
            data: data.into(),
            block_size,
            bytes_sent: 0,
            reporter,
        }
    }
}

/// Wraps a download stream and reports progress (bytes received / transfer bytes) with the same
/// reset/resume semantics as [UploadProgressStream]. Use by wrapping the response body stream.
/// On retry, create a new [DownloadProgressStream] with the new response stream and the same
/// reporter (via `reporter.clone()`).
pub struct DownloadProgressStream<S> {
    inner: Pin<Box<S>>,
    bytes_received: usize,
    reporter: StreamProgressReporter,
}

impl<S, B, E> DownloadProgressStream<S>
where
    S: Stream<Item = Result<B, E>> + Unpin,
    B: AsRef<[u8]>,
    E: Into<std::io::Error>,
{
    pub fn wrap_stream(stream: S, reporter: StreamProgressReporter) -> Self {
        Self {
            inner: Box::pin(stream),
            bytes_received: 0,
            reporter,
        }
    }
}

impl<S, B, E> Stream for DownloadProgressStream<S>
where
    S: Stream<Item = Result<B, E>> + Unpin,
    B: AsRef<[u8]>,
    E: Into<std::io::Error>,
{
    type Item = Result<B, E>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.inner.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(b))) => {
                let len = b.as_ref().len();
                let self_ = self.get_mut();
                self_.bytes_received += len;
                self_.reporter.report_progress(self_.bytes_received);
                Poll::Ready(Some(Ok(b)))
            },
            other => other,
        }
    }
}

/// Wraps a download stream and aborts it with `TimedOut` if sustained throughput over
/// `window` falls below `min_speed_bps`.
///
/// Unlike an idle read timeout, this catches both silent stalls (0 bytes received) and
/// trickling connections (e.g. a few KB/s on a fast link) that keep resetting `read_timeout`.
/// Dropping the underlying response body closes the degraded TCP connection so retries open
/// a fresh socket.
#[cfg(not(target_family = "wasm"))]
pub struct StallDetectingStream<S> {
    inner: Pin<Box<S>>,
    window: Duration,
    min_speed_bps: u64,
    window_start: Instant,
    bytes_in_window: u64,
    timer: Pin<Box<Sleep>>,
}

#[cfg(not(target_family = "wasm"))]
impl<S, B> StallDetectingStream<S>
where
    S: Stream<Item = Result<B, std::io::Error>> + Unpin,
    B: AsRef<[u8]>,
{
    pub fn wrap_stream(stream: S, window: Duration, min_speed_bps: u64) -> Self {
        let now = Instant::now();
        Self {
            inner: Box::pin(stream),
            window,
            min_speed_bps,
            window_start: now,
            bytes_in_window: 0,
            timer: Box::pin(tokio::time::sleep_until(now + window)),
        }
    }

    fn check_window(&mut self, now: Instant) -> Result<(), std::io::Error> {
        let elapsed = now.saturating_duration_since(self.window_start);
        if elapsed < self.window {
            return Ok(());
        }

        let elapsed_secs = elapsed.as_secs_f64();
        let observed_bps = self.bytes_in_window as f64 / elapsed_secs;
        let min_bytes = (self.min_speed_bps as f64 * elapsed_secs).ceil() as u64;

        if self.bytes_in_window < min_bytes {
            warn!(
                bytes_in_window = self.bytes_in_window,
                elapsed_secs = format_args!("{elapsed_secs:.2}"),
                observed_bps = observed_bps as u64,
                min_speed_bps = self.min_speed_bps,
                "Download stream stalled below minimum speed threshold; aborting for retry on a fresh connection"
            );
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!(
                    "download stream stalled: received {} bytes in {:.2}s ({} B/s < minimum {} B/s)",
                    self.bytes_in_window, elapsed_secs, observed_bps as u64, self.min_speed_bps
                ),
            ));
        }

        self.window_start = now;
        self.bytes_in_window = 0;
        self.timer.as_mut().reset(now + self.window);
        Ok(())
    }
}

#[cfg(not(target_family = "wasm"))]
impl<S, B> Stream for StallDetectingStream<S>
where
    S: Stream<Item = Result<B, std::io::Error>> + Unpin,
    B: AsRef<[u8]>,
{
    type Item = Result<B, std::io::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();

        match this.inner.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(chunk))) => {
                this.bytes_in_window = this.bytes_in_window.saturating_add(chunk.as_ref().len() as u64);
                let now = Instant::now();
                if let Err(err) = this.check_window(now) {
                    return Poll::Ready(Some(Err(err)));
                }
                Poll::Ready(Some(Ok(chunk)))
            },
            Poll::Ready(other) => Poll::Ready(other),
            Poll::Pending => {
                if this.timer.as_mut().poll(cx).is_ready() {
                    let now = Instant::now();
                    if let Err(err) = this.check_window(now) {
                        return Poll::Ready(Some(Err(err)));
                    }
                    // Window passed and timer was reset; register waker on the new deadline.
                    let _ = this.timer.as_mut().poll(cx);
                }
                Poll::Pending
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use futures::executor::block_on;
    use futures::stream::StreamExt;

    use super::*;

    #[test]
    fn test_basic_streaming_and_progress() {
        let data = Bytes::from("abcdefghij");
        let block_size = 3;

        let progress_reported = Arc::new(Mutex::new(Vec::new()));
        let callback = {
            let progress_reported = progress_reported.clone();
            move |delta: u64, _completed: u64, _total: u64| progress_reported.lock().unwrap().push(delta)
        };

        let reporter = StreamProgressReporter::new(10).with_progress_callback(Arc::new(callback));
        let mut stream = UploadProgressStream::wrap_bytes_as_stream(data.clone(), block_size, reporter);

        let mut result: Vec<Bytes> = Vec::new();
        block_on(async {
            while let Some(chunk) = stream.next().await {
                result.push(chunk.unwrap());
            }
        });
        drop(stream); // flushes the last chunk's progress report

        assert_eq!(
            result,
            vec![
                Bytes::from("abc"),
                Bytes::from("def"),
                Bytes::from("ghi"),
                Bytes::from("j"),
            ]
        );

        assert_eq!(*progress_reported.lock().unwrap(), vec![3, 3, 3, 1]);
    }

    #[test]
    fn test_wrap_bytes_as_stream_retry_does_not_duplicate_progress() {
        let data = Bytes::from("abcdef");
        let block_size = 3;

        let progress_reported = Arc::new(Mutex::new(Vec::new()));
        let callback = {
            let progress_reported = progress_reported.clone();
            move |delta: u64, _completed: u64, _total: u64| progress_reported.lock().unwrap().push(delta)
        };
        let reporter = StreamProgressReporter::new(6).with_progress_callback(Arc::new(callback));

        let mut stream = UploadProgressStream::wrap_bytes_as_stream(data.clone(), block_size, reporter.clone());
        block_on(async {
            assert_eq!(stream.next().await.unwrap().unwrap(), Bytes::from("abc"));
            assert_eq!(stream.next().await.unwrap().unwrap(), Bytes::from("def"));
            assert!(stream.next().await.is_none());
        });
        drop(stream); // flushes the last chunk's progress report

        let mut retry_stream = UploadProgressStream::wrap_bytes_as_stream(data.clone(), block_size, reporter.clone());
        block_on(async {
            assert_eq!(retry_stream.next().await.unwrap().unwrap(), Bytes::from("abc"));
            assert_eq!(retry_stream.next().await.unwrap().unwrap(), Bytes::from("def"));
            assert!(retry_stream.next().await.is_none());
        });
        drop(retry_stream); // no-op: everything was already reported by the first stream

        // The full 6 bytes are reported exactly once, split across the two chunks of the
        // original stream; the retry contributes nothing further since the shared reporter's
        // high-water mark already covers the whole transfer.
        assert_eq!(*progress_reported.lock().unwrap(), vec![3, 3]);
    }

    #[test]
    fn test_partial_progress_reporting() {
        let data = Bytes::from("abcdef");
        let block_size = 2;

        let progress_reported = Arc::new(Mutex::new(Vec::new()));
        let callback = {
            let progress_reported = progress_reported.clone();
            move |delta: u64, _completed: u64, _total: u64| progress_reported.lock().unwrap().push(delta)
        };

        let reporter = StreamProgressReporter::new(6).with_progress_callback(Arc::new(callback));
        let mut stream = UploadProgressStream::wrap_bytes_as_stream(data.clone(), block_size, reporter);

        block_on(async {
            assert_eq!(stream.next().await.unwrap().unwrap(), Bytes::from("ab"));
            assert_eq!(stream.next().await.unwrap().unwrap(), Bytes::from("cd"));
            assert_eq!(stream.next().await.unwrap().unwrap(), Bytes::from("ef"));
            assert!(stream.next().await.is_none());
        });
        drop(stream); // flushes the last chunk's progress report

        assert_eq!(*progress_reported.lock().unwrap(), vec![2, 2, 2]);
    }

    #[test]
    fn test_dropping_stream_mid_upload_flushes_bytes_produced_so_far() {
        let data = Bytes::from("abcdef");
        let block_size = 2;

        let progress_reported = Arc::new(Mutex::new(Vec::new()));
        let callback = {
            let progress_reported = progress_reported.clone();
            move |delta: u64, _completed: u64, _total: u64| progress_reported.lock().unwrap().push(delta)
        };

        let reporter = StreamProgressReporter::new(6).with_progress_callback(Arc::new(callback));
        let mut stream = UploadProgressStream::wrap_bytes_as_stream(data.clone(), block_size, reporter);

        block_on(async {
            // Only consume the first chunk -- as if the request were cancelled or the
            // connection dropped partway through the upload.
            assert_eq!(stream.next().await.unwrap().unwrap(), Bytes::from("ab"));
        });
        drop(stream);

        // The one chunk actually produced is still flushed, even though the transfer never
        // reached completion.
        assert_eq!(*progress_reported.lock().unwrap(), vec![2]);
    }

    #[test]
    fn test_download_progress_stream_reports_progress() {
        let chunks: Vec<Result<Bytes, std::io::Error>> =
            vec![Ok(Bytes::from("ab")), Ok(Bytes::from("cd")), Ok(Bytes::from("ef"))];
        let inner = futures::stream::iter(chunks);
        let progress_reported = Arc::new(Mutex::new(Vec::new()));
        let callback = {
            let progress_reported = progress_reported.clone();
            move |delta: u64, completed: u64, total: u64| {
                progress_reported.lock().unwrap().push((delta, completed, total))
            }
        };
        let reporter = StreamProgressReporter::new(6).with_progress_callback(Arc::new(callback));
        let mut stream = DownloadProgressStream::wrap_stream(inner, reporter);

        let mut result: Vec<Bytes> = Vec::new();
        block_on(async {
            while let Some(chunk) = stream.next().await {
                result.push(chunk.unwrap());
            }
        });

        assert_eq!(result, vec![Bytes::from("ab"), Bytes::from("cd"), Bytes::from("ef")]);
        assert_eq!(*progress_reported.lock().unwrap(), vec![(2, 2, 6), (2, 4, 6), (2, 6, 6)]);
    }

    #[cfg(not(target_family = "wasm"))]
    #[tokio::test]
    async fn test_stall_detecting_stream_passes_healthy_stream() {
        tokio::time::pause();
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<Result<Bytes, std::io::Error>>();
        let inner = futures::stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|item| (item, rx)) });
        let mut stream = StallDetectingStream::wrap_stream(Box::pin(inner), Duration::from_secs(1), 100);

        tx.send(Ok(Bytes::from(vec![0u8; 60]))).unwrap();
        assert_eq!(stream.next().await.unwrap().unwrap().len(), 60);

        tokio::time::advance(Duration::from_millis(500)).await;
        tx.send(Ok(Bytes::from(vec![0u8; 60]))).unwrap();
        assert_eq!(stream.next().await.unwrap().unwrap().len(), 60);

        // Window passes with 120 bytes >= 100 bytes minimum.
        tokio::time::advance(Duration::from_millis(600)).await;
        tx.send(Ok(Bytes::from(vec![0u8; 10]))).unwrap();
        assert_eq!(stream.next().await.unwrap().unwrap().len(), 10);

        drop(tx);
        assert!(stream.next().await.is_none());
    }

    #[cfg(not(target_family = "wasm"))]
    #[tokio::test]
    async fn test_stall_detecting_stream_aborts_silent_stall() {
        tokio::time::pause();
        let (_tx, rx) = tokio::sync::mpsc::unbounded_channel::<Result<Bytes, std::io::Error>>();
        let inner = futures::stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|item| (item, rx)) });
        let mut stream = StallDetectingStream::wrap_stream(Box::pin(inner), Duration::from_secs(5), 1024);

        let err = stream.next().await.unwrap().unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
    }

    #[cfg(not(target_family = "wasm"))]
    #[tokio::test]
    async fn test_stall_detecting_stream_aborts_trickling_stream() {
        tokio::time::pause();
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<Result<Bytes, std::io::Error>>();
        let inner = futures::stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|item| (item, rx)) });
        let mut stream = StallDetectingStream::wrap_stream(Box::pin(inner), Duration::from_secs(1), 10_000);

        // Trickle 100 bytes every 250ms (400 B/s << 10,000 B/s minimum).
        for _ in 0..3 {
            tx.send(Ok(Bytes::from(vec![0u8; 100]))).unwrap();
            assert_eq!(stream.next().await.unwrap().unwrap().len(), 100);
            tokio::time::advance(Duration::from_millis(300)).await;
        }
        tokio::time::advance(Duration::from_millis(200)).await;
        tx.send(Ok(Bytes::from(vec![0u8; 100]))).unwrap();
        let err = stream.next().await.unwrap().unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
    }

    #[cfg(not(target_family = "wasm"))]
    #[tokio::test]
    async fn test_stall_detecting_stream_aborts_burst_then_silence() {
        tokio::time::pause();
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<Result<Bytes, std::io::Error>>();
        let inner = futures::stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|item| (item, rx)) });
        let mut stream = StallDetectingStream::wrap_stream(Box::pin(inner), Duration::from_secs(2), 1000);

        // Initial burst satisfies window 1.
        tx.send(Ok(Bytes::from(vec![0u8; 5000]))).unwrap();
        assert_eq!(stream.next().await.unwrap().unwrap().len(), 5000);

        // Then complete silence: window 1 passes at t=2s, window 2 fires TimedOut at t=4s.
        let err = stream.next().await.unwrap().unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
    }
}
