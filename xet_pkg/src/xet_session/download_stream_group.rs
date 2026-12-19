//! [`XetDownloadStreamGroup`] and [`AuthGroupBuilder`] — authenticated
//! streaming download group management.
//!
//! [`XetDownloadStreamGroup`] manages a shared CAS connection pool and auth token for one
//! or more concurrent streams.  Obtain one via
//! [`XetSession::new_download_stream_group`](super::session::XetSession::new_download_stream_group).
//!
//! Individual stream handles ([`XetDownloadStream`] and [`XetUnorderedDownloadStream`])
//! are defined in [`super::download_stream_handle`] and returned by
//! [`XetDownloadStreamGroup::download_stream`] /
//! [`XetDownloadStreamGroup::download_unordered_stream`].

use std::io::Write;
use std::ops::Range;
use std::sync::{Arc, Mutex};

use tracing::info;
use xet_data::processing::{FileDownloadSession, XetFileInfo};
use xet_data::telemetry::{ERROR_CLASS_NONE, Outcome};
use xet_runtime::utils::UniqueId;

use super::auth_group_builder::{AuthGroupBuilder, AuthOptions};
use super::common::create_translator_config;
use super::session::XetSession;
use super::task_runtime::TaskRuntime;
use super::{XetDownloadStream, XetUnorderedDownloadStream};
use crate::error::XetError;

pub type XetDownloadStreamGroupBuilder = AuthGroupBuilder<XetDownloadStreamGroup>;

/// Write sink that appends into a shared buffer, letting [`XetDownloadStreamGroup::download_to_bytes`]
/// recover the bytes after `download_to_writer` consumes the writer.
#[derive(Clone)]
struct SharedBufWriter(Arc<Mutex<Vec<u8>>>);

impl Write for SharedBufWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("download buffer mutex poisoned").extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl AuthGroupBuilder<XetDownloadStreamGroup> {
    /// Create the [`XetDownloadStreamGroup`] from an async context.
    pub async fn build(self) -> Result<XetDownloadStreamGroup, XetError> {
        let AuthGroupBuilder {
            session, auth_options, ..
        } = self;
        let session_for_reg = session.clone();
        // Construction failures belong to this operation, not the reusable session.
        let child_runtime = session.inner.task_runtime.child()?;
        let build_runtime = child_runtime.clone();
        let group = build_runtime
            .bridge_async("new_download_stream_group", async move {
                XetDownloadStreamGroup::new(session, child_runtime, auth_options).await
            })
            .await?;
        info!("New download stream group, session_id={}, group_id={}", group.session().id(), group.id());
        session_for_reg.register_download_stream_group(&group)?;
        Ok(group)
    }

    /// Create the [`XetDownloadStreamGroup`] from a sync context.
    ///
    /// # Errors
    ///
    /// Returns [`XetError::WrongRuntimeMode`] if the session wraps an external
    /// tokio runtime (created via [`XetSessionBuilder::with_tokio_handle`] or
    /// auto-detected inside `#[tokio::main]`).
    ///
    /// # Panics
    ///
    /// Panics if called from within a tokio async runtime on an Owned-mode session.
    #[cfg(not(target_family = "wasm"))]
    pub fn build_blocking(self) -> Result<XetDownloadStreamGroup, XetError> {
        let AuthGroupBuilder {
            session, auth_options, ..
        } = self;
        let session_for_reg = session.clone();
        // Construction failures belong to this operation, not the reusable session.
        let child_runtime = session.inner.task_runtime.child()?;
        let build_runtime = child_runtime.clone();
        let group = build_runtime.bridge_sync("new_download_stream_group_blocking", async move {
            XetDownloadStreamGroup::new(session, child_runtime, auth_options).await
        })?;
        info!("New download stream group, session_id={}, group_id={}", group.session().id(), group.id());
        session_for_reg.register_download_stream_group(&group)?;
        Ok(group)
    }
}

/// API for creating authenticated streaming downloads.
///
/// Obtain via [`XetSession::new_download_stream_group`] — configure per-group
/// auth on the returned [`XetDownloadStreamGroupBuilder`], then call
/// [`build`](XetDownloadStreamGroupBuilder::build) (async) or
/// [`build_blocking`](XetDownloadStreamGroupBuilder::build_blocking) (sync).
///
/// Create streams with [`download_stream`](Self::download_stream) /
/// [`download_stream_blocking`](Self::download_stream_blocking) for ordered
/// byte output, or [`download_unordered_stream`](Self::download_unordered_stream) /
/// [`download_unordered_stream_blocking`](Self::download_unordered_stream_blocking)
/// for out-of-order chunk delivery.
///
/// Each stream is independent — multiple streams can be active concurrently
/// from the same group.  All streams created from the same group share the
/// same CAS connection pool and auth token.
///
/// # Cloning
///
/// Cloning is cheap — it simply increments an atomic reference count.
/// All clones share the same underlying [`FileDownloadSession`].
#[derive(Clone)]
pub struct XetDownloadStreamGroup {
    pub(super) inner: Arc<XetDownloadStreamGroupInner>,
    task_runtime: Arc<TaskRuntime>,
}

/// All shared state owned by a single [`XetDownloadStreamGroup`] instance.
/// Accessed through `Arc<XetDownloadStreamGroupInner>`; do not use this type directly.
#[doc(hidden)]
pub(super) struct XetDownloadStreamGroupInner {
    session: XetSession,
    group_id: UniqueId,
    download_session: Arc<FileDownloadSession>,
}

impl XetDownloadStreamGroupInner {
    pub(super) fn abort(&self) {
        self.download_session.abort_active_streams();
    }
}

impl Drop for XetDownloadStreamGroupInner {
    fn drop(&mut self) {
        self.session.unregister_download_stream_group(self.group_id);
    }
}

impl XetDownloadStreamGroup {
    /// Create a new download stream group. Called by [`AuthGroupBuilder::build`].
    async fn new(
        session: XetSession,
        task_runtime: Arc<TaskRuntime>,
        auth_options: AuthOptions,
    ) -> Result<Self, XetError> {
        let group_id = UniqueId::new();
        let config = create_translator_config(&session, auth_options).await?;
        let download_session = FileDownloadSession::new(Arc::new(config), None).await?;

        let inner = Arc::new(XetDownloadStreamGroupInner {
            session,
            group_id,
            download_session,
        });

        Ok(Self { inner, task_runtime })
    }

    /// Returns the unique ID for this stream group.
    pub(super) fn id(&self) -> UniqueId {
        self.inner.group_id
    }

    /// Creates the task runtime for a new stream.
    ///
    /// Streams are owned by the caller and dropped independently while the group lives on, so the
    /// group's child list is pruned first to keep it bounded by the number of open streams.
    fn new_stream_runtime(&self) -> Result<Arc<TaskRuntime>, XetError> {
        self.task_runtime.prune_children()?;
        self.task_runtime.child()
    }

    /// Marks the group as finished, releasing its session and reporting transfer telemetry.
    ///
    /// Streams are created and consumed independently, so unlike
    /// [`XetFileDownloadGroup`](super::XetFileDownloadGroup) there is no point at which the group
    /// can tell on its own that the caller is done. Calling this says so explicitly.
    ///
    /// Entirely optional: a group that is never finished still works and still reports. Its `Drop`
    /// path derives the outcome from what actually transferred, so a group whose streams were all
    /// read to the end reports [`Outcome::Ok`](xet_data::telemetry::Outcome::Ok) either way, and
    /// only a genuinely partial transfer reports
    /// [`Outcome::Dropped`](xet_data::telemetry::Outcome::Dropped). Existing callers need no change.
    ///
    /// What calling this does buy:
    ///
    /// - **Delivery.** The terminal document is awaited here, bounded by `final_flush_timeout`, whereas the `Drop` path
    ///   is detached and is frequently lost - host processes routinely exit within milliseconds of a transfer
    ///   returning.
    /// - **An explicit outcome rather than an inferred one.** This reports success unconditionally, so it suits a
    ///   caller whose notion of "done" is not "every byte of every stream" - a deliberately partial read that `Drop`
    ///   would classify as `Dropped`.
    /// - **Closing the group**, which nothing else does.
    ///
    /// Consume every stream you intend to consume first — the report is a snapshot taken here, and
    /// the group is **closed** afterwards, so starting a new stream returns an error. Streams
    /// already handed out remain usable. Calling this more than once is a no-op.
    ///
    /// For a caller giving up rather than completing, use [`abort`](Self::abort) instead.
    pub async fn finish(&self) {
        info!(group_id = %self.id(), "Download stream group finish");
        let _ = self.inner.download_session.finalize_with(Outcome::Ok, ERROR_CLASS_NONE).await;
    }

    /// Blocking version of [`finish`](Self::finish).
    ///
    /// # Panics
    ///
    /// Panics if called from within a tokio async runtime on an Owned-mode session.
    #[cfg(not(target_family = "wasm"))]
    pub fn finish_blocking(&self) -> Result<(), XetError> {
        info!(group_id = %self.id(), "Download stream group finish");
        let session = self.inner.download_session.clone();
        self.task_runtime.bridge_sync("download_stream_group_finish", async move {
            let _ = session.finalize_with(Outcome::Ok, ERROR_CLASS_NONE).await;
            Ok(())
        })
    }

    /// Cancels every active stream in this group and closes it, abandoning the transfer.
    ///
    /// The counterpart to [`finish`](Self::finish) for a caller that is giving up rather than
    /// completing - notably a `with` block exiting on an exception.
    ///
    /// The group is **closed** afterwards, like [`finish`](Self::finish): this cancels the group's
    /// task subtree, so `download_stream`, `download_unordered_stream`, and `finish` all return
    /// [`XetError::UserCancelled`]. Only the subtree under this group is cancelled, so the rest of
    /// the session keeps running.
    ///
    /// Emits **no** telemetry, matching
    /// [`XetFileDownloadGroup::abort`](super::XetFileDownloadGroup::abort). Calling `finish` here
    /// instead would report [`Outcome::Ok`](xet_data::telemetry::Outcome::Ok) and record a failed
    /// transfer as a successful one. Cancellation is not finalization: the session is left
    /// unfinalized so its `Drop` derives the outcome from what actually transferred - `dropped` for
    /// a genuinely partial transfer, and `ok` only when every stream really was consumed to its
    /// end, which is the honest answer when the transfer completed and the exception came from the
    /// caller's own code.
    pub fn abort(&self) -> Result<(), XetError> {
        info!(group_id = %self.id(), "Download stream group abort");
        self.task_runtime.cancel_subtree()?;
        self.inner.download_session.abort_active_streams();
        Ok(())
    }

    fn session(&self) -> &XetSession {
        &self.inner.session
    }

    /// Create a [`XetDownloadStream`] for the given file, optionally
    /// restricted to a byte range.
    ///
    /// The returned stream yields data chunks as they are reconstructed,
    /// with built-in progress tracking via
    /// [`progress`](XetDownloadStream::progress).
    /// The reconstruction task is spawned on the session's runtime but
    /// paused until [`start`](XetDownloadStream::start) is called (or the
    /// first [`next`](XetDownloadStream::next) /
    /// [`blocking_next`](XetDownloadStream::blocking_next)). Because the
    /// spawn happens during creation, `start()` and `next()` work from any
    /// executor (tokio, smol, async-std, futures).
    ///
    /// If `range` is `Some`, only the specified byte range of the file is
    /// reconstructed.
    ///
    /// Returns `Err(XetError::UserCancelled)` if the session or this group has been aborted.
    pub async fn download_stream(
        &self,
        file_info: XetFileInfo,
        range: Option<Range<u64>>,
    ) -> Result<XetDownloadStream, XetError> {
        let group = self.clone();
        let download_session = self.inner.download_session.clone();
        self.task_runtime
            .bridge_async("download_stream", async move {
                let (id, stream) = download_session.download_stream(&file_info, range).await?;
                let stream_runtime = group.new_stream_runtime()?;
                Ok(XetDownloadStream::new(stream, download_session, id, stream_runtime))
            })
            .await
    }

    /// Downloads a file (optionally a byte range) fully into memory and returns
    /// the bytes.
    ///
    /// Convenience wrapper over
    /// [`FileDownloadSession::download_to_writer`](xet_data::processing::FileDownloadSession::download_to_writer)
    /// that collects output into an in-memory buffer. Intended for callers (e.g.
    /// wasm/JS) that cannot supply a `std::io::Write` sink directly; for large
    /// files prefer [`download_stream`](Self::download_stream).
    ///
    /// If `range` is `Some`, only that byte range of the file is downloaded.
    pub async fn download_to_bytes(
        &self,
        file_info: XetFileInfo,
        range: Option<Range<u64>>,
    ) -> Result<Vec<u8>, XetError> {
        let download_session = self.inner.download_session.clone();
        let buffer = Arc::new(Mutex::new(Vec::new()));
        let writer = SharedBufWriter(buffer.clone());

        self.task_runtime
            .bridge_async("download_to_bytes", async move {
                if let Some(r) = range {
                    download_session.download_to_writer(&file_info, r, writer).await?;
                } else {
                    download_session.download_to_writer(&file_info, .., writer).await?;
                }
                Ok(())
            })
            .await?;

        let bytes = std::mem::take(&mut *buffer.lock().expect("download buffer mutex poisoned"));
        Ok(bytes)
    }

    /// Blocking version of [`download_stream`](Self::download_stream).
    ///
    /// The reconstruction task is spawned on the session's runtime but
    /// paused until [`start`](XetDownloadStream::start) is called (or the
    /// first [`blocking_next`](XetDownloadStream::blocking_next)). No
    /// tokio runtime context is required on the calling thread after this
    /// method returns.
    ///
    /// # Errors
    ///
    /// Returns [`XetError::WrongRuntimeMode`] if the session wraps an external
    /// tokio runtime.
    ///
    /// # Panics
    ///
    /// Panics if called from within a tokio async runtime on an Owned-mode session.
    #[cfg(not(target_family = "wasm"))]
    pub fn download_stream_blocking(
        &self,
        file_info: XetFileInfo,
        range: Option<Range<u64>>,
    ) -> Result<XetDownloadStream, XetError> {
        let group = self.clone();
        let download_session = self.inner.download_session.clone();
        self.task_runtime.bridge_sync("download_stream_blocking", async move {
            let (id, stream) = download_session.download_stream(&file_info, range).await?;
            let stream_runtime = group.new_stream_runtime()?;
            Ok(XetDownloadStream::new(stream, download_session, id, stream_runtime))
        })
    }

    /// Create an [`XetUnorderedDownloadStream`] for the given file,
    /// optionally restricted to a byte range.
    ///
    /// The returned stream yields `(offset, Bytes)` chunks in whatever
    /// order they complete, with built-in progress tracking via
    /// [`progress`](XetUnorderedDownloadStream::progress).
    ///
    /// If `range` is `Some`, only the specified byte range of the file is
    /// reconstructed.
    ///
    /// Can be awaited from any async executor (tokio, smol, async-std, futures).
    ///
    /// Returns `Err(XetError::UserCancelled)` if the session or this group has been aborted.
    pub async fn download_unordered_stream(
        &self,
        file_info: XetFileInfo,
        range: Option<Range<u64>>,
    ) -> Result<XetUnorderedDownloadStream, XetError> {
        let group = self.clone();
        let download_session = self.inner.download_session.clone();
        self.task_runtime
            .bridge_async("download_unordered_stream", async move {
                let (id, stream) = download_session.download_unordered_stream(&file_info, range).await?;
                let stream_runtime = group.new_stream_runtime()?;
                Ok(XetUnorderedDownloadStream::new(stream, download_session, id, stream_runtime))
            })
            .await
    }

    /// Blocking version of [`download_unordered_stream`](Self::download_unordered_stream).
    ///
    /// The reconstruction task is spawned on the session's runtime but
    /// paused until [`start`](XetUnorderedDownloadStream::start) is called
    /// (or the first [`blocking_next`](XetUnorderedDownloadStream::blocking_next)).
    /// No tokio runtime context is required on the calling thread after
    /// this method returns.
    ///
    /// # Errors
    ///
    /// Returns [`XetError::WrongRuntimeMode`] if the session wraps an external
    /// tokio runtime.
    ///
    /// # Panics
    ///
    /// Panics if called from within a tokio async runtime on an Owned-mode session.
    #[cfg(not(target_family = "wasm"))]
    pub fn download_unordered_stream_blocking(
        &self,
        file_info: XetFileInfo,
        range: Option<Range<u64>>,
    ) -> Result<XetUnorderedDownloadStream, XetError> {
        let group = self.clone();
        let download_session = self.inner.download_session.clone();
        self.task_runtime.bridge_sync("download_unordered_stream_blocking", async move {
            let (id, stream) = download_session.download_unordered_stream(&file_info, range).await?;
            let stream_runtime = group.new_stream_runtime()?;
            Ok(XetUnorderedDownloadStream::new(stream, download_session, id, stream_runtime))
        })
    }
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;
    use xet_data::processing::{Sha256Policy, XetFileInfo};
    use xet_runtime::config::XetConfig;

    use super::super::session::{XetSession, XetSessionBuilder};
    use super::*;

    #[test]
    // Streams are dropped independently of their group, so creating one prunes the runtimes of
    // dropped streams and the group's child list stays bounded by the open streams.
    fn test_new_stream_runtime_prunes_dropped_streams() {
        let session = XetSessionBuilder::new().build().unwrap();
        let group = session.new_download_stream_group().unwrap().build_blocking().unwrap();
        let runtime = &group.task_runtime;
        for _ in 0..10 {
            drop(runtime.child().unwrap());
        }
        assert_eq!(runtime.child_count().unwrap(), 10);

        let _live = group.new_stream_runtime().unwrap();
        assert_eq!(runtime.child_count().unwrap(), 1);
    }

    async fn upload_bytes(
        session: &XetSession,
        endpoint: &str,
        data: &[u8],
        name: &str,
    ) -> Result<XetFileInfo, Box<dyn std::error::Error>> {
        let commit = session.new_upload_commit()?.with_endpoint(endpoint).build().await?;
        let _handle = commit
            .upload_bytes(data.to_vec(), Sha256Policy::Compute, Some(name.into()))
            .await?;
        let results = commit.commit().await?;
        let meta = results.uploads.into_values().next().expect("one uploaded file");
        Ok(meta.xet_info)
    }

    fn upload_bytes_blocking(
        session: &XetSession,
        endpoint: &str,
        data: &[u8],
        name: &str,
    ) -> Result<XetFileInfo, Box<dyn std::error::Error>> {
        let commit = session.new_upload_commit()?.with_endpoint(endpoint).build_blocking()?;
        let _handle = commit.upload_bytes_blocking(data.to_vec(), Sha256Policy::Compute, Some(name.into()))?;
        let results = commit.commit_blocking()?;
        let meta = results.uploads.into_values().next().expect("one uploaded file");
        Ok(meta.xet_info)
    }

    async fn stream_group_async(session: &XetSession, endpoint: &str) -> XetDownloadStreamGroup {
        session
            .new_download_stream_group()
            .unwrap()
            .with_endpoint(endpoint)
            .build()
            .await
            .unwrap()
    }

    fn stream_group_sync(session: &XetSession, endpoint: &str) -> XetDownloadStreamGroup {
        session
            .new_download_stream_group()
            .unwrap()
            .with_endpoint(endpoint)
            .build_blocking()
            .unwrap()
    }

    // Regression test: `AuthGroupBuilder<XetDownloadStreamGroup>::build()`'s
    // compiler-generated future once measured 23,664 bytes. See
    // `test_utils::stack_regression` for why this runs in a child process.
    #[test]
    #[cfg(not(target_family = "wasm"))]
    fn build_survives_small_stack_download_stream_group() {
        crate::xet_session::test_utils::stack_regression::run(
            &crate::xet_session::test_utils::stack_regression::test_path(
                module_path!(),
                "build_survives_small_stack_download_stream_group",
            ),
            || {
                let temp = tempdir().unwrap();
                let endpoint = format!("local://{}", temp.path().join("cas").display());
                tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(async move {
                        let session = XetSessionBuilder::new().build().unwrap();
                        session
                            .new_download_stream_group()
                            .unwrap()
                            .with_endpoint(&endpoint)
                            .build()
                            .await
                            .unwrap();
                    });
            },
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    // Async streaming download round-trip: upload, stream, verify content.
    async fn test_download_stream_round_trip() {
        let temp = tempdir().unwrap();
        let session = XetSessionBuilder::new().build().unwrap();
        let endpoint = format!("local://{}", temp.path().join("cas").display());
        let original = b"Hello, streaming download!";
        let file_info = upload_bytes(&session, &endpoint, original, "stream.bin").await.unwrap();

        let group = stream_group_async(&session, &endpoint).await;
        let mut stream = group.download_stream(file_info, None).await.unwrap();
        let mut collected = Vec::new();
        while let Some(chunk) = stream.next().await.unwrap() {
            collected.extend_from_slice(&chunk);
        }
        assert_eq!(collected, original);
    }

    #[test]
    // Blocking streaming download round-trip: upload, stream, verify content.
    fn test_download_stream_blocking_round_trip() {
        let temp = tempdir().unwrap();
        let session = XetSessionBuilder::new().build().unwrap();
        let endpoint = format!("local://{}", temp.path().join("cas").display());
        let original = b"Hello, blocking streaming download!";
        let file_info = upload_bytes_blocking(&session, &endpoint, original, "stream.bin").unwrap();

        let group = stream_group_sync(&session, &endpoint);
        let mut stream = group.download_stream_blocking(file_info, None).unwrap();

        let mut collected = Vec::new();
        while let Some(chunk) = stream.blocking_next().unwrap() {
            collected.extend_from_slice(&chunk);
        }
        assert_eq!(collected, original);
    }

    #[tokio::test(flavor = "multi_thread")]
    // get_progress() reports correct totals after consuming the stream.
    async fn test_download_stream_progress_reports_completion() {
        let temp = tempdir().unwrap();
        let session = XetSessionBuilder::new().build().unwrap();
        let endpoint = format!("local://{}", temp.path().join("cas").display());
        let original = b"progress tracking test data for streaming";
        let file_info = upload_bytes(&session, &endpoint, original, "progress.bin").await.unwrap();

        let group = stream_group_async(&session, &endpoint).await;
        let mut stream = group.download_stream(file_info, None).await.unwrap();
        let initial = stream.progress().unwrap();
        assert_eq!(initial.total_bytes, original.len() as u64);
        assert_eq!(initial.bytes_completed, 0);

        let mut collected = Vec::new();
        while let Some(chunk) = stream.next().await.unwrap() {
            collected.extend_from_slice(&chunk);
        }
        assert_eq!(collected, original);

        let final_progress = stream.progress().unwrap();
        assert_eq!(final_progress.total_bytes, original.len() as u64);
        assert_eq!(final_progress.bytes_completed, original.len() as u64);
    }

    #[test]
    // get_progress() works correctly in blocking mode.
    fn test_download_stream_blocking_progress_reports_completion() {
        let temp = tempdir().unwrap();
        let session = XetSessionBuilder::new().build().unwrap();
        let endpoint = format!("local://{}", temp.path().join("cas").display());
        let original = b"blocking progress tracking test data";
        let file_info = upload_bytes_blocking(&session, &endpoint, original, "progress.bin").unwrap();

        let group = stream_group_sync(&session, &endpoint);
        let mut stream = group.download_stream_blocking(file_info, None).unwrap();

        let mut collected = Vec::new();
        while let Some(chunk) = stream.blocking_next().unwrap() {
            collected.extend_from_slice(&chunk);
        }
        assert_eq!(collected, original);

        let final_progress = stream.progress().unwrap();
        assert_eq!(final_progress.total_bytes, original.len() as u64);
        assert_eq!(final_progress.bytes_completed, original.len() as u64);
    }

    #[tokio::test(flavor = "multi_thread")]
    // Multiple sequential streaming downloads use the same group.
    async fn test_download_stream_multiple_sequential() {
        let temp = tempdir().unwrap();
        let session = XetSessionBuilder::new().build().unwrap();
        let endpoint = format!("local://{}", temp.path().join("cas").display());
        let data_a = b"first stream payload";
        let data_b = b"second stream payload";
        let info_a = upload_bytes(&session, &endpoint, data_a, "a.bin").await.unwrap();
        let info_b = upload_bytes(&session, &endpoint, data_b, "b.bin").await.unwrap();

        let group = stream_group_async(&session, &endpoint).await;
        let mut stream_a = group.download_stream(info_a, None).await.unwrap();
        let mut collected_a = Vec::new();
        while let Some(chunk) = stream_a.next().await.unwrap() {
            collected_a.extend_from_slice(&chunk);
        }
        assert_eq!(collected_a, data_a);

        let mut stream_b = group.download_stream(info_b, None).await.unwrap();
        let mut collected_b = Vec::new();
        while let Some(chunk) = stream_b.next().await.unwrap() {
            collected_b.extend_from_slice(&chunk);
        }
        assert_eq!(collected_b, data_b);
    }

    /// Builds 256 download stream groups in one session, as in the offline reproduction of issue
    /// #964, and returns how many HTTP clients the session built for them.
    ///
    /// No request is sent. The endpoint and an unexpired token are supplied, so the refresh URL is
    /// never called, and telemetry is off, because a group dropped without finishing would
    /// otherwise report itself to the endpoint. The hosts are unresolvable in any case.
    async fn clients_built_by_repeated_groups(refresh: bool) -> u64 {
        let mut config = XetConfig::new();
        config.telemetry.enabled = false;
        let session = XetSessionBuilder::new_with_config(config).build().unwrap();
        for _ in 0..256 {
            let mut builder = session
                .new_download_stream_group()
                .unwrap()
                .with_endpoint("https://cas.example.invalid")
                .with_token_info("diagnostic-no-network", u64::MAX);
            if refresh {
                let mut headers = http::HeaderMap::new();
                headers.insert(http::header::AUTHORIZATION, "Bearer diagnostic-no-network".parse().unwrap());
                builder = builder.with_token_refresh_url("https://example.invalid/xet-read-token", headers);
            }
            let _group = builder.build().await.unwrap();
        }
        session.inner.ctx.common.reqwest_clients_built()
    }

    #[tokio::test(flavor = "multi_thread")]
    // Every group reuses the session's one CAS client. A second client here would be the
    // no-read-timeout shard upload client, which a download group must not build.
    async fn test_repeated_groups_reuse_http_client() {
        assert_eq!(clients_built_by_repeated_groups(false).await, 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    // The token refresh client and the CAS client have different headers, so they are distinct,
    // but both are reused by every later group.
    async fn test_repeated_groups_with_token_refresh_reuse_http_clients() {
        assert_eq!(clients_built_by_repeated_groups(true).await, 2);
    }
}
