//! XetStreamUpload — handle for incremental streaming uploads

use std::fmt;
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
#[cfg(target_family = "wasm")]
use tokio_with_wasm::alias as tokio;
use tracing::{debug, info};
use xet_data::processing::{FileUploadSession, SingleFileCleaner};
use xet_data::progress_tracking::ItemProgressReport;
use xet_runtime::utils::UniqueId;

use super::task_runtime::{TaskRuntime, XetTaskState};
use super::upload_commit::XetFileMetadata;
use crate::error::XetError;

// ── Private state ───────────────────────────────────────────────────────────

type CleanerState = Option<(SingleFileCleaner, Option<String>)>;

// ── XetStreamUploadInner ─────────────────────────────────────────────────

pub(super) struct XetStreamUploadInner {
    pub(super) task_id: UniqueId,
    pub(super) result: Arc<OnceLock<XetFileMetadata>>,
    pub(super) cleaner: Arc<tokio::sync::Mutex<CleanerState>>,
    pub(super) upload_session: Arc<FileUploadSession>,
    pub(super) task_runtime: Arc<TaskRuntime>,
}

impl XetStreamUploadInner {
    async fn write(&self, data: Bytes) -> Result<(), XetError> {
        let mut guard = self.cleaner.lock().await;
        let Some((cleaner, _)) = guard.as_mut() else {
            return Err(XetError::other("stream already finished"));
        };
        cleaner.add_data_from_bytes(data).await.map_err(XetError::from)
    }

    async fn finish(self: &Arc<Self>) -> Result<XetFileMetadata, XetError> {
        let mut guard = self.cleaner.lock().await;
        let Some((cleaner, tracking_name)) = guard.take() else {
            return Err(XetError::other("stream already finished"));
        };
        drop(guard);

        match cleaner.finish_or_abort().await {
            Ok((xet_info, dedup_metrics)) => Ok(XetFileMetadata {
                task_id: self.task_id,
                xet_info,
                dedup_metrics,
                tracking_name,
            }),
            Err(e) => Err(XetError::from(e)),
        }
    }

    fn try_finish(self: &Arc<Self>) -> Option<XetFileMetadata> {
        self.result.get().cloned()
    }

    fn progress(&self) -> Option<ItemProgressReport> {
        self.upload_session.item_report(self.task_id)
    }

    fn abort(&self) {
        let _ = self.task_runtime.cancel_unless_finalizing();
    }

    /// Aborts the cleaner of a cancelled stream so the upload session stops tracking its file.
    pub(super) async fn abort_cleaner(&self) {
        let cleaner = self.cleaner.lock().await.take();
        if let Some((cleaner, _)) = cleaner {
            cleaner.abort().await;
        }
    }
}

// ── XetStreamUpload (public wrapper) ─────────────────────────────────────

/// Handle for a streaming upload within an [`XetUploadCommit`].
///
/// Returned by [`XetUploadCommit::start_upload_stream`].  Feed data with
/// [`write`](Self::write), then call [`finish`](Self::finish) to finalise
/// ingestion.  **`finish` must be called before [`XetUploadCommit::commit`]**;
/// committing with an unfinished stream handle is an error, unless the stream
/// was given up with [`abort`](Self::abort).
///
/// This type is cheaply clonable; all clones share the same underlying state.
#[derive(Clone)]
pub struct XetStreamUpload {
    pub(super) inner: Arc<XetStreamUploadInner>,
    pub(super) task_runtime: Arc<TaskRuntime>,
}

impl fmt::Debug for XetStreamUpload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("XetStreamUpload")
            .field("task_id", &self.inner.task_id)
            .finish_non_exhaustive()
    }
}

impl XetStreamUpload {
    /// Unique identifier for this upload task, usable for progress lookups.
    pub fn task_id(&self) -> UniqueId {
        self.inner.task_id
    }

    /// Feed data into the streaming upload pipeline.
    ///
    /// May be called any number of times before [`finish`](Self::finish).
    /// Returns an error if `finish` or [`abort`](Self::abort) has already
    /// been called.
    pub async fn write(&self, data: impl Into<Bytes>) -> Result<(), XetError> {
        let inner = Arc::clone(&self.inner);
        let data = data.into();
        debug!(task_id = %self.task_id(), bytes = data.len(), "Stream write");
        self.task_runtime
            .bridge_async("upload_stream_write", async move { inner.write(data).await })
            .await
    }

    /// Blocking version of [`write`](Self::write).
    ///
    /// # Panics
    ///
    /// Panics if called from within a tokio async runtime.
    #[cfg(not(target_family = "wasm"))]
    pub fn write_blocking(&self, data: impl Into<Bytes>) -> Result<(), XetError> {
        let data = data.into();
        debug!(task_id = %self.task_id(), bytes = data.len(), "Stream write");
        let inner = Arc::clone(&self.inner);
        self.task_runtime
            .bridge_sync("upload_stream_write_blocking", async move { inner.write(data).await })
    }

    /// Finalise the streaming upload and return per-file [`XetFileMetadata`].
    ///
    /// Must be called before [`XetUploadCommit::commit`].  A second call returns
    /// [`XetError::AlreadyCompleted`] after a successful finish; use
    /// [`try_finish`](Self::try_finish) to read cached metadata without
    /// finalizing again.
    pub async fn finish(&self) -> Result<XetFileMetadata, XetError> {
        info!(task_id = %self.task_id(), "Stream finish");
        let inner = Arc::clone(&self.inner);
        let result_cell = self.inner.result.clone();
        let meta = self
            .task_runtime
            .bridge_async_finalizing("upload_stream_finish", false, async move { inner.finish().await })
            .await?;
        let _ = result_cell.set(meta.clone());
        Ok(meta)
    }

    /// Blocking version of [`finish`](Self::finish).
    ///
    /// # Panics
    ///
    /// Panics if called from within a tokio async runtime.
    #[cfg(not(target_family = "wasm"))]
    pub fn finish_blocking(&self) -> Result<XetFileMetadata, XetError> {
        info!(task_id = %self.task_id(), "Stream finish");
        let inner = Arc::clone(&self.inner);
        let result_cell = self.inner.result.clone();
        let meta = self
            .task_runtime
            .bridge_sync_finalizing("upload_stream_finish_blocking", false, async move { inner.finish().await })?;
        let _ = result_cell.set(meta.clone());
        Ok(meta)
    }

    /// Returns the result if the stream has been finished, without blocking.
    pub fn try_finish(&self) -> Option<XetFileMetadata> {
        self.inner.try_finish()
    }

    /// Per-file progress snapshot, or `None` if not yet available.
    pub fn progress(&self) -> Option<ItemProgressReport> {
        self.inner.progress()
    }

    pub fn status(&self) -> Result<XetTaskState, XetError> {
        self.task_runtime.status()
    }

    /// Cancel the streaming upload.
    ///
    /// Works on a running stream or one whose `write`/`finish` failed; once `finish`
    /// has started or succeeded, it is a no-op. A cancelled stream rejects further
    /// writes and is left out of [`XetUploadCommit::commit`], so a failed file can be
    /// retried with a new stream in the same commit.
    pub fn abort(&self) {
        info!(task_id = %self.task_id(), "Stream abort");
        self.inner.abort()
    }
}
