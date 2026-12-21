//! XetUploadCommit — groups related uploads

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};

#[cfg(target_family = "wasm")]
use tokio_with_wasm::alias as tokio;
use tracing::{error, info};
use xet_data::deduplication::DeduplicationMetrics;
use xet_data::processing::{FileUploadSession, Sha256Policy, XetFileInfo};
use xet_data::progress_tracking::{GroupProgressReport, ItemProgressReport};
use xet_runtime::utils::UniqueId;

use super::auth_group_builder::{AuthGroupBuilder, AuthOptions};
use super::common::create_translator_config;
use super::session::XetSession;
use super::task_runtime::{BackgroundTaskState, TaskRuntime, XetTaskState};
use super::upload_file_handle::{XetFileUpload, XetFileUploadInner};
use super::upload_stream_handle::{XetStreamUpload, XetStreamUploadInner};
use crate::error::XetError;

pub type XetUploadCommitBuilder = AuthGroupBuilder<XetUploadCommit>;

impl AuthGroupBuilder<XetUploadCommit> {
    /// Create the [`XetUploadCommit`] from an async context.
    pub async fn build(self) -> Result<XetUploadCommit, XetError> {
        let AuthGroupBuilder {
            session, auth_options, ..
        } = self;
        // Construction failures belong to this operation, not the reusable session.
        let child_runtime = session.inner.task_runtime.child()?;
        let build_runtime = child_runtime.clone();
        let commit = build_runtime
            .bridge_async("new_upload_commit", async move {
                XetUploadCommit::new(session, child_runtime, auth_options).await
            })
            .await?;
        info!("New upload commit, session_id={}, commit_id={}", commit.session().id(), commit.id());
        Ok(commit)
    }

    /// Create the [`XetUploadCommit`] from a sync context.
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
    pub fn build_blocking(self) -> Result<XetUploadCommit, XetError> {
        let AuthGroupBuilder {
            session, auth_options, ..
        } = self;
        // Construction failures belong to this operation, not the reusable session.
        let child_runtime = session.inner.task_runtime.child()?;
        let build_runtime = child_runtime.clone();
        let commit = build_runtime.bridge_sync("new_upload_commit_blocking", async move {
            XetUploadCommit::new(session, child_runtime, auth_options).await
        })?;
        info!("New upload commit, session_id={}, commit_id={}", commit.session().id(), commit.id());
        Ok(commit)
    }
}

// ── Data types ──────────────────────────────────────────────────────────────

/// Report returned by [`XetUploadCommit::commit`].
///
/// Contains aggregate deduplication metrics, final progress, and per-file
/// [`XetFileMetadata`] for every file that was successfully ingested,
/// keyed by [`UniqueId`].
#[derive(Clone, Debug)]
#[cfg_attr(feature = "python", pyo3::pyclass(get_all, from_py_object))]
pub struct XetCommitReport {
    /// Aggregate deduplication metrics across all files in this commit.
    pub dedup_metrics: DeduplicationMetrics,
    /// Final progress snapshot at the time the commit completed.
    pub progress: GroupProgressReport,
    /// Per-file metadata keyed by task ID, one entry per successfully ingested file.
    pub uploads: HashMap<UniqueId, XetFileMetadata>,
}

#[cfg(feature = "python")]
#[pyo3::pymethods]
impl XetCommitReport {
    fn __repr__(&self) -> String {
        let per_file: Vec<String> = self
            .uploads
            .iter()
            .map(|(id, m)| {
                let name = m.tracking_name.as_deref().unwrap_or("None");
                let size = m.xet_info.file_size.map_or("?".to_string(), |s| s.to_string());
                format!("({id}, \"{name}\", hash=\"{}\", size={size})", m.xet_info.hash)
            })
            .collect();
        format!(
            "XetCommitReport(files={}, total_bytes={}, deduped_bytes={}, uploads=[{}])",
            self.uploads.len(),
            self.dedup_metrics.total_bytes,
            self.dedup_metrics.deduped_bytes,
            per_file.join(", ")
        )
    }
}

/// Per-file metadata returned by [`XetFileUpload::finalize_ingestion`] and
/// [`XetStreamUpload::finish`].
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[cfg_attr(feature = "python", pyo3::pyclass(get_all, from_py_object))]
pub struct XetFileMetadata {
    /// Unique identifier for the task that produced this metadata.
    #[serde(skip)]
    pub task_id: UniqueId,
    /// Xet file information: hash, size, and optional SHA-256.
    pub xet_info: XetFileInfo,
    /// Per-file deduplication and chunking metrics.
    pub dedup_metrics: DeduplicationMetrics,
    /// Original file name or designated tracking name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tracking_name: Option<String>,
}

#[cfg(feature = "python")]
#[pyo3::pymethods]
impl XetFileMetadata {
    fn __repr__(&self) -> String {
        let name = self.tracking_name.as_deref().unwrap_or("None");
        let size = self.xet_info.file_size.map_or("?".to_string(), |s| s.to_string());
        format!(
            "XetFileMetadata(task_id={}, name=\"{}\", hash=\"{}\", size={})",
            self.task_id, name, self.xet_info.hash, size
        )
    }
}

// ── XetUploadCommitInner ────────────────────────────────────────────────────

pub(super) struct XetUploadCommitInner {
    commit_id: UniqueId,
    pub(super) session: XetSession,
    pub(super) task_runtime: Arc<TaskRuntime>,
    upload_session: Arc<FileUploadSession>,
    pub(super) file_handles: Mutex<Vec<XetFileUpload>>,
    stream_handles: Mutex<Vec<XetStreamUpload>>,
}

impl XetUploadCommitInner {
    #[cfg(not(target_family = "wasm"))]
    fn start_upload_file(&self, file_path: PathBuf, sha256: Sha256Policy) -> Result<XetFileUpload, XetError> {
        let absolute_path = std::path::absolute(file_path)?;
        let tracking_name = absolute_path.to_str().map(|s| s.to_owned());
        let (task_id, join_handle) = self.upload_session.spawn_upload_from_path(absolute_path.clone(), sha256)?;

        self.register_spawned_task(task_id, join_handle, tracking_name, Some(absolute_path))
    }

    fn start_upload_stream(
        &self,
        tracking_name: Option<String>,
        sha256: Sha256Policy,
    ) -> Result<XetStreamUpload, XetError> {
        let name: Option<Arc<str>> = tracking_name.as_deref().map(Arc::from);
        let (task_id, cleaner) = self.upload_session.start_clean(name, None, sha256)?;
        let task_runtime = self.task_runtime.child()?;

        let handle = XetStreamUpload {
            inner: Arc::new(XetStreamUploadInner {
                task_id,
                result: Arc::new(OnceLock::new()),
                cleaner: Arc::new(tokio::sync::Mutex::new(Some((cleaner, tracking_name)))),
                upload_session: self.upload_session.clone(),
                task_runtime: task_runtime.clone(),
            }),
            task_runtime,
        };

        self.stream_handles.lock()?.push(handle.clone());

        Ok(handle)
    }

    fn start_upload_bytes(
        &self,
        bytes: Vec<u8>,
        sha256: Sha256Policy,
        tracking_name: Option<String>,
    ) -> Result<XetFileUpload, XetError> {
        let name: Option<Arc<str>> = tracking_name.as_deref().map(Arc::from);
        let (task_id, join_handle) = self.upload_session.spawn_upload_bytes(bytes, sha256, name)?;

        self.register_spawned_task(task_id, join_handle, tracking_name, None)
    }

    // Wasm cancellation contract: on wasm, `tokio` is aliased to `tokio_with_wasm`, whose
    // `JoinHandle::abort()` only cancels async `spawn` tasks — it cannot abort `spawn_blocking`
    // tasks. Cancellation here works because `spawn_upload_bytes` / `spawn_upload_from_path` and
    // this method use `XetRuntime::spawn`, an async spawn. If you change the spawning mechanism for
    // tasks registered through this method, verify wasm cancellation still propagates to the upload task.
    fn register_spawned_task(
        &self,
        task_id: UniqueId,
        join_handle: tokio::task::JoinHandle<Result<(XetFileInfo, DeduplicationMetrics), xet_data::DataError>>,
        tracking_name: Option<String>,
        file_path: Option<PathBuf>,
    ) -> Result<XetFileUpload, XetError> {
        let task_runtime = self.task_runtime.child()?;
        let token = task_runtime.cancellation_token();

        let tn = tracking_name.clone();
        let mut upload_join_handle = join_handle;
        let mapped_handle = task_runtime.spawn(async move {
            tokio::select! {
                // Propagate TaskRuntime cancellation through the mapped background task.
                // We abort the owned upload join handle here so cancellation does not
                // leave the ingestion task detached in the runtime.
                _ = token.cancelled() => {
                    upload_join_handle.abort();
                    Err(XetError::UserCancelled("upload task cancelled by user".to_string()))
                }
                join_result = &mut upload_join_handle => {
                    match join_result {
                        Ok(Ok((xet_info, dedup_metrics))) => Ok(XetFileMetadata {
                            task_id,
                            xet_info,
                            dedup_metrics,
                            tracking_name: tn,
                        }),
                        Ok(Err(e)) => Err(XetError::from(e)),
                        Err(e) => Err(XetError::from(e)),
                    }
                }
            }
        });

        let inner = Arc::new(XetFileUploadInner {
            task_id,
            file_path,
            upload_session: self.upload_session.clone(),
            state: tokio::sync::Mutex::new(BackgroundTaskState::Running {
                join_handle: Some(mapped_handle),
            }),
        });

        self.file_handles.lock()?.push(XetFileUpload {
            inner: inner.clone(),
            task_runtime: task_runtime.clone(),
        });

        Ok(XetFileUpload { inner, task_runtime })
    }

    fn progress(&self) -> GroupProgressReport {
        self.upload_session.report()
    }

    async fn commit(self: &Arc<Self>) -> Result<XetCommitReport, XetError> {
        let stream_uploads = self.stream_handles.lock()?.clone();
        let mut files = HashMap::with_capacity(stream_uploads.len());

        for stream in &stream_uploads {
            if matches!(stream.status()?, XetTaskState::UserCancelled) {
                stream.inner.abort_cleaner().await;
                continue;
            }
            match stream.try_finish() {
                Some(meta) => {
                    files.insert(stream.task_id(), meta);
                },
                None => return Err(XetError::other("stream upload not finished before commit")),
            }
        }

        let file_uploads = std::mem::take(&mut *self.file_handles.lock()?);

        let mut first_error = None;
        for upload in &file_uploads {
            match upload.finalize_ingestion().await {
                Ok(meta) => {
                    files.insert(upload.task_id(), meta);
                },
                Err(e) => {
                    if first_error.is_none() {
                        first_error = Some(e);
                    } else {
                        error!(task_id = %upload.task_id(), err = %e, "File upload finalization failed");
                    }
                },
            }
        }

        let session = self.upload_session.clone();
        let finalize_result = match &first_error {
            None => session.finalize_with_report().await,
            // This commit is going to return `first_error`, so the session must not report `ok`
            // just because its own finalize succeeded.
            Some(e) => {
                let (outcome, class) = e.telemetry_class();
                session.finalize_with(outcome, class).await
            },
        };
        let (dedup_metrics, progress) = match finalize_result {
            Ok(v) => v,
            Err(e) => return Err(e.into()),
        };
        if let Some(e) = first_error {
            return Err(e);
        }

        Ok(XetCommitReport {
            dedup_metrics,
            progress,
            uploads: files,
        })
    }

    pub(super) fn abort(&self) -> Result<(), XetError> {
        self.task_runtime.cancel_subtree()?;
        let file_uploads = std::mem::take(&mut *self.file_handles.lock()?);
        for upload in file_uploads {
            upload.abort_task();
        }
        let stream_uploads = std::mem::take(&mut *self.stream_handles.lock()?);
        for stream in stream_uploads {
            stream.abort();
        }
        Ok(())
    }
}

// ── XetUploadCommit (public wrapper) ────────────────────────────────────────

/// API for grouping related file uploads into a single atomic commit.
///
/// Obtain via [`XetSession::new_upload_commit`] — configure per-commit
/// auth on the returned [`AuthGroupBuilder`], then call
/// [`build`](AuthGroupBuilder::build) (async) or
/// [`build_blocking`](AuthGroupBuilder::build_blocking) (sync).
///
/// Enqueue files with [`start_upload_file`](Self::start_upload_file), stream
/// bytes with [`start_upload_stream`](Self::start_upload_stream), or upload raw
/// bytes with [`start_upload_bytes`](Self::start_upload_bytes) — transfers start
/// immediately in the background.
///
/// Poll progress with [`progress`](Self::progress), then call
/// [`commit`](Self::commit) (async) or [`commit_blocking`](Self::commit_blocking)
/// to wait for all uploads to finish and push metadata to the CAS server.
///
/// On wasm targets [`start_upload_file`](Self::start_upload_file) and the `_blocking`
/// variants are not available — see the module-level "WASM availability" note.
///
/// Per-file results are available via [`XetFileUpload::finalize_ingestion`] or
/// [`XetStreamUpload::finish`] at any time after ingestion completes —
/// you do not need to wait for [`commit`](Self::commit).
///
/// This type is cheaply clonable; all clones share the same underlying state.
///
/// # Errors
///
/// Methods return [`XetError::UserCancelled`] if the parent session has been
/// aborted, and [`XetError::AlreadyCompleted`] if [`commit`](Self::commit)
/// has already been called.
#[derive(Clone)]
pub struct XetUploadCommit {
    pub(super) inner: Arc<XetUploadCommitInner>,
    pub(super) task_runtime: Arc<TaskRuntime>,
}

impl XetUploadCommit {
    pub(super) async fn new(
        session: XetSession,
        task_runtime: Arc<TaskRuntime>,
        auth_options: AuthOptions,
    ) -> Result<Self, XetError> {
        let commit_id = UniqueId::new();
        let config = create_translator_config(&session, auth_options).await?;
        let upload_session = FileUploadSession::new(Arc::new(config)).await?;

        let inner = Arc::new(XetUploadCommitInner {
            commit_id,
            session,
            task_runtime: task_runtime.clone(),
            upload_session,
            file_handles: Mutex::new(Vec::new()),
            stream_handles: Mutex::new(Vec::new()),
        });

        Ok(Self { inner, task_runtime })
    }

    /// Unique identifier for this upload commit.
    pub fn id(&self) -> UniqueId {
        self.inner.commit_id
    }

    fn session(&self) -> &XetSession {
        &self.inner.session
    }

    /// Begin an incremental streaming upload.
    ///
    /// Returns an [`XetStreamUpload`] for writing data in chunks.  Call
    /// [`write`](XetStreamUpload::write) to feed bytes, then
    /// [`finish`](XetStreamUpload::finish) to finalise ingestion.
    /// **`finish` must be called before [`commit`](Self::commit)**, unless the stream is
    /// given up with [`abort`](XetStreamUpload::abort), which leaves it out of the commit.
    ///
    /// # Parameters
    ///
    /// - `tracking_name`: optional display name for progress and [`XetFileMetadata::tracking_name`].
    /// - `sha256`: SHA-256 handling policy for this file.
    pub fn start_upload_stream(
        &self,
        tracking_name: Option<String>,
        sha256: Sha256Policy,
    ) -> Result<XetStreamUpload, XetError> {
        info!(commit_id = %self.id(), name = ?tracking_name, "Upload stream");
        self.task_runtime
            .run_sync("start_upload_stream", || self.inner.start_upload_stream(tracking_name, sha256))
    }

    /// Same as [`start_upload_stream`](Self::start_upload_stream).
    #[deprecated(
        since = "1.9.0",
        note = "use `start_upload_stream`, which is synchronous and works in every runtime mode"
    )]
    pub async fn upload_stream(
        &self,
        tracking_name: Option<String>,
        sha256: Sha256Policy,
    ) -> Result<XetStreamUpload, XetError> {
        self.start_upload_stream(tracking_name, sha256)
    }

    /// Queue raw bytes for upload. The bytes are ingested in a background task.
    ///
    /// Returns a [`XetFileUpload`] whose
    /// [`finalize_ingestion`](XetFileUpload::finalize_ingestion) method yields
    /// per-file [`XetFileMetadata`] once ingestion completes.
    ///
    /// # Parameters
    ///
    /// - `bytes`: raw byte content to upload.
    /// - `sha256`: SHA-256 handling policy for this file.
    /// - `tracking_name`: optional display name for progress and telemetry.
    pub fn start_upload_bytes(
        &self,
        bytes: Vec<u8>,
        sha256: Sha256Policy,
        tracking_name: Option<String>,
    ) -> Result<XetFileUpload, XetError> {
        info!(
            commit_id = %self.id(),
            name = ?tracking_name,
            size = bytes.len(),
            "Upload bytes"
        );
        self.task_runtime
            .run_sync("start_upload_bytes", || self.inner.start_upload_bytes(bytes, sha256, tracking_name))
    }

    /// Same as [`start_upload_bytes`](Self::start_upload_bytes).
    #[deprecated(
        since = "1.9.0",
        note = "use `start_upload_bytes`, which is synchronous and works in every runtime mode"
    )]
    pub async fn upload_bytes(
        &self,
        bytes: Vec<u8>,
        sha256: Sha256Policy,
        tracking_name: Option<String>,
    ) -> Result<XetFileUpload, XetError> {
        self.start_upload_bytes(bytes, sha256, tracking_name)
    }

    /// Return a snapshot of aggregate progress for every queued upload.
    pub fn progress(&self) -> GroupProgressReport {
        self.inner.progress()
    }

    pub fn status(&self) -> Result<XetTaskState, XetError> {
        self.task_runtime.status()
    }

    /// Return `(task_id, file_path, progress)` for every queued file upload.
    ///
    /// `file_path` is `Some` for path/bytes uploads and `None` for stream uploads.
    /// `progress` is `None` if the upload has not started reporting yet.
    /// Used for display and diagnostics (e.g. `__repr__`).
    pub fn active_upload_info(&self) -> Vec<(UniqueId, Option<PathBuf>, Option<ItemProgressReport>)> {
        self.inner
            .file_handles
            .lock()
            .map(|handles| handles.iter().map(|h| (h.task_id(), h.file_path(), h.progress())).collect())
            .unwrap_or_default()
    }

    /// Wait for all uploads to complete and push metadata to the CAS server.
    ///
    /// Returns a [`XetCommitReport`] with aggregate dedup metrics, progress,
    /// and per-file [`XetFileMetadata`].  Subsequent calls return
    /// [`XetError::AlreadyCompleted`].
    pub async fn commit(&self) -> Result<XetCommitReport, XetError> {
        info!(commit_id = %self.id(), "Commit starting");
        let inner = Arc::clone(&self.inner);
        self.task_runtime
            .bridge_async_finalizing("commit", false, async move { inner.commit().await })
            .await
    }

    /// Returns `true` if [`commit`](Self::commit) has completed.
    #[cfg(test)]
    fn is_committed(&self) -> bool {
        matches!(self.inner.task_runtime.status(), Ok(XetTaskState::Completed))
    }

    /// Cancel all active uploads in this commit.
    pub fn abort(&self) -> Result<(), XetError> {
        info!(commit_id = %self.id(), "Commit abort");
        self.inner.abort()
    }
}

// Native upload paths — require std::path::PathBuf and the multi-threaded
// sync bridge; have no wasm equivalents.
#[cfg(not(target_family = "wasm"))]
impl XetUploadCommit {
    /// Queue a file for upload from a path on disk.
    ///
    /// The file is read in a background task. Returns a [`XetFileUpload`]
    /// whose [`finalize_ingestion`](XetFileUpload::finalize_ingestion) method yields per-file
    /// [`XetFileMetadata`] once ingestion completes.
    ///
    /// # Parameters
    ///
    /// - `file_path`: path to the file. Resolved to an absolute path so the upload is unaffected by later
    ///   working-directory changes.
    /// - `sha256`: SHA-256 handling policy for this file.
    pub fn start_upload_file(&self, file_path: PathBuf, sha256: Sha256Policy) -> Result<XetFileUpload, XetError> {
        info!(commit_id = %self.id(), path = ?file_path, "Upload from path");
        self.task_runtime
            .run_sync("start_upload_file", || self.inner.start_upload_file(file_path, sha256))
    }

    /// Same as [`start_upload_file`](Self::start_upload_file).
    #[deprecated(
        since = "1.9.0",
        note = "use `start_upload_file`, which is synchronous and works in every runtime mode"
    )]
    pub async fn upload_from_path(&self, file_path: PathBuf, sha256: Sha256Policy) -> Result<XetFileUpload, XetError> {
        self.start_upload_file(file_path, sha256)
    }

    /// Same as [`start_upload_file`](Self::start_upload_file).
    #[deprecated(
        since = "1.9.0",
        note = "use `start_upload_file`, which does not block and works in every runtime mode"
    )]
    pub fn upload_from_path_blocking(
        &self,
        file_path: PathBuf,
        sha256: Sha256Policy,
    ) -> Result<XetFileUpload, XetError> {
        self.start_upload_file(file_path, sha256)
    }

    /// Same as [`start_upload_stream`](Self::start_upload_stream).
    #[deprecated(
        since = "1.9.0",
        note = "use `start_upload_stream`, which does not block and works in every runtime mode"
    )]
    pub fn upload_stream_blocking(
        &self,
        tracking_name: Option<String>,
        sha256: Sha256Policy,
    ) -> Result<XetStreamUpload, XetError> {
        self.start_upload_stream(tracking_name, sha256)
    }

    /// Same as [`start_upload_bytes`](Self::start_upload_bytes).
    #[deprecated(
        since = "1.9.0",
        note = "use `start_upload_bytes`, which does not block and works in every runtime mode"
    )]
    pub fn upload_bytes_blocking(
        &self,
        bytes: Vec<u8>,
        sha256: Sha256Policy,
        tracking_name: Option<String>,
    ) -> Result<XetFileUpload, XetError> {
        self.start_upload_bytes(bytes, sha256, tracking_name)
    }

    /// Blocking version of [`commit`](Self::commit).
    ///
    /// Waits for all uploads to complete and pushes metadata to the CAS
    /// server.  Returns a [`XetCommitReport`].
    ///
    /// # Panics
    ///
    /// Panics if called from within a tokio async runtime.
    pub fn commit_blocking(&self) -> Result<XetCommitReport, XetError> {
        info!(commit_id = %self.id(), "Commit starting");
        let inner = Arc::clone(&self.inner);
        self.task_runtime
            .bridge_sync_finalizing("commit_blocking", false, async move { inner.commit().await })
    }
}

#[cfg(test)]
#[cfg(not(target_family = "wasm"))]
mod tests {
    use std::path::PathBuf;
    use std::sync::mpsc;
    use std::time::Duration;

    use tempfile::tempdir;
    use xet_runtime::core::RuntimeMode;

    use super::super::session::XetSessionBuilder;
    use super::*;

    // Regression test - see `test_utils::stack_regression` for why this runs in a child
    // process. Covers the `AuthGroupBuilder<XetUploadCommit>` instantiation, a separate
    // monomorphization from the one in `download_stream_group.rs`.
    #[test]
    fn build_survives_small_stack_upload_commit() {
        crate::xet_session::test_utils::stack_regression::run(
            &crate::xet_session::test_utils::stack_regression::test_path(
                module_path!(),
                "build_survives_small_stack_upload_commit",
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
                            .new_upload_commit()
                            .unwrap()
                            .with_endpoint(&endpoint)
                            .build()
                            .await
                            .unwrap();
                    });
            },
        );
    }

    // ── Mutex guard / concurrency test ───────────────────────────────────────

    #[test]
    fn test_commit_blocked_while_upload_registration_holds_state_lock() -> Result<(), Box<dyn std::error::Error>> {
        let temp = tempdir()?;
        let cas_path = temp.path().join("cas");
        let endpoint = format!("local://{}", cas_path.display());
        let session = XetSessionBuilder::new().build()?;
        let runtime = session.inner.ctx.runtime.clone();
        let commit = session.new_upload_commit()?.with_endpoint(&endpoint).build_blocking()?;
        let commit_for_thread = commit.clone();
        let runtime_for_thread = runtime.clone();

        let guard = commit.inner.file_handles.lock().unwrap();

        let (done_tx, done_rx) = mpsc::channel::<()>();
        let join_handle = std::thread::spawn(move || {
            let _ = runtime_for_thread.external_run_async_task(async move { commit_for_thread.commit().await });
            let _ = done_tx.send(());
        });

        std::thread::sleep(Duration::from_millis(50));
        assert!(done_rx.try_recv().is_err());

        drop(guard);

        assert!(done_rx.recv_timeout(Duration::from_secs(5)).is_ok());
        let _ = join_handle.join();
        Ok(())
    }

    // ── Identity ─────────────────────────────────────────────────────────────

    #[tokio::test(flavor = "multi_thread")]
    async fn test_commit_has_unique_id() {
        let session = XetSessionBuilder::new().build().unwrap();
        let c1 = session.new_upload_commit().unwrap().build().await.unwrap();
        let c2 = session.new_upload_commit().unwrap().build().await.unwrap();
        assert_ne!(c1.id(), c2.id());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_commit_clone_shares_id() {
        let session = XetSessionBuilder::new().build().unwrap();
        let commit = session.new_upload_commit().unwrap().build().await.unwrap();
        let commit2 = commit.clone();
        assert_eq!(commit.id(), commit2.id());
    }

    // ── Initial state ────────────────────────────────────────────────────────

    #[tokio::test(flavor = "multi_thread")]
    async fn test_progress_empty_initially() {
        let session = XetSessionBuilder::new().build().unwrap();
        let commit = session.new_upload_commit().unwrap().build().await.unwrap();
        let report = commit.progress();
        assert_eq!(report.total_bytes, 0);
        assert_eq!(report.total_bytes_completed, 0);
    }

    // ── Commit lifecycle ─────────────────────────────────────────────────────

    #[tokio::test(flavor = "multi_thread")]
    async fn test_commit_empty_succeeds() {
        let session = XetSessionBuilder::new().build().unwrap();
        session
            .new_upload_commit()
            .unwrap()
            .build()
            .await
            .unwrap()
            .commit()
            .await
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_commit_marks_as_committed() {
        let session = XetSessionBuilder::new().build().unwrap();
        let commit = session.new_upload_commit().unwrap().build().await.unwrap();
        let commit_clone = commit.clone();
        commit.commit().await.unwrap();
        assert!(commit_clone.is_committed());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_second_commit_fails() {
        let session = XetSessionBuilder::new().build().unwrap();
        let c1 = session.new_upload_commit().unwrap().build().await.unwrap();
        let c2 = c1.clone();
        c1.commit().await.unwrap();
        let err = c2.commit().await.unwrap_err();
        assert!(matches!(err, XetError::AlreadyCompleted | XetError::Internal(_)));
    }

    // ── Session-abort guards ─────────────────────────────────────────────────

    #[tokio::test(flavor = "multi_thread")]
    async fn test_upload_file_on_aborted_session_returns_error() {
        let session = XetSessionBuilder::new().build().unwrap();
        let commit = session.new_upload_commit().unwrap().build().await.unwrap();
        session.abort().unwrap();
        let err = commit
            .start_upload_file(PathBuf::from("nonexistent.bin"), Sha256Policy::Compute)
            .unwrap_err();
        assert!(matches!(err, XetError::UserCancelled(_)));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_upload_bytes_on_aborted_session_returns_error() {
        let session = XetSessionBuilder::new().build().unwrap();
        let commit = session.new_upload_commit().unwrap().build().await.unwrap();
        session.abort().unwrap();
        let err = commit
            .start_upload_bytes(b"data".to_vec(), Sha256Policy::Compute, Some("bytes 1".into()))
            .unwrap_err();
        assert!(matches!(err, XetError::UserCancelled(_)));
    }

    // ── Post-commit guards (AlreadyCompleted) ────────────────────────────────

    #[tokio::test(flavor = "multi_thread")]
    async fn test_upload_from_path_after_commit_fails() {
        let session = XetSessionBuilder::new().build().unwrap();
        let c1 = session.new_upload_commit().unwrap().build().await.unwrap();
        let c2 = c1.clone();
        c1.commit().await.unwrap();
        let err = c2
            .start_upload_file(PathBuf::from("any.bin"), Sha256Policy::Compute)
            .unwrap_err();
        assert!(matches!(err, XetError::AlreadyCompleted));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_upload_bytes_after_commit_fails() {
        let session = XetSessionBuilder::new().build().unwrap();
        let c1 = session.new_upload_commit().unwrap().build().await.unwrap();
        let c2 = c1.clone();
        c1.commit().await.unwrap();
        let err = c2
            .start_upload_bytes(b"hello".to_vec(), Sha256Policy::Compute, None)
            .unwrap_err();
        assert!(matches!(err, XetError::AlreadyCompleted));
    }

    // ── API coverage & abort ─────────────────────────────────────────────────

    #[tokio::test(flavor = "multi_thread")]
    async fn test_upload_file_returns_stream_handle() {
        let session = XetSessionBuilder::new().build().unwrap();
        let commit = session.new_upload_commit().unwrap().build().await.unwrap();
        let handle = commit
            .start_upload_stream(Some("stream.bin".into()), Sha256Policy::Compute)
            .unwrap();
        assert!(handle.try_finish().is_none());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_abort_cancels_tracked_uploads() {
        let session = XetSessionBuilder::new().build().unwrap();
        let commit = session.new_upload_commit().unwrap().build().await.unwrap();
        let handle = commit
            .start_upload_bytes(b"data".to_vec(), Sha256Policy::Compute, None)
            .unwrap();
        commit.abort().unwrap();
        assert!(commit.inner.file_handles.lock().unwrap().is_empty());
        let result = handle.finalize_ingestion().await;
        assert!(result.is_err());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_abort_while_state_lock_held_still_drains_tasks() {
        let session = XetSessionBuilder::new().build().unwrap();
        let commit = session.new_upload_commit().unwrap().build().await.unwrap();
        let _handle = commit
            .start_upload_bytes(b"data".to_vec(), Sha256Policy::Compute, None)
            .unwrap();

        commit.abort().unwrap();
        assert!(matches!(commit.inner.task_runtime.status().unwrap(), XetTaskState::UserCancelled));

        assert!(commit.inner.file_handles.lock().unwrap().is_empty());
    }

    // ── Independence ─────────────────────────────────────────────────────────

    #[tokio::test(flavor = "multi_thread")]
    async fn test_two_commits_are_independent() {
        let session = XetSessionBuilder::new().build().unwrap();
        let c1 = session.new_upload_commit().unwrap().build().await.unwrap();
        let c2 = session.new_upload_commit().unwrap().build().await.unwrap();
        c1.commit().await.unwrap();
        assert!(!c2.is_committed());
    }

    // ── Round-trip tests ─────────────────────────────────────────────────────

    #[tokio::test(flavor = "multi_thread")]
    async fn test_upload_bytes_round_trip() {
        let temp = tempdir().unwrap();
        let session = XetSessionBuilder::new().build().unwrap();
        let endpoint = format!("local://{}", temp.path().join("cas").display());
        let data = b"Hello, upload commit round-trip!";
        let commit = session
            .new_upload_commit()
            .unwrap()
            .with_endpoint(&endpoint)
            .build()
            .await
            .unwrap();
        let task_handle = commit
            .start_upload_bytes(data.to_vec(), Sha256Policy::Compute, Some("hello.bin".into()))
            .unwrap();

        commit.commit().await.unwrap();

        let meta = task_handle.try_finish().unwrap();
        assert_eq!(meta.xet_info.file_size, Some(data.len() as u64));
        assert!(!meta.xet_info.hash.is_empty());
        assert!(meta.xet_info.sha256.is_some());
        assert_eq!(meta.xet_info.sha256.as_deref().unwrap().len(), 64);
        assert_eq!(meta.tracking_name.as_deref(), Some("hello.bin"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_upload_bytes_task_id_matches_progress() {
        let temp = tempdir().unwrap();
        let session = XetSessionBuilder::new().build().unwrap();
        let endpoint = format!("local://{}", temp.path().join("cas").display());
        let commit = session
            .new_upload_commit()
            .unwrap()
            .with_endpoint(&endpoint)
            .build()
            .await
            .unwrap();

        let handle = commit
            .start_upload_bytes(b"id-match".to_vec(), Sha256Policy::Compute, Some("id.bin".into()))
            .unwrap();

        for _ in 0..50 {
            if handle.progress().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        assert!(handle.progress().is_some());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_upload_handle_file_path_none_for_bytes_upload() {
        let temp = tempdir().unwrap();
        let session = XetSessionBuilder::new().build().unwrap();
        let endpoint = format!("local://{}", temp.path().join("cas").display());
        let commit = session
            .new_upload_commit()
            .unwrap()
            .with_endpoint(&endpoint)
            .build()
            .await
            .unwrap();
        let handle = commit
            .start_upload_bytes(b"no-path".to_vec(), Sha256Policy::Compute, Some("bytes.bin".into()))
            .unwrap();
        assert_eq!(handle.file_path(), None);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_upload_from_path_round_trip() {
        let temp = tempdir().unwrap();
        let session = XetSessionBuilder::new().build().unwrap();
        let endpoint = format!("local://{}", temp.path().join("cas").display());
        let src = temp.path().join("data.bin");
        let data = b"file path upload content";
        std::fs::write(&src, data).unwrap();
        let commit = session
            .new_upload_commit()
            .unwrap()
            .with_endpoint(&endpoint)
            .build()
            .await
            .unwrap();
        let handle = commit.start_upload_file(src, Sha256Policy::Compute).unwrap();
        commit.commit().await.unwrap();
        let meta = handle.try_finish().unwrap();
        assert_eq!(meta.xet_info.file_size, Some(data.len() as u64));
        assert!(!meta.xet_info.hash.is_empty());
        assert!(meta.xet_info.sha256.is_some());
        assert_eq!(meta.xet_info.sha256.as_deref().unwrap().len(), 64);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_upload_handle_file_path_for_path_upload() {
        let temp = tempdir().unwrap();
        let session = XetSessionBuilder::new().build().unwrap();
        let endpoint = format!("local://{}", temp.path().join("cas").display());
        let src = temp.path().join("path_meta.bin");
        std::fs::write(&src, b"path metadata").unwrap();
        let absolute = std::path::absolute(&src).unwrap();
        let commit = session
            .new_upload_commit()
            .unwrap()
            .with_endpoint(&endpoint)
            .build()
            .await
            .unwrap();
        let handle = commit.start_upload_file(src, Sha256Policy::Compute).unwrap();
        assert_eq!(handle.file_path(), Some(absolute));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_upload_bytes_sha256_policy_metadata() {
        let temp = tempdir().unwrap();
        let session = XetSessionBuilder::new().build().unwrap();
        let endpoint = format!("local://{}", temp.path().join("cas").display());
        let commit = session
            .new_upload_commit()
            .unwrap()
            .with_endpoint(&endpoint)
            .build()
            .await
            .unwrap();
        let provided_sha256 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string();

        let compute_handle = commit
            .start_upload_bytes(b"compute".to_vec(), Sha256Policy::Compute, Some("compute.bin".into()))
            .unwrap();
        let provided_handle = commit
            .start_upload_bytes(
                b"provided".to_vec(),
                Sha256Policy::from_hex(&provided_sha256),
                Some("provided.bin".into()),
            )
            .unwrap();
        let skip_handle = commit
            .start_upload_bytes(b"skip".to_vec(), Sha256Policy::Skip, Some("skip.bin".into()))
            .unwrap();

        commit.commit().await.unwrap();

        let compute_meta = compute_handle.try_finish().unwrap();
        assert!(compute_meta.xet_info.sha256.is_some());
        assert_eq!(compute_meta.xet_info.sha256.as_deref().unwrap().len(), 64);

        let provided_meta = provided_handle.try_finish().unwrap();
        assert_eq!(provided_meta.xet_info.sha256.as_deref(), Some(provided_sha256.as_str()));

        let skip_meta = skip_handle.try_finish().unwrap();
        assert!(skip_meta.xet_info.sha256.is_none());
    }

    // ── finish() before and after commit ─────────────────────────────────────

    #[tokio::test(flavor = "multi_thread")]
    async fn test_finish_returns_result_before_commit() {
        let temp = tempdir().unwrap();
        let session = XetSessionBuilder::new().build().unwrap();
        let endpoint = format!("local://{}", temp.path().join("cas").display());
        let data = b"finish before commit";
        let commit = session
            .new_upload_commit()
            .unwrap()
            .with_endpoint(&endpoint)
            .build()
            .await
            .unwrap();
        let handle = commit
            .start_upload_bytes(data.to_vec(), Sha256Policy::Compute, Some("early.bin".into()))
            .unwrap();
        let meta = handle.finalize_ingestion().await.unwrap();
        assert_eq!(meta.xet_info.file_size, Some(data.len() as u64));
        commit.commit().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_finish_second_call_returns_cached_result() {
        let temp = tempdir().unwrap();
        let session = XetSessionBuilder::new().build().unwrap();
        let endpoint = format!("local://{}", temp.path().join("cas").display());
        let commit = session
            .new_upload_commit()
            .unwrap()
            .with_endpoint(&endpoint)
            .build()
            .await
            .unwrap();
        let handle = commit
            .start_upload_bytes(b"idem".to_vec(), Sha256Policy::Compute, None)
            .unwrap();
        let meta1 = handle.finalize_ingestion().await.unwrap();
        let meta2 = handle.finalize_ingestion().await.unwrap();
        assert_eq!(meta1.xet_info.hash, meta2.xet_info.hash);
        let cached = handle.try_finish().unwrap();
        assert_eq!(meta1.xet_info.hash, cached.xet_info.hash);
        commit.commit().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_finish_includes_dedup_metrics() {
        let temp = tempdir().unwrap();
        let session = XetSessionBuilder::new().build().unwrap();
        let endpoint = format!("local://{}", temp.path().join("cas").display());
        let data = b"dedup metrics check";
        let commit = session
            .new_upload_commit()
            .unwrap()
            .with_endpoint(&endpoint)
            .build()
            .await
            .unwrap();
        let handle = commit.start_upload_bytes(data.to_vec(), Sha256Policy::Compute, None).unwrap();
        let meta = handle.finalize_ingestion().await.unwrap();
        assert_eq!(meta.dedup_metrics.total_bytes, data.len() as u64);
        commit.commit().await.unwrap();
    }

    // ── Streaming upload ─────────────────────────────────────────────────────

    #[tokio::test(flavor = "multi_thread")]
    async fn test_upload_streaming_round_trip() {
        let temp = tempdir().unwrap();
        let session = XetSessionBuilder::new().build().unwrap();
        let endpoint = format!("local://{}", temp.path().join("cas").display());
        let data = b"streamed upload bytes";
        let commit = session
            .new_upload_commit()
            .unwrap()
            .with_endpoint(&endpoint)
            .build()
            .await
            .unwrap();
        let handle = commit
            .start_upload_stream(Some("stream.bin".into()), Sha256Policy::Compute)
            .unwrap();
        handle.write(&data[..]).await.unwrap();
        let meta = handle.finish().await.unwrap();
        assert_eq!(meta.xet_info.file_size, Some(data.len() as u64));
        assert!(!meta.xet_info.hash.is_empty());
        assert_eq!(meta.tracking_name.as_deref(), Some("stream.bin"));
        commit.commit().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_commit_errors_when_stream_not_finished() {
        let temp = tempdir().unwrap();
        let session = XetSessionBuilder::new().build().unwrap();
        let endpoint = format!("local://{}", temp.path().join("cas").display());
        let commit = session
            .new_upload_commit()
            .unwrap()
            .with_endpoint(&endpoint)
            .build()
            .await
            .unwrap();
        let handle = commit
            .start_upload_stream(Some("unfinished.bin".into()), Sha256Policy::Compute)
            .unwrap();
        handle.write(&b"partial data"[..]).await.unwrap();
        let err = commit.commit().await.unwrap_err();
        assert!(matches!(err, XetError::Internal(_)));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_stream_finish_second_call_is_already_completed() {
        let temp = tempdir().unwrap();
        let session = XetSessionBuilder::new().build().unwrap();
        let endpoint = format!("local://{}", temp.path().join("cas").display());
        let commit = session
            .new_upload_commit()
            .unwrap()
            .with_endpoint(&endpoint)
            .build()
            .await
            .unwrap();
        let handle = commit
            .start_upload_stream(Some("idem.bin".into()), Sha256Policy::Compute)
            .unwrap();
        handle.write(&b"idem"[..]).await.unwrap();
        let meta1 = handle.finish().await.unwrap();
        let err = handle.finish().await.unwrap_err();
        assert!(matches!(err, XetError::AlreadyCompleted));
        let meta2 = handle.try_finish().unwrap();
        assert_eq!(meta1.xet_info.hash, meta2.xet_info.hash);
        commit.commit().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_stream_write_after_finish_errors() {
        let temp = tempdir().unwrap();
        let session = XetSessionBuilder::new().build().unwrap();
        let endpoint = format!("local://{}", temp.path().join("cas").display());
        let commit = session
            .new_upload_commit()
            .unwrap()
            .with_endpoint(&endpoint)
            .build()
            .await
            .unwrap();
        let handle = commit
            .start_upload_stream(Some("done.bin".into()), Sha256Policy::Compute)
            .unwrap();
        handle.write(&b"done"[..]).await.unwrap();
        handle.finish().await.unwrap();
        let err = handle.write(&b"more"[..]).await.unwrap_err();
        assert!(matches!(err, XetError::AlreadyCompleted));
        commit.commit().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_stream_abort_prevents_further_writes() {
        let session = XetSessionBuilder::new().build().unwrap();
        let commit = session.new_upload_commit().unwrap().build().await.unwrap();
        let handle = commit
            .start_upload_stream(Some("abort.bin".into()), Sha256Policy::Compute)
            .unwrap();
        handle.abort();
        let err = handle.write(&b"data"[..]).await.unwrap_err();
        assert!(matches!(err, XetError::UserCancelled(_)));
        let result = handle.finish().await;
        assert!(result.is_err());
    }

    /// Commit backed by a local CAS under `temp`.
    async fn new_local_commit(temp: &tempfile::TempDir) -> XetUploadCommit {
        let session = XetSessionBuilder::new()
            .with_cache_dir(temp.path().join("cache"))
            .build()
            .unwrap();
        session
            .new_upload_commit()
            .unwrap()
            .with_endpoint(format!("local://{}", temp.path().join("cas").display()))
            .build()
            .await
            .unwrap()
    }

    #[tokio::test(flavor = "multi_thread")]
    // Aborted streams, written to or not, are left out of the commit; finished uploads are kept.
    async fn test_commit_succeeds_after_aborted_stream_retry() {
        let temp = tempdir().unwrap();
        let commit = new_local_commit(&temp).await;

        let text1 = b"keep me";
        let kept = commit.start_upload_bytes(text1.into(), Sha256Policy::Skip, None).unwrap();
        commit.start_upload_stream(None, Sha256Policy::Skip).unwrap().abort();

        let aborted = commit.start_upload_stream(None, Sha256Policy::Skip).unwrap();
        aborted.write(&b"partial"[..]).await.unwrap();
        aborted.abort();

        let text2 = b"complete";
        let retry = commit.start_upload_stream(None, Sha256Policy::Skip).unwrap();
        retry.write(&text2[..]).await.unwrap();
        retry.finish().await.unwrap();

        let report = commit.commit().await.unwrap();
        assert_eq!(report.uploads.len(), 2);
        assert!(report.uploads.contains_key(&kept.task_id()));
        assert!(report.uploads.contains_key(&retry.task_id()));
        let expected_total = text1.len() as u64 + text2.len() as u64;
        assert_eq!(
            (report.progress.total_bytes_completed, report.progress.total_bytes),
            (expected_total, expected_total)
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    // A stream whose write failed is in the `Error` state; aborting it must still leave it out
    // of the commit instead of blocking the commit forever.
    async fn test_commit_succeeds_after_failed_stream_is_aborted() {
        let temp = tempdir().unwrap();
        let commit = new_local_commit(&temp).await;

        let failed = commit.start_upload_stream(None, Sha256Policy::Skip).unwrap();
        failed.write(&b"111"[..]).await.unwrap();
        // Make the next write fail by hiding the cleaner, then restore it for commit to clean up.
        let cleaner = failed.inner.cleaner.lock().await.take();
        assert!(failed.write(&b"2222"[..]).await.is_err());
        assert!(matches!(failed.status().unwrap(), XetTaskState::Error(_)));
        *failed.inner.cleaner.lock().await = cleaner;
        failed.abort();

        let retry = commit.start_upload_stream(None, Sha256Policy::Skip).unwrap();
        retry.write(&b"33333"[..]).await.unwrap();
        retry.finish().await.unwrap();

        let report = commit.commit().await.unwrap();
        assert_eq!(report.uploads.len(), 1);
        assert!(report.uploads.contains_key(&retry.task_id()));
        assert_eq!((report.progress.total_bytes_completed, report.progress.total_bytes), (5, 5));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_stream_abort_does_not_interrupt_finish() {
        let temp = tempdir().unwrap();
        let commit = new_local_commit(&temp).await;
        let stream = commit.start_upload_stream(None, Sha256Policy::Skip).unwrap();
        stream.write(&b"keep this file"[..]).await.unwrap();

        // Block finish after it enters `Finalizing` but before it takes the cleaner.
        let guard = stream.inner.cleaner.lock().await;
        let finishing = stream.clone();
        let task = tokio::spawn(async move { finishing.finish().await });
        tokio::time::timeout(Duration::from_secs(5), async {
            while stream.status().unwrap() != XetTaskState::Finalizing {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        stream.abort();
        assert_eq!(stream.status().unwrap(), XetTaskState::Finalizing);
        drop(guard);
        let metadata = task.await.unwrap().unwrap();

        let report = commit.commit().await.unwrap();
        assert_eq!(report.uploads[&stream.task_id()].xet_info.hash, metadata.xet_info.hash);
    }

    // ── Multiple files ───────────────────────────────────────────────────────

    #[tokio::test(flavor = "multi_thread")]
    async fn test_upload_multiple_files_in_one_commit() {
        let temp = tempdir().unwrap();
        let session = XetSessionBuilder::new().build().unwrap();
        let endpoint = format!("local://{}", temp.path().join("cas").display());
        let commit = session
            .new_upload_commit()
            .unwrap()
            .with_endpoint(&endpoint)
            .build()
            .await
            .unwrap();
        let h1 = commit
            .start_upload_bytes(b"file one".to_vec(), Sha256Policy::Compute, Some("a.bin".into()))
            .unwrap();
        let h2 = commit
            .start_upload_bytes(b"file two".to_vec(), Sha256Policy::Compute, Some("b.bin".into()))
            .unwrap();
        let h3 = commit
            .start_upload_bytes(b"file three".to_vec(), Sha256Policy::Compute, Some("c.bin".into()))
            .unwrap();
        commit.commit().await.unwrap();
        assert!(h1.finalize_ingestion().await.is_ok());
        assert!(h2.finalize_ingestion().await.is_ok());
        assert!(h3.finalize_ingestion().await.is_ok());
    }

    // ── Progress ─────────────────────────────────────────────────────────────

    #[tokio::test(flavor = "multi_thread")]
    async fn test_upload_progress_reflects_bytes_after_commit() {
        let temp = tempdir().unwrap();
        let session = XetSessionBuilder::new().build().unwrap();
        let endpoint = format!("local://{}", temp.path().join("cas").display());
        let data = b"progress tracking upload data";
        let commit = session
            .new_upload_commit()
            .unwrap()
            .with_endpoint(&endpoint)
            .build()
            .await
            .unwrap();
        let progress_observer = commit.clone();
        commit
            .start_upload_bytes(data.to_vec(), Sha256Policy::Compute, Some("prog.bin".into()))
            .unwrap();
        commit.commit().await.unwrap();
        let report = progress_observer.progress();
        assert_eq!(report.total_bytes, data.len() as u64);
        assert_eq!(report.total_bytes_completed, data.len() as u64);
        assert_eq!(report.total_transfer_bytes, report.total_transfer_bytes_completed);
        assert!(report.total_transfer_bytes_completed <= data.len() as u64);
    }

    // ── Non-tokio executor (Owned-mode bridge) ────────────────────────────────

    #[test]
    fn test_async_bridge_works_from_futures_executor() {
        let temp = tempdir().unwrap();

        let endpoint = format!("local://{}", temp.path().join("cas").display());
        futures::executor::block_on(async {
            let session = XetSessionBuilder::new().build().unwrap();
            assert_eq!(session.inner.ctx.runtime.mode(), RuntimeMode::Owned);

            let data = b"hello from non-tokio executor";
            let commit = session
                .new_upload_commit()
                .unwrap()
                .with_endpoint(&endpoint)
                .build()
                .await
                .unwrap();
            let handle = commit
                .start_upload_bytes(data.to_vec(), Sha256Policy::Compute, Some("test.bin".into()))
                .unwrap();
            commit.commit().await.unwrap();

            let meta = handle.try_finish().unwrap();
            assert_eq!(meta.xet_info.file_size, Some(data.len() as u64));
        });
    }

    #[test]
    fn test_async_bridge_works_from_smol_executor() {
        let temp = tempdir().unwrap();

        let endpoint = format!("local://{}", temp.path().join("cas").display());
        smol::block_on(async {
            let session = XetSessionBuilder::new().build().unwrap();
            assert_eq!(session.inner.ctx.runtime.mode(), RuntimeMode::Owned);

            let data = b"hello from smol executor";
            let commit = session
                .new_upload_commit()
                .unwrap()
                .with_endpoint(&endpoint)
                .build()
                .await
                .unwrap();
            let handle = commit
                .start_upload_bytes(data.to_vec(), Sha256Policy::Compute, Some("test.bin".into()))
                .unwrap();
            commit.commit().await.unwrap();

            let meta = handle.try_finish().unwrap();
            assert_eq!(meta.xet_info.file_size, Some(data.len() as u64));
        });
    }

    // ── Blocking API tests ────────────────────────────────────────────────────

    #[test]
    fn test_blocking_upload_bytes_round_trip() -> Result<(), Box<dyn std::error::Error>> {
        let temp = tempdir()?;
        let session = XetSessionBuilder::new().build()?;
        let endpoint = format!("local://{}", temp.path().join("cas").display());
        let data = b"Hello, upload commit round-trip!";
        let commit = session.new_upload_commit()?.with_endpoint(&endpoint).build_blocking()?;
        let task_handle = commit.start_upload_bytes(data.to_vec(), Sha256Policy::Compute, Some("hello.bin".into()))?;
        let results = commit.commit_blocking()?;
        assert_eq!(results.uploads.len(), 1);
        let meta = results.uploads.get(&task_handle.task_id()).unwrap();
        assert_eq!(meta.xet_info.file_size, Some(data.len() as u64));
        assert!(!meta.xet_info.hash.is_empty());
        Ok(())
    }

    #[test]
    fn test_blocking_upload_from_path_round_trip() -> Result<(), Box<dyn std::error::Error>> {
        let temp = tempdir()?;
        let session = XetSessionBuilder::new().build()?;
        let endpoint = format!("local://{}", temp.path().join("cas").display());
        let src = temp.path().join("data.bin");
        let data = b"file path upload content";
        std::fs::write(&src, data)?;
        let commit = session.new_upload_commit()?.with_endpoint(&endpoint).build_blocking()?;
        let handle = commit.start_upload_file(src, Sha256Policy::Compute)?;
        commit.commit_blocking()?;
        let meta = handle.try_finish().unwrap();
        assert_eq!(meta.xet_info.file_size, Some(data.len() as u64));
        assert!(!meta.xet_info.hash.is_empty());
        assert!(meta.xet_info.sha256.is_some());
        Ok(())
    }

    #[test]
    fn test_blocking_upload_result_access_patterns() -> Result<(), Box<dyn std::error::Error>> {
        let temp = tempdir()?;
        let session = XetSessionBuilder::new().build()?;
        let endpoint = format!("local://{}", temp.path().join("cas").display());
        let data = b"result access patterns";
        let src = temp.path().join("data.bin");
        std::fs::write(&src, data)?;
        let commit = session.new_upload_commit()?.with_endpoint(&endpoint).build_blocking()?;
        let handle = commit.start_upload_file(src, Sha256Policy::Compute)?;

        // Before commit, per-task result is not available yet.
        assert!(handle.try_finish().is_none());

        let results = commit.commit_blocking()?;

        // Result should be available in the commit map by task id.
        let map_result = results
            .uploads
            .get(&handle.task_id())
            .expect("task_id must be present in results");
        assert_eq!(map_result.xet_info.file_size, Some(data.len() as u64));

        // Result should also be available via the task handle.
        let handle_result = handle.try_finish().expect("result must be set after commit");
        assert_eq!(handle_result.xet_info.file_size, Some(data.len() as u64));
        Ok(())
    }

    #[test]
    fn test_blocking_upload_streaming_round_trip() -> Result<(), Box<dyn std::error::Error>> {
        let temp = tempdir()?;
        let session = XetSessionBuilder::new().build()?;
        let endpoint = format!("local://{}", temp.path().join("cas").display());
        let data = b"streamed upload bytes";
        let commit = session.new_upload_commit()?.with_endpoint(&endpoint).build_blocking()?;
        let stream = commit.start_upload_stream(Some("stream.bin".into()), Sha256Policy::Compute)?;
        stream.write_blocking(data.to_vec())?;
        let meta = stream.finish_blocking()?;
        let results = commit.commit_blocking()?;
        assert_eq!(results.uploads.len(), 1);
        assert_eq!(meta.xet_info.file_size, Some(data.len() as u64));
        assert!(!meta.xet_info.hash.is_empty());
        Ok(())
    }

    #[test]
    fn test_blocking_upload_multiple_files_in_one_commit() -> Result<(), Box<dyn std::error::Error>> {
        let temp = tempdir()?;
        let session = XetSessionBuilder::new().build()?;
        let endpoint = format!("local://{}", temp.path().join("cas").display());
        let commit = session.new_upload_commit()?.with_endpoint(&endpoint).build_blocking()?;
        commit.start_upload_bytes(b"file one".to_vec(), Sha256Policy::Compute, Some("a.bin".into()))?;
        commit.start_upload_bytes(b"file two".to_vec(), Sha256Policy::Compute, Some("b.bin".into()))?;
        commit.start_upload_bytes(b"file three".to_vec(), Sha256Policy::Compute, Some("c.bin".into()))?;
        let results = commit.commit_blocking()?;
        assert_eq!(results.uploads.len(), 3);
        Ok(())
    }

    #[test]
    fn test_blocking_upload_progress_reflects_bytes_after_commit() -> Result<(), Box<dyn std::error::Error>> {
        let temp = tempdir()?;
        let session = XetSessionBuilder::new().build()?;
        let endpoint = format!("local://{}", temp.path().join("cas").display());
        let data = b"progress tracking upload data";
        let commit = session.new_upload_commit()?.with_endpoint(&endpoint).build_blocking()?;
        let progress_observer = commit.clone();
        commit.start_upload_bytes(data.to_vec(), Sha256Policy::Compute, Some("prog.bin".into()))?;
        commit.commit_blocking()?;
        let snapshot = progress_observer.progress();
        assert_eq!(snapshot.total_bytes, data.len() as u64);
        assert_eq!(snapshot.total_bytes_completed, data.len() as u64);
        assert_eq!(snapshot.total_transfer_bytes, snapshot.total_transfer_bytes_completed);
        assert!(snapshot.total_transfer_bytes_completed <= data.len() as u64);
        Ok(())
    }

    #[test]
    fn test_blocking_upload_file_returns_handle_without_status() -> Result<(), Box<dyn std::error::Error>> {
        let temp = tempdir()?;
        let session = XetSessionBuilder::new().build()?;
        let endpoint = format!("local://{}", temp.path().join("cas").display());
        let commit = session.new_upload_commit()?.with_endpoint(&endpoint).build_blocking()?;
        let handle = commit.start_upload_stream(Some("stream.bin".into()), Sha256Policy::Compute)?;
        assert!(handle.try_finish().is_none());
        Ok(())
    }

    fn assert_blocking_upload_round_trip<R>(run: R)
    where
        R: FnOnce(std::pin::Pin<Box<dyn std::future::Future<Output = ()>>>),
    {
        let temp = tempdir().unwrap();
        let session = XetSessionBuilder::new().build().unwrap();
        let endpoint = format!("local://{}", temp.path().join("cas").display());

        run(Box::pin(async move {
            let data = b"upload from smol executor";
            let commit = session
                .new_upload_commit()
                .unwrap()
                .with_endpoint(&endpoint)
                .build_blocking()
                .unwrap();
            let handle = commit
                .start_upload_bytes(data.to_vec(), Sha256Policy::Compute, Some("test.bin".into()))
                .unwrap();
            let results = commit.commit_blocking().unwrap();
            let meta = results.uploads.get(&handle.task_id()).unwrap();
            assert_eq!(meta.xet_info.file_size, Some(data.len() as u64));
            assert!(!meta.xet_info.hash.is_empty());
        }));
    }

    #[test]
    fn test_blocking_upload_round_trip_in_smol() {
        assert_blocking_upload_round_trip(|fut| smol::block_on(fut));
    }

    #[test]
    fn test_blocking_upload_round_trip_in_futures_executor() {
        assert_blocking_upload_round_trip(|fut| futures::executor::block_on(fut));
    }

    // ── RuntimeMode checks ────────────────────────────────────────────────────

    #[test]
    // The session is built inside `rt`, so it runs in External mode. The start_upload_* methods only spawn
    // on the session's runtime, so they can be called from a thread without a tokio context.
    fn test_start_upload_methods_in_external_mode_from_thread_without_tokio_context()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp = tempdir()?;
        let endpoint = format!("local://{}", temp.path().join("cas").display());
        let file_data = b"start_upload_file from a thread without a tokio context";
        let bytes_data = b"start_upload_bytes from a thread without a tokio context";
        let stream_data = b"start_upload_stream from a thread without a tokio context";
        let file_path = temp.path().join("file.bin");
        std::fs::write(&file_path, file_data)?;

        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build()?;
        let (_session, commit) = rt.block_on(async {
            let session = XetSessionBuilder::new().build()?;
            assert_eq!(session.inner.ctx.runtime.mode(), RuntimeMode::External);
            let commit = session.new_upload_commit()?.with_endpoint(&endpoint).build().await?;
            Ok::<_, XetError>((session, commit))
        })?;

        let (file, bytes, stream) = std::thread::scope(|s| {
            s.spawn(|| {
                assert!(tokio::runtime::Handle::try_current().is_err());
                Ok::<_, XetError>((
                    commit.start_upload_file(file_path, Sha256Policy::Compute)?,
                    commit.start_upload_bytes(bytes_data.to_vec(), Sha256Policy::Compute, None)?,
                    commit.start_upload_stream(None, Sha256Policy::Compute)?,
                ))
            })
            .join()
            .unwrap()
        })?;

        let report = rt.block_on(async {
            stream.write(stream_data.to_vec()).await?;
            stream.finish().await?;
            commit.commit().await
        })?;
        for (task_id, expected) in [
            (file.task_id(), &file_data[..]),
            (bytes.task_id(), &bytes_data[..]),
            (stream.task_id(), &stream_data[..]),
        ] {
            let meta = &report.uploads[&task_id];
            assert_eq!(meta.xet_info.file_size, Some(expected.len() as u64));
            assert!(!meta.xet_info.hash.is_empty());
        }
        Ok(())
    }

    // ── Owned mode inside another tokio runtime ──────────────────────────────

    #[test]
    // An Owned-mode session can queue uploads from inside another tokio runtime. The upload tasks run on
    // the session's runtime, so they complete after that other runtime is dropped.
    fn test_start_upload_methods_inside_foreign_tokio_runtime() -> Result<(), Box<dyn std::error::Error>> {
        let temp = tempdir()?;
        let endpoint = format!("local://{}", temp.path().join("cas").display());
        let file_data = b"start_upload_file inside a foreign tokio runtime";
        let bytes_data = b"start_upload_bytes inside a foreign tokio runtime";
        let stream_data = b"start_upload_stream inside a foreign tokio runtime";
        let file_path = temp.path().join("file.bin");
        std::fs::write(&file_path, file_data)?;

        let session = XetSessionBuilder::new().build()?;
        assert_eq!(session.inner.ctx.runtime.mode(), RuntimeMode::Owned);
        let commit = session.new_upload_commit()?.with_endpoint(&endpoint).build_blocking()?;
        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build()?;
        let (file, bytes, stream) = rt.block_on(async {
            Ok::<_, XetError>((
                commit.start_upload_file(file_path, Sha256Policy::Compute)?,
                commit.start_upload_bytes(bytes_data.to_vec(), Sha256Policy::Compute, None)?,
                commit.start_upload_stream(None, Sha256Policy::Compute)?,
            ))
        })?;
        drop(rt);

        stream.write_blocking(stream_data.to_vec())?;
        stream.finish_blocking()?;
        let report = commit.commit_blocking()?;
        for (task_id, expected) in [
            (file.task_id(), &file_data[..]),
            (bytes.task_id(), &bytes_data[..]),
            (stream.task_id(), &stream_data[..]),
        ] {
            let meta = &report.uploads[&task_id];
            assert_eq!(meta.xet_info.file_size, Some(expected.len() as u64));
            assert!(!meta.xet_info.hash.is_empty());
        }
        Ok(())
    }
}
