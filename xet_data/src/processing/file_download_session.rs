use std::borrow::Cow;
use std::collections::HashMap;
#[cfg(not(target_family = "wasm"))]
use std::fs::File;
use std::io::Write;
#[cfg(not(target_family = "wasm"))]
use std::io::{ErrorKind, Read};
use std::ops::{Bound, Range, RangeBounds};
#[cfg(not(target_family = "wasm"))]
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

#[cfg(not(target_family = "wasm"))]
use tokio::task::{JoinHandle, JoinSet};
use tracing::instrument;
use xet_client::cas_client::Client;
use xet_client::cas_types::FileRange;
use xet_client::chunk_cache::ChunkCache;
#[cfg(not(target_family = "wasm"))]
use xet_core_structures::merklehash::{MerkleHash, MerkleHashSubtree, compute_data_hash};
use xet_runtime::core::XetContext;
use xet_runtime::utils::UniqueId;

use super::XetFileInfo;
use super::configurations::TranslatorConfig;
use super::remote_client_interface::create_remote_client;
use crate::error::{DataError, Result};
use crate::file_reconstruction::{DownloadStream, FileReconstructor, UnorderedDownloadStream};
#[cfg(not(target_family = "wasm"))]
use crate::file_reconstruction::{
    FileReconstructionError, GatedFile, ResumeMetadataError, ResumeMetadataReader, ResumeMetadataWriter, SeedFile,
    SegmentSource,
};
use crate::progress_tracking::{GroupProgress, ItemProgressUpdater};

/// Manages the downloading of files from CAS storage.
///
/// This struct parallels `FileUploadSession` for the download path. It holds the
/// CAS client and a shared progress group for all downloads in the session.
pub struct FileDownloadSession {
    ctx: XetContext,
    client: Arc<dyn Client>,
    chunk_cache: Option<Arc<dyn ChunkCache>>,
    #[cfg(not(target_family = "wasm"))]
    resume_metadata_directory: Option<PathBuf>,
    progress: Arc<GroupProgress>,
    active_stream_abort_callbacks: Mutex<HashMap<UniqueId, Box<dyn Fn() + Send + Sync>>>,
    finalized: AtomicBool,
}

impl FileDownloadSession {
    pub async fn new(config: Arc<TranslatorConfig>, chunk_cache: Option<Arc<dyn ChunkCache>>) -> Result<Arc<Self>> {
        let session_id = config
            .session
            .session_id
            .as_ref()
            .map(Cow::Borrowed)
            .unwrap_or_else(|| Cow::Owned(UniqueId::new().to_string()));

        let ctx = config.ctx.clone();
        let client = create_remote_client(&config, &session_id, false).await?;
        #[cfg(not(target_family = "wasm"))]
        let resume_metadata_directory = Some(
            config
                .shard_cache_directory
                .parent()
                .map(Path::to_path_buf)
                .unwrap_or_else(std::env::temp_dir)
                .join("resume_metadata"),
        );
        let progress = Arc::new(GroupProgress::with_speed_config(
            ctx.config.data.progress_update_speed_sampling_window,
            ctx.config.data.progress_update_speed_min_observations,
        ));

        let session = Arc::new(Self {
            ctx,
            client,
            chunk_cache,
            #[cfg(not(target_family = "wasm"))]
            resume_metadata_directory,
            progress,
            active_stream_abort_callbacks: Mutex::new(HashMap::new()),
            finalized: AtomicBool::new(false),
        });

        // Only fires if this transfer outlives `heartbeat_after`; short ones never emit one.
        #[cfg(not(target_family = "wasm"))]
        crate::telemetry::start_download_heartbeat(&session.ctx.clone(), &session);

        Ok(session)
    }

    /// Construct a download session from an existing CAS client.
    ///
    /// This path uses default progress speed settings. Use [`Self::new`] when the
    /// session should inherit the configured speed parameters from the context used
    /// to build [`TranslatorConfig`].
    pub fn from_client(
        ctx: &XetContext,
        client: Arc<dyn Client>,
        chunk_cache: Option<Arc<dyn ChunkCache>>,
    ) -> Arc<Self> {
        let progress = Arc::new(GroupProgress::new());
        Arc::new(Self {
            ctx: ctx.clone(),
            client,
            chunk_cache,
            #[cfg(not(target_family = "wasm"))]
            resume_metadata_directory: None,
            progress,
            active_stream_abort_callbacks: Mutex::new(HashMap::new()),
            finalized: AtomicBool::new(false),
        })
    }

    pub fn client(&self) -> Arc<dyn Client> {
        Arc::clone(&self.client)
    }

    pub fn report(&self) -> crate::progress_tracking::GroupProgressReport {
        self.progress.report()
    }

    pub fn item_report(&self, id: UniqueId) -> Option<crate::progress_tracking::ItemProgressReport> {
        self.progress.item_report(id)
    }

    pub fn item_reports(&self) -> HashMap<UniqueId, crate::progress_tracking::ItemProgressReport> {
        self.progress.item_reports()
    }

    pub fn n_items(&self) -> usize {
        self.progress.n_items()
    }

    fn register_stream_abort_callback(&self, id: UniqueId, callback: Box<dyn Fn() + Send + Sync>) {
        self.active_stream_abort_callbacks.lock().unwrap().insert(id, callback);
    }

    pub fn unregister_stream_abort_callback(&self, id: UniqueId) {
        self.active_stream_abort_callbacks.lock().unwrap().remove(&id);
    }

    pub fn abort_active_streams(&self) {
        let callbacks = self.active_stream_abort_callbacks.lock().unwrap();
        for callback in callbacks.values() {
            callback();
        }
    }

    /// Creates a streaming download of a file, optionally restricted to a
    /// byte range.
    ///
    /// Returns a [`DownloadStream`] that yields data chunks as the file is
    /// reconstructed. Reconstruction starts lazily on first
    /// [`DownloadStream::next`] / [`DownloadStream::blocking_next`] call
    /// (or when `start()` is called explicitly).
    ///
    /// If `source_range` is `Some`, only the specified byte range of the
    /// file is reconstructed.
    ///
    /// This path does not acquire the session-level file download semaphore.
    #[instrument(skip_all, name = "FileDownloadSession::download_stream", fields(hash = file_info.hash()))]
    pub async fn download_stream(
        &self,
        file_info: &XetFileInfo,
        source_range: Option<Range<u64>>,
    ) -> Result<(UniqueId, DownloadStream)> {
        self.check_not_finalized()?;
        let range = match source_range {
            Some(r) => range_bounds_to_file_range(&r, file_info.file_size())?,
            None => None,
        };
        let id = UniqueId::new();
        let progress_updater = self.progress.new_item(id, "stream");
        let reconstructor = self.setup_reconstructor(file_info, range, Some(progress_updater))?;
        let stream = reconstructor.reconstruct_to_stream();
        self.register_stream_abort_callback(id, stream.abort_callback());
        Ok((id, stream))
    }

    /// Creates an unordered streaming download of a file, optionally
    /// restricted to a byte range.
    ///
    /// Returns an [`UnorderedDownloadStream`] that yields `(offset, Bytes)`
    /// chunks in whatever order they complete. The total expected size is
    /// set from the range length (or `file_info.file_size()` when no range
    /// is given).
    ///
    /// If `source_range` is `Some`, only the specified byte range of the
    /// file is reconstructed.
    ///
    /// This path does not acquire the session-level file download semaphore.
    #[instrument(skip_all, name = "FileDownloadSession::download_unordered_stream", fields(hash = file_info.hash()))]
    pub async fn download_unordered_stream(
        &self,
        file_info: &XetFileInfo,
        source_range: Option<Range<u64>>,
    ) -> Result<(UniqueId, UnorderedDownloadStream)> {
        self.check_not_finalized()?;
        let range = match source_range {
            Some(r) => range_bounds_to_file_range(&r, file_info.file_size())?,
            None => None,
        };
        let id = UniqueId::new();
        let progress_updater = self.progress.new_item(id, "unordered_stream");
        let reconstructor = self.setup_reconstructor(file_info, range, Some(progress_updater))?;
        let stream = reconstructor.reconstruct_to_unordered_stream();
        self.register_stream_abort_callback(id, stream.abort_callback());
        Ok((id, stream))
    }

    /// Creates a streaming download of a byte range of a file.
    ///
    /// Accepts any `RangeBounds<u64>`: `4..12`, `5..`, `..100`, or `..` (full file).
    ///
    /// This path does not acquire the session-level file download semaphore.
    #[instrument(skip_all, name = "FileDownloadSession::download_stream_range", fields(hash = file_info.hash()))]
    pub async fn download_stream_range(
        &self,
        file_info: &XetFileInfo,
        range: impl RangeBounds<u64>,
    ) -> Result<(UniqueId, DownloadStream)> {
        self.check_not_finalized()?;
        let file_range = range_bounds_to_file_range(&range, file_info.file_size())?;
        let id = UniqueId::new();
        let progress_updater = self.progress.new_item(id, "stream");
        let reconstructor = self.setup_reconstructor(file_info, file_range, Some(progress_updater))?;
        let stream = reconstructor.reconstruct_to_stream();
        self.register_stream_abort_callback(id, stream.abort_callback());
        Ok((id, stream))
    }

    fn check_not_finalized(&self) -> Result<()> {
        if self.finalized.load(Ordering::Acquire) {
            return Err(DataError::InvalidOperation("FileDownloadSession already finalized".to_string()));
        }
        Ok(())
    }

    /// Finalizes a session whose downloads all completed successfully.
    ///
    /// In debug builds this asserts that every item is complete; a session that ended badly must
    /// go through [`finalize_failed`](Self::finalize_failed) instead, which makes no such claim.
    pub async fn finalize(&self) -> Result<()> {
        if self.finalized.swap(true, Ordering::AcqRel) {
            return Err(DataError::InvalidOperation("FileDownloadSession already finalized".to_string()));
        }

        #[cfg(debug_assertions)]
        self.progress.assert_complete();

        #[cfg(not(target_family = "wasm"))]
        self.emit_terminal(crate::telemetry::Outcome::Ok, crate::telemetry::ERROR_CLASS_NONE)
            .await;

        Ok(())
    }

    /// Finalizes the session, reporting `outcome` and `error_class` on the telemetry document.
    ///
    /// Separate from [`finalize`](Self::finalize) because it makes no completeness claim, so it
    /// suits both a session that ended badly (whose items legitimately are incomplete) and one
    /// whose notion of "complete" belongs to the caller - notably a stream group, where nothing
    /// requires every stream to be consumed.
    ///
    /// Callers in `xet_pkg` derive the pair with
    /// [`classify_error`](crate::telemetry::classify_error) or
    /// [`outcome_for_class`](crate::telemetry::outcome_for_class).
    ///
    /// Returns `Err` only if the session was already finalized.
    pub async fn finalize_with(&self, outcome: crate::telemetry::Outcome, error_class: &'static str) -> Result<()> {
        if self.finalized.swap(true, Ordering::AcqRel) {
            return Err(DataError::InvalidOperation("FileDownloadSession already finalized".to_string()));
        }

        #[cfg(not(target_family = "wasm"))]
        self.emit_terminal(outcome, error_class).await;

        #[cfg(target_family = "wasm")]
        let _ = (outcome, error_class);

        Ok(())
    }

    /// Sends the terminal document for this session. Best-effort and infallible.
    #[cfg(not(target_family = "wasm"))]
    async fn emit_terminal(&self, outcome: crate::telemetry::Outcome, error_class: &'static str) {
        crate::telemetry::emit_download_terminal(
            &self.client,
            outcome,
            error_class,
            &self.report(),
            self.n_items() as u64,
        )
        .await;
    }

    fn setup_reconstructor(
        &self,
        file_info: &XetFileInfo,
        range: Option<FileRange>,
        progress_updater: Option<Arc<ItemProgressUpdater>>,
    ) -> Result<FileReconstructor> {
        let file_id = file_info.merkle_hash()?;

        let mut reconstructor = FileReconstructor::new(&self.ctx, &self.client, file_id);

        // Without a range, the reconstructor uses FileRange::full(). An open-ended range has end == u64::MAX.
        if let Some(range) = range {
            reconstructor = reconstructor.with_byte_range(range);
        }

        if let Some(file_size) = file_info.file_size() {
            reconstructor = reconstructor.with_file_size(file_size);
        }

        // The download ends at the earlier of a bounded range end and the known file size. When either is
        // known, set progress upfront so UI consumers get percentage-based progress; otherwise
        // ReconstructionTermManager discovers the end and finalizes progress incrementally.
        let range_end = range.map(|r| r.end).filter(|&end| end < u64::MAX);
        let download_end = match (range_end, file_info.file_size()) {
            (Some(range_end), Some(file_size)) => Some(range_end.min(file_size)),
            (range_end, file_size) => range_end.or(file_size),
        };
        if let (Some(download_end), Some(updater)) = (download_end, &progress_updater) {
            let start = range.map_or(0, |r| r.start);
            updater.update_item_size(download_end.saturating_sub(start), true);
        }

        if let Some(updater) = progress_updater {
            reconstructor = reconstructor.with_progress_updater(updater);
        }

        if let Some(ref cache) = self.chunk_cache {
            reconstructor = reconstructor.with_chunk_cache(cache.clone());
        }

        Ok(reconstructor)
    }
}

// Native filesystem download methods — require std::path / std::io::Write /
// tokio::JoinHandle and have no wasm equivalent.
#[cfg(not(target_family = "wasm"))]
impl FileDownloadSession {
    /// Spawns a download task that writes `file_info` to `write_path`.
    ///
    /// Acquires a permit from the global download semaphore before starting.
    /// Returns the tracking ID and the join handle for the spawned task.
    pub async fn download_file_background(
        self: &Arc<Self>,
        file_info: XetFileInfo,
        write_path: PathBuf,
        resume: bool,
    ) -> Result<(UniqueId, JoinHandle<Result<u64>>)> {
        self.check_not_finalized()?;
        let id = UniqueId::new();
        let session = self.clone();
        let handle = self.spawn_with_download_permit(async move {
            session.download_file_verify_resumed(&file_info, &write_path, resume, id).await
        });
        Ok((id, handle))
    }

    /// Spawns [`Self::download_file_with_seed`] in the background, like
    /// [`Self::download_file_background`].
    pub async fn download_file_with_seed_background(
        self: &Arc<Self>,
        file_info: XetFileInfo,
        write_path: PathBuf,
        seed_path: PathBuf,
    ) -> Result<(UniqueId, JoinHandle<Result<u64>>)> {
        self.check_not_finalized()?;
        let id = UniqueId::new();
        let session = self.clone();
        let handle = self.spawn_with_download_permit(async move {
            let (n_bytes, _from_seed) = session
                .download_file_with_seed_id(id, &file_info, &write_path, &seed_path)
                .await?;
            Ok(n_bytes)
        });
        Ok((id, handle))
    }

    fn spawn_with_download_permit(
        &self,
        download: impl Future<Output = Result<u64>> + Send + 'static,
    ) -> JoinHandle<Result<u64>> {
        let semaphore = self.ctx.common.file_download_semaphore.clone();
        self.ctx.runtime.spawn(async move {
            let _permit = semaphore.acquire().await?;
            download.await
        })
    }

    /// Downloads a complete file to `write_path`, reading the chunks it shares with an older
    /// revision of the file on disk (`seed_path`) instead of CAS.
    ///
    /// The new file's reconstruction is split, chunk by chunk, into byte ranges held by the
    /// seed and byte ranges that are not. Seed ranges are read from disk and verified against
    /// their chunk hashes while the other ranges download. Seed ranges that fail verification
    /// are downloaded afterwards. When CAS does not know the seed or the seed cannot be read, the
    /// whole file is downloaded.
    ///
    /// The destination is written in place, through one handle; callers that need an atomic
    /// replacement download to a temporary path and rename it. The seed is never written to: a
    /// destination that is, or cannot be told apart from, the seed is rejected before any write.
    /// No write starts once the returned future is dropped.
    ///
    /// Returns the id, the bytes written, and the bytes read from the seed.
    #[instrument(skip_all, name = "FileDownloadSession::download_file_with_seed", fields(hash = file_info.hash()))]
    pub async fn download_file_with_seed(
        self: &Arc<Self>,
        file_info: &XetFileInfo,
        write_path: &Path,
        seed_path: &Path,
    ) -> Result<(UniqueId, u64, u64)> {
        self.check_not_finalized()?;
        let id = UniqueId::new();
        let (n_bytes, from_seed) = self.download_file_with_seed_id(id, file_info, write_path, seed_path).await?;
        Ok((id, n_bytes, from_seed))
    }

    async fn download_file_with_seed_id(
        self: &Arc<Self>,
        id: UniqueId,
        file_info: &XetFileInfo,
        write_path: &Path,
        seed_path: &Path,
    ) -> Result<(u64, u64)> {
        // Open the destination once, without truncating it, and write every byte through this
        // handle, so that a change of the path during the download cannot redirect the writes.
        // Compare it with the seed before anything is written to it.
        let (out, dest_may_be_seed) = {
            let (write_path, seed_path) = (write_path.to_path_buf(), seed_path.to_path_buf());
            self.ctx
                .runtime
                .spawn_blocking(move || {
                    if let Some(parent) = write_path.parent() {
                        std::fs::create_dir_all(parent)?;
                    }
                    let out = std::fs::OpenOptions::new()
                        .write(true)
                        .create(true)
                        .truncate(false)
                        .open(&write_path)?;
                    let dest_may_be_seed = may_be_same_file(&out, &seed_path);
                    Ok::<_, std::io::Error>((out, dest_may_be_seed))
                })
                .await??
        };
        if dest_may_be_seed {
            return Err(dest_is_seed_error(write_path));
        }

        // Every write goes through this gate, so that once the download is dropped no write lands.
        let out = Arc::new(GatedFile::new(out));
        let _close_on_drop = CloseOnDrop(out.clone());

        let seed = match SeedFile::open(&self.ctx, self.client.as_ref(), seed_path, &out).await {
            Ok(seed) => seed,
            // The seed path changed since the check above and now names the destination; nothing
            // was written yet, so stop rather than overwrite the seed.
            Err(FileReconstructionError::SeedIsDestination) => return Err(dest_is_seed_error(write_path)),
            Err(err @ FileReconstructionError::RuntimeError(_)) => return Err(err.into()),
            Err(err) => {
                // The seed could not be opened; it may have become the destination since the check
                // above without being readable, so check again before writing in place.
                let dest_may_be_seed = {
                    let (out, seed_path) = (out.clone(), seed_path.to_path_buf());
                    self.ctx
                        .runtime
                        .spawn_blocking(move || may_be_same_file(out.file(), &seed_path))
                        .await?
                };
                if dest_may_be_seed {
                    return Err(dest_is_seed_error(write_path));
                }
                tracing::warn!(seed = %seed_path.display(), error = %err, "Cannot use seed file; ignoring it");
                None
            },
        };
        match seed {
            Some(seed) => self.download_with_seed(id, file_info, write_path, Arc::new(seed), &out).await,
            None => Ok((self.download_without_seed(id, file_info, write_path, &out).await?, 0)),
        }
    }

    /// Fills `out` with the file, reading the chunks held by `seed` and downloading the rest.
    async fn download_with_seed(
        self: &Arc<Self>,
        id: UniqueId,
        file_info: &XetFileInfo,
        write_path: &Path,
        seed: Arc<SeedFile>,
        out: &Arc<GatedFile>,
    ) -> Result<(u64, u64)> {
        let file_hash = file_info.merkle_hash()?;
        let reconstruction = self
            .client
            .get_reconstruction(&file_hash, None)
            .await?
            .ok_or_else(|| DataError::InternalError(format!("no reconstruction for file {file_hash}")))?;
        let file_size: u64 = reconstruction.terms.iter().map(|t| t.unpacked_length as u64).sum();
        if let Some(expected_size) = file_info.file_size()
            && file_size != expected_size
        {
            return Err(DataError::SizeMismatch {
                expected: expected_size,
                actual: file_size,
            });
        }
        let segments = seed.plan(&reconstruction.terms);
        out.file().set_len(file_size)?;

        // One progress item for the whole file. Seed bytes count toward it directly; each
        // downloaded range reports through a part of it, which also counts its transfer bytes.
        let progress = self.progress.new_item(id, Arc::from(write_path.to_string_lossy().as_ref()));
        progress.update_item_size(file_size, true);

        let downloads: Vec<FileRange> = segments
            .iter()
            .filter(|s| s.source == SegmentSource::Download)
            .map(|s| s.file_range)
            .collect();
        let seed_writes = {
            let (seed, out, progress) = (seed.clone(), out.clone(), progress.clone());
            self.ctx
                .runtime
                .spawn_blocking(move || seed.write_segments(&segments, &out, &progress))
        };
        let (seed_writes, downloaded) =
            tokio::join!(seed_writes, self.download_ranges(file_info, out, &progress, downloads));
        let (seed_bytes, changed) = seed_writes??;
        downloaded?;
        self.download_ranges(file_info, out, &progress, changed).await?;
        Ok((file_size, seed_bytes))
    }

    /// Downloads the whole file into `out`, as a plain download would to its destination.
    async fn download_without_seed(
        &self,
        id: UniqueId,
        file_info: &XetFileInfo,
        write_path: &Path,
        out: &Arc<GatedFile>,
    ) -> Result<u64> {
        let progress = self.progress.new_item(id, Arc::from(write_path.to_string_lossy().as_ref()));
        let reconstructor = self.setup_reconstructor(file_info, None, Some(progress))?;
        let writer = OffsetWriter {
            out: out.clone(),
            position: 0,
        };
        let n_bytes = reconstructor.reconstruct_to_writer(writer).await?;
        if let Some(expected_size) = file_info.file_size()
            && n_bytes != expected_size
        {
            return Err(DataError::SizeMismatch {
                expected: expected_size,
                actual: n_bytes,
            });
        }
        out.file().set_len(n_bytes)?;
        Ok(n_bytes)
    }

    /// Downloads byte ranges of a file into `out`, which already has the file's length, at most
    /// [`SEED_RANGE_DOWNLOAD_CONCURRENCY`] at a time. Touching ranges are fetched together.
    async fn download_ranges(
        self: &Arc<Self>,
        file_info: &XetFileInfo,
        out: &Arc<GatedFile>,
        progress: &Arc<ItemProgressUpdater>,
        ranges: Vec<FileRange>,
    ) -> Result<()> {
        let mut pending = merge_adjacent(ranges).into_iter();
        let mut running = JoinSet::new();
        loop {
            while running.len() < SEED_RANGE_DOWNLOAD_CONCURRENCY
                && let Some(range) = pending.next()
            {
                let reconstructor = self.setup_reconstructor(file_info, Some(range), Some(progress.new_part()))?;
                let writer = OffsetWriter {
                    out: out.clone(),
                    position: range.start,
                };
                running.spawn(async move {
                    let n_bytes = reconstructor.reconstruct_to_writer(writer).await?;
                    if n_bytes != range.end - range.start {
                        return Err(DataError::InternalError(format!(
                            "range {}..{} downloaded {n_bytes} bytes",
                            range.start, range.end
                        )));
                    }
                    Ok(())
                });
            }
            let Some(done) = running.join_next().await else {
                return Ok(());
            };
            done??;
        }
    }

    /// Downloads a complete file to the given path.
    #[instrument(skip_all, name = "FileDownloadSession::download_file", fields(hash = file_info.hash(), resume = resume))]
    pub async fn download_file(
        &self,
        file_info: &XetFileInfo,
        write_path: &Path,
        resume: bool,
    ) -> Result<(UniqueId, u64)> {
        self.check_not_finalized()?;
        let id = UniqueId::new();
        let n_bytes = self.download_file_verify_resumed(file_info, write_path, resume, id).await?;
        Ok((id, n_bytes))
    }

    /// Path of the resume metadata journal for `file_info` downloaded to `write_path`.
    ///
    /// Mixes file hash and destination into a produced name to exclude conflict of two simultanious
    /// downloads of the same file in two different locations
    fn resume_metadata_path(&self, file_info: &XetFileInfo, write_path: &Path) -> Option<PathBuf> {
        let directory = self.resume_metadata_directory.as_ref()?;
        let destination = std::path::absolute(write_path).ok()?;
        let destination_key = compute_data_hash(destination.as_os_str().as_encoded_bytes());

        Some(directory.join(format!("{}-{}", file_info.hash(), destination_key.hex())))
    }

    fn open_resume_metadata_writer(
        &self,
        file_info: &XetFileInfo,
        write_path: &Path,
        offset: Option<u64>,
    ) -> (Option<ResumeMetadataWriter>, Option<u64>) {
        let Some(path) = self.resume_metadata_path(file_info, write_path) else {
            return (None, None);
        };

        let result = (|| -> Result<(ResumeMetadataWriter, u64)> {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let (writer, recorded_offset) =
                ResumeMetadataWriter::open_for_offset(&path, file_info.merkle_hash()?, offset.unwrap_or(0))?;

            if file_info.file_size().is_some_and(|size| size < recorded_offset) {
                Err(ResumeMetadataError::ChunkLengthExceedsFileSize(recorded_offset).into())
            } else {
                Ok((writer, recorded_offset))
            }
        })();

        match result {
            Ok((writer, recorded_offset)) => (Some(writer), Some(recorded_offset)),
            Err(err) => {
                if offset.is_some() {
                    tracing::warn!(
                        path = %path.display(),
                        error = %err,
                        "Failed to open resume metadata; restarting download"
                    );
                }
                (None, None)
            },
        }
    }

    async fn download_file_verify_resumed(
        &self,
        file_info: &XetFileInfo,
        write_path: &Path,
        resume: bool,
        id: UniqueId,
    ) -> Result<u64> {
        let (mut total_bytes, n_bytes) = self.download_file_with_id(file_info, write_path, resume, id).await?;

        if !resume || n_bytes == total_bytes {
            self.cleanup_metadata(file_info, write_path);
            return Ok(total_bytes);
        }

        let file_matches = match self.verify_local_file(write_path, file_info, id).await {
            Ok(file_matches) => file_matches,
            Err(DataError::ResumeMetadata(err)) => {
                tracing::warn!(
                    error = %err,
                    path = %write_path.display(),
                    "Failed to verify resumed file; restarting download"
                );
                self.progress.inc_resume_fallback();
                let (total_bytes, _) = self.download_file_with_id(file_info, write_path, false, id).await?;
                self.cleanup_metadata(file_info, write_path);
                return Ok(total_bytes);
            },
            Err(err) => return Err(err),
        };

        if !file_matches {
            tracing::warn!(
                file_hash = %file_info.hash(),
                path = %write_path.display(),
                "Resumed file does not match its resume metadata; restarting download"
            );
            self.progress.inc_resume_fallback();
            (total_bytes, _) = self.download_file_with_id(file_info, write_path, false, id).await?;
        }

        self.cleanup_metadata(file_info, write_path);
        Ok(total_bytes)
    }

    /// Hashes `path` using its resume metadata and compares it with `file_info`. The hashed bytes
    /// are reported as verification progress on item `id`, if it is registered.
    async fn verify_local_file(&self, path: &Path, file_info: &XetFileInfo, id: UniqueId) -> Result<bool> {
        let actual_size = std::fs::metadata(path)?.len();
        let Ok(metadata) = self.open_resume_metadata_reader(file_info, path) else {
            return Ok(false);
        };

        if let Some(expected_size) = file_info.file_size()
            && actual_size != expected_size
        {
            return Ok(false);
        }

        let progress = self.progress.get_item(id);
        if let Some(progress) = &progress {
            progress.update_verification_size(actual_size);
        }

        let check_path = path.to_owned();
        let ctx = self.ctx.clone();
        let (actual_hash, hashed_size) = self
            .ctx
            .runtime
            .spawn_blocking(move || hash_file_with_resume_metadata(ctx, &check_path, metadata, progress.as_deref()))
            .await??;

        Ok(actual_size == hashed_size && actual_hash == file_info.merkle_hash()?)
    }

    fn open_resume_metadata_reader(&self, file_info: &XetFileInfo, write_path: &Path) -> Result<ResumeMetadataReader> {
        let Some(metadata_path) = self.resume_metadata_path(file_info, write_path) else {
            return Err(DataError::InternalError("no resume metadata path configured".to_string()));
        };

        Ok(ResumeMetadataReader::open(&metadata_path)?)
    }

    fn cleanup_metadata(&self, file_info: &XetFileInfo, write_path: &Path) {
        if let Some(path) = self.resume_metadata_path(file_info, write_path) {
            let _ = std::fs::remove_file(&path);
        }
    }

    async fn download_file_with_id(
        &self,
        file_info: &XetFileInfo,
        write_path: &Path,
        resume: bool,
        id: UniqueId,
    ) -> Result<(u64, u64)> {
        let name = Arc::from(write_path.to_string_lossy().as_ref());
        self.progress.remove_item(id);

        let (resume_metadata_writer, offset) = if resume {
            self.open_resume_metadata_writer(file_info, write_path, std::fs::metadata(write_path).map(|f| f.len()).ok())
        } else {
            (None, None)
        };

        if offset.is_some_and(|value| value > 0) {
            self.progress.inc_resumed_files();
        }

        let range = offset.map(FileRange::from_offset);

        let progress_updater = self.progress.new_item(id, name);
        let reconstructor = self.setup_reconstructor(file_info, range, Some(progress_updater))?;
        let set_file_length = Some(offset.unwrap_or(0));
        let n_bytes = reconstructor
            .reconstruct_to_file(write_path, offset, set_file_length, resume_metadata_writer)
            .await?;

        let total_bytes = offset.unwrap_or(0) + n_bytes;
        // Caller is responsible for cleaning up the file on error (consistent
        // with other error paths); see download_group.rs error handling.
        if let Some(expected_size) = file_info.file_size()
            && total_bytes != expected_size
        {
            return Err(DataError::SizeMismatch {
                expected: expected_size,
                actual: total_bytes,
            });
        }

        Ok((total_bytes, n_bytes))
    }
}

/// Number of byte ranges fetched at once when downloading the parts of a file missing from its seed.
#[cfg(not(target_family = "wasm"))]
const SEED_RANGE_DOWNLOAD_CONCURRENCY: usize = 16;

/// Merges touching byte ranges, in order.
#[cfg(not(target_family = "wasm"))]
fn merge_adjacent(ranges: Vec<FileRange>) -> Vec<FileRange> {
    let mut merged: Vec<FileRange> = Vec::with_capacity(ranges.len());
    for range in ranges {
        match merged.last_mut() {
            Some(last) if last.end == range.start => last.end = range.end,
            _ => merged.push(range),
        }
    }
    merged
}

/// Whether the open `file` may be the file at `path`, including through links. Compares file
/// identity without reading `path`, so it also detects a seed that cannot be read. Only a path
/// that names no file, or one whose identity differs, is known to be a different file.
#[cfg(not(target_family = "wasm"))]
fn may_be_same_file(file: &File, path: &Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        match (file.metadata(), std::fs::metadata(path)) {
            (Ok(file), Ok(path)) => file.dev() == path.dev() && file.ino() == path.ino(),
            (_, Err(err)) => !names_no_file(&err),
            (Err(_), Ok(_)) => true,
        }
    }
    #[cfg(not(unix))]
    {
        // Opening with no access rights still identifies the file, even when it cannot be read.
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
        let opened = std::fs::OpenOptions::new()
            .access_mode(0)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(path);
        match opened {
            Ok(other) => {
                let handle = |file: &File| file.try_clone().and_then(same_file::Handle::from_file);
                !matches!((handle(file), handle(&other)), (Ok(a), Ok(b)) if a != b)
            },
            Err(err) => !names_no_file(&err),
        }
    }
}

/// Whether a lookup of a path failed because the path names no file at all.
#[cfg(not(target_family = "wasm"))]
fn names_no_file(err: &std::io::Error) -> bool {
    matches!(err.kind(), std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory)
}

#[cfg(not(target_family = "wasm"))]
fn dest_is_seed_error(write_path: &Path) -> DataError {
    DataError::ParameterError(format!(
        "download destination {} is, or cannot be told apart from, the seed file",
        write_path.display()
    ))
}

/// Closes the gated output when dropped, so that it refuses every later write.
#[cfg(not(target_family = "wasm"))]
struct CloseOnDrop(Arc<GatedFile>);

#[cfg(not(target_family = "wasm"))]
impl Drop for CloseOnDrop {
    fn drop(&mut self) {
        self.0.close();
    }
}

/// A `Write` at increasing positions of a shared file, from a start offset.
#[cfg(not(target_family = "wasm"))]
struct OffsetWriter {
    out: Arc<GatedFile>,
    position: u64,
}

#[cfg(not(target_family = "wasm"))]
impl Write for OffsetWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.out.write_all_at(buf, self.position)?;
        self.position += buf.len() as u64;
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

// Writer-sink download — available on all targets. Unlike the filesystem
// methods above, this writes to a caller-provided `Write` sink and needs no
// `std::path`. On native the sink is driven by a background writer thread; on
// wasm the streaming reconstruction path feeds it inline.
impl FileDownloadSession {
    /// Downloads a byte range of a file and writes it to the provided writer.
    ///
    /// The provided `source_range` is interpreted against the original file; output
    /// starts at the writer's current position. Accepts any `RangeBounds<u64>`:
    /// `4..12`, `5..`, `..100`, or `..` (full file).
    ///
    /// This path does not acquire the session-level file download semaphore.
    #[instrument(skip_all, name = "FileDownloadSession::download_to_writer",
        fields(hash = file_info.hash(), range_start = tracing::field::Empty, range_end = tracing::field::Empty))]
    pub async fn download_to_writer<W: Write + Send + 'static>(
        &self,
        file_info: &XetFileInfo,
        source_range: impl RangeBounds<u64>,
        writer: W,
    ) -> Result<(UniqueId, u64)> {
        self.check_not_finalized()?;
        let range = range_bounds_to_file_range(&source_range, file_info.file_size())?;
        if let Some(ref r) = range {
            let span = tracing::Span::current();
            span.record("range_start", r.start);
            span.record("range_end", r.end);
        }
        let id = UniqueId::new();
        let name = Arc::from("");
        let progress_updater = self.progress.new_item(id, name);
        let reconstructor = self.setup_reconstructor(file_info, range, Some(progress_updater))?;
        let n_bytes = reconstructor.reconstruct_to_writer(writer).await?;

        let expected_size = match range {
            Some(r) if r.end < u64::MAX => Some(r.end - r.start),
            None => file_info.file_size(),
            _ => None,
        };
        if let Some(expected) = expected_size
            && n_bytes != expected
        {
            return Err(DataError::SizeMismatch {
                expected,
                actual: n_bytes,
            });
        }

        Ok((id, n_bytes))
    }
}

/// Converts any `RangeBounds<u64>` into an `Option<FileRange>`.
///
/// Returns `None` for the unbounded range `..` (equivalent to full file),
/// and `Some(FileRange)` otherwise. Open-ended ranges use `u64::MAX` as
/// the end sentinel (matching `FileRange::full()`).
///
/// Returns an error for inverted ranges where `start > end`, and for ranges starting at or beyond a
/// known `file_size`.
fn range_bounds_to_file_range(range: &impl RangeBounds<u64>, file_size: Option<u64>) -> Result<Option<FileRange>> {
    let start = match range.start_bound() {
        Bound::Included(&s) => s,
        Bound::Excluded(&s) => s.saturating_add(1),
        Bound::Unbounded => 0,
    };
    let end = match range.end_bound() {
        Bound::Included(&e) => e.saturating_add(1),
        Bound::Excluded(&e) => e,
        Bound::Unbounded => u64::MAX,
    };
    if start > end {
        return Err(DataError::ParameterError(format!("Invalid range: start ({start}) > end ({end})")));
    }
    if let Some(file_size) = file_size
        && start > 0
        && start >= file_size
    {
        return Err(DataError::ParameterError(format!(
            "range start ({start}) is at or beyond the file size ({file_size})"
        )));
    }
    if start == 0 && end == u64::MAX {
        Ok(None)
    } else {
        Ok(Some(FileRange::new(start, end)))
    }
}

/// Recomputes the xet hash of `file_path` from the chunk boundaries in `metadata`.
///
/// Those boundaries are the authority on where the file's chunks fall; re-chunking
/// `file_path` locally would not reproduce them for a file uploaded by a different
/// chunker, so the recorded lengths are the only way to recover the chunk sequence the
/// hash was built from.
///
/// Each hashed chunk is reported on `progress`, when given, as completed verification bytes.
///
/// Returns the computed hash together with the number of bytes read to produce it.
/// Comparing that count against the file's length tells a caller whether the recorded
/// chunks cover the whole file or only a prefix of it.
///
/// Returns `Err` when the hash could not be computed at all, such as an unreadable file
/// or a recorded length no chunker could have produced.
///
/// The file is read one batch of chunks at a time with a single read per batch, so memory
/// is bounded by `CHUNKS_BATCH_SIZE * MAX_CHUNK_SIZE` regardless of file size: chunk hashes
/// are folded into a [`MerkleHashSubtree`] batch by batch rather than collected. The
/// call reads the whole file and hashes every byte, so callers on an async runtime
/// should dispatch it with `spawn_blocking`.
#[cfg(not(target_family = "wasm"))]
fn hash_file_with_resume_metadata(
    ctx: XetContext,
    file_path: &Path,
    mut metadata: ResumeMetadataReader,
    progress: Option<&ItemProgressUpdater>,
) -> Result<(MerkleHash, u64)> {
    const CHUNKS_BATCH_SIZE: usize = 1024;

    let mut file = File::open(file_path)?;
    let mut bytes_read = 0u64;

    if metadata.chunks_remaining() == 0 {
        return Ok((MerkleHash::default(), 0));
    }

    let mut chunk_lengths = Vec::with_capacity(CHUNKS_BATCH_SIZE);
    let mut hash_nodes = Vec::with_capacity(CHUNKS_BATCH_SIZE);

    let mut batch_buffer = Vec::new();
    let mut aggregate: Option<MerkleHashSubtree> = None;

    while metadata.chunks_remaining() != 0 {
        metadata.read_batch(&mut chunk_lengths, CHUNKS_BATCH_SIZE)?;
        ctx.check_sigint_shutdown()?;

        let batch_len: usize = chunk_lengths.iter().map(|&len| len as usize).sum();
        batch_buffer.resize(batch_len, 0);
        if let Err(err) = file.read_exact(&mut batch_buffer) {
            if err.kind() == ErrorKind::UnexpectedEof {
                return Err(ResumeMetadataError::ChunkLengthExceedsFileSize(bytes_read + batch_len as u64).into());
            }
            return Err(err.into());
        }

        hash_nodes.clear();
        let mut to_hash = batch_buffer.as_slice();
        for &chunk_length in chunk_lengths.iter() {
            ctx.check_sigint_shutdown()?;
            let (chunk, rest) = to_hash.split_at(chunk_length as usize);
            to_hash = rest;
            hash_nodes.push((compute_data_hash(chunk), chunk_length as u64));
            bytes_read += chunk_length as u64;
            if let Some(progress) = progress {
                progress.report_verification_bytes_completed(chunk_length as u64);
            }
        }

        let batch = MerkleHashSubtree::from_chunks(aggregate.is_none(), &hash_nodes, metadata.chunks_remaining() == 0);

        if let Some(aggregated) = aggregate.as_mut() {
            aggregated.merge_into(&batch)?;
        } else {
            aggregate = Some(batch);
        }
    }

    let aggregated_hash = aggregate
        .as_ref()
        .and_then(MerkleHashSubtree::final_hash)
        .ok_or_else(|| DataError::InternalError("hash subtree is not fully closed".into()))?;

    Ok((aggregated_hash.hmac(MerkleHash::default()), bytes_read))
}

/// Reports a download session that was dropped without finalizing.
///
/// This is the *only* telemetry coverage for `XetDownloadStreamGroup`, which holds an
/// `Arc<FileDownloadSession>` and has no explicit `finish()` - it is freed when the last user clone
/// drops. Detached rather than awaited, because `Drop` is synchronous.
#[cfg(not(target_family = "wasm"))]
impl Drop for FileDownloadSession {
    fn drop(&mut self) {
        if self.finalized.load(Ordering::Acquire) {
            return;
        }
        // Deliberately *not* gated on `tokio::runtime::Handle::try_current()`. The send is spawned
        // on the `XetRuntime`'s own stored handle, not the ambient one, so it does not need to run
        // inside a runtime context - and requiring one silently disabled this path entirely for
        // embedders that release the last `Arc` from a foreign thread, which is exactly what the
        // Python bindings do.
        crate::telemetry::emit_download_abandoned(
            &self.client,
            &self.report(),
            self.n_items() as u64,
            self.progress.all_items_complete(),
        );
    }
}

#[cfg(test)]
mod tests {
    use std::fs::{read, write};
    use std::io::{Seek, SeekFrom};
    use std::sync::{Arc, OnceLock};

    use tempfile::tempdir;
    use xet_core_structures::merklehash::{compute_data_hash, file_hash};
    use xet_runtime::core::XetContext;

    use super::*;
    use crate::processing::configurations::TranslatorConfig;
    use crate::processing::file_cleaner::Sha256Policy;
    use crate::processing::{FileUploadSession, XetFileInfo};

    fn get_runtime() -> Arc<xet_runtime::core::XetRuntime> {
        static THREADPOOL: OnceLock<Arc<xet_runtime::core::XetRuntime>> = OnceLock::new();
        THREADPOOL
            .get_or_init(|| {
                XetContext::default()
                    .expect("Error starting multithreaded runtime.")
                    .runtime
                    .clone()
            })
            .clone()
    }

    /// Deterministic data that the content-defined chunker splits into several chunks.
    fn multi_chunk_data(len: usize) -> Vec<u8> {
        let mut state = 0x5eed_1234_abcd_0001u64;
        (0..len)
            .map(|_| {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                (state >> 33) as u8
            })
            .collect()
    }

    /// Reproduces what an interrupted download leaves on disk: the first `n_chunks` chunks of
    /// `data` in `out_path`, and resume metadata recording exactly those chunk lengths.
    ///
    /// Uses the same chunker the upload path uses, so the recorded boundaries are the file's real
    /// ones. Returns the resumable prefix length.
    fn seed_interrupted_download(
        session: &FileDownloadSession,
        xfi: &XetFileInfo,
        out_path: &Path,
        data: &[u8],
        n_chunks: usize,
    ) -> u64 {
        let chunks = crate::deduplication::Chunker::default().next_block(data, true);
        assert!(chunks.len() > n_chunks, "test data must span more than {n_chunks} chunks");
        let chunk_lengths: Vec<u32> = chunks[..n_chunks].iter().map(|c| c.data.len() as u32).collect();
        let prefix_len: u64 = chunk_lengths.iter().map(|&l| l as u64).sum();

        write(out_path, &data[..prefix_len as usize]).unwrap();

        let metadata_path = session.resume_metadata_path(xfi, out_path).unwrap();
        std::fs::create_dir_all(metadata_path.parent().unwrap()).unwrap();
        let mut metadata = ResumeMetadataWriter::open(&metadata_path, xfi.merkle_hash().unwrap()).unwrap();
        metadata.write_chunk_lengths(&chunk_lengths).unwrap();

        prefix_len
    }

    async fn upload_data(cas_path: &Path, data: &[u8]) -> XetFileInfo {
        let ctx = XetContext::default().unwrap();
        let upload_session = FileUploadSession::new(TranslatorConfig::local_config(&ctx, cas_path).unwrap().into())
            .await
            .unwrap();

        let (_id, mut cleaner) = upload_session
            .start_clean(Some("test".into()), Some(data.len() as u64), Sha256Policy::Compute)
            .unwrap();
        cleaner.add_data(data).await.unwrap();
        let (xfi, _metrics) = cleaner.finish().await.unwrap();
        upload_session.finalize().await.unwrap();
        xfi
    }

    #[test]
    fn hash_file_with_resume_metadata_rejects_chunk_length_beyond_file_size() {
        let temp = tempdir().unwrap();
        let file_path = temp.path().join("short_file.bin");
        let file_data = b"short";
        write(&file_path, file_data).unwrap();

        let metadata_path = temp.path().join("resume_metadata");
        let chunk_length = file_data.len() as u32 + 1;
        let mut writer = ResumeMetadataWriter::open(&metadata_path, MerkleHash::default()).unwrap();
        writer.write_chunk_lengths(&[chunk_length]).unwrap();
        drop(writer);

        let metadata = ResumeMetadataReader::open(&metadata_path).unwrap();
        let err =
            hash_file_with_resume_metadata(XetContext::default().unwrap(), &file_path, metadata, None).unwrap_err();

        assert!(matches!(err, DataError::ResumeMetadata(ResumeMetadataError::ChunkLengthExceedsFileSize(_))));
    }

    /// The `merge_into` branch inside `hash_file_with_resume_metadata` only runs when the
    /// metadata supplies more than `CHUNKS_BATCH_SIZE` (1024) chunks.  This test feeds it
    /// ~2500 chunks with random lengths of 1–300 bytes, keeping the total file comfortably
    /// under 400 KB, and confirms the result matches `file_hash`.
    #[test]
    fn hash_file_with_resume_metadata_merge_into_matches_file_hash() {
        let temp = tempdir().unwrap();
        let file_path = temp.path().join("many_chunks.bin");
        let metadata_path = temp.path().join("resume_metadata");

        // Generate chunk lengths deterministically so the test is reproducible.
        let mut state = 0xabcd_1234_5678_0001u64;
        let chunk_lengths: Vec<u32> = (0..2500)
            .map(|_| {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                ((state >> 33) % 300 + 1) as u32
            })
            .collect();

        // Generate file bytes from a separate deterministic stream.
        let total_len: usize = chunk_lengths.iter().map(|&l| l as usize).sum();
        let mut byte_state = 0x5eed_1234_abcd_0001u64;
        let file_data: Vec<u8> = (0..total_len)
            .map(|_| {
                byte_state = byte_state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                (byte_state >> 33) as u8
            })
            .collect();
        write(&file_path, &file_data).unwrap();

        // Expected hash: hash each chunk's slice, then aggregate with file_hash.
        let expected = {
            let mut offset = 0usize;
            let mut chunk_hashes = Vec::with_capacity(chunk_lengths.len());
            for &cl in &chunk_lengths {
                let end = offset + cl as usize;
                chunk_hashes.push((compute_data_hash(&file_data[offset..end]), cl as u64));
                offset = end;
            }
            file_hash(&chunk_hashes)
        };

        let mut writer = ResumeMetadataWriter::open(&metadata_path, MerkleHash::default()).unwrap();
        writer.write_chunk_lengths(&chunk_lengths).unwrap();
        drop(writer);

        let metadata = ResumeMetadataReader::open(&metadata_path).unwrap();
        let progress = ItemProgressUpdater::new_standalone("test");
        progress.update_verification_size(total_len as u64);
        let (actual_hash, bytes_read) =
            hash_file_with_resume_metadata(XetContext::default().unwrap(), &file_path, metadata, Some(&progress))
                .unwrap();

        assert_eq!(bytes_read, total_len as u64);
        assert_eq!(actual_hash, expected);
        assert_eq!(progress.report().total_verification_bytes_completed, total_len as u64);
    }

    #[test]
    fn test_download_file() {
        let runtime = get_runtime();
        runtime
            .bridge_sync(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"Hello, download session!";

                let xfi = upload_data(&cas_path, original_data).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let out_path = temp.path().join("output.txt");
                let (_id, n_bytes) = session.download_file(&xfi, &out_path, false).await.unwrap();

                assert_eq!(n_bytes, original_data.len() as u64);
                assert_eq!(read(&out_path).unwrap(), original_data);
            })
            .unwrap();
    }

    #[test]
    fn test_download_file_with_resume_without_metadata_downloads_in_full() {
        let runtime = get_runtime();
        runtime
            .bridge_sync(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"Resume download test: first part | second part | final part";

                let xfi = upload_data(&cas_path, original_data).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let out_path = temp.path().join("resume_output.txt");

                // A partial file on its own, with no resume metadata alongside it.
                write(&out_path, &original_data[..20]).unwrap();

                let (id, n_bytes) = session.download_file(&xfi, &out_path, true).await.unwrap();

                assert_eq!(n_bytes, original_data.len() as u64);
                assert_eq!(read(&out_path).unwrap(), original_data);

                // Without resume metadata the prefix is unusable, so the whole file is fetched.
                let item = session.item_report(id).unwrap();
                assert_eq!(item.total_bytes, original_data.len() as u64);
                // Nothing on disk was reused, so this is a fresh download, not a resume.
                let report = session.report();
                assert_eq!(report.resumed_files_count, 0);
                assert_eq!(report.resume_fallback_count, 0);
            })
            .unwrap();
    }

    /// The one case where resume actually resumes: a prefix ending on a real chunk boundary with
    /// metadata to match. Asserting the file contents alone would pass even if resume silently
    /// re-downloaded everything, so assert how much was scheduled.
    #[test]
    fn test_download_file_with_resume_fetches_only_the_tail() {
        let runtime = get_runtime();
        runtime
            .bridge_sync(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = multi_chunk_data(512 * 1024);

                let xfi = upload_data(&cas_path, &original_data).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let out_path = temp.path().join("resume_tail.bin");
                let prefix_len = seed_interrupted_download(&session, &xfi, &out_path, &original_data, 2);

                let (id, n_bytes) = session.download_file(&xfi, &out_path, true).await.unwrap();

                assert_eq!(n_bytes, original_data.len() as u64);
                assert_eq!(read(&out_path).unwrap(), original_data);

                let item = session.item_report(id).expect("download must register progress");
                assert_eq!(
                    item.total_bytes,
                    original_data.len() as u64 - prefix_len,
                    "resume must schedule only the bytes after the recorded prefix"
                );
                assert_eq!(item.bytes_completed, item.total_bytes);

                // Verification hashes the whole file, prefix included, on its own counters.
                let file_len = original_data.len() as u64;
                assert_eq!(item.total_verification_bytes, file_len);
                assert_eq!(item.total_verification_bytes_completed, file_len);

                let report = session.report();
                assert_eq!(report.total_bytes, item.total_bytes, "verification must not add to the byte totals");
                assert_eq!(report.total_verification_bytes, file_len);
                assert_eq!(report.total_verification_bytes_completed, file_len);

                assert_eq!(report.resumed_files_count, 1);
                assert_eq!(report.resume_fallback_count, 0);
            })
            .unwrap();
    }

    #[test]
    fn test_download_file_with_resume_empty_file() {
        let runtime = get_runtime();
        runtime
            .bridge_sync(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"Resume from empty file should work like fresh download";

                let xfi = upload_data(&cas_path, original_data).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let out_path = temp.path().join("resume_empty.txt");
                write(&out_path, b"").unwrap();

                let (id, n_bytes) = session.download_file(&xfi, &out_path, true).await.unwrap();

                assert_eq!(n_bytes, original_data.len() as u64);
                assert_eq!(read(&out_path).unwrap(), original_data);

                let item = session.item_report(id).unwrap();
                assert_eq!(item.total_bytes, original_data.len() as u64);
                // An empty local file has nothing to resume from, so it is not counted as a resume.
                assert_eq!(session.report().resumed_files_count, 0);
            })
            .unwrap();
    }

    #[test]
    fn test_download_file_with_resume_already_complete() {
        let runtime = get_runtime();
        runtime
            .bridge_sync(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"Already complete file, resume leave it unchanged";

                let xfi = upload_data(&cas_path, original_data).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let out_path = temp.path().join("resume_complete.txt");
                write(&out_path, original_data).unwrap();

                let metadata_path = session.resume_metadata_path(&xfi, &out_path).unwrap();
                std::fs::create_dir_all(metadata_path.parent().unwrap()).unwrap();
                let mut metadata = ResumeMetadataWriter::open(&metadata_path, xfi.merkle_hash().unwrap()).unwrap();
                metadata.write_chunk_lengths(&[original_data.len() as u32]).unwrap();
                drop(metadata);

                let (id, n_bytes) = session.download_file(&xfi, &out_path, true).await.unwrap();

                assert_eq!(n_bytes, original_data.len() as u64);
                assert_eq!(read(&out_path).unwrap(), original_data);
                assert!(!std::fs::exists(metadata_path).unwrap());

                // Progress counts bytes still to fetch, and a complete file needs none. Note this
                // means such a file contributes nothing to the group totals.
                let item = session.item_report(id).unwrap();
                assert_eq!(item.total_bytes, 0);

                let report = session.report();
                assert_eq!(report.resumed_files_count, 1);
                assert_eq!(report.resume_fallback_count, 0);
            })
            .unwrap();
    }

    /// A resumed attempt that fails verification is abandoned and retried under the same id.
    /// The group counters are an aggregate over items, so the abandoned attempt must not leave
    /// its bytes behind: the file is one file however many attempts it took.
    #[test]
    fn test_download_file_resume_verification_failure_counts_the_file_once() {
        let runtime = get_runtime();
        runtime
            .bridge_sync(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = multi_chunk_data(512 * 1024);

                let xfi = upload_data(&cas_path, &original_data).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let out_path = temp.path().join("resume_corrupt_prefix.bin");
                let prefix_len = seed_interrupted_download(&session, &xfi, &out_path, &original_data, 2);

                // Correct chunk lengths, wrong bytes: the resume appends the tail, then the hash
                // check rejects the prefix and the whole file is downloaded again.
                let mut corrupt_prefix = original_data[..prefix_len as usize].to_vec();
                corrupt_prefix[0] ^= 0xFF;
                write(&out_path, &corrupt_prefix).unwrap();

                let (id, n_bytes) = session.download_file(&xfi, &out_path, true).await.unwrap();

                assert_eq!(n_bytes, original_data.len() as u64);
                assert_eq!(read(&out_path).unwrap(), original_data);

                let item = session.item_report(id).unwrap();
                assert_eq!(item.total_bytes, original_data.len() as u64);

                let report = session.report();
                assert_eq!(
                    report.total_bytes,
                    original_data.len() as u64,
                    "the abandoned resume attempt must not stay in the group total"
                );
                assert_eq!(report.total_bytes_completed, original_data.len() as u64);

                // The failed verification went with the abandoned attempt; the re-downloaded
                // item was never verified.
                assert_eq!(item.total_verification_bytes, 0);
                assert_eq!(report.total_verification_bytes, 0);
                assert_eq!(report.total_verification_bytes_completed, 0);

                // Transfer bytes are not released: the abandoned attempt really did fetch them,
                // and telemetry reports this counter as the session's network cost. The payload is
                // incompressible, so the network bytes cannot fall below the logical bytes of both
                // attempts put together.
                let both_attempts = original_data.len() as u64 + (original_data.len() as u64 - prefix_len);
                assert!(
                    report.total_transfer_bytes >= both_attempts,
                    "network bytes {} must still include the abandoned attempt ({both_attempts})",
                    report.total_transfer_bytes
                );
                assert_eq!(report.total_transfer_bytes_completed, report.total_transfer_bytes);

                assert_eq!(report.resumed_files_count, 1);
                assert_eq!(report.resume_fallback_count, 1);
            })
            .unwrap();
    }

    #[test]
    fn test_download_file_with_hash_mismatch_redownloads() {
        let runtime = get_runtime();
        runtime
            .bridge_sync(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"Corrupted resume data must be downloaded again";

                let xfi = upload_data(&cas_path, original_data).await;
                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let out_path = temp.path().join("resume_complete.txt");
                write(&out_path, vec![0u8; original_data.len()]).unwrap();

                let metadata_path = session.resume_metadata_path(&xfi, &out_path).unwrap();
                std::fs::create_dir_all(metadata_path.parent().unwrap()).unwrap();
                let mut metadata = ResumeMetadataWriter::open(&metadata_path, xfi.merkle_hash().unwrap()).unwrap();
                metadata.write_chunk_lengths(&[original_data.len() as u32]).unwrap();
                drop(metadata);

                let (_id, n_bytes) = session.download_file(&xfi, &out_path, true).await.unwrap();

                assert_eq!(n_bytes, original_data.len() as u64);
                assert_eq!(read(&out_path).unwrap(), original_data);
                assert!(!std::fs::exists(metadata_path).unwrap());

                let report = session.report();
                assert_eq!(report.resumed_files_count, 1);
                assert_eq!(report.resume_fallback_count, 1);
            })
            .unwrap();
    }

    #[test]
    fn test_download_file_with_recorded_offset_beyond_file_size_restarts() {
        let runtime = get_runtime();
        runtime
            .bridge_sync(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"A resume offset beyond the file size must trigger a fresh download";

                let xfi = upload_data(&cas_path, original_data).await;
                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let out_path = temp.path().join("resume_offset_beyond_file_size.txt");
                let oversized_data = [original_data.as_slice(), b" stale bytes"].concat();
                write(&out_path, &oversized_data).unwrap();

                let metadata_path = session.resume_metadata_path(&xfi, &out_path).unwrap();
                std::fs::create_dir_all(metadata_path.parent().unwrap()).unwrap();
                let mut metadata = ResumeMetadataWriter::open(&metadata_path, xfi.merkle_hash().unwrap()).unwrap();
                metadata.write_chunk_lengths(&[oversized_data.len() as u32]).unwrap();
                drop(metadata);

                let (id, n_bytes) = session.download_file(&xfi, &out_path, true).await.unwrap();

                assert_eq!(n_bytes, original_data.len() as u64);
                assert_eq!(read(&out_path).unwrap(), original_data);
                assert!(!metadata_path.exists());

                let item = session.item_report(id).unwrap();
                assert_eq!(item.total_bytes, original_data.len() as u64);

                let report = session.report();
                assert_eq!(report.resumed_files_count, 0);
                assert_eq!(report.resume_fallback_count, 0);
            })
            .unwrap();
    }

    #[test]
    fn test_download_file_with_invalid_metadata_redownloads() {
        let runtime = get_runtime();
        runtime
            .bridge_sync(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"Invalid resume metadata must trigger a fresh download";

                let xfi = upload_data(&cas_path, original_data).await;
                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let out_path = temp.path().join("resume_complete.txt");
                write(&out_path, original_data).unwrap();

                let journal_path = session.resume_metadata_path(&xfi, &out_path).unwrap();
                std::fs::create_dir_all(journal_path.parent().unwrap()).unwrap();
                let mut journal = ResumeMetadataWriter::open(&journal_path, xfi.merkle_hash().unwrap()).unwrap();
                journal.write_chunk_lengths(&[0]).unwrap();
                drop(journal);

                let (_id, n_bytes) = session.download_file(&xfi, &out_path, true).await.unwrap();

                assert_eq!(n_bytes, original_data.len() as u64);
                assert_eq!(read(&out_path).unwrap(), original_data);
                assert!(!journal_path.exists());

                // The invalid metadata yields no resume point, so nothing on disk was reused: a
                // fresh download, not a resume that fell back.
                let report = session.report();
                assert_eq!(report.resumed_files_count, 0);
                assert_eq!(report.resume_fallback_count, 0);
            })
            .unwrap();
    }

    /// Metadata is created only by `resume = true` downloads, including one into a destination that
    /// does not exist yet. A download that fails leaves its metadata behind, so failing on purpose
    /// (the destination's parent is a regular file) exposes what a download recorded.
    #[test]
    fn test_download_file_records_resume_metadata_only_with_resume() {
        let runtime = get_runtime();
        runtime
            .bridge_sync(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"Resume metadata is only written when resume is requested";

                let xfi = upload_data(&cas_path, original_data).await;
                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let blocker = temp.path().join("blocker");
                write(&blocker, b"not a directory").unwrap();
                let out_path = blocker.join("output.txt");
                let metadata_path = session.resume_metadata_path(&xfi, &out_path).unwrap();

                for resume in [false, true] {
                    session.download_file(&xfi, &out_path, resume).await.unwrap_err();
                    assert_eq!(metadata_path.exists(), resume, "resume = {resume}");
                }
            })
            .unwrap();
    }

    /// A download started from scratch with `resume = true` records every chunk it writes, so an
    /// interruption at any point leaves a prefix the next `resume = true` call can keep.
    #[test]
    fn test_fresh_download_with_resume_records_chunks_and_resumes() {
        let runtime = get_runtime();
        runtime
            .bridge_sync(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = multi_chunk_data(512 * 1024);
                let file_len = original_data.len() as u64;

                let xfi = upload_data(&cas_path, &original_data).await;
                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let out_path = temp.path().join("fresh_resume.bin");
                let metadata_path = session.resume_metadata_path(&xfi, &out_path).unwrap();

                // `download_file_with_id` skips the cleanup that follows a completed download,
                // leaving the metadata exactly as an interruption after the last write would.
                session
                    .download_file_with_id(&xfi, &out_path, true, UniqueId::new())
                    .await
                    .unwrap();

                let mut reader = ResumeMetadataReader::open(&metadata_path).unwrap();
                assert_eq!(reader.hash(), xfi.merkle_hash().unwrap());
                let mut chunk_lengths = Vec::new();
                reader.read_batch(&mut chunk_lengths, usize::MAX).unwrap();
                assert!(chunk_lengths.len() > 1, "test data must span several chunks");
                assert_eq!(chunk_lengths.iter().map(|&l| l as u64).sum::<u64>(), file_len);

                // Interrupt: keep only half the file. Resume restarts at the last recorded chunk
                // boundary that fits in what is left.
                let truncated_len = file_len / 2;
                let resume_offset = chunk_lengths
                    .iter()
                    .scan(0u64, |end, &len| {
                        *end += len as u64;
                        Some(*end)
                    })
                    .take_while(|&end| end <= truncated_len)
                    .last()
                    .unwrap_or(0);
                assert!(resume_offset > 0, "the kept half must contain a whole chunk");
                std::fs::OpenOptions::new()
                    .write(true)
                    .open(&out_path)
                    .unwrap()
                    .set_len(truncated_len)
                    .unwrap();

                let (id, n_bytes) = session.download_file(&xfi, &out_path, true).await.unwrap();

                assert_eq!(n_bytes, file_len);
                assert_eq!(read(&out_path).unwrap(), original_data);
                let item = session.item_report(id).unwrap();
                assert_eq!(item.total_bytes, file_len - resume_offset, "resume must keep the recorded prefix");
                assert_eq!(item.total_verification_bytes_completed, file_len);
                assert!(!metadata_path.exists());
            })
            .unwrap();
    }

    /// A download without `resume` records nothing, so resuming what it left behind starts over.
    #[test]
    fn test_download_without_resume_then_resume_downloads_in_full() {
        let runtime = get_runtime();
        runtime
            .bridge_sync(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = multi_chunk_data(512 * 1024);
                let file_len = original_data.len() as u64;

                let xfi = upload_data(&cas_path, &original_data).await;
                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let out_path = temp.path().join("no_resume.bin");
                let metadata_path = session.resume_metadata_path(&xfi, &out_path).unwrap();

                session
                    .download_file_with_id(&xfi, &out_path, false, UniqueId::new())
                    .await
                    .unwrap();
                assert!(!metadata_path.exists());

                // Interrupt: keep only half the file.
                std::fs::OpenOptions::new()
                    .write(true)
                    .open(&out_path)
                    .unwrap()
                    .set_len(file_len / 2)
                    .unwrap();

                let (id, n_bytes) = session.download_file(&xfi, &out_path, true).await.unwrap();

                assert_eq!(n_bytes, file_len);
                assert_eq!(read(&out_path).unwrap(), original_data);
                assert_eq!(session.item_report(id).unwrap().total_bytes, file_len);
            })
            .unwrap();
    }

    #[test]
    fn test_download_file_creates_parent_dirs() {
        let runtime = get_runtime();
        runtime
            .bridge_sync(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"nested directory test";

                let xfi = upload_data(&cas_path, original_data).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let out_path = temp.path().join("deep").join("nested").join("dir").join("output.txt");
                assert!(!out_path.parent().unwrap().exists());

                session.download_file(&xfi, &out_path, false).await.unwrap();

                assert_eq!(read(&out_path).unwrap(), original_data);
            })
            .unwrap();
    }

    #[test]
    fn test_download_to_writer() {
        let runtime = get_runtime();
        runtime
            .bridge_sync(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"0123456789abcdef";

                let xfi = upload_data(&cas_path, original_data).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let out_path = temp.path().join("partial_writer.txt");
                write(&out_path, vec![0u8; original_data.len()]).unwrap();

                let mut file = std::fs::OpenOptions::new().write(true).open(&out_path).unwrap();
                file.seek(SeekFrom::Start(4)).unwrap();

                let (_id, n_bytes) = session.download_to_writer(&xfi, 4..12, file).await.unwrap();

                assert_eq!(n_bytes, 8);
                let result = read(&out_path).unwrap();
                assert_eq!(&result[4..12], &original_data[4..12]);
            })
            .unwrap();
    }

    #[test]
    fn test_download_to_writer_parallel_partitioned_file() {
        let runtime = get_runtime();
        runtime
            .bridge_sync(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"abcdefghijklmnopqrstuvwxyz0123456789";

                let xfi = upload_data(&cas_path, original_data).await;
                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let out_path = temp.path().join("partitioned.txt");
                write(&out_path, vec![0u8; original_data.len()]).unwrap();

                let n_parts = 5u64;
                let total = original_data.len() as u64;
                let mut tasks = Vec::new();

                for idx in 0..n_parts {
                    let start = (idx * total) / n_parts;
                    let end = ((idx + 1) * total) / n_parts;
                    if start == end {
                        continue;
                    }

                    let session = session.clone();
                    let xfi = xfi.clone();
                    let out_path = out_path.clone();
                    tasks.push(tokio::spawn(async move {
                        let mut writer = std::fs::OpenOptions::new().write(true).open(out_path).unwrap();
                        writer.seek(SeekFrom::Start(start)).unwrap();
                        session.download_to_writer(&xfi, start..end, writer).await
                    }));
                }

                for task in tasks {
                    task.await.unwrap().unwrap();
                }

                let result = read(&out_path).unwrap();
                assert_eq!(result, original_data);
            })
            .unwrap();
    }

    #[test]
    fn test_download_multiple_files_concurrent() {
        let runtime = get_runtime();
        runtime
            .bridge_sync(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");

                let data_a = b"File A content for concurrent test";
                let data_b = b"File B content for concurrent test - different";

                let xfi_a = upload_data(&cas_path, data_a).await;
                let xfi_b = upload_data(&cas_path, data_b).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let out_a = temp.path().join("out_a.txt");
                let out_b = temp.path().join("out_b.txt");

                let session_a = session.clone();
                let xfi_a_clone = xfi_a.clone();
                let out_a_clone = out_a.clone();
                let task_a =
                    tokio::spawn(async move { session_a.download_file(&xfi_a_clone, &out_a_clone, false).await });

                let session_b = session.clone();
                let xfi_b_clone = xfi_b.clone();
                let out_b_clone = out_b.clone();
                let task_b =
                    tokio::spawn(async move { session_b.download_file(&xfi_b_clone, &out_b_clone, false).await });

                task_a.await.unwrap().unwrap();
                task_b.await.unwrap().unwrap();

                assert_eq!(read(&out_a).unwrap(), data_a);
                assert_eq!(read(&out_b).unwrap(), data_b);
            })
            .unwrap();
    }

    // ==================== Download Stream Tests ====================

    #[test]
    fn test_download_stream_async() {
        let runtime = get_runtime();
        runtime
            .bridge_sync(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"Hello, streaming download!";

                let xfi = upload_data(&cas_path, original_data).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let (_id, mut stream) = session.download_stream(&xfi, None).await.unwrap();

                let mut collected = Vec::new();
                while let Some(chunk) = stream.next().await.unwrap() {
                    collected.extend_from_slice(&chunk);
                }

                assert_eq!(collected, original_data);
            })
            .unwrap();
    }

    #[test]
    fn test_download_stream_blocking() {
        let runtime = get_runtime();
        runtime
            .bridge_sync(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"Blocking stream test data";

                let xfi = upload_data(&cas_path, original_data).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let (_id, stream) = session.download_stream(&xfi, None).await.unwrap();

                let collected = tokio::task::spawn_blocking(move || {
                    let mut stream = stream;
                    let mut buf = Vec::new();
                    while let Some(chunk) = stream.blocking_next().unwrap() {
                        buf.extend_from_slice(&chunk);
                    }
                    buf
                })
                .await
                .unwrap();

                assert_eq!(collected, original_data);
            })
            .unwrap();
    }

    #[test]
    fn test_download_stream_returns_none_after_finish() {
        let runtime = get_runtime();
        runtime
            .bridge_sync(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"Extra none calls";

                let xfi = upload_data(&cas_path, original_data).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let (_id, mut stream) = session.download_stream(&xfi, None).await.unwrap();

                while stream.next().await.unwrap().is_some() {}

                // Subsequent calls should return Ok(None)
                assert!(stream.next().await.unwrap().is_none());
                assert!(stream.next().await.unwrap().is_none());
            })
            .unwrap();
    }

    #[test]
    fn test_download_stream_multiple_concurrent() {
        let runtime = get_runtime();
        runtime
            .bridge_sync(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");

                let data_a = b"Stream A for concurrent download";
                let data_b = b"Stream B for concurrent download - different";

                let xfi_a = upload_data(&cas_path, data_a).await;
                let xfi_b = upload_data(&cas_path, data_b).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let (_id_a, mut stream_a) = session.download_stream(&xfi_a, None).await.unwrap();
                let (_id_b, mut stream_b) = session.download_stream(&xfi_b, None).await.unwrap();

                let task_a = tokio::spawn(async move {
                    let mut buf = Vec::new();
                    while let Some(chunk) = stream_a.next().await.unwrap() {
                        buf.extend_from_slice(&chunk);
                    }
                    buf
                });

                let task_b = tokio::spawn(async move {
                    let mut buf = Vec::new();
                    while let Some(chunk) = stream_b.next().await.unwrap() {
                        buf.extend_from_slice(&chunk);
                    }
                    buf
                });

                let result_a = task_a.await.unwrap();
                let result_b = task_b.await.unwrap();

                assert_eq!(result_a, data_a);
                assert_eq!(result_b, data_b);
            })
            .unwrap();
    }

    #[test]
    fn test_drop_stream_without_reading() {
        let runtime = get_runtime();
        runtime
            .bridge_sync(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"Drop-without-reading cleanup test";

                let xfi = upload_data(&cas_path, original_data).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let (_id, stream) = session.download_stream(&xfi, None).await.unwrap();
                drop(stream);
                tokio::task::yield_now().await;

                let out_path = temp.path().join("after_drop.txt");
                session.download_file(&xfi, &out_path, false).await.unwrap();
                assert_eq!(read(&out_path).unwrap(), original_data);
            })
            .unwrap();
    }

    #[test]
    fn test_drop_stream_multiple_cycles_then_download() {
        let runtime = get_runtime();
        runtime
            .bridge_sync(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"Multi-cycle drop cleanup test";

                let xfi = upload_data(&cas_path, original_data).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                for i in 0..5u32 {
                    let (_id, mut stream) = session.download_stream(&xfi, None).await.unwrap();
                    if i % 3 == 0 {
                        let _ = stream.next().await;
                    }
                    drop(stream);
                    tokio::task::yield_now().await;
                }

                let out_path = temp.path().join("after_cycles.txt");
                session.download_file(&xfi, &out_path, false).await.unwrap();
                assert_eq!(read(&out_path).unwrap(), original_data);
            })
            .unwrap();
    }

    #[test]
    fn test_drop_stream_blocking_mid_read_then_download() {
        let runtime = get_runtime();
        runtime
            .bridge_sync(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"Blocking drop cleanup test data";

                let xfi = upload_data(&cas_path, original_data).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let (_id, stream) = session.download_stream(&xfi, None).await.unwrap();

                tokio::task::spawn_blocking(move || {
                    let mut stream = stream;
                    let _chunk = stream.blocking_next().unwrap();
                })
                .await
                .unwrap();

                tokio::task::yield_now().await;

                let out_path = temp.path().join("after_blocking_drop.txt");
                session.download_file(&xfi, &out_path, false).await.unwrap();
                assert_eq!(read(&out_path).unwrap(), original_data);
            })
            .unwrap();
    }

    #[test]
    fn test_cancel_stream_before_start_returns_none() {
        let runtime = get_runtime();
        runtime
            .bridge_sync(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"Cancel-before-start stream test";

                let xfi = upload_data(&cas_path, original_data).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let (_id, mut stream) = session.download_stream(&xfi, None).await.unwrap();
                stream.cancel();
                assert!(stream.next().await.unwrap().is_none());
                assert!(stream.next().await.unwrap().is_none());
            })
            .unwrap();
    }

    #[test]
    fn test_cancel_stream_after_first_chunk_returns_none() {
        let runtime = get_runtime();
        runtime
            .bridge_sync(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"Cancel-after-first-chunk stream test data";

                let xfi = upload_data(&cas_path, original_data).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let (_id, mut stream) = session.download_stream(&xfi, None).await.unwrap();
                let _ = stream.next().await.unwrap();
                stream.cancel();
                assert!(stream.next().await.unwrap().is_none());
                assert!(stream.next().await.unwrap().is_none());

                let out_path = temp.path().join("after_cancel.txt");
                session.download_file(&xfi, &out_path, false).await.unwrap();
                assert_eq!(read(&out_path).unwrap(), original_data);
            })
            .unwrap();
    }

    // ==================== Range Download Tests ====================

    #[test]
    fn test_download_to_writer_range_from() {
        let runtime = get_runtime();
        runtime
            .clone()
            .external_run_async_task(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"0123456789abcdef";

                let xfi = upload_data(&cas_path, original_data).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let out_path = temp.path().join("range_from.bin");
                let file = std::fs::File::create(&out_path).unwrap();
                let (_id, n_bytes) = session.download_to_writer(&xfi, 4.., file).await.unwrap();

                assert_eq!(n_bytes, 12);
                assert_eq!(read(&out_path).unwrap(), &original_data[4..]);
            })
            .unwrap();
    }

    #[test]
    fn test_download_to_writer_range_to() {
        let runtime = get_runtime();
        runtime
            .clone()
            .external_run_async_task(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"0123456789abcdef";

                let xfi = upload_data(&cas_path, original_data).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let out_path = temp.path().join("range_to.bin");
                let file = std::fs::File::create(&out_path).unwrap();
                let (_id, n_bytes) = session.download_to_writer(&xfi, ..8, file).await.unwrap();

                assert_eq!(n_bytes, 8);
                assert_eq!(read(&out_path).unwrap(), &original_data[..8]);
            })
            .unwrap();
    }

    #[test]
    fn test_download_to_writer_full_range() {
        let runtime = get_runtime();
        runtime
            .clone()
            .external_run_async_task(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"0123456789abcdef";

                let xfi = upload_data(&cas_path, original_data).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let out_path = temp.path().join("full_range.bin");
                let file = std::fs::File::create(&out_path).unwrap();
                let (_id, n_bytes) = session.download_to_writer(&xfi, .., file).await.unwrap();

                assert_eq!(n_bytes, original_data.len() as u64);
                assert_eq!(read(&out_path).unwrap(), original_data);
            })
            .unwrap();
    }

    #[test]
    fn test_download_to_writer_range_inclusive() {
        let runtime = get_runtime();
        runtime
            .clone()
            .external_run_async_task(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"0123456789abcdef";

                let xfi = upload_data(&cas_path, original_data).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let out_path = temp.path().join("range_incl.bin");
                let file = std::fs::File::create(&out_path).unwrap();
                let (_id, n_bytes) = session.download_to_writer(&xfi, 2..=5, file).await.unwrap();

                assert_eq!(n_bytes, 4);
                assert_eq!(read(&out_path).unwrap(), &original_data[2..=5]);
            })
            .unwrap();
    }

    // ==================== Range Stream Tests ====================

    #[test]
    fn test_download_stream_range_bounded() {
        let runtime = get_runtime();
        runtime
            .clone()
            .external_run_async_task(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"0123456789abcdef";

                let xfi = upload_data(&cas_path, original_data).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let (_id, mut stream) = session.download_stream_range(&xfi, 4..12).await.unwrap();

                let mut collected = Vec::new();
                while let Some(chunk) = stream.next().await.unwrap() {
                    collected.extend_from_slice(&chunk);
                }

                assert_eq!(collected, &original_data[4..12]);
            })
            .unwrap();
    }

    #[test]
    fn test_download_stream_range_from() {
        let runtime = get_runtime();
        runtime
            .clone()
            .external_run_async_task(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"0123456789abcdef";

                let xfi = upload_data(&cas_path, original_data).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let (_id, mut stream) = session.download_stream_range(&xfi, 10..).await.unwrap();

                let mut collected = Vec::new();
                while let Some(chunk) = stream.next().await.unwrap() {
                    collected.extend_from_slice(&chunk);
                }

                assert_eq!(collected, &original_data[10..]);
            })
            .unwrap();
    }

    #[test]
    fn test_download_stream_range_to() {
        let runtime = get_runtime();
        runtime
            .clone()
            .external_run_async_task(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"0123456789abcdef";

                let xfi = upload_data(&cas_path, original_data).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let (_id, mut stream) = session.download_stream_range(&xfi, ..6).await.unwrap();

                let mut collected = Vec::new();
                while let Some(chunk) = stream.next().await.unwrap() {
                    collected.extend_from_slice(&chunk);
                }

                assert_eq!(collected, &original_data[..6]);
            })
            .unwrap();
    }

    // ==================== Download with unknown file size ====================

    #[test]
    fn test_download_file_unknown_size() {
        let runtime = get_runtime();
        runtime
            .clone()
            .external_run_async_task(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"File with unknown size test";

                let xfi = upload_data(&cas_path, original_data).await;
                let xfi_no_size = XetFileInfo::new_hash_only(xfi.hash().to_string());

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let out_path = temp.path().join("output_unknown.txt");
                let (_id, n_bytes) = session.download_file(&xfi_no_size, &out_path, false).await.unwrap();

                assert_eq!(n_bytes, original_data.len() as u64);
                assert_eq!(read(&out_path).unwrap(), original_data);
            })
            .unwrap();
    }

    #[test]
    fn test_download_stream_unknown_size() {
        let runtime = get_runtime();
        runtime
            .clone()
            .external_run_async_task(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"Stream with unknown size test";

                let xfi = upload_data(&cas_path, original_data).await;
                let xfi_no_size = XetFileInfo::new_hash_only(xfi.hash().to_string());

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let (_id, mut stream) = session.download_stream(&xfi_no_size, None).await.unwrap();

                let mut collected = Vec::new();
                while let Some(chunk) = stream.next().await.unwrap() {
                    collected.extend_from_slice(&chunk);
                }

                assert_eq!(collected, original_data);
            })
            .unwrap();
    }

    #[cfg(not(debug_assertions))]
    #[test]
    fn test_download_file_size_mismatch_error() {
        let runtime = get_runtime();
        runtime
            .clone()
            .external_run_async_task(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"Size mismatch test data";

                let xfi = upload_data(&cas_path, original_data).await;
                let wrong_size_xfi = XetFileInfo::new(xfi.hash().to_string(), 999);

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let out_path = temp.path().join("output_mismatch.txt");
                let err = session.download_file(&wrong_size_xfi, &out_path, false).await.unwrap_err();

                assert!(
                    matches!(err, DataError::SizeMismatch { expected: 999, .. }),
                    "Expected SizeMismatch error, got: {err:?}"
                );
            })
            .unwrap();
    }

    // ==================== range_bounds_to_file_range unit tests ====================

    #[test]
    fn test_range_bounds_conversion() {
        use super::range_bounds_to_file_range;

        assert_eq!(range_bounds_to_file_range(&(..), None).unwrap(), None);
        assert_eq!(range_bounds_to_file_range(&(0..100), None).unwrap(), Some(FileRange::new(0, 100)));
        assert_eq!(range_bounds_to_file_range(&(5..), None).unwrap(), Some(FileRange::new(5, u64::MAX)));
        assert_eq!(range_bounds_to_file_range(&(..50), None).unwrap(), Some(FileRange::new(0, 50)));
        assert_eq!(range_bounds_to_file_range(&(10..=19), None).unwrap(), Some(FileRange::new(10, 20)));
    }

    #[test]
    fn test_range_bounds_inverted_range_errors() {
        use super::range_bounds_to_file_range;

        let result = range_bounds_to_file_range(&(10..5), None);
        assert!(result.is_err());
    }

    #[test]
    fn test_range_bounds_known_file_size() {
        use super::range_bounds_to_file_range;

        assert_eq!(range_bounds_to_file_range(&(0..100), Some(16)).unwrap(), Some(FileRange::new(0, 100)));
        assert_eq!(range_bounds_to_file_range(&(15..), Some(16)).unwrap(), Some(FileRange::new(15, u64::MAX)));
        assert!(matches!(range_bounds_to_file_range(&(16..), Some(16)), Err(DataError::ParameterError(_))));
        assert!(matches!(range_bounds_to_file_range(&(20..30), Some(16)), Err(DataError::ParameterError(_))));
        // An empty file still accepts ranges starting at 0.
        assert_eq!(range_bounds_to_file_range(&(0..0), Some(0)).unwrap(), Some(FileRange::new(0, 0)));
        assert_eq!(range_bounds_to_file_range(&(..10), Some(0)).unwrap(), Some(FileRange::new(0, 10)));
    }

    #[test]
    fn test_download_to_writer_empty_range() {
        let runtime = get_runtime();
        runtime
            .clone()
            .external_run_async_task(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"0123456789abcdef";

                let xfi = upload_data(&cas_path, original_data).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let out_path = temp.path().join("empty_range.bin");
                let file = std::fs::File::create(&out_path).unwrap();
                let (_id, n_bytes) = session.download_to_writer(&xfi, 5..5, file).await.unwrap();

                assert_eq!(n_bytes, 0);
                assert_eq!(read(&out_path).unwrap(), &[] as &[u8]);
            })
            .unwrap();
    }

    #[test]
    fn test_download_to_writer_inverted_range_errors() {
        let runtime = get_runtime();
        runtime
            .clone()
            .external_run_async_task(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"0123456789abcdef";

                let xfi = upload_data(&cas_path, original_data).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let out_path = temp.path().join("inverted_range.bin");
                let file = std::fs::File::create(&out_path).unwrap();
                let result = session.download_to_writer(&xfi, 10..5, file).await;

                assert!(result.is_err());
            })
            .unwrap();
    }

    #[test]
    fn test_download_stream_inverted_range_errors() {
        let runtime = get_runtime();
        runtime
            .clone()
            .external_run_async_task(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"0123456789abcdef";

                let xfi = upload_data(&cas_path, original_data).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let result = session.download_stream(&xfi, Some(10..5)).await;
                assert!(matches!(result, Err(DataError::ParameterError(_))));

                let result = session.download_unordered_stream(&xfi, Some(10..5)).await;
                assert!(matches!(result, Err(DataError::ParameterError(_))));
                assert_eq!(session.n_items(), 0);
            })
            .unwrap();
    }

    #[test]
    fn test_download_stream_range_start_beyond_file_size_errors() {
        let runtime = get_runtime();
        runtime
            .clone()
            .external_run_async_task(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"0123456789abcdef";

                let xfi = upload_data(&cas_path, original_data).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let result = session.download_stream(&xfi, Some(16..20)).await;
                assert!(matches!(result, Err(DataError::ParameterError(_))));

                let result = session.download_unordered_stream(&xfi, Some(16..20)).await;
                assert!(matches!(result, Err(DataError::ParameterError(_))));

                let result = session.download_stream_range(&xfi, 16..).await;
                assert!(matches!(result, Err(DataError::ParameterError(_))));
                assert_eq!(session.n_items(), 0);
            })
            .unwrap();
    }

    #[test]
    fn test_download_to_writer_range_start_beyond_file_size_errors() {
        let runtime = get_runtime();
        runtime
            .clone()
            .external_run_async_task(async {
                let temp = tempdir().unwrap();
                let cas_path = temp.path().join("cas");
                let original_data = b"0123456789abcdef";

                let xfi = upload_data(&cas_path, original_data).await;

                let config = TranslatorConfig::local_config(&XetContext::default().unwrap(), &cas_path).unwrap();
                let session = FileDownloadSession::new(config.into(), None).await.unwrap();

                let out_path = temp.path().join("beyond_size.bin");
                let file = std::fs::File::create(&out_path).unwrap();
                let result = session.download_to_writer(&xfi, 100000.., file).await;

                assert!(matches!(result, Err(DataError::ParameterError(_))));
                assert_eq!(session.n_items(), 0);
            })
            .unwrap();
    }
}
