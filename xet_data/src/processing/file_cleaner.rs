use std::sync::Arc;

use bytes::Bytes;
use jiff::Timestamp;
use tokio::task::JoinHandle;
#[cfg(target_family = "wasm")]
use tokio_with_wasm::alias as tokio;
use tracing::{Instrument, debug_span, info, instrument};
use xet_core_structures::merklehash::ChunkHashList;
use xet_core_structures::metadata_shard::Sha256;
use xet_core_structures::metadata_shard::file_structs::{FileMetadataExt, MDBFileInfo};
use xet_runtime::core::XetContext;

use super::XetFileInfo;
use super::deduplication_interface::UploadSessionDataManager;
use super::file_upload_session::FileUploadSession;
use super::sha256::Sha256Generator;
use crate::deduplication::{Chunk, Chunker, DeduplicationMetrics, FileDeduper};
use crate::error::{DataError, Result};
use crate::progress_tracking::upload_tracking::CompletionTrackerFileId;

/// Controls how SHA-256 is handled during file cleaning.
#[derive(Clone, Copy)]
pub enum Sha256Policy {
    /// Compute SHA-256 from the file data.
    Compute,
    /// Use a pre-computed SHA-256 value.
    Provided(Sha256),
    /// Skip SHA-256 entirely; no metadata_ext is written to the shard.
    Skip,
}

impl Sha256Policy {
    /// Returns `Skip` when `true`, `Compute` when `false`.
    pub fn from_skip(skip: bool) -> Self {
        if skip { Self::Skip } else { Self::Compute }
    }

    /// Parses a hex-encoded SHA-256 string into a policy.
    ///
    /// Returns `Provided(hash)` if the hex is valid, `Compute` otherwise.
    pub fn from_hex(hex: &str) -> Self {
        Sha256::from_hex(hex).ok().into()
    }
}

impl From<Option<Sha256>> for Sha256Policy {
    fn from(sha256: Option<Sha256>) -> Self {
        match sha256 {
            Some(hash) => Self::Provided(hash),
            None => Self::Compute,
        }
    }
}

/// A class that encapsulates the clean and data task around a single file.
pub struct SingleFileCleaner {
    ctx: XetContext,

    // File name, if known.
    file_name: Option<Arc<str>>,

    // Completion id
    file_id: CompletionTrackerFileId,

    // Common state.
    session: Arc<FileUploadSession>,

    // The chunker.
    chunker: Chunker,

    // The deduplication interface; batches run in the background.
    dedup_state: DedupState,

    // SHA-256 generator, present only when computing from file data.
    sha_generator: Option<Sha256Generator>,

    // Pre-computed or finalized SHA-256 value.
    provided_sha256: Option<Sha256>,

    // Start time
    start_time: Timestamp,
}

/// Where the file's deduper is between operations. Starting `Idle` keeps construction free of
/// `tokio::spawn`, so a cleaner can be created outside a Tokio runtime.
enum DedupState {
    /// No batch is running; the deduper is ready for the next one.
    Idle(Box<FileDeduper<UploadSessionDataManager>>),
    /// A background task is processing a batch and hands the deduper back when done.
    Running(JoinHandle<Result<FileDeduper<UploadSessionDataManager>>>),
    /// The deduper is gone: a batch failed, or the current operation took it.
    Empty,
}

impl SingleFileCleaner {
    pub(crate) fn new(
        file_name: Option<Arc<str>>,
        file_id: CompletionTrackerFileId,
        sha256: Sha256Policy,
        session: Arc<FileUploadSession>,
    ) -> Self {
        let ctx = session.ctx.clone();
        let deduper = FileDeduper::new(UploadSessionDataManager::new(session.clone()), file_id, ctx.clone());

        let (sha_generator, provided_sha256) = match sha256 {
            Sha256Policy::Compute => (Some(Sha256Generator::new(ctx.clone())), None),
            Sha256Policy::Provided(hash) => (None, Some(hash)),
            Sha256Policy::Skip => (None, None),
        };

        Self {
            ctx,
            file_name,
            file_id,
            dedup_state: DedupState::Idle(Box::new(deduper)),
            session,
            chunker: crate::deduplication::Chunker::default(),
            sha_generator,
            provided_sha256,
            start_time: Timestamp::now(),
        }
    }

    /// Gets the dedupe manager to process new chunks, by first
    /// waiting for background operations to complete, then triggering a
    /// new background task.
    async fn deduper_process_chunks(&mut self, chunks: Arc<[Chunk]>) -> Result<()> {
        let mut deduper = self.join_deduper().await?;

        let num_chunks = chunks.len();

        let dedup_background = tokio::spawn(
            async move {
                deduper.process_chunks(&chunks).await?;
                Ok(deduper)
            }
            .instrument(debug_span!("deduper::process_chunks_task", num_chunks).or_current()),
        );

        self.dedup_state = DedupState::Running(dedup_background);

        Ok(())
    }

    /// Takes the deduper, first waiting for its running batch. The handle is awaited in place,
    /// so if the caller is cancelled mid-wait (e.g. a cancelled write), `abort` can still join it.
    async fn join_deduper(&mut self) -> Result<FileDeduper<UploadSessionDataManager>> {
        if let DedupState::Running(handle) = &mut self.dedup_state {
            let result = handle.await;
            self.dedup_state = DedupState::Empty;
            return result?;
        }

        match std::mem::replace(&mut self.dedup_state, DedupState::Empty) {
            DedupState::Idle(deduper) => Ok(*deduper),
            _ => Err(DataError::InternalError("deduplication task already failed".to_string())),
        }
    }

    pub async fn add_data(&mut self, data: &[u8]) -> Result<()> {
        self.add_data_from_bytes(Bytes::copy_from_slice(data)).await
    }

    pub async fn add_data_from_bytes(&mut self, data: Bytes) -> Result<()> {
        let block_size = usize::try_from(*self.ctx.config.data.ingestion_block_size)
            .expect("ingestion_block_size exceeds usize::MAX on this target");
        if data.len() > block_size {
            let mut pos = 0;
            while pos < data.len() {
                let next_pos = usize::min(pos + block_size, data.len());
                self.add_data_chunk_impl(data.slice(pos..next_pos)).await?;
                pos = next_pos;
            }
        } else {
            self.add_data_chunk_impl(data).await?;
        }

        Ok(())
    }

    #[instrument(skip_all, level="debug", name = "FileCleaner::add_data", fields(file_name=self.file_name.as_ref().map(|s|s.to_string()), len=data.len()))]
    async fn add_data_chunk_impl(&mut self, data: Bytes) -> Result<()> {
        // If the file size was not specified at the beginning, then incrementally update tho total size with
        // how much data we know about.
        self.session
            .completion_tracker
            .increment_file_size(self.file_id, data.len() as u64);

        // Put the chunking on a compute thread so it doesn't tie up the async schedulers
        let chunk_data_jh = {
            let mut chunker = std::mem::take(&mut self.chunker);
            let data = data.clone();
            let runtime = self.ctx.runtime.clone();

            runtime.spawn_blocking(move || {
                let chunks: Arc<[Chunk]> = Arc::from(chunker.next_block_bytes(&data, false));
                (chunks, chunker)
            })
        };

        // Update the sha256 hasher, which hands this off to be done in the background.
        if let Some(ref mut generator) = self.sha_generator {
            generator.update_owned(data).await?;
        }

        // Get the chunk data and start processing it.
        let (chunks, chunker) = chunk_data_jh.await?;

        // Restore the chunker state.
        self.chunker = chunker;

        // It's possible this didn't actually add any data in.
        if chunks.is_empty() {
            return Ok(());
        }

        // Run the deduplication interface here.
        self.deduper_process_chunks(chunks).await?;

        Ok(())
    }

    /// Ensures all current background work is completed.
    pub async fn checkpoint(&mut self) -> Result<()> {
        // Flush the background process by sending it a dummy bit of data.
        self.deduper_process_chunks(Arc::new([])).await
    }

    /// Return the representation of the file after clean as a pointer file instance.
    pub async fn finish(self) -> Result<(XetFileInfo, DeduplicationMetrics)> {
        let (info, _chunks, metrics) = self.finish_with_chunks().await?;
        Ok((info, metrics))
    }

    /// Same as [`finish`], but also returns the per-chunk hash list produced during CDC.
    /// Only needed by composition flows (e.g. `upload_ranges`) that build partial
    /// `MerkleHashSubtree` nodes for newly-uploaded windows; regular uploads should call
    /// [`finish`] instead.
    #[instrument(skip_all, name = "FileCleaner::finish_with_chunks", fields(file_name=self.file_name.as_ref().map(|s|s.to_string())))]
    pub async fn finish_with_chunks(mut self) -> Result<(XetFileInfo, ChunkHashList, DeduplicationMetrics)> {
        let (file_info, chunk_hashes, _, deduplication_metrics) = self.finish_inner(true).await?;
        Ok((file_info, chunk_hashes, deduplication_metrics))
    }

    /// Like `finish_with_chunks`, but does NOT register the file's MDBFileInfo in the
    /// session shard. Returns the MDBFileInfo directly so the caller can compose it into a
    /// larger file without creating orphan shard entries.
    pub async fn finish_with_chunks_detached(
        mut self,
    ) -> Result<(XetFileInfo, ChunkHashList, MDBFileInfo, DeduplicationMetrics)> {
        self.finish_inner(false).await
    }

    /// Like [`finish`](Self::finish), but if finishing fails the file is given up as in
    /// [`abort`](Self::abort), so a caller that may leave the file out of the session does not
    /// leave it in progress tracking.
    pub async fn finish_or_abort(mut self) -> Result<(XetFileInfo, DeduplicationMetrics)> {
        match self.finish_inner(true).await {
            Ok((file_info, _, _, deduplication_metrics)) => Ok((file_info, deduplication_metrics)),
            Err(e) => {
                self.abort().await;
                Err(e)
            },
        }
    }

    /// Gives up on this file: waits for in-flight deduplication, then drops the file from progress
    /// tracking. The task is joined, not aborted, because cancelling it mid-registration could
    /// leave the shard referencing a xorb that is never uploaded.
    pub async fn abort(mut self) {
        // The file is being discarded, so a dedup failure here has nothing to report to.
        let _ = self.join_deduper().await;

        self.session.completion_tracker.abort_file(self.file_id);
    }

    /// The finish steps. Borrows the cleaner so [`finish_or_abort`](Self::finish_or_abort) can still
    /// give it up when they fail.
    async fn finish_inner(
        &mut self,
        register: bool,
    ) -> Result<(XetFileInfo, ChunkHashList, MDBFileInfo, DeduplicationMetrics)> {
        if let Some(chunk) = self.chunker.finish() {
            let data = Arc::new([chunk]);
            self.deduper_process_chunks(data).await?;
        }

        let sha_gen = self.sha_generator.take();
        let provided_sha256 = self.provided_sha256;
        let sha_fut = async move {
            match sha_gen {
                Some(generator) => Ok::<_, DataError>(Some(generator.finalize().await?)),
                None => Ok(provided_sha256),
            }
        };
        let (sha256, deduper) = tokio::try_join!(sha_fut, self.join_deduper())?;
        let metadata_ext = sha256.map(FileMetadataExt::new);

        let (file_hash, chunk_hashes, remaining_file_data, deduplication_metrics) = deduper.finalize(metadata_ext);

        let file_info = XetFileInfo {
            hash: file_hash.hex(),
            file_size: Some(deduplication_metrics.total_bytes),
            sha256: sha256.map(|s| s.hex()),
        };

        // `file_size` above is reported from `total_bytes`, an accumulated metrics counter, while
        // the file's actual content is described by the entries in `pending_file_info`. If the two
        // disagree, the size handed back to the caller does not describe the data that was just
        // written. Callers persist that size alongside the file hash, so a mismatch is only
        // detected much later — and by then the two are permanently out of step. Fail here instead.
        //
        // This was a debug-only assertion, which meant release builds shipped a wrong size in
        // silence; see the defrag-prevented dedup double-count fixed in `FileDeduper`.
        if remaining_file_data.pending_file_info.len() != 1 {
            return Err(DataError::InternalError(format!(
                "expected exactly one pending file info after clean, found {}",
                remaining_file_data.pending_file_info.len()
            )));
        }
        let described_size = remaining_file_data.pending_file_info[0].0.file_size();
        if described_size != deduplication_metrics.total_bytes {
            return Err(DataError::InternalError(format!(
                "file size mismatch after clean: file info describes {described_size} bytes but \
                 deduplication metrics report {}",
                deduplication_metrics.total_bytes
            )));
        }

        let mdb_file_info = if register {
            self.session
                .register_single_file_clean_completion(remaining_file_data, &deduplication_metrics)
                .await?;
            MDBFileInfo::default()
        } else {
            self.session
                .register_single_file_clean_completion_detached(remaining_file_data, &deduplication_metrics)
                .await?
        };

        info!(
            target: "client_telemetry",
            action = "clean",
            file_name = self.file_name.as_deref().unwrap_or_default().to_string(),
            file_size_count = deduplication_metrics.total_bytes,
            new_bytes_count = deduplication_metrics.new_bytes,
            start_ts = %self.start_time,
            end_processing_ts = %Timestamp::now(),
        );

        Ok((file_info, chunk_hashes, mdb_file_info, deduplication_metrics))
    }
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;
    use crate::processing::configurations::TranslatorConfig;

    #[test]
    fn test_finish_or_abort_untracks_file_on_failure() {
        let temp = tempdir().unwrap();
        let ctx = XetContext::default().unwrap();
        let config = TranslatorConfig::local_config(&ctx, &temp.path().join("cas")).unwrap();

        ctx.runtime
            .bridge_sync(async move {
                let session = FileUploadSession::new(config.into()).await.unwrap();
                let (_id, mut cleaner) = session.start_clean(None, None, Sha256Policy::Skip).unwrap();
                cleaner.add_data(b"unfinished").await.unwrap();

                // Stand-in for a failed dedup batch, which makes finishing fail.
                cleaner.dedup_state = DedupState::Empty;
                assert!(cleaner.finish_or_abort().await.is_err());
                assert_eq!(session.report().total_bytes, 0);
            })
            .unwrap();
    }
}
