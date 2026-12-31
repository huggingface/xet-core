use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::SystemTime;

use bytes::Bytes;
use tempfile::TempDir;
use tokio::sync::Mutex;
use tokio::task::JoinSet;
use tracing::{Instrument, debug, info, info_span};
use xet_client::cas_client::{Client, ShardUploadProgressCallback, ShardUploadProgressType};
use xet_core_structures::merklehash::MerkleHash;
use xet_core_structures::metadata_shard::file_structs::{FileDataSequenceEntry, MDBFileInfo};
use xet_core_structures::metadata_shard::session_directory::{
    ShardMergeResult, consolidate_shards_in_directory, merge_shards_background,
};
use xet_core_structures::metadata_shard::shard_in_memory::MDBInMemoryShard;
use xet_core_structures::metadata_shard::utils::parse_shard_filename;
use xet_core_structures::metadata_shard::xorb_structs::MDBXorbInfo;
use xet_core_structures::metadata_shard::{
    ChunkIndexSizeEnforcement, MDB_SHARD_LOCAL_CACHE_EXPIRATION, MDB_SHARD_TARGET_SIZE, ShardFileManager,
    get_shard_file_cache,
};
use xet_runtime::core::XetContext;
use xet_runtime::error_printer::ErrorPrinter;

use super::super::configurations::TranslatorConfig;
use crate::error::Result;
use crate::processing::UploadShardCachePolicy;
use crate::progress_tracking::upload_tracking::CompletionTracker;
use crate::telemetry::ShardCacheUsage;

pub struct SessionShardInterface {
    ctx: XetContext,
    session_shard_manager: Arc<ShardFileManager>,
    cache_shard_manager: Arc<ShardFileManager>,
    cache_policy: UploadShardCachePolicy,
    shard_cache_usage: ShardCacheUsage,

    client: Arc<dyn Client + Send + Sync>,
    completion_tracker: Arc<CompletionTracker>,

    dry_run: bool,

    // A place to write out shards that can help a future session resume.
    xorb_metadata_staging_dir: PathBuf,

    // If a previous session has been resumed, then we can query against that.  However, this has to
    // be handled differently than the regular session as these xorbs have already been uploaded and are thus
    // tracked differently by the completion tracking.
    resumed_session_shard_manager: Option<Arc<ShardFileManager>>,

    // We can remove these shards on final upload success.
    staged_shards_to_remove_on_success: Vec<PathBuf>,

    // The last time we flushed xorb metadata to disk and the current state of xorb metadata.
    xorb_metadata_staging: Mutex<(SystemTime, MDBInMemoryShard)>,

    _shard_session_dir: TempDir,
}

impl SessionShardInterface {
    pub async fn new(
        ctx: &XetContext,
        config: Arc<TranslatorConfig>,
        client: Arc<dyn Client + Send + Sync>,
        completion_tracker: Arc<CompletionTracker>,
        dry_run: bool,
        cache_policy: UploadShardCachePolicy,
    ) -> Result<Self> {
        // Create a temporary session directory where we hold all the shards before upload.
        std::fs::create_dir_all(&config.shard_session_directory)?;
        let shard_session_tempdir = TempDir::new_in(&config.shard_session_directory)?;

        let session_dir = shard_session_tempdir.path().to_owned();

        // Set up the cache dir.
        let cache_dir = &config.shard_cache_directory;
        std::fs::create_dir_all(cache_dir)?;

        // Set up the shard session directory.
        let xorb_metadata_staging_dir = config.shard_session_directory.join("xorb_metadata");
        std::fs::create_dir_all(&xorb_metadata_staging_dir)?;

        // To allow resume from previous session attempts, merge and copy all the valid shards in the xorb metadata
        // directory into the current session directory. The originals will remain until all the current session xorbs
        // have been uploaded successfully. Don't do this on a dry run, as it could screw up non-dry runs, or with
        // `Skip`.
        let shard_merge_jh = {
            if !dry_run && matches!(cache_policy, UploadShardCachePolicy::Populate) {
                Some(merge_shards_background(
                    ctx.runtime.clone(),
                    &xorb_metadata_staging_dir,
                    &session_dir,
                    *MDB_SHARD_TARGET_SIZE,
                    true,
                    get_shard_file_cache(&ctx.common),
                ))
            } else {
                None
            }
        };

        // Load the cache and session shard managers.
        let cache_shard_manager = ShardFileManager::new_in_cache_directory(ctx, cache_dir).await?;
        // Measured after the manager pruned the cache, so it reflects what this session dedups against.
        let shard_cache_usage = ShardCacheUsage {
            bytes: shard_files_size(cache_dir),
            limit_bytes: ctx.config.shard.cache_size_limit.as_u64(),
        };
        let session_shard_manager = ShardFileManager::new_in_session_directory(ctx, &session_dir, false).await?;

        // Get the new merged shard handles here.
        let shard_merge_result = {
            if let Some(jh) = shard_merge_jh {
                jh.await??
            } else {
                ShardMergeResult::default()
            }
        };

        // If there are shards from a resumed session, load them.
        let resumed_session_shard_manager = {
            if !shard_merge_result.merged_shards.is_empty() {
                // Create a new shard manager to just hold the resumed session shards
                let resumed_session_shard_manager =
                    ShardFileManager::new_in_session_directory(ctx, &session_dir, false).await?;

                // This is the initial registration, so once the index is full, stop rather than evict the shards we
                // just indexed.
                resumed_session_shard_manager
                    .register_shards(&shard_merge_result.merged_shards, ChunkIndexSizeEnforcement::StopAtCap)
                    .await?;

                Some(resumed_session_shard_manager)
            } else {
                None
            }
        };

        let staged_shards_to_remove_on_success =
            shard_merge_result.obsolete_shards.iter().map(|sfi| sfi.path.clone()).collect();

        Ok(Self {
            ctx: ctx.clone(),
            session_shard_manager,
            cache_shard_manager,
            cache_policy,
            shard_cache_usage,
            xorb_metadata_staging_dir,
            staged_shards_to_remove_on_success,
            xorb_metadata_staging: Mutex::new((SystemTime::now(), MDBInMemoryShard::default())),
            resumed_session_shard_manager,
            dry_run,
            _shard_session_dir: shard_session_tempdir,
            client,
            completion_tracker,
        })
    }

    pub fn shard_cache_usage(&self) -> ShardCacheUsage {
        self.shard_cache_usage
    }

    /// Queries the client for global deduplication metrics.
    pub async fn query_dedup_shard_by_chunk(&self, chunk_hash: &MerkleHash) -> Result<bool> {
        let Ok(Some(new_shard)) = self
            .client
            .query_for_global_dedup_shard(&self.ctx.config.data.default_prefix, chunk_hash)
            .await
            .info_error("Error attempting to query global dedup lookup.")
        else {
            return Ok(false);
        };

        // The above process found something and downloaded it; it should now be in the cache directory and valid
        // for deduplication.  Register it and restart the dedup process at the start of this chunk.
        self.cache_shard_manager
            .import_shard_from_bytes(&new_shard, ChunkIndexSizeEnforcement::Eviction)
            .await?;

        Ok(true)
    }

    /// Returns matching chunks, their xorb, and whether its transfer to the session's client has already completed.
    pub async fn chunk_hash_dedup_query(
        &self,
        query_hashes: &[MerkleHash],
    ) -> Result<Option<(usize, FileDataSequenceEntry, bool)>> {
        // First, see if there's something in the resumed session.
        if let Some(resumed_session_sfm) = &self.resumed_session_shard_manager
            && let Some((n_entries, fse)) = resumed_session_sfm.chunk_hash_dedup_query(query_hashes).await?
        {
            // Return true, as the data here is already known to have been uploaded.
            return Ok(Some((n_entries, fse, true)));
        }

        // Now, check the local session directory.
        let res = self.session_shard_manager.chunk_hash_dedup_query(query_hashes).await?;

        if let Some((n_entries, fse)) = res {
            // These reference xorbs known only to this session.
            return Ok(Some((n_entries, fse, false)));
        }

        // Finally, query in the cache shard manager.
        if let Some((n_entries, fse)) = self.cache_shard_manager.chunk_hash_dedup_query(query_hashes).await? {
            Ok(Some((n_entries, fse, true)))
        } else {
            Ok(None)
        }
    }

    // Add the xorb information to the session shard manager and the shard manager for the staged xorbs.
    pub async fn add_xorb_block(&self, xorb_block_contents: Arc<MDBXorbInfo>) -> Result<()> {
        self.session_shard_manager.add_xorb_block(xorb_block_contents).await?;

        Ok(())
    }

    // Add in uploaded xorb information that has been known to be uploaded successfully.
    pub async fn add_uploaded_xorb_block(&self, xorb_block_contents: Arc<MDBXorbInfo>) -> Result<()> {
        // These records are shared by later sessions for the same endpoint, which then treat the xorbs as already on
        // the remote. Skip them for a dry run, and for clients whose writes don't establish remote availability.
        if self.dry_run || matches!(self.cache_policy, UploadShardCachePolicy::Skip) {
            return Ok(());
        }

        let mut lg = self.xorb_metadata_staging.lock().await;
        let (last_flush, xorb_shard) = &mut *lg;

        xorb_shard.add_xorb_block(xorb_block_contents)?;

        let time_now = SystemTime::now();
        let flush_interval = self.ctx.config.data.session_xorb_metadata_flush_interval;

        // Flush if it's time or we've hit enough new shards that we should do the flush
        if *last_flush + flush_interval < time_now
            || xorb_shard.num_xorb_entries() >= self.ctx.config.data.session_xorb_metadata_flush_max_count
        {
            xorb_shard.write_to_directory(&self.xorb_metadata_staging_dir, Some(*MDB_SHARD_LOCAL_CACHE_EXPIRATION))?;

            *last_flush = time_now + flush_interval;
            *xorb_shard = MDBInMemoryShard::default();
        }

        Ok(())
    }

    // Add the file reconstruction information to the session shard manager
    pub async fn add_file_reconstruction_info(&self, file_info: MDBFileInfo) -> Result<()> {
        self.session_shard_manager.add_file_reconstruction_info(file_info).await?;

        Ok(())
    }

    /// Returns a list of all file info currently in the session directory.  Must be called before
    /// upload_and_register_session_shards.
    pub async fn session_file_info_list(&self) -> Result<Vec<MDBFileInfo>> {
        Ok(self.session_shard_manager.all_file_info().await?)
    }

    /// Uploads everything in the current session directory.  This must be called after all xorbs
    /// have completed their upload.
    pub async fn upload_and_register_session_shards(&self) -> Result<u64> {
        // First, flush everything to disk.
        self.session_shard_manager.flush().await?;

        // First, scan, merge, and fill out any shards in the session directory
        let shard_list = consolidate_shards_in_directory(
            &self.ctx.runtime,
            self.session_shard_manager.shard_directory(),
            *MDB_SHARD_TARGET_SIZE,
            false,
            self.session_shard_manager.shard_file_cache(),
        )?;

        // Upload all the shards and move each to the common directory.
        let mut shard_uploads = JoinSet::<Result<()>>::new();

        let shard_bytes_uploaded = Arc::new(AtomicU64::new(0));

        for si in shard_list {
            let shard_client = self.client.clone();
            let cache_shard_manager = self.cache_shard_manager.clone();
            let shard_bytes_uploaded = shard_bytes_uploaded.clone();
            let dry_run = self.dry_run;
            let cache_policy = self.cache_policy;
            let completion_tracker = self.completion_tracker.clone();

            // Acquire a permit for uploading before we spawn the task; the acquired permit is dropped after the task
            // completes. The chosen Semaphore is fair, meaning xorbs added first will be scheduled to upload first.
            //
            // It's also important to acquire the permit before the task is launched; otherwise, we may spawn an
            // unlimited number of tasks that end up using up a ton of memory; this forces the pipeline to
            // block here while the upload is happening.
            let upload_permit = shard_client.acquire_upload_permit().await?;

            shard_uploads.spawn(
                async move {
                    debug!("Uploading shard {:?} from staging area to CAS.", &si.shard_hash);

                    let data: Bytes = si.read_shard_to_bytes_remove_footer()?;

                    shard_bytes_uploaded.fetch_add(data.len() as u64, Ordering::Relaxed);

                    if dry_run {
                        // In dry run mode, don't upload the shards or move them to the cache.
                        return Ok(());
                    }

                    // Shard upload progress
                    let shard_progress_id = completion_tracker.register_shard_transfer(data.len() as u64);

                    let progress_callback: Option<ShardUploadProgressCallback> =
                        Some(Arc::new(move |progress_type: ShardUploadProgressType| match progress_type {
                            ShardUploadProgressType::Transfer(nbytes) => {
                                completion_tracker.increment_shard_transfer_progress(shard_progress_id, nbytes)
                            },
                            ShardUploadProgressType::DecrementTransfer(nbytes) => {
                                completion_tracker.decrement_shard_transfer_progress(shard_progress_id, nbytes)
                            },
                            ShardUploadProgressType::Response(event) => {
                                completion_tracker.register_shard_upload_progress(shard_progress_id, event)
                            },
                        }));

                    // Upload the shard.
                    shard_client.upload_shard(data, upload_permit, progress_callback).await?;

                    info!("Shard {:?} upload + sync completed successfully.", &si.shard_hash);

                    // A successful staging write does not establish remote availability.
                    if matches!(cache_policy, UploadShardCachePolicy::Skip) {
                        return Ok(());
                    }

                    // Now that the upload succeeded, move that shard to the cache directory, adding in an expiration
                    // time.
                    let new_shard_path = si.export_with_expiration(
                        cache_shard_manager.shard_directory(),
                        *MDB_SHARD_LOCAL_CACHE_EXPIRATION,
                        cache_shard_manager.shard_file_cache(),
                    )?;

                    // Register that new shard in the cache shard manager
                    cache_shard_manager
                        .register_shards(&[new_shard_path], ChunkIndexSizeEnforcement::Eviction)
                        .await?;

                    Ok(())
                }
                .instrument(info_span!("shard_session::upload_shard_task")),
            );
        }

        // Now, let them all complete in parallel
        while let Some(jh) = shard_uploads.join_next().await {
            jh??;
        }

        // Now that everything is complete, attempt to remove all the files in the staging
        // directory that are now correctly uploaded.
        for obsolete_shard in self.staged_shards_to_remove_on_success.iter() {
            // This is a best effort; no real harm in keeping these, so ignore errors.
            let _ = std::fs::remove_file(obsolete_shard);
        }

        Ok(shard_bytes_uploaded.load(Ordering::Relaxed))
    }
}

/// Total size of the shard files in `dir`. Best-effort, for telemetry: entries that can't be read count as zero.
fn shard_files_size(dir: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    entries
        .filter_map(|entry| entry.ok())
        .filter(|entry| parse_shard_filename(entry.path()).is_some())
        .filter_map(|entry| entry.metadata().ok())
        .map(|metadata| metadata.len())
        .sum()
}

#[cfg(test)]
mod tests {
    use xet_client::cas_client::MemoryClient;
    use xet_core_structures::metadata_shard::xorb_structs::{XorbChunkSequenceEntry, XorbChunkSequenceHeader};
    use xet_runtime::config::XetConfig;

    use super::*;
    use crate::progress_tracking::UploadGroupProgress;

    // Resume records tell later sessions for the same endpoint that a xorb is already on the remote, so a session whose
    // client doesn't establish remote availability must not write them.
    #[tokio::test]
    async fn uploaded_xorb_records_are_written_only_when_populating_cache() -> Result<()> {
        for (cache_policy, expected_records) in
            [(UploadShardCachePolicy::Populate, 1), (UploadShardCachePolicy::Skip, 0)]
        {
            let mut runtime_config = XetConfig::new();
            runtime_config.data.session_xorb_metadata_flush_max_count = 1;
            let ctx = XetContext::from_external(tokio::runtime::Handle::current(), runtime_config);
            let dir = tempfile::tempdir()?;
            let config = Arc::new(TranslatorConfig::memory_config(&ctx, dir.path())?);
            let interface = SessionShardInterface::new(
                &ctx,
                config.clone(),
                MemoryClient::new(ctx.clone()),
                Arc::new(CompletionTracker::new(UploadGroupProgress::new())),
                false,
                cache_policy,
            )
            .await?;

            let chunk = XorbChunkSequenceEntry::new(MerkleHash::from([1, 2, 3, 4]), 10, 0);
            interface
                .add_uploaded_xorb_block(Arc::new(MDBXorbInfo {
                    metadata: XorbChunkSequenceHeader::new(MerkleHash::from([5, 6, 7, 8]), 1, 10),
                    chunks: vec![chunk],
                }))
                .await?;

            let records = std::fs::read_dir(config.shard_session_directory.join("xorb_metadata"))?.count();
            assert_eq!(records, expected_records);
        }
        Ok(())
    }

    // Resume records left by an earlier session describe xorbs on the remote. Only a session whose writes reach the
    // remote may dedup against them and delete them once its own shards are uploaded.
    #[tokio::test]
    async fn resume_records_are_used_and_removed_only_when_populating_cache() -> Result<()> {
        for (cache_policy, expect_resumed) in [
            (UploadShardCachePolicy::Populate, true),
            (UploadShardCachePolicy::Skip, false),
        ] {
            let ctx = XetContext::from_external(tokio::runtime::Handle::current(), XetConfig::new());
            let dir = tempfile::tempdir()?;
            let config = Arc::new(TranslatorConfig::memory_config(&ctx, dir.path())?);

            // A record left behind by an earlier session for the same endpoint.
            let chunk_hash = MerkleHash::from([1, 2, 3, 4]);
            let xorb_hash = MerkleHash::from([5, 6, 7, 8]);
            let mut record = MDBInMemoryShard::default();
            record.add_xorb_block(Arc::new(MDBXorbInfo {
                metadata: XorbChunkSequenceHeader::new(xorb_hash, 1, 10),
                chunks: vec![XorbChunkSequenceEntry::new(chunk_hash, 10, 0)],
            }))?;
            let xorb_metadata_dir = config.shard_session_directory.join("xorb_metadata");
            std::fs::create_dir_all(&xorb_metadata_dir)?;
            let record_path = record.write_to_directory(&xorb_metadata_dir, Some(*MDB_SHARD_LOCAL_CACHE_EXPIRATION))?;

            let interface = SessionShardInterface::new(
                &ctx,
                config.clone(),
                MemoryClient::new(ctx.clone()),
                Arc::new(CompletionTracker::new(UploadGroupProgress::new())),
                false,
                cache_policy,
            )
            .await?;

            let resumed = interface.chunk_hash_dedup_query(&[chunk_hash]).await?;
            assert_eq!(
                resumed.map(|(_, entry, uploaded)| (entry.xorb_hash, uploaded)),
                expect_resumed.then_some((xorb_hash, true))
            );

            interface.upload_and_register_session_shards().await?;
            assert_eq!(record_path.exists(), !expect_resumed);
        }
        Ok(())
    }

    // Telemetry reports the cache's shard files only, measured when the session starts.
    #[tokio::test]
    async fn shard_cache_usage_counts_only_shard_files() -> Result<()> {
        let mut runtime_config = XetConfig::new();
        runtime_config.shard.cache_size_limit = xet_runtime::utils::ByteSize::from("3gb");
        let ctx = XetContext::from_external(tokio::runtime::Handle::current(), runtime_config);
        let dir = tempfile::tempdir()?;
        let config = Arc::new(TranslatorConfig::memory_config(&ctx, dir.path())?);
        std::fs::create_dir_all(&config.shard_cache_directory)?;

        let mut shard = MDBInMemoryShard::default();
        shard.add_xorb_block(Arc::new(MDBXorbInfo {
            metadata: XorbChunkSequenceHeader::new(MerkleHash::from([5, 6, 7, 8]), 1, 10),
            chunks: vec![XorbChunkSequenceEntry::new(MerkleHash::from([1, 2, 3, 4]), 10, 0)],
        }))?;
        let shard_path =
            shard.write_to_directory(&config.shard_cache_directory, Some(*MDB_SHARD_LOCAL_CACHE_EXPIRATION))?;
        std::fs::write(config.shard_cache_directory.join("not-a-shard.txt"), [0u8; 100])?;

        let interface = SessionShardInterface::new(
            &ctx,
            config.clone(),
            MemoryClient::new(ctx.clone()),
            Arc::new(CompletionTracker::new(UploadGroupProgress::new())),
            false,
            UploadShardCachePolicy::Populate,
        )
        .await?;

        let usage = interface.shard_cache_usage();
        assert_eq!(usage.bytes, std::fs::metadata(&shard_path)?.len());
        assert!(usage.bytes > 0);
        assert_eq!(usage.limit_bytes, 3_000_000_000);
        Ok(())
    }
}
