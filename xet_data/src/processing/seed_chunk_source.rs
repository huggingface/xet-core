use std::collections::HashMap;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use tracing::info;
use xet_client::cas_client::Client;
use xet_client::cas_types::{ChunkRange, Key};
use xet_client::chunk_cache::error::ChunkCacheError;
use xet_client::chunk_cache::{CacheRange, ChunkCache};
use xet_core_structures::merklehash::{MerkleHash, file_hash};
use xet_runtime::core::XetContext;

use super::data_client::chunk_file_hashes;
use crate::error::{DataError, Result};

/// Position of one xorb chunk in the seed file.
#[derive(Clone, Copy)]
struct SeedChunk {
    file_offset: u64,
    len: u32,
}

/// Serves xorb chunk ranges from a local file whose xet hash is known (typically the
/// previous revision of the file being downloaded), so that only chunks absent from it
/// are fetched from CAS.
pub struct SeedChunkSource {
    file: Arc<File>,
    chunks: HashMap<(MerkleHash, u32), SeedChunk>,
    hit_bytes: AtomicU64,
}

impl SeedChunkSource {
    /// Chunks the seed file locally, checks that it hashes to `seed_file_hash`, and maps
    /// its xorb chunks to byte ranges of the file.
    pub async fn new(
        ctx: &XetContext,
        client: Arc<dyn Client>,
        seed_path: &Path,
        seed_file_hash: &MerkleHash,
    ) -> Result<Arc<Self>> {
        let chunking = {
            let ctx = ctx.clone();
            let path = seed_path.to_path_buf();
            let buffer_size = *ctx.config.data.ingestion_block_size as usize;
            ctx.runtime
                .clone()
                .spawn_blocking(move || chunk_file_hashes(&ctx, &path, buffer_size))
        };
        let (local_chunks, reconstruction) = tokio::join!(chunking, client.get_reconstruction(seed_file_hash, None));
        let local_chunks = local_chunks.map_err(|err| DataError::InternalError(err.to_string()))??;
        let reconstruction =
            reconstruction?.ok_or_else(|| DataError::InternalError("no reconstruction for seed file".to_string()))?;

        let local_hash = file_hash(&local_chunks);
        if &local_hash != seed_file_hash {
            return Err(DataError::InternalError(format!(
                "seed file {} hashes to {local_hash}, expected {seed_file_hash}",
                seed_path.display()
            )));
        }

        let mut chunks = HashMap::with_capacity(local_chunks.len());
        let mut local_lens = local_chunks.iter().map(|(_, len)| *len as u32);
        let mut file_offset = 0u64;
        for term in &reconstruction.terms {
            let term_start = file_offset;
            for chunk_idx in term.range.start..term.range.end {
                let len = local_lens.next().ok_or_else(|| {
                    DataError::InternalError("seed reconstruction has more chunks than the file".into())
                })?;
                chunks.insert((term.hash.into(), chunk_idx), SeedChunk { file_offset, len });
                file_offset += len as u64;
            }
            if file_offset - term_start != term.unpacked_length as u64 {
                return Err(DataError::InternalError("seed chunk boundaries do not match reconstruction".into()));
            }
        }

        info!(seed = %seed_path.display(), n_chunks = local_chunks.len(), "Seed chunk source ready");

        Ok(Arc::new(Self {
            file: Arc::new(File::open(seed_path)?),
            chunks,
            hit_bytes: AtomicU64::new(0),
        }))
    }

    pub fn hit_bytes(&self) -> u64 {
        self.hit_bytes.load(Ordering::Relaxed)
    }
}

#[async_trait]
impl ChunkCache for SeedChunkSource {
    async fn get(&self, key: &Key, range: &ChunkRange) -> std::result::Result<Option<CacheRange>, ChunkCacheError> {
        // Contiguous (file_offset, len) runs to read, and the chunk boundaries in the output.
        let mut runs: Vec<(u64, usize)> = Vec::new();
        let mut offsets = vec![0u32];
        for chunk_idx in range.start..range.end {
            let Some(chunk) = self.chunks.get(&(key.hash, chunk_idx)) else {
                return Ok(None);
            };
            match runs.last_mut() {
                Some((start, len)) if *start + *len as u64 == chunk.file_offset => *len += chunk.len as usize,
                _ => runs.push((chunk.file_offset, chunk.len as usize)),
            }
            offsets.push(offsets[offsets.len() - 1] + chunk.len);
        }

        let file = self.file.clone();
        let data = tokio::task::spawn_blocking(move || {
            let mut data = Vec::new();
            for (file_offset, len) in runs {
                data.extend(read_at(&file, file_offset, len)?);
            }
            Ok::<_, std::io::Error>(data)
        })
        .await??;

        self.hit_bytes.fetch_add(data.len() as u64, Ordering::Relaxed);
        Ok(Some(CacheRange {
            offsets,
            data,
            range: *range,
        }))
    }

    async fn put(
        &self,
        _key: &Key,
        _range: &ChunkRange,
        _chunk_byte_indices: &[u32],
        _data: &[u8],
    ) -> std::result::Result<(), ChunkCacheError> {
        Ok(())
    }
}

fn read_at(file: &File, offset: u64, len: usize) -> std::io::Result<Vec<u8>> {
    let mut data = vec![0u8; len];
    #[cfg(unix)]
    std::os::unix::fs::FileExt::read_exact_at(file, &mut data, offset)?;
    #[cfg(windows)]
    {
        let mut done = 0;
        while done < len {
            let n = std::os::windows::fs::FileExt::seek_read(file, &mut data[done..], offset + done as u64)?;
            if n == 0 {
                return Err(std::io::ErrorKind::UnexpectedEof.into());
            }
            done += n;
        }
    }
    Ok(data)
}
