use std::collections::HashMap;
use std::fs::File;
use std::io::Read;
#[cfg(unix)]
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use tracing::info;
use xet_client::cas_client::Client;
use xet_client::cas_types::{ChunkRange, Key};
use xet_client::chunk_cache::error::ChunkCacheError;
use xet_client::chunk_cache::{CacheRange, ChunkCache};
use xet_core_structures::merklehash::{MerkleHash, file_hash};

use crate::deduplication::Chunker;
use crate::error::{DataError, Result};

#[derive(Clone, Copy)]
struct SeedChunk {
    file_offset: u64,
    len: u32,
}

/// Serves xorb chunk ranges from a local file whose xet hash is known (typically the
/// previous revision of the file being downloaded), so that only chunks absent from it
/// are fetched from CAS.
pub struct SeedChunkSource {
    path: PathBuf,
    file: File,
    chunks_by_xorb: HashMap<MerkleHash, HashMap<u32, SeedChunk>>,
    hit_bytes: AtomicU64,
    miss_ranges: AtomicU64,
}

impl SeedChunkSource {
    /// Chunks the seed file locally, checks that it hashes to `seed_file_hash`, and maps
    /// its chunks to xorb chunk indices using the seed's reconstruction.
    pub async fn new(client: Arc<dyn Client>, seed_path: &Path, seed_file_hash: &MerkleHash) -> Result<Arc<Self>> {
        let local_chunks = chunk_file(seed_path)?;

        let hashes: Vec<(MerkleHash, u64)> = local_chunks.iter().map(|(h, _, len)| (*h, *len as u64)).collect();
        let local_hash = file_hash(&hashes);
        if &local_hash != seed_file_hash {
            return Err(DataError::InternalError(format!(
                "seed file {} hashes to {local_hash}, expected {seed_file_hash}",
                seed_path.display()
            )));
        }

        let reconstruction = client
            .get_reconstruction(seed_file_hash, None)
            .await?
            .ok_or_else(|| DataError::InternalError("no reconstruction for seed file".to_string()))?;

        let mut chunks_by_xorb: HashMap<MerkleHash, HashMap<u32, SeedChunk>> = HashMap::new();
        let mut local_iter = local_chunks.iter();
        for term in &reconstruction.terms {
            let xorb_chunks = chunks_by_xorb.entry(term.hash.into()).or_default();
            let mut term_len = 0u64;
            for chunk_idx in term.range.start..term.range.end {
                let Some((_, file_offset, len)) = local_iter.next() else {
                    return Err(DataError::InternalError("seed reconstruction has more chunks than the file".into()));
                };
                term_len += *len as u64;
                xorb_chunks.insert(
                    chunk_idx,
                    SeedChunk {
                        file_offset: *file_offset,
                        len: *len,
                    },
                );
            }
            if term_len != term.unpacked_length as u64 {
                return Err(DataError::InternalError("seed chunk boundaries do not match reconstruction".into()));
            }
        }

        info!(
            seed = %seed_path.display(),
            n_chunks = local_chunks.len(),
            n_xorbs = chunks_by_xorb.len(),
            "Seed chunk source ready"
        );

        Ok(Arc::new(Self {
            path: seed_path.to_path_buf(),
            file: File::open(seed_path)?,
            chunks_by_xorb,
            hit_bytes: AtomicU64::new(0),
            miss_ranges: AtomicU64::new(0),
        }))
    }

    pub fn hit_bytes(&self) -> u64 {
        self.hit_bytes.load(Ordering::Relaxed)
    }

    pub fn miss_ranges(&self) -> u64 {
        self.miss_ranges.load(Ordering::Relaxed)
    }
}

fn chunk_file(path: &Path) -> Result<Vec<(MerkleHash, u64, u32)>> {
    let mut file = File::open(path)?;
    let mut chunker = Chunker::default();
    let mut buf = vec![0u8; 8 * 1024 * 1024];
    let mut chunks = Vec::new();
    let mut offset = 0u64;
    loop {
        let n = file.read(&mut buf)?;
        let block = if n == 0 {
            chunker.finish().into_iter().collect()
        } else {
            chunker.next_block(&buf[..n], false)
        };
        for chunk in block {
            chunks.push((chunk.hash, offset, chunk.data.len() as u32));
            offset += chunk.data.len() as u64;
        }
        if n == 0 {
            break;
        }
    }
    Ok(chunks)
}

#[async_trait]
impl ChunkCache for SeedChunkSource {
    async fn get(&self, key: &Key, range: &ChunkRange) -> std::result::Result<Option<CacheRange>, ChunkCacheError> {
        let Some(xorb_chunks) = self.chunks_by_xorb.get(&key.hash) else {
            self.miss_ranges.fetch_add(1, Ordering::Relaxed);
            return Ok(None);
        };
        let mut wanted = Vec::with_capacity((range.end - range.start) as usize);
        for chunk_idx in range.start..range.end {
            let Some(chunk) = xorb_chunks.get(&chunk_idx) else {
                self.miss_ranges.fetch_add(1, Ordering::Relaxed);
                return Ok(None);
            };
            wanted.push(*chunk);
        }

        let total: usize = wanted.iter().map(|c| c.len as usize).sum();
        let mut data = vec![0u8; total];
        let mut offsets = Vec::with_capacity(wanted.len() + 1);
        let mut pos = 0usize;
        offsets.push(0u32);
        for chunk in &wanted {
            let end = pos + chunk.len as usize;
            read_exact_at(&self.file, &mut data[pos..end], chunk.file_offset)
                .map_err(|err| ChunkCacheError::General(format!("reading seed {}: {err}", self.path.display())))?;
            pos = end;
            offsets.push(pos as u32);
        }

        self.hit_bytes.fetch_add(total as u64, Ordering::Relaxed);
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

#[cfg(unix)]
fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    file.read_exact_at(buf, offset)
}

#[cfg(not(unix))]
fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    use std::io::{Seek, SeekFrom};
    let mut file = file.try_clone()?;
    file.seek(SeekFrom::Start(offset))?;
    file.read_exact(buf)
}
