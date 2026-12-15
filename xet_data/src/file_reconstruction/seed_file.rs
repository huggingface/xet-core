//! Reuse of a local "seed" file during reconstruction.
//!
//! A seed is an older revision of the file being downloaded that is already on disk, with a
//! known xet hash. Chunks shared by both revisions are read from the seed instead of CAS.
//! Each chunk read from the seed is checked against its hash before it is used; a
//! mismatch falls back to CAS.

use std::collections::HashMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use tracing::{info, warn};
use xet_client::cas_client::Client;
use xet_core_structures::merklehash::{MerkleHash, compute_data_hash, file_hash};
use xet_runtime::core::XetContext;

use super::error::{FileReconstructionError, Result};
use crate::deduplication::{Chunker, find_partitions};

/// Position and hash of one chunk in the seed file.
#[derive(Clone, Copy)]
struct SeedChunk {
    file_offset: u64,
    len: u32,
    hash: MerkleHash,
}

/// An older revision of a file on disk, indexed by (xorb hash, chunk index).
pub struct SeedFile {
    path: PathBuf,
    file: Arc<File>,
    chunks: HashMap<(MerkleHash, u32), SeedChunk>,
    bytes_served: AtomicU64,
}

impl SeedFile {
    /// Chunks `path` locally and checks that it hashes to `file_hash`. Returns `Ok(None)` if
    /// the file on disk does not match, so the caller can download without a seed.
    pub async fn open(
        ctx: &XetContext,
        client: Arc<dyn Client>,
        path: &Path,
        expected_hash: MerkleHash,
    ) -> Result<Option<Arc<Self>>> {
        let chunking = {
            let ctx = ctx.clone();
            let path = path.to_path_buf();
            ctx.runtime.clone().spawn_blocking(move || chunk_file_parallel(&ctx, &path))
        };
        let (local_chunks, reconstruction) = tokio::join!(chunking, client.get_reconstruction(&expected_hash, None));
        let local_chunks = local_chunks??;

        let hashes: Vec<(MerkleHash, u64)> = local_chunks.iter().map(|(hash, len)| (*hash, *len as u64)).collect();
        if file_hash(&hashes) != expected_hash {
            warn!(seed = %path.display(), "Seed file does not match its expected hash; ignoring it");
            return Ok(None);
        }
        let Some(reconstruction) = reconstruction? else {
            return Ok(None);
        };

        let mut chunks = HashMap::with_capacity(local_chunks.len());
        let mut local = local_chunks.iter();
        let mut file_offset = 0u64;
        for term in &reconstruction.terms {
            let term_start = file_offset;
            for chunk_idx in term.range.start..term.range.end {
                let Some(&(hash, len)) = local.next() else {
                    return Err(FileReconstructionError::CorruptedReconstruction(
                        "seed reconstruction has more chunks than the file".to_string(),
                    ));
                };
                chunks.insert((term.hash.into(), chunk_idx), SeedChunk { file_offset, len, hash });
                file_offset += len as u64;
            }
            if file_offset - term_start != term.unpacked_length as u64 {
                return Err(FileReconstructionError::CorruptedReconstruction(
                    "seed chunk boundaries do not match its reconstruction".to_string(),
                ));
            }
        }

        info!(seed = %path.display(), n_chunks = chunks.len(), "Seed file indexed");

        Ok(Some(Arc::new(Self {
            path: path.to_path_buf(),
            file: Arc::new(File::open(path)?),
            chunks,
            bytes_served: AtomicU64::new(0),
        })))
    }

    /// Whether every chunk of `[chunk_start, chunk_end)` of `xorb_hash` is in the seed.
    pub(crate) fn contains(&self, xorb_hash: &MerkleHash, chunk_start: u32, chunk_end: u32) -> bool {
        (chunk_start..chunk_end).all(|idx| self.chunks.contains_key(&(*xorb_hash, idx)))
    }

    /// Reads chunks `[chunk_start, chunk_end)` of `xorb_hash` from the seed and checks each
    /// chunk hash. Returns the data and the chunk lengths, or `None` if a chunk is missing
    /// or does not match (the file changed on disk).
    pub(crate) async fn read(
        self: &Arc<Self>,
        xorb_hash: MerkleHash,
        chunk_start: u32,
        chunk_end: u32,
    ) -> Result<Option<(Bytes, Vec<u32>)>> {
        let mut wanted = Vec::with_capacity((chunk_end - chunk_start) as usize);
        for idx in chunk_start..chunk_end {
            let Some(chunk) = self.chunks.get(&(xorb_hash, idx)) else {
                return Ok(None);
            };
            wanted.push(*chunk);
        }

        let seed = self.clone();
        let data = tokio::task::spawn_blocking(move || seed.read_verified(&wanted)).await??;
        if let Some((data, _)) = &data {
            self.bytes_served.fetch_add(data.len() as u64, Ordering::Relaxed);
        }
        Ok(data)
    }

    fn read_verified(&self, wanted: &[SeedChunk]) -> Result<Option<(Bytes, Vec<u32>)>> {
        let (Some(first), Some(last)) = (wanted.first(), wanted.last()) else {
            return Ok(Some((Bytes::new(), Vec::new())));
        };
        // Chunks of one term are contiguous in the seed when the term was also contiguous in
        // the old revision; otherwise read them one run at a time.
        let span = (last.file_offset + last.len as u64 - first.file_offset) as usize;
        let total: usize = wanted.iter().map(|c| c.len as usize).sum();
        let mut data = Vec::with_capacity(total);
        if span == total {
            data.resize(total, 0);
            read_exact_at(&self.file, &mut data, first.file_offset)?;
        } else {
            for chunk in wanted {
                let pos = data.len();
                data.resize(pos + chunk.len as usize, 0);
                read_exact_at(&self.file, &mut data[pos..], chunk.file_offset)?;
            }
        }

        let mut pos = 0;
        for chunk in wanted {
            let end = pos + chunk.len as usize;
            if compute_data_hash(&data[pos..end]) != chunk.hash {
                warn!(seed = %self.path.display(), "Seed file changed on disk; falling back to CAS");
                return Ok(None);
            }
            pos = end;
        }

        Ok(Some((Bytes::from(data), wanted.iter().map(|c| c.len).collect())))
    }

    /// Total bytes served from the seed so far.
    pub fn bytes_served(&self) -> u64 {
        self.bytes_served.load(Ordering::Relaxed)
    }
}

/// Chunks a file with parallel partitions and returns the (hash, length) of each chunk, in
/// file order. Produces the same chunks as a sequential pass (see `find_partitions`).
fn chunk_file_parallel(ctx: &XetContext, path: &Path) -> Result<Vec<(MerkleHash, u32)>> {
    const MIN_PARTITION_SIZE: usize = 64 * 1024 * 1024;
    const PARTITION_SCAN_BYTES: usize = 1024 * 1024;

    let file_size = std::fs::metadata(path)?.len() as usize;
    let mut partitions = find_partitions(
        &mut File::open(path)?,
        file_size,
        *crate::deduplication::constants::TARGET_CHUNK_SIZE,
        MIN_PARTITION_SIZE,
        PARTITION_SCAN_BYTES,
    )?;
    partitions.push(file_size);

    std::thread::scope(|scope| {
        let handles: Vec<_> = partitions
            .windows(2)
            .map(|bounds| {
                let (start, end) = (bounds[0], bounds[1]);
                scope.spawn(move || chunk_range(ctx, path, start as u64, end - start))
            })
            .collect();
        let mut chunks = Vec::new();
        for handle in handles {
            let part = handle
                .join()
                .map_err(|_| FileReconstructionError::InternalError("seed chunking thread panicked".to_string()))??;
            chunks.extend(part);
        }
        Ok(chunks)
    })
}

fn chunk_range(ctx: &XetContext, path: &Path, start: u64, len: usize) -> Result<Vec<(MerkleHash, u32)>> {
    const BLOCK_SIZE: usize = 8 * 1024 * 1024;

    let file = File::open(path)?;
    let mut chunker = Chunker::default();
    let mut chunks = Vec::new();
    let mut buffer = vec![0u8; BLOCK_SIZE];
    let mut done = 0;
    while done < len {
        ctx.check_sigint_shutdown()?;
        let n = BLOCK_SIZE.min(len - done);
        read_exact_at(&file, &mut buffer[..n], start + done as u64)?;
        done += n;
        for chunk in chunker.next_block(&buffer[..n], false) {
            chunks.push((chunk.hash, chunk.data.len() as u32));
        }
    }
    if let Some(chunk) = chunker.finish() {
        chunks.push((chunk.hash, chunk.data.len() as u32));
    }
    Ok(chunks)
}

#[cfg(unix)]
fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(file, buf, offset)
}

#[cfg(windows)]
fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    let mut done = 0;
    while done < buf.len() {
        let n = std::os::windows::fs::FileExt::seek_read(file, &mut buf[done..], offset + done as u64)?;
        if n == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        done += n;
    }
    Ok(())
}
