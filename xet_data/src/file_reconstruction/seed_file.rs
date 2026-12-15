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
use xet_client::cas_types::{FileRange, XorbReconstructionTerm};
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

/// Where the bytes of one [`Segment`] come from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SegmentSource {
    /// Chunks `[chunk_start, chunk_end)` of a xorb, read from the seed file.
    Seed {
        xorb_hash: MerkleHash,
        chunk_start: u32,
        chunk_end: u32,
    },
    /// Downloaded from CAS as a byte range of the file.
    Download,
}

/// A contiguous byte range of the file being downloaded, and where its bytes come from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Segment {
    pub file_range: FileRange,
    pub source: SegmentSource,
}

impl Segment {
    fn seed(start: u64, end: u64, xorb_hash: MerkleHash, chunk_start: u32, chunk_end: u32) -> Self {
        Self {
            file_range: FileRange::new(start, end),
            source: SegmentSource::Seed {
                xorb_hash,
                chunk_start,
                chunk_end,
            },
        }
    }
}

/// An older revision of a file on disk, indexed by (xorb hash, chunk index).
pub struct SeedFile {
    path: PathBuf,
    file: Arc<File>,
    chunks: HashMap<(MerkleHash, u32), SeedChunk>,
    bytes_served: AtomicU64,
}

impl SeedFile {
    /// Chunks `path` locally and indexes its chunks with the file's reconstruction.
    ///
    /// When `expected_hash` is given, a file that does not hash to it is ignored. Without it,
    /// the local hash is used: any file whose content CAS knows (for example a previous
    /// revision of the same file) is a valid seed. Returns `Ok(None)` when the file cannot be
    /// used, so the caller downloads without a seed.
    pub async fn open(
        ctx: &XetContext,
        client: Arc<dyn Client>,
        path: &Path,
        expected_hash: Option<MerkleHash>,
    ) -> Result<Option<Arc<Self>>> {
        let local_chunks = {
            let ctx = ctx.clone();
            let path = path.to_path_buf();
            ctx.runtime
                .clone()
                .spawn_blocking(move || chunk_file_parallel(&ctx, &path))
                .await??
        };
        let hashes: Vec<(MerkleHash, u64)> = local_chunks.iter().map(|(hash, len)| (*hash, *len as u64)).collect();
        let local_hash = file_hash(&hashes);
        if expected_hash.is_some_and(|expected| expected != local_hash) {
            warn!(seed = %path.display(), "Seed file does not match its expected hash; ignoring it");
            return Ok(None);
        }

        let reconstruction = match client.get_reconstruction(&local_hash, None).await {
            Ok(Some(reconstruction)) => reconstruction,
            Ok(None) => return Ok(None),
            Err(err) => {
                warn!(seed = %path.display(), error = %err, "No reconstruction for seed file; ignoring it");
                return Ok(None);
            },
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

    /// Reads chunks `[chunk_start, chunk_end)` of `xorb_hash` from the seed and checks each
    /// chunk hash. Returns `None` if a chunk is missing or does not match (the file changed
    /// on disk).
    pub async fn read(
        self: &Arc<Self>,
        xorb_hash: MerkleHash,
        chunk_start: u32,
        chunk_end: u32,
    ) -> Result<Option<Bytes>> {
        let mut wanted = Vec::with_capacity((chunk_end - chunk_start) as usize);
        for idx in chunk_start..chunk_end {
            let Some(chunk) = self.chunks.get(&(xorb_hash, idx)) else {
                return Ok(None);
            };
            wanted.push(*chunk);
        }

        let seed = self.clone();
        let data = tokio::task::spawn_blocking(move || seed.read_verified(&wanted)).await??;
        if let Some(data) = &data {
            self.bytes_served.fetch_add(data.len() as u64, Ordering::Relaxed);
        }
        Ok(data)
    }

    fn read_verified(&self, wanted: &[SeedChunk]) -> Result<Option<Bytes>> {
        let (Some(first), Some(last)) = (wanted.first(), wanted.last()) else {
            return Ok(Some(Bytes::new()));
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

        Ok(Some(Bytes::from(data)))
    }

    /// Splits a file's reconstruction into byte ranges read from this seed and byte ranges to
    /// download, at chunk granularity. Within each term, the leading and trailing chunks held
    /// by the seed are read from it; the chunks between them are downloaded. Adjacent download
    /// ranges are merged.
    pub fn plan(&self, terms: &[XorbReconstructionTerm]) -> Vec<Segment> {
        let mut segments: Vec<Segment> = Vec::new();
        let mut push = |segment: Segment| {
            if segment.file_range.start == segment.file_range.end {
                return;
            }
            if let (Some(last), SegmentSource::Download) = (segments.last_mut(), &segment.source)
                && matches!(last.source, SegmentSource::Download)
                && last.file_range.end == segment.file_range.start
            {
                last.file_range.end = segment.file_range.end;
                return;
            }
            segments.push(segment);
        };

        let mut offset = 0u64;
        for term in terms {
            let xorb_hash: MerkleHash = term.hash.into();
            let term_end = offset + term.unpacked_length as u64;
            let known = |idx: u32| self.chunks.get(&(xorb_hash, idx)).map(|c| c.len as u64);

            let (mut head_end, mut head_bytes) = (term.range.start, 0u64);
            while head_end < term.range.end
                && let Some(len) = known(head_end)
            {
                head_end += 1;
                head_bytes += len;
            }
            if head_end == term.range.end && head_bytes == term.unpacked_length as u64 {
                push(Segment::seed(offset, term_end, xorb_hash, term.range.start, term.range.end));
                offset = term_end;
                continue;
            }

            let (mut tail_start, mut tail_bytes) = (term.range.end, 0u64);
            while tail_start > head_end
                && let Some(len) = known(tail_start - 1)
            {
                tail_start -= 1;
                tail_bytes += len;
            }

            let middle_start = offset + head_bytes;
            let middle_end = term_end - tail_bytes;
            push(Segment::seed(offset, middle_start, xorb_hash, term.range.start, head_end));
            push(Segment {
                file_range: FileRange::new(middle_start, middle_end),
                source: SegmentSource::Download,
            });
            push(Segment::seed(middle_end, term_end, xorb_hash, tail_start, term.range.end));
            offset = term_end;
        }
        segments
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

#[cfg(test)]
mod tests {
    use xet_client::cas_types::{ChunkRange, HexMerkleHash};

    use super::*;

    fn seed_with(chunks: &[(MerkleHash, u32, u32)]) -> SeedFile {
        let mut map = HashMap::new();
        let mut offset = 0;
        for &(xorb, idx, len) in chunks {
            map.insert(
                (xorb, idx),
                SeedChunk {
                    file_offset: offset,
                    len,
                    hash: MerkleHash::default(),
                },
            );
            offset += len as u64;
        }
        SeedFile {
            path: PathBuf::new(),
            file: Arc::new(tempfile::tempfile().unwrap()),
            chunks: map,
            bytes_served: AtomicU64::new(0),
        }
    }

    fn term(xorb: MerkleHash, start: u32, end: u32, len: u32) -> XorbReconstructionTerm {
        XorbReconstructionTerm {
            hash: HexMerkleHash(xorb),
            unpacked_length: len,
            range: ChunkRange::new(start, end),
        }
    }

    #[test]
    fn test_plan_splits_terms_at_chunk_granularity() {
        let a = MerkleHash::random_from_seed(1);
        let b = MerkleHash::random_from_seed(2);
        // Xorb a: chunks 0..4 of 10 bytes; the seed lacks chunk 2. Xorb b: unknown.
        let seed = seed_with(&[(a, 0, 10), (a, 1, 10), (a, 3, 10)]);
        let plan = seed.plan(&[term(a, 0, 4, 40), term(b, 0, 2, 20), term(a, 0, 2, 20)]);

        let seed_seg = |start, end, chunk_start, chunk_end| Segment::seed(start, end, a, chunk_start, chunk_end);
        let download = |start, end| Segment {
            file_range: FileRange::new(start, end),
            source: SegmentSource::Download,
        };
        assert_eq!(
            plan,
            vec![
                seed_seg(0, 20, 0, 2),
                // The missing chunk of the first term and the whole second term merge.
                download(20, 30),
                seed_seg(30, 40, 3, 4),
                download(40, 60),
                seed_seg(60, 80, 0, 2),
            ]
        );
    }
}
