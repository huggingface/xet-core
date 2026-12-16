//! Reuse of a local "seed" file during reconstruction.
//!
//! A seed is an older revision of the file being downloaded that is already on disk, with a
//! known xet hash. Chunks shared by both revisions are read from the seed instead of CAS.
//! Each chunk read from the seed is checked against its hash before it is used; a
//! mismatch falls back to CAS.

use std::collections::HashMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use tracing::{info, warn};
use xet_client::cas_client::Client;
use xet_client::cas_types::{FileRange, XorbReconstructionTerm};
use xet_core_structures::merklehash::{MerkleHash, compute_data_hash, file_hash};
use xet_runtime::core::XetContext;

use super::error::{FileReconstructionError, Result};
use crate::deduplication::{Chunker, find_partitions};
use crate::progress_tracking::ItemProgressUpdater;

/// Position and hash of one chunk in the seed file.
#[derive(Clone, Copy)]
struct SeedChunk {
    file_offset: u64,
    len: u32,
    hash: MerkleHash,
}

/// Where the bytes of one [`Segment`] come from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum SegmentSource {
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
pub(crate) struct Segment {
    pub(crate) file_range: FileRange,
    pub(crate) source: SegmentSource,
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

    fn download(start: u64, end: u64) -> Self {
        Self {
            file_range: FileRange::new(start, end),
            source: SegmentSource::Download,
        }
    }
}

/// The output file of a seeded download. Every write checks a closed flag, so that once
/// [`Self::close`] is called no new write starts, even from blocking work still running. A write
/// already started still completes, like the writer thread of a plain download.
pub(crate) struct GatedFile {
    file: File,
    closed: Arc<AtomicBool>,
}

impl GatedFile {
    pub(crate) fn new(file: File) -> Self {
        Self {
            file,
            closed: Arc::default(),
        }
    }

    pub(crate) fn file(&self) -> &File {
        &self.file
    }

    /// The flag set by [`Self::close`], for blocking work to stop early.
    pub(crate) fn closed_flag(&self) -> Arc<AtomicBool> {
        self.closed.clone()
    }

    /// Refuses every later write. Does not wait: it runs on async workers when a download is
    /// dropped.
    pub(crate) fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }

    pub(crate) fn write_all_at(&self, data: &[u8], offset: u64) -> std::io::Result<()> {
        if self.closed.load(Ordering::Acquire) {
            return Err(std::io::Error::other("seeded download output is closed"));
        }
        write_all_at(&self.file, data, offset)
    }
}

/// An older revision of a file on disk, indexed by (xorb hash, chunk index).
pub(crate) struct SeedFile {
    path: PathBuf,
    file: File,
    chunks: HashMap<(MerkleHash, u32), SeedChunk>,
    cancelled: Arc<AtomicBool>,
}

impl SeedFile {
    /// Chunks `path` locally and indexes its chunks with the reconstruction CAS holds for its
    /// hash. Any file whose content CAS knows (for example a previous revision of the same file)
    /// is a valid seed. Returns `Ok(None)` when CAS does not know the file, so the caller
    /// downloads without a seed.
    ///
    /// Chunking stops with an error once `cancelled` is set; the same flag stops
    /// [`Self::write_segments`].
    ///
    /// Fails with [`FileReconstructionError::SeedIsDestination`] when the opened seed is `out`.
    pub(crate) async fn open(
        ctx: &XetContext,
        client: &dyn Client,
        path: &Path,
        out: &Arc<GatedFile>,
    ) -> Result<Option<Self>> {
        let cancelled = out.closed_flag();
        let (file, local_chunks) = chunk_file_parallel(ctx, path, out).await?;
        let hashes: Vec<(MerkleHash, u64)> = local_chunks.iter().map(|(hash, len)| (*hash, *len as u64)).collect();
        let local_hash = file_hash(&hashes);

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

        Ok(Some(Self {
            path: path.to_path_buf(),
            file,
            chunks,
            cancelled,
        }))
    }

    /// Splits a file's reconstruction into byte ranges read from this seed and byte ranges to
    /// download, at chunk granularity. Within each term, the leading and trailing chunks held
    /// by the seed are read from it; the chunks between them are downloaded.
    pub(crate) fn plan(&self, terms: &[XorbReconstructionTerm]) -> Vec<Segment> {
        let mut segments = Vec::new();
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
            let (mut tail_start, mut tail_bytes) = (term.range.end, 0u64);
            while tail_start > head_end
                && let Some(len) = known(tail_start - 1)
            {
                tail_start -= 1;
                tail_bytes += len;
            }

            let middle_start = offset + head_bytes;
            let middle_end = term_end - tail_bytes;
            segments.extend([
                Segment::seed(offset, middle_start, xorb_hash, term.range.start, head_end),
                Segment::download(middle_start, middle_end),
                Segment::seed(middle_end, term_end, xorb_hash, tail_start, term.range.end),
            ]);
            offset = term_end;
        }
        segments.retain(|s| s.file_range.start < s.file_range.end);
        segments
    }

    /// Writes the seed segments of `segments` to `out` at their file offsets, and reports them
    /// as completed to `progress`, whose size must already include them. Download segments are skipped. Returns the
    /// bytes written and the ranges of the seed segments whose chunks changed on disk since indexing, which must be
    /// downloaded.
    pub(crate) fn write_segments(
        &self,
        segments: &[Segment],
        out: &GatedFile,
        progress: &ItemProgressUpdater,
    ) -> Result<(u64, Vec<FileRange>)> {
        let mut seed_bytes = 0;
        let mut downloads = Vec::new();
        for segment in segments {
            check_cancelled(&self.cancelled)?;
            let range = segment.file_range;
            let SegmentSource::Seed {
                xorb_hash,
                chunk_start,
                chunk_end,
            } = segment.source
            else {
                continue;
            };
            let Some(data) = self.read_verified(xorb_hash, chunk_start, chunk_end)? else {
                downloads.push(range);
                continue;
            };
            out.write_all_at(&data, range.start)?;
            seed_bytes += range.end - range.start;
            progress.report_bytes_completed(range.end - range.start);
        }
        Ok((seed_bytes, downloads))
    }

    /// Reads chunks `[chunk_start, chunk_end)` of `xorb_hash` from the seed and checks each
    /// chunk hash. Returns `None` if a chunk is not indexed, cannot be read, or changed on disk.
    fn read_verified(&self, xorb_hash: MerkleHash, chunk_start: u32, chunk_end: u32) -> Result<Option<Bytes>> {
        let mut wanted = Vec::with_capacity((chunk_end - chunk_start) as usize);
        for idx in chunk_start..chunk_end {
            let Some(chunk) = self.chunks.get(&(xorb_hash, idx)) else {
                return Ok(None);
            };
            wanted.push(*chunk);
        }

        let mut data = vec![0u8; wanted.iter().map(|c| c.len as usize).sum()];
        let mut pos = 0;
        for chunk in &wanted {
            let buf = &mut data[pos..pos + chunk.len as usize];
            if let Err(err) = read_exact_at(&self.file, buf, chunk.file_offset) {
                warn!(seed = %self.path.display(), error = %err, "Cannot read seed file; falling back to CAS");
                return Ok(None);
            }
            if compute_data_hash(buf) != chunk.hash {
                warn!(seed = %self.path.display(), "Seed file changed on disk; falling back to CAS");
                return Ok(None);
            }
            pos += chunk.len as usize;
        }
        Ok(Some(Bytes::from(data)))
    }
}

/// Chunks a file with parallel partitions and returns the (hash, length) of each chunk, in
/// file order. Produces the same chunks as a sequential pass (see `find_partitions`).
async fn chunk_file_parallel(
    ctx: &XetContext,
    path: &Path,
    out: &Arc<GatedFile>,
) -> Result<(File, Vec<(MerkleHash, u32)>)> {
    const MIN_PARTITION_SIZE: usize = 64 * 1024 * 1024;
    const PARTITION_SCAN_BYTES: usize = 1024 * 1024;

    let cancelled = &out.closed_flag();
    let (file, partitions) = {
        let path = path.to_path_buf();
        let (cancelled, out) = (cancelled.clone(), out.clone());
        ctx.runtime
            .spawn_blocking(move || {
                let file = open_regular_file(&path)?;
                // Compare the file actually opened, so that a path that changed since an earlier
                // check is still caught before anything is written.
                if !matches!(is_same_open_file(&file, out.file()), Ok(false)) {
                    return Err(FileReconstructionError::SeedIsDestination);
                }
                let file_size = file.metadata()?.len() as usize;
                let mut bounds = find_partitions(
                    &mut CancellableReader {
                        file: &file,
                        cancelled: &cancelled,
                    },
                    file_size,
                    *crate::deduplication::constants::TARGET_CHUNK_SIZE,
                    MIN_PARTITION_SIZE,
                    PARTITION_SCAN_BYTES,
                )?;
                check_cancelled(&cancelled)?;
                bounds.push(file_size);
                let partitions: Vec<(u64, usize)> = bounds.windows(2).map(|b| (b[0] as u64, b[1] - b[0])).collect();
                Ok::<_, FileReconstructionError>((Arc::new(file), partitions))
            })
            .await??
    };

    let block_size = *ctx.config.data.ingestion_block_size as usize;
    // Bound the workers by the file ingestion limit, which also bounds upload hashing, so that
    // concurrent seeds share one limit on threads and buffers.
    if ctx.config.data.max_concurrent_file_ingestion == 0 {
        return Err(FileReconstructionError::ConfigurationError(
            "max_concurrent_file_ingestion is 0; cannot index a seed file".to_string(),
        ));
    }
    let semaphore = ctx.common.file_ingestion_semaphore.clone();
    let mut parts = Vec::with_capacity(partitions.len());
    for (start, len) in partitions {
        check_cancelled(cancelled)?;
        let permit =
            semaphore.clone().acquire_owned().await.map_err(|err| {
                FileReconstructionError::InternalError(format!("file ingestion semaphore closed: {err}"))
            })?;
        let (task_ctx, file, cancelled) = (ctx.clone(), file.clone(), cancelled.clone());
        parts.push(ctx.runtime.spawn_blocking(move || {
            let _permit = permit;
            let mut buffer = vec![0u8; block_size];
            chunk_range(&task_ctx, &cancelled, &file, &mut buffer, start, len)
        }));
    }
    let mut chunks = Vec::new();
    for part in parts {
        chunks.extend(part.await??);
    }
    let file = Arc::into_inner(file)
        .ok_or_else(|| FileReconstructionError::InternalError("seed file still in use".to_string()))?;
    Ok((file, chunks))
}

fn chunk_range(
    ctx: &XetContext,
    cancelled: &AtomicBool,
    file: &File,
    buffer: &mut [u8],
    start: u64,
    len: usize,
) -> Result<Vec<(MerkleHash, u32)>> {
    let mut chunker = Chunker::default();
    let mut chunks = Vec::new();
    let mut done = 0;
    while done < len {
        ctx.check_sigint_shutdown()?;
        check_cancelled(cancelled)?;
        let n = buffer.len().min(len - done);
        read_exact_at(file, &mut buffer[..n], start + done as u64)?;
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

/// Opens `path` for reading and checks that it is a regular file. On Unix the open does not
/// block, so a named pipe without a writer is rejected instead of stalling the download.
fn open_regular_file(path: &Path) -> Result<File> {
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK);
    }
    let file = options.open(path)?;
    if !file.metadata()?.is_file() {
        return Err(FileReconstructionError::InternalError("seed is not a regular file".to_string()));
    }
    Ok(file)
}

/// A reader of a file that fails once `cancelled` is set, so that a long scan stops with the download.
struct CancellableReader<'a> {
    file: &'a File,
    cancelled: &'a AtomicBool,
}

impl Read for CancellableReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.cancelled.load(Ordering::Relaxed) {
            return Err(std::io::Error::other("seeded download cancelled"));
        }
        self.file.read(buf)
    }
}

impl Seek for CancellableReader<'_> {
    fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
        self.file.seek(pos)
    }
}

/// Whether two open handles refer to the same file, including through links.
fn is_same_open_file(a: &File, b: &File) -> std::io::Result<bool> {
    let handle = |file: &File| file.try_clone().and_then(same_file::Handle::from_file);
    Ok(handle(a)? == handle(b)?)
}

fn check_cancelled(cancelled: &AtomicBool) -> Result<()> {
    if cancelled.load(Ordering::Relaxed) {
        return Err(FileReconstructionError::InternalError("seeded download cancelled".to_string()));
    }
    Ok(())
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

#[cfg(unix)]
fn write_all_at(file: &File, data: &[u8], offset: u64) -> std::io::Result<()> {
    std::os::unix::fs::FileExt::write_all_at(file, data, offset)
}

#[cfg(windows)]
fn write_all_at(file: &File, data: &[u8], offset: u64) -> std::io::Result<()> {
    let mut done = 0;
    while done < data.len() {
        done += std::os::windows::fs::FileExt::seek_write(file, &data[done..], offset + done as u64)?;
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
            file: tempfile::tempfile().unwrap(),
            chunks: map,
            cancelled: Arc::default(),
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
        assert_eq!(
            plan,
            vec![
                seed_seg(0, 20, 0, 2),
                Segment::download(20, 30),
                seed_seg(30, 40, 3, 4),
                Segment::download(40, 60),
                seed_seg(60, 80, 0, 2),
            ]
        );
    }

    #[test]
    fn test_read_falls_back_when_seed_changes_on_disk() {
        let data: Vec<u8> = (0..30u8).collect();
        let xorb = MerkleHash::random_from_seed(3);
        let mut file = tempfile::NamedTempFile::new().unwrap();
        std::io::Write::write_all(&mut file, &data).unwrap();
        let chunk = |idx: usize| SeedChunk {
            file_offset: idx as u64 * 10,
            len: 10,
            hash: compute_data_hash(&data[idx * 10..idx * 10 + 10]),
        };
        let seed = SeedFile {
            path: file.path().to_path_buf(),
            file: File::open(file.path()).unwrap(),
            chunks: (0..3).map(|idx| ((xorb, idx as u32), chunk(idx))).collect(),
            cancelled: Arc::default(),
        };
        assert_eq!(seed.read_verified(xorb, 0, 3).unwrap().unwrap(), data);
        assert!(seed.read_verified(xorb, 2, 4).unwrap().is_none(), "chunk 3 is not indexed");

        // A changed byte fails the hash check; a truncated file fails the read. Both fall back.
        write_all_at(file.as_file(), &[0xFF], 15).unwrap();
        assert!(seed.read_verified(xorb, 0, 3).unwrap().is_none());
        assert!(seed.read_verified(xorb, 0, 1).unwrap().is_some());
        file.as_file().set_len(25).unwrap();
        assert!(seed.read_verified(xorb, 2, 3).unwrap().is_none());
    }

    #[test]
    fn test_write_segments_returns_only_failed_seed_ranges() {
        let xorb = MerkleHash::random_from_seed(4);
        let seed = seed_with(&[(xorb, 0, 10)]);
        let out = GatedFile::new(tempfile::tempfile().unwrap());
        let progress = ItemProgressUpdater::new_standalone("out");
        let segments = [Segment::download(0, 20), Segment::seed(20, 30, xorb, 1, 2)];

        // The download segment is the caller's; only the seed segment that cannot be read comes back.
        let (seed_bytes, failed) = seed.write_segments(&segments, &out, &progress).unwrap();
        assert_eq!(seed_bytes, 0);
        assert_eq!(failed, vec![FileRange::new(20, 30)]);
    }

    #[test]
    fn test_closed_output_refuses_writes() {
        let data: Vec<u8> = (0..10u8).collect();
        let xorb = MerkleHash::random_from_seed(5);
        let mut seed_file = tempfile::NamedTempFile::new().unwrap();
        std::io::Write::write_all(&mut seed_file, &data).unwrap();
        let out = GatedFile::new(tempfile::tempfile().unwrap());
        let seed = SeedFile {
            path: seed_file.path().to_path_buf(),
            file: File::open(seed_file.path()).unwrap(),
            chunks: [(
                (xorb, 0),
                SeedChunk {
                    file_offset: 0,
                    len: 10,
                    hash: compute_data_hash(&data),
                },
            )]
            .into(),
            cancelled: out.closed_flag(),
        };
        let progress = ItemProgressUpdater::new_standalone("out");
        let segments = [Segment::seed(0, 10, xorb, 0, 1)];

        out.close();
        assert!(seed.write_segments(&segments, &out, &progress).is_err());
        assert!(out.write_all_at(&data, 0).is_err());
        assert_eq!(out.file().metadata().unwrap().len(), 0);
    }
}
