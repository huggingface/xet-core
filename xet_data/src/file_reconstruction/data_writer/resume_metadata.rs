use std::fs::{File, OpenOptions};
use std::io::{BufReader, BufWriter, ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::Path;

use xet_core_structures::merklehash::MerkleHash;
use xet_core_structures::utils::serialization_utils::{read_hash, read_u8, write_hash, write_u8};
use xet_core_structures::xorb_object::constants::MAX_CHUNK_SIZE;

#[derive(thiserror::Error, Debug)]
pub enum ResumeMetadataError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid resume metadata: {0}")]
    InvalidData(String),
    #[error("invalid chunk length {0}, expected a value between 1 and MAX_CHUNK_SIZE")]
    InvalidChunkLength(u32),
    #[error("resume metadata chunk lengths {0} exceed file size")]
    ChunkLengthExceedsFileSize(u64),
}

/// Fixed prefix identifying the resume metadata format.
pub const RESUME_METADATA_PREFIX: &[u8] = b"XET_RESUME_METADATA";
pub const RESUME_METADATA_VERSION: u8 = 1;

// prefix + version + 32-byte hash
pub const RESUME_METADATA_HEADER_LEN: usize = RESUME_METADATA_PREFIX.len() + 1 + 32;

/// Width of one chunk-length record: a big-endian `u32`.
pub const RESUME_METADATA_RECORD_LEN: usize = size_of::<u32>();

/// Records the chunk boundaries needed to recompute a file's xet hash.
///
/// The file starts with [`RESUME_METADATA_PREFIX`], a version byte,
/// and the raw 32-byte xet hash, followed by big-endian `u32` chunk lengths.
pub struct ResumeMetadataWriter {
    writer: BufWriter<File>,
}

struct ResumeMetadataHeader {
    version: u8,
    hash: MerkleHash,
}

impl ResumeMetadataHeader {
    fn new(xet_hash: MerkleHash) -> Self {
        Self {
            version: RESUME_METADATA_VERSION,
            hash: xet_hash,
        }
    }

    fn read_from(reader: &mut impl Read) -> Result<Self, ResumeMetadataError> {
        let mut prefix = vec![0u8; RESUME_METADATA_PREFIX.len()];
        reader.read_exact(&mut prefix)?;
        if prefix != RESUME_METADATA_PREFIX {
            return Err(ResumeMetadataError::InvalidData("invalid resume metadata prefix".to_string()));
        }

        Ok(Self {
            version: read_u8(reader)?,
            hash: read_hash(reader)?,
        })
    }

    fn write_to(&self, writer: &mut impl Write) -> Result<(), ResumeMetadataError> {
        writer.write_all(RESUME_METADATA_PREFIX)?;
        write_u8(writer, self.version)?;
        Ok(write_hash(writer, &self.hash)?)
    }

    fn matches(&self, xet_hash: MerkleHash) -> bool {
        self.version == RESUME_METADATA_VERSION && self.hash == xet_hash
    }
}

impl ResumeMetadataWriter {
    /// Opens the resume metadata at `path`, preserving it when its prefix and xet hash match.
    ///
    /// A missing, malformed, or mismatched header causes the file to be truncated
    /// and a new header to be written. The file is positioned at its end either way.
    pub fn open(path: impl AsRef<Path>, xet_hash: MerkleHash) -> Result<Self, ResumeMetadataError> {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;

        let header_is_valid = match ResumeMetadataHeader::read_from(&mut file) {
            Ok(header) => header.matches(xet_hash),
            Err(_) => false,
        };

        if !header_is_valid {
            file.set_len(0)?;
            file.seek(SeekFrom::Start(0))?;
            ResumeMetadataHeader::new(xet_hash).write_to(&mut file)?;
        }

        file.seek(SeekFrom::End(0))?;
        Ok(Self {
            writer: BufWriter::new(file),
        })
    }

    /// Opens the resume metadata and retains complete chunks whose cumulative length fits within `offset`.
    ///
    /// Returns the accumulated byte length. Entries beyond that point are truncated, and the
    /// writer is positioned immediately after the last retained chunk length.
    pub fn open_for_offset(
        path: impl AsRef<Path>,
        xet_hash: MerkleHash,
        offset: u64,
    ) -> Result<(Self, u64), ResumeMetadataError> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        let mut reader = BufReader::new(file);

        let header_is_valid = match ResumeMetadataHeader::read_from(&mut reader) {
            Ok(header) => header.matches(xet_hash),
            Err(_) => false,
        };

        if !header_is_valid {
            let mut file = reader.into_inner();
            file.set_len(0)?;
            file.seek(SeekFrom::Start(0))?;
            ResumeMetadataHeader::new(xet_hash).write_to(&mut file)?;
            return Ok((
                Self {
                    writer: BufWriter::new(file),
                },
                0,
            ));
        }

        let mut accumulated = 0u64;
        let mut metadata_position = RESUME_METADATA_HEADER_LEN as u64;
        loop {
            let mut length_bytes = [0u8; 4];
            match reader.read_exact(&mut length_bytes) {
                Ok(()) => {},
                Err(err) if err.kind() == ErrorKind::UnexpectedEof => break,
                Err(err) => return Err(ResumeMetadataError::Io(err)),
            }

            let chunk_length = u32::from_be_bytes(length_bytes) as u64;
            if chunk_length > offset - accumulated {
                break;
            }

            accumulated += chunk_length;
            metadata_position += length_bytes.len() as u64;
        }

        let mut file = reader.into_inner();
        file.set_len(metadata_position)?;
        file.seek(SeekFrom::Start(metadata_position))?;
        Ok((
            Self {
                writer: BufWriter::new(file),
            },
            accumulated,
        ))
    }

    pub fn write_chunk_lengths(&mut self, chunk_lengths: &[u32]) -> Result<(), ResumeMetadataError> {
        for chunk_length in chunk_lengths {
            self.writer.write_all(&chunk_length.to_be_bytes())?;
        }
        Ok(())
    }

    /// Flushes buffered records to the underlying file.
    pub fn flush(&mut self) -> Result<(), ResumeMetadataError> {
        Ok(self.writer.flush()?)
    }
}

/// Streams the recorded chunk lengths so a file's hash can be recomputed based on them
#[derive(Debug)]
pub struct ResumeMetadataReader {
    file: File,
    hash: MerkleHash,
    chunks_remaining: u64,
    record_buffer: Vec<u8>,
}

impl ResumeMetadataReader {
    /// Opens the resume metadata at `path` for reading.
    ///
    /// Fails with [`ErrorKind::InvalidData`] when the prefix or version does not match, or
    /// when the body does not divide evenly into chunk-length records, which indicates the
    /// file was torn by an interrupted write.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ResumeMetadataError> {
        let mut file = File::open(path)?;
        let file_len = file.metadata()?.len();

        let header = ResumeMetadataHeader::read_from(&mut file)?;
        if header.version != RESUME_METADATA_VERSION {
            return Err(ResumeMetadataError::InvalidData(format!(
                "unsupported resume metadata version {}",
                header.version
            )));
        }

        let body_len = file_len - RESUME_METADATA_HEADER_LEN as u64;
        if !body_len.is_multiple_of(RESUME_METADATA_RECORD_LEN as u64) {
            return Err(ResumeMetadataError::InvalidData(
                "resume metadata ends with a partial chunk length record".to_string(),
            ));
        }

        Ok(Self {
            file,
            hash: header.hash,
            chunks_remaining: body_len / RESUME_METADATA_RECORD_LEN as u64,
            record_buffer: Vec::new(),
        })
    }

    pub fn hash(&self) -> MerkleHash {
        self.hash
    }

    /// Number of chunk lengths not yet returned by [`Self::read_batch`].
    pub fn chunks_remaining(&self) -> u64 {
        self.chunks_remaining
    }

    /// Reads the next `n_chunks` chunk lengths into `out`, replacing its contents.
    ///
    /// Reads fewer only when fewer remain; `out` comes back empty once
    /// [`Self::chunks_remaining`] reaches zero. Lengths must be between 1 and `MAX_CHUNK_SIZE`.
    pub fn read_batch(&mut self, out: &mut Vec<u32>, n_chunks: usize) -> Result<(), ResumeMetadataError> {
        out.clear();

        let count = (n_chunks as u64).min(self.chunks_remaining) as usize;
        if count == 0 {
            return Ok(());
        }

        self.record_buffer.resize(count * RESUME_METADATA_RECORD_LEN, 0);
        self.file.read_exact(&mut self.record_buffer)?;

        for record in self.record_buffer.chunks_exact(RESUME_METADATA_RECORD_LEN) {
            let chunk_length = u32::from_be_bytes(
                record
                    .try_into()
                    .map_err(|_| ResumeMetadataError::InvalidData("invalid metadata record".to_string()))?,
            );
            if chunk_length == 0 || chunk_length as usize > *MAX_CHUNK_SIZE {
                return Err(ResumeMetadataError::InvalidChunkLength(chunk_length));
            }
            out.push(chunk_length);
        }
        self.chunks_remaining -= count as u64;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;

    fn expected_header(xet_hash: &MerkleHash) -> Vec<u8> {
        let mut bytes = RESUME_METADATA_PREFIX.to_vec();
        bytes.push(RESUME_METADATA_VERSION);
        bytes.extend_from_slice(xet_hash.as_bytes());
        bytes
    }

    #[test]
    fn open_writes_header_and_chunk_lengths() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("resume.metadata");
        let xet_hash = MerkleHash::from([42; 32]);
        let mut writer = ResumeMetadataWriter::open(&path, xet_hash).unwrap();

        writer.write_chunk_lengths(&[5, 258]).unwrap();
        writer.flush().unwrap();

        let mut expected = expected_header(&xet_hash);
        expected.extend_from_slice(&5u32.to_be_bytes());
        expected.extend_from_slice(&258u32.to_be_bytes());
        assert_eq!(std::fs::read(path).unwrap(), expected);
    }

    #[test]
    fn open_preserves_valid_metadata_and_appends() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("resume.metadata");
        let xet_hash = MerkleHash::from([42; 32]);

        let mut writer = ResumeMetadataWriter::open(&path, xet_hash).unwrap();
        writer.write_chunk_lengths(&[5, 10]).unwrap();
        writer.flush().unwrap();
        drop(writer);

        let mut writer = ResumeMetadataWriter::open(&path, xet_hash).unwrap();
        writer.write_chunk_lengths(&[20]).unwrap();
        writer.flush().unwrap();

        let mut expected = expected_header(&xet_hash);
        for length in [5u32, 10, 20] {
            expected.extend_from_slice(&length.to_be_bytes());
        }
        assert_eq!(std::fs::read(path).unwrap(), expected);
    }

    #[test]
    fn open_replaces_invalid_prefix() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("resume.metadata");
        std::fs::write(&path, b"not resume metadata").unwrap();
        let xet_hash = MerkleHash::from([42; 32]);

        let mut writer = ResumeMetadataWriter::open(&path, xet_hash).unwrap();
        writer.flush().unwrap();

        assert_eq!(std::fs::read(path).unwrap(), expected_header(&xet_hash));
    }

    #[test]
    fn open_replaces_mismatched_hash() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("resume.metadata");
        let original_hash = MerkleHash::from([42; 32]);
        let new_hash = MerkleHash::from([7; 32]);

        let mut writer = ResumeMetadataWriter::open(&path, original_hash).unwrap();
        writer.write_chunk_lengths(&[5, 10]).unwrap();
        writer.flush().unwrap();
        drop(writer);

        let mut writer = ResumeMetadataWriter::open(&path, new_hash).unwrap();
        writer.flush().unwrap();

        assert_eq!(std::fs::read(path).unwrap(), expected_header(&new_hash));
    }

    #[test]
    fn open_replaces_unsupported_version() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("resume.metadata");
        let xet_hash = MerkleHash::from([42; 32]);
        let mut contents = RESUME_METADATA_PREFIX.to_vec();
        contents.push(RESUME_METADATA_VERSION + 1);
        contents.extend_from_slice(xet_hash.as_bytes());
        contents.extend_from_slice(&5u32.to_be_bytes());
        std::fs::write(&path, contents).unwrap();

        let mut writer = ResumeMetadataWriter::open(&path, xet_hash).unwrap();
        writer.flush().unwrap();

        assert_eq!(std::fs::read(path).unwrap(), expected_header(&xet_hash));
    }

    #[test]
    fn open_replaces_truncated_header() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("resume.metadata");
        std::fs::write(&path, RESUME_METADATA_PREFIX).unwrap();
        let xet_hash = MerkleHash::from([42; 32]);

        let mut writer = ResumeMetadataWriter::open(&path, xet_hash).unwrap();
        writer.flush().unwrap();

        assert_eq!(std::fs::read(path).unwrap(), expected_header(&xet_hash));
    }

    #[test]
    fn open_for_offset_stops_before_length_exceeding_offset() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("resume.metadata");
        let xet_hash = MerkleHash::from([42; 32]);

        let mut writer = ResumeMetadataWriter::open(&path, xet_hash).unwrap();
        writer.write_chunk_lengths(&[5, 10, 20]).unwrap();
        writer.flush().unwrap();
        drop(writer);

        let (mut writer, accumulated) = ResumeMetadataWriter::open_for_offset(&path, xet_hash, 14).unwrap();
        assert_eq!(accumulated, 5);
        writer.write_chunk_lengths(&[7]).unwrap();
        writer.flush().unwrap();

        let mut expected = expected_header(&xet_hash);
        expected.extend_from_slice(&5u32.to_be_bytes());
        expected.extend_from_slice(&7u32.to_be_bytes());
        assert_eq!(std::fs::read(path).unwrap(), expected);
    }

    #[test]
    fn open_for_offset_includes_exact_fit() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("resume.metadata");
        let xet_hash = MerkleHash::from([42; 32]);

        let mut writer = ResumeMetadataWriter::open(&path, xet_hash).unwrap();
        writer.write_chunk_lengths(&[5, 10, 20]).unwrap();
        writer.flush().unwrap();
        drop(writer);

        let (mut writer, accumulated) = ResumeMetadataWriter::open_for_offset(&path, xet_hash, 15).unwrap();
        assert_eq!(accumulated, 15);
        writer.write_chunk_lengths(&[7]).unwrap();
        writer.flush().unwrap();

        let mut expected = expected_header(&xet_hash);
        for length in [5u32, 10, 7] {
            expected.extend_from_slice(&length.to_be_bytes());
        }
        assert_eq!(std::fs::read(path).unwrap(), expected);
    }

    #[test]
    fn open_for_offset_reads_to_eof() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("resume.metadata");
        let xet_hash = MerkleHash::from([42; 32]);

        let mut writer = ResumeMetadataWriter::open(&path, xet_hash).unwrap();
        writer.write_chunk_lengths(&[5, 10]).unwrap();
        writer.flush().unwrap();
        drop(writer);

        let (mut writer, accumulated) = ResumeMetadataWriter::open_for_offset(&path, xet_hash, 100).unwrap();
        assert_eq!(accumulated, 15);
        writer.write_chunk_lengths(&[20]).unwrap();
        writer.flush().unwrap();

        let mut expected = expected_header(&xet_hash);
        for length in [5u32, 10, 20] {
            expected.extend_from_slice(&length.to_be_bytes());
        }
        assert_eq!(std::fs::read(path).unwrap(), expected);
    }

    #[test]
    fn reader_reports_hash_and_streams_lengths_in_batches() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("resume.metadata");
        let xet_hash = MerkleHash::from([42; 32]);

        let mut writer = ResumeMetadataWriter::open(&path, xet_hash).unwrap();
        writer.write_chunk_lengths(&[5, 10, 20, 40, 80]).unwrap();
        writer.flush().unwrap();
        drop(writer);

        let mut reader = ResumeMetadataReader::open(&path).unwrap();
        assert_eq!(reader.hash(), xet_hash);
        assert_eq!(reader.chunks_remaining(), 5);

        let mut batch = Vec::new();
        reader.read_batch(&mut batch, 2).unwrap();
        assert_eq!(batch, vec![5, 10]);
        assert_eq!(reader.chunks_remaining(), 3);

        // A batch larger than what remains is clamped, not an error.
        reader.read_batch(&mut batch, 10).unwrap();
        assert_eq!(batch, vec![20, 40, 80]);
        assert_eq!(reader.chunks_remaining(), 0);

        reader.read_batch(&mut batch, 10).unwrap();
        assert!(batch.is_empty());
    }

    #[test]
    fn reader_rejects_partial_record() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("resume.metadata");
        let xet_hash = MerkleHash::from([42; 32]);

        let mut writer = ResumeMetadataWriter::open(&path, xet_hash).unwrap();
        writer.write_chunk_lengths(&[5]).unwrap();
        writer.flush().unwrap();
        drop(writer);

        let mut bytes = std::fs::read(&path).unwrap();
        bytes.extend_from_slice(&[0, 0]);
        std::fs::write(&path, bytes).unwrap();

        let err = ResumeMetadataReader::open(&path).unwrap_err();
        assert!(matches!(err, ResumeMetadataError::InvalidData(_)));
    }

    #[test]
    fn reader_rejects_invalid_chunk_length() {
        for invalid_length in [0, *MAX_CHUNK_SIZE as u32 + 1] {
            let temp = tempdir().unwrap();
            let path = temp.path().join("resume.metadata");
            let xet_hash = MerkleHash::from([42; 32]);

            let mut writer = ResumeMetadataWriter::open(&path, xet_hash).unwrap();
            writer.write_chunk_lengths(&[invalid_length]).unwrap();
            writer.flush().unwrap();
            drop(writer);

            let mut reader = ResumeMetadataReader::open(&path).unwrap();
            let mut batch = Vec::new();
            assert!(matches!(
                reader.read_batch(&mut batch, 1),
                Err(ResumeMetadataError::InvalidChunkLength(length)) if length == invalid_length
            ));
        }
    }

    #[test]
    fn open_for_offset_starts_empty_metadata_at_zero() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("resume.metadata");
        let xet_hash = MerkleHash::from([42; 32]);

        let (writer, accumulated) = ResumeMetadataWriter::open_for_offset(&path, xet_hash, 100).unwrap();
        assert_eq!(accumulated, 0);
        drop(writer);

        assert_eq!(std::fs::read(path).unwrap(), expected_header(&xet_hash));
    }
}
