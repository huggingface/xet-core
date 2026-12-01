use std::fs::{File, OpenOptions};
use std::io::{BufReader, BufWriter, ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::Path;

use xet_core_structures::merklehash::MerkleHash;
use xet_core_structures::utils::serialization_utils::{read_hash, read_u8, write_hash, write_u8};

/// Fixed prefix identifying the chunk-length journal format.
pub const RESUME_METADATA_JOURNAL_PREFIX: &[u8] = b"XET_RESUME_METADATA";
pub const RESUME_METADATA_VERSION: u8 = 1;

// prefix + version + 32-byte hash
pub const RESUME_METADATA_HEADER_LEN: usize = RESUME_METADATA_JOURNAL_PREFIX.len() + 1 + 32;

/// Records the chunk boundaries needed to recompute a file's xet hash.
///
/// The file starts with [`RESUME_METADATA_JOURNAL_PREFIX`], a version byte,
/// and the raw 32-byte xet hash, followed by big-endian `u32` chunk lengths.
pub struct ResumeMetadataJournal {
    writer: BufWriter<File>,
}

struct ResumeMetadataHeader {
    version: u8,
    xet_hash: MerkleHash,
}

impl ResumeMetadataHeader {
    fn new(xet_hash: MerkleHash) -> Self {
        Self {
            version: RESUME_METADATA_VERSION,
            xet_hash,
        }
    }

    fn read_from(reader: &mut impl Read) -> std::io::Result<Self> {
        let mut prefix = vec![0u8; RESUME_METADATA_JOURNAL_PREFIX.len()];
        reader.read_exact(&mut prefix)?;
        if prefix != RESUME_METADATA_JOURNAL_PREFIX {
            return Err(std::io::Error::new(ErrorKind::InvalidData, "invalid resume metadata journal prefix"));
        }

        Ok(Self {
            version: read_u8(reader)?,
            xet_hash: read_hash(reader)?,
        })
    }

    fn write_to(&self, writer: &mut impl Write) -> std::io::Result<()> {
        writer.write_all(RESUME_METADATA_JOURNAL_PREFIX)?;
        write_u8(writer, self.version)?;
        write_hash(writer, &self.xet_hash)
    }

    fn matches(&self, xet_hash: MerkleHash) -> bool {
        self.version == RESUME_METADATA_VERSION && self.xet_hash == xet_hash
    }
}

impl ResumeMetadataJournal {
    /// Opens a journal, preserving it when its prefix and xet hash match.
    ///
    /// A missing, malformed, or mismatched header causes the file to be truncated
    /// and a new header to be written. The file is positioned at its end either way.
    pub fn open(path: impl AsRef<Path>, xet_hash: MerkleHash) -> std::io::Result<Self> {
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

    /// Opens a journal and retains complete chunks whose cumulative length fits within `offset`.
    ///
    /// Returns the accumulated byte length. Entries beyond that point are truncated, and the
    /// writer is positioned immediately after the last retained chunk length.
    pub fn open_for_offset(
        path: impl AsRef<Path>,
        xet_hash: MerkleHash,
        offset: usize,
    ) -> std::io::Result<(Self, usize)> {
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

        let mut accumulated = 0usize;
        let mut journal_position = RESUME_METADATA_HEADER_LEN as u64;
        loop {
            let mut length_bytes = [0u8; 4];
            match reader.read_exact(&mut length_bytes) {
                Ok(()) => {},
                Err(err) if err.kind() == ErrorKind::UnexpectedEof => break,
                Err(err) => return Err(err),
            }

            let chunk_length = u32::from_be_bytes(length_bytes) as usize;
            if chunk_length > offset - accumulated {
                break;
            }

            accumulated += chunk_length;
            journal_position += length_bytes.len() as u64;
        }

        let mut file = reader.into_inner();
        file.set_len(journal_position)?;
        file.seek(SeekFrom::Start(journal_position))?;
        Ok((
            Self {
                writer: BufWriter::new(file),
            },
            accumulated,
        ))
    }

    pub fn write_chunk_lengths(&mut self, chunk_lengths: &[u32]) -> std::io::Result<()> {
        for chunk_length in chunk_lengths {
            self.writer.write_all(&chunk_length.to_be_bytes())?;
        }
        Ok(())
    }

    /// Flushes buffered journal data to the underlying file.
    pub fn flush(&mut self) -> std::io::Result<()> {
        self.writer.flush()
    }
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;

    fn expected_header(xet_hash: &MerkleHash) -> Vec<u8> {
        let mut bytes = RESUME_METADATA_JOURNAL_PREFIX.to_vec();
        bytes.push(RESUME_METADATA_VERSION);
        bytes.extend_from_slice(xet_hash.as_bytes());
        bytes
    }

    #[test]
    fn open_writes_header_and_chunk_lengths() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("resume.metadata");
        let xet_hash = MerkleHash::from([42; 32]);
        let mut journal = ResumeMetadataJournal::open(&path, xet_hash).unwrap();

        journal.write_chunk_lengths(&[5, 258]).unwrap();
        journal.flush().unwrap();

        let mut expected = expected_header(&xet_hash);
        expected.extend_from_slice(&5u32.to_be_bytes());
        expected.extend_from_slice(&258u32.to_be_bytes());
        assert_eq!(std::fs::read(path).unwrap(), expected);
    }

    #[test]
    fn open_preserves_valid_journal_and_appends() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("resume.metadata");
        let xet_hash = MerkleHash::from([42; 32]);

        let mut journal = ResumeMetadataJournal::open(&path, xet_hash).unwrap();
        journal.write_chunk_lengths(&[5, 10]).unwrap();
        journal.flush().unwrap();
        drop(journal);

        let mut journal = ResumeMetadataJournal::open(&path, xet_hash).unwrap();
        journal.write_chunk_lengths(&[20]).unwrap();
        journal.flush().unwrap();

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
        std::fs::write(&path, b"not a resume metadata journal").unwrap();
        let xet_hash = MerkleHash::from([42; 32]);

        let mut journal = ResumeMetadataJournal::open(&path, xet_hash).unwrap();
        journal.flush().unwrap();

        assert_eq!(std::fs::read(path).unwrap(), expected_header(&xet_hash));
    }

    #[test]
    fn open_replaces_mismatched_hash() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("resume.metadata");
        let original_hash = MerkleHash::from([42; 32]);
        let new_hash = MerkleHash::from([7; 32]);

        let mut journal = ResumeMetadataJournal::open(&path, original_hash).unwrap();
        journal.write_chunk_lengths(&[5, 10]).unwrap();
        journal.flush().unwrap();
        drop(journal);

        let mut journal = ResumeMetadataJournal::open(&path, new_hash).unwrap();
        journal.flush().unwrap();

        assert_eq!(std::fs::read(path).unwrap(), expected_header(&new_hash));
    }

    #[test]
    fn open_replaces_unsupported_version() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("resume.metadata");
        let xet_hash = MerkleHash::from([42; 32]);
        let mut contents = RESUME_METADATA_JOURNAL_PREFIX.to_vec();
        contents.push(RESUME_METADATA_VERSION + 1);
        contents.extend_from_slice(xet_hash.as_bytes());
        contents.extend_from_slice(&5u32.to_be_bytes());
        std::fs::write(&path, contents).unwrap();

        let mut journal = ResumeMetadataJournal::open(&path, xet_hash).unwrap();
        journal.flush().unwrap();

        assert_eq!(std::fs::read(path).unwrap(), expected_header(&xet_hash));
    }

    #[test]
    fn open_replaces_truncated_header() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("resume.metadata");
        std::fs::write(&path, RESUME_METADATA_JOURNAL_PREFIX).unwrap();
        let xet_hash = MerkleHash::from([42; 32]);

        let mut journal = ResumeMetadataJournal::open(&path, xet_hash).unwrap();
        journal.flush().unwrap();

        assert_eq!(std::fs::read(path).unwrap(), expected_header(&xet_hash));
    }

    #[test]
    fn open_for_offset_stops_before_length_exceeding_offset() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("resume.metadata");
        let xet_hash = MerkleHash::from([42; 32]);

        let mut journal = ResumeMetadataJournal::open(&path, xet_hash).unwrap();
        journal.write_chunk_lengths(&[5, 10, 20]).unwrap();
        journal.flush().unwrap();
        drop(journal);

        let (mut journal, accumulated) = ResumeMetadataJournal::open_for_offset(&path, xet_hash, 14).unwrap();
        assert_eq!(accumulated, 5);
        journal.write_chunk_lengths(&[7]).unwrap();
        journal.flush().unwrap();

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

        let mut journal = ResumeMetadataJournal::open(&path, xet_hash).unwrap();
        journal.write_chunk_lengths(&[5, 10, 20]).unwrap();
        journal.flush().unwrap();
        drop(journal);

        let (mut journal, accumulated) = ResumeMetadataJournal::open_for_offset(&path, xet_hash, 15).unwrap();
        assert_eq!(accumulated, 15);
        journal.write_chunk_lengths(&[7]).unwrap();
        journal.flush().unwrap();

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

        let mut journal = ResumeMetadataJournal::open(&path, xet_hash).unwrap();
        journal.write_chunk_lengths(&[5, 10]).unwrap();
        journal.flush().unwrap();
        drop(journal);

        let (mut journal, accumulated) = ResumeMetadataJournal::open_for_offset(&path, xet_hash, 100).unwrap();
        assert_eq!(accumulated, 15);
        journal.write_chunk_lengths(&[20]).unwrap();
        journal.flush().unwrap();

        let mut expected = expected_header(&xet_hash);
        for length in [5u32, 10, 20] {
            expected.extend_from_slice(&length.to_be_bytes());
        }
        assert_eq!(std::fs::read(path).unwrap(), expected);
    }

    #[test]
    fn open_for_offset_starts_empty_journal_at_zero() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("resume.metadata");
        let xet_hash = MerkleHash::from([42; 32]);

        let (journal, accumulated) = ResumeMetadataJournal::open_for_offset(&path, xet_hash, 100).unwrap();
        assert_eq!(accumulated, 0);
        drop(journal);

        assert_eq!(std::fs::read(path).unwrap(), expected_header(&xet_hash));
    }
}
