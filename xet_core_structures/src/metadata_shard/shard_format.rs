use std::collections::BTreeMap;
use std::io::{Read, Seek, SeekFrom, Write};
use std::mem::size_of;
use std::ops::Add;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use futures::AsyncReadExt;
use static_assertions::const_assert;
use tracing::debug;

use super::file_structs::*;
use super::interpolation_search::search_on_sorted_u64s;
use super::shard_in_memory::MDBInMemoryShard;
use super::streaming_shard::MDBMinimalShard;
use super::utils::{shard_expiry_time, truncate_hash};
use super::xorb_structs::*;
use crate::error::{CoreError, Result};
use crate::merklehash::{HMACKey, MerkleHash};
use crate::serialization_utils::*;

// Same size for FileDataSequenceHeader and FileDataSequenceEntry
pub const MDB_FILE_INFO_ENTRY_SIZE: usize = size_of::<[u64; 4]>() + 4 * size_of::<u32>();
const_assert!(MDB_FILE_INFO_ENTRY_SIZE == size_of::<FileDataSequenceHeader>());
const_assert!(MDB_FILE_INFO_ENTRY_SIZE == size_of::<FileDataSequenceEntry>());
const_assert!(MDB_FILE_INFO_ENTRY_SIZE == size_of::<FileVerificationEntry>());
const_assert!(MDB_FILE_INFO_ENTRY_SIZE == size_of::<FileMetadataExt>());
// Same size for XorbChunkSequenceHeader and XorbChunkSequenceEntry
const MDB_XORB_INFO_ENTRY_SIZE: usize = size_of::<[u64; 4]>() + 4 * size_of::<u32>();
const_assert!(MDB_XORB_INFO_ENTRY_SIZE == size_of::<XorbChunkSequenceHeader>());
const_assert!(MDB_XORB_INFO_ENTRY_SIZE == size_of::<XorbChunkSequenceEntry>());

const MDB_SHARD_FOOTER_SIZE: i64 = size_of::<MDBShardFileFooter>() as i64;
const_assert!(size_of::<MDBShardFileHeader>() == 48);
const_assert!(size_of::<MDBShardFileFooter>() == 200);

const LOOKUP_U64_U32_BATCH: usize = 1365; // 1365 * 12 = 16,380 bytes (fits in L1d)
const CHUNK_LOOKUP_BATCH: usize = 1024; // 1024 * 16 = 16,384 bytes (fits in L1d)
const DEDUP_SCAN_BATCH: usize = 64; // 64 * 48 = 3,072 bytes

const RADIX_SORT_THRESHOLD: usize = 16_384;

/// Sorts chunk lookup entries by truncated 64-bit hash key.
///
/// For large uniformly distributed hash tables, a single 16-bit MSB radix partition
/// scatters entries into 65,536 small buckets (avoiding branch mispredictions on random
/// 64-bit comparisons), followed by per-bucket `sort_unstable_by_key`. Falls back directly
/// to `sort_unstable_by_key` for small tables or skewed keys.
fn sort_chunk_lookup(entries: &mut Vec<(u64, (u32, u32))>) {
    let n = entries.len();
    if n < RADIX_SORT_THRESHOLD {
        entries.sort_unstable_by_key(|&(k, _)| k);
        return;
    }

    let mut counts = vec![0u32; 65_536];
    for &(k, _) in entries.iter() {
        counts[(k >> 48) as usize] += 1;
    }

    // If all keys fall into a single bucket (e.g. synthetic low-entropy keys), sort in-place.
    if counts.iter().any(|&c| c as usize == n) {
        entries.sort_unstable_by_key(|&(k, _)| k);
        return;
    }

    let mut offsets = vec![0usize; 65_536];
    let mut sum = 0usize;
    for (off, &cnt) in offsets.iter_mut().zip(counts.iter()) {
        *off = sum;
        sum += cnt as usize;
    }

    let mut buckets = vec![(0u64, (0u32, 0u32)); n];
    for &entry in entries.iter() {
        let b = (entry.0 >> 48) as usize;
        let pos = offsets[b];
        buckets[pos] = entry;
        offsets[b] = pos + 1;
    }

    let mut start = 0usize;
    for cnt in counts {
        let len = cnt as usize;
        if len > 1 {
            buckets[start..start + len].sort_unstable_by_key(|&(k, _)| k);
        }
        start += len;
    }

    *entries = buckets;
}

fn write_u64_u32_lookup<W: Write>(writer: &mut W, keys: &[u64], vals: &[u32]) -> Result<()> {
    debug_assert_eq!(keys.len(), vals.len());
    const BATCH: usize = 1024;
    let mut buf = [0u8; BATCH * 12];
    for (k_chunk, v_chunk) in keys.chunks(BATCH).zip(vals.chunks(BATCH)) {
        let out_len = k_chunk.len() * 12;
        let out = &mut buf[..out_len];
        for ((dst, &k), &v) in out.as_chunks_mut::<12>().0.iter_mut().zip(k_chunk).zip(v_chunk) {
            dst[0..8].copy_from_slice(&k.to_le_bytes());
            dst[8..12].copy_from_slice(&v.to_le_bytes());
        }
        writer.write_all(out)?;
    }
    Ok(())
}

fn read_u64_u32_lookup<R: Read>(reader: &mut R, count: usize) -> Result<Vec<(u64, u32)>> {
    let mut ret = Vec::with_capacity(count);
    let mut buf = [0u8; LOOKUP_U64_U32_BATCH * 12];
    let mut remaining = count;
    while remaining > 0 {
        let batch = remaining.min(LOOKUP_U64_U32_BATCH);
        let bytes = batch * 12;
        reader.read_exact(&mut buf[..bytes])?;
        for raw in buf[..bytes].as_chunks::<12>().0 {
            let k = u64::from_le_bytes(raw[0..8].try_into().unwrap());
            let v = u32::from_le_bytes(raw[8..12].try_into().unwrap());
            ret.push((k, v));
        }
        remaining -= batch;
    }
    Ok(ret)
}

fn write_u64_u32_pairs<W: Write>(writer: &mut W, pairs: &[(u64, u32)]) -> Result<()> {
    const BATCH: usize = 1024;
    let mut buf = [0u8; BATCH * 12];
    for chunk in pairs.chunks(BATCH) {
        let out_len = chunk.len() * 12;
        let out = &mut buf[..out_len];
        for (dst, &(k, v)) in out.as_chunks_mut::<12>().0.iter_mut().zip(chunk) {
            dst[0..8].copy_from_slice(&k.to_le_bytes());
            dst[8..12].copy_from_slice(&v.to_le_bytes());
        }
        writer.write_all(out)?;
    }
    Ok(())
}

fn write_chunk_lookup<W: Write>(writer: &mut W, entries: &[(u64, (u32, u32))]) -> Result<()> {
    let mut buf = [0u8; CHUNK_LOOKUP_BATCH * 16];
    for chunk in entries.chunks(CHUNK_LOOKUP_BATCH) {
        let out_len = chunk.len() * 16;
        let out = &mut buf[..out_len];
        for (dst, &(h, (a, b))) in out.as_chunks_mut::<16>().0.iter_mut().zip(chunk) {
            dst[0..8].copy_from_slice(&h.to_le_bytes());
            dst[8..12].copy_from_slice(&a.to_le_bytes());
            dst[12..16].copy_from_slice(&b.to_le_bytes());
        }
        writer.write_all(out)?;
    }
    Ok(())
}

fn read_chunk_lookup<R: Read>(reader: &mut R, count: usize) -> Result<Vec<(u64, (u32, u32))>> {
    const SMALL_BATCH: usize = 256;
    let mut ret = Vec::with_capacity(count);
    if count <= SMALL_BATCH {
        let mut buf = [0u8; SMALL_BATCH * 16];
        let bytes = count * 16;
        reader.read_exact(&mut buf[..bytes])?;
        for raw in buf[..bytes].as_chunks::<16>().0 {
            let h = u64::from_le_bytes(raw[0..8].try_into().unwrap());
            let a = u32::from_le_bytes(raw[8..12].try_into().unwrap());
            let b = u32::from_le_bytes(raw[12..16].try_into().unwrap());
            ret.push((h, (a, b)));
        }
        return Ok(ret);
    }

    let mut buf = [0u8; CHUNK_LOOKUP_BATCH * 16];
    let mut remaining = count;
    while remaining > 0 {
        let batch = remaining.min(CHUNK_LOOKUP_BATCH);
        let bytes = batch * 16;
        reader.read_exact(&mut buf[..bytes])?;
        for raw in buf[..bytes].as_chunks::<16>().0 {
            let h = u64::from_le_bytes(raw[0..8].try_into().unwrap());
            let a = u32::from_le_bytes(raw[8..12].try_into().unwrap());
            let b = u32::from_le_bytes(raw[12..16].try_into().unwrap());
            ret.push((h, (a, b)));
        }
        remaining -= batch;
    }
    Ok(ret)
}

const MDB_SHARD_HEADER_VERSION: u64 = 2;

const MDB_SHARD_FOOTER_VERSION: u64 = 1;

// At the start of each shard file, insert a tag plus a magic-number sequence of bytes to ensure
// that we are able to quickly identify a file as a shard file.

// FOR NOW: Change the header tag to include BETA.  When we're ready to
const MDB_SHARD_HEADER_TAG: [u8; 32] = [
    b'H', b'F', b'R', b'e', b'p', b'o', b'M', b'e', b't', b'a', b'D', b'a', b't', b'a', 0, 85, 105, 103, 69, 106, 123,
    129, 87, 131, 165, 189, 217, 92, 205, 209, 74, 169,
];

#[inline]
pub fn current_timestamp() -> u64 {
    // Get the seconds since the epoc as u64
    std::time::SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[derive(Clone, Debug, PartialEq)]
pub struct MDBShardFileHeader {
    // Header to be determined?  "XetHub MDB Shard File Version 1"
    pub tag: [u8; 32],
    pub version: u64,
    pub footer_size: u64,
}

impl Default for MDBShardFileHeader {
    fn default() -> Self {
        Self {
            tag: MDB_SHARD_HEADER_TAG,
            version: MDB_SHARD_HEADER_VERSION,
            footer_size: MDB_SHARD_FOOTER_SIZE as u64,
        }
    }
}

impl MDBShardFileHeader {
    #[inline]
    pub(crate) fn from_bytes(v: &[u8]) -> Result<Self> {
        debug_assert!(v.len() >= size_of::<Self>());
        if v[..32] != MDB_SHARD_HEADER_TAG {
            return Err(CoreError::ShardVersion(
                "File does not appear to be a valid Merkle DB Shard file (Wrong Magic Number).".to_owned(),
            ));
        }

        Ok(Self {
            tag: MDB_SHARD_HEADER_TAG,
            version: u64::from_le_bytes(v[32..40].try_into().unwrap()),
            footer_size: u64::from_le_bytes(v[40..48].try_into().unwrap()),
        })
    }

    pub fn serialize<W: Write>(&self, writer: &mut W) -> Result<usize> {
        let mut buf = [0u8; size_of::<MDBShardFileHeader>()];
        buf[..32].copy_from_slice(&MDB_SHARD_HEADER_TAG);
        buf[32..40].copy_from_slice(&self.version.to_le_bytes());
        buf[40..48].copy_from_slice(&self.footer_size.to_le_bytes());
        writer.write_all(&buf)?;

        Ok(size_of::<MDBShardFileHeader>())
    }

    pub fn deserialize<R: Read>(reader: &mut R) -> Result<Self> {
        let mut buf = [0u8; size_of::<MDBShardFileHeader>()];
        reader.read_exact(&mut buf)?;

        Self::from_bytes(&buf)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct MDBShardFileFooter {
    pub version: u64,
    pub file_info_offset: u64,
    pub xorb_info_offset: u64,

    // Lookup tables.  These come after the info sections to allow the shard to be partially
    // read without needing to read the footer.
    pub file_lookup_offset: u64,
    pub file_lookup_num_entry: u64,
    pub xorb_lookup_offset: u64,
    pub xorb_lookup_num_entry: u64,
    pub chunk_lookup_offset: u64,
    pub chunk_lookup_num_entry: u64,

    // HMAC key protection for the chunk hashes.  If zero, then no key.
    pub chunk_hash_hmac_key: HMACKey,

    // The creation time of this shard, in seconds since the epoc
    pub shard_creation_timestamp: u64,

    // The time, in seconds since the epoch, after which this shard is no longer assumed to be valid.
    // Locally created shards do not have an expiry.
    pub shard_key_expiry: u64,

    // More locations to stick in here if needed.
    pub _buffer: [u64; 6],
    pub stored_bytes_on_disk: u64,
    pub materialized_bytes: u64,
    pub stored_bytes: u64,
    pub footer_offset: u64, // Always last.
}

impl Default for MDBShardFileFooter {
    fn default() -> Self {
        Self {
            version: MDB_SHARD_FOOTER_VERSION,
            file_info_offset: 0,
            xorb_info_offset: 0,
            file_lookup_offset: 0,
            file_lookup_num_entry: 0,
            xorb_lookup_offset: 0,
            xorb_lookup_num_entry: 0,
            chunk_lookup_offset: 0,
            chunk_lookup_num_entry: 0,
            chunk_hash_hmac_key: HMACKey::default(), // No HMAC key

            // Left zero by the serializers that produce an uploaded shard, so the same
            // content always hashes the same. Only the local-cache exports stamp it, where
            // it orders eviction.
            shard_creation_timestamp: 0,
            shard_key_expiry: u64::MAX,
            _buffer: [0u64; 6],
            stored_bytes_on_disk: 0,
            materialized_bytes: 0,
            stored_bytes: 0,
            footer_offset: 0,
        }
    }
}

impl MDBShardFileFooter {
    pub fn serialize<W: Write>(&self, writer: &mut W) -> Result<usize> {
        let mut buf = [0u8; size_of::<Self>()];
        buf[0..8].copy_from_slice(&self.version.to_le_bytes());
        buf[8..16].copy_from_slice(&self.file_info_offset.to_le_bytes());
        buf[16..24].copy_from_slice(&self.xorb_info_offset.to_le_bytes());
        buf[24..32].copy_from_slice(&self.file_lookup_offset.to_le_bytes());
        buf[32..40].copy_from_slice(&self.file_lookup_num_entry.to_le_bytes());
        buf[40..48].copy_from_slice(&self.xorb_lookup_offset.to_le_bytes());
        buf[48..56].copy_from_slice(&self.xorb_lookup_num_entry.to_le_bytes());
        buf[56..64].copy_from_slice(&self.chunk_lookup_offset.to_le_bytes());
        buf[64..72].copy_from_slice(&self.chunk_lookup_num_entry.to_le_bytes());
        write_hash_to_bytes(&mut buf[72..104], &self.chunk_hash_hmac_key);
        buf[104..112].copy_from_slice(&self.shard_creation_timestamp.to_le_bytes());
        buf[112..120].copy_from_slice(&self.shard_key_expiry.to_le_bytes());
        for (i, &val) in self._buffer.iter().enumerate() {
            let off = 120 + i * 8;
            buf[off..off + 8].copy_from_slice(&val.to_le_bytes());
        }
        buf[168..176].copy_from_slice(&self.stored_bytes_on_disk.to_le_bytes());
        buf[176..184].copy_from_slice(&self.materialized_bytes.to_le_bytes());
        buf[184..192].copy_from_slice(&self.stored_bytes.to_le_bytes());
        buf[192..200].copy_from_slice(&self.footer_offset.to_le_bytes());
        writer.write_all(&buf)?;

        Ok(size_of::<MDBShardFileFooter>())
    }

    pub fn deserialize<R: Read>(reader: &mut R) -> Result<Self> {
        let version = read_u64(reader)?;

        // Do a version check as a simple guard against using this in an old repository
        if version != MDB_SHARD_FOOTER_VERSION {
            return Err(CoreError::ShardVersion(format!(
                "Error: Expected footer version {MDB_SHARD_FOOTER_VERSION}, got {version}"
            )));
        }

        let mut buf = [0u8; size_of::<Self>() - 8];
        reader.read_exact(&mut buf)?;

        let mut _buffer = [0u64; 6];
        for (i, slot) in _buffer.iter_mut().enumerate() {
            let off = 112 + i * 8;
            *slot = u64::from_le_bytes(buf[off..off + 8].try_into().unwrap());
        }

        Ok(Self {
            version,
            file_info_offset: u64::from_le_bytes(buf[0..8].try_into().unwrap()),
            xorb_info_offset: u64::from_le_bytes(buf[8..16].try_into().unwrap()),
            file_lookup_offset: u64::from_le_bytes(buf[16..24].try_into().unwrap()),
            file_lookup_num_entry: u64::from_le_bytes(buf[24..32].try_into().unwrap()),
            xorb_lookup_offset: u64::from_le_bytes(buf[32..40].try_into().unwrap()),
            xorb_lookup_num_entry: u64::from_le_bytes(buf[40..48].try_into().unwrap()),
            chunk_lookup_offset: u64::from_le_bytes(buf[48..56].try_into().unwrap()),
            chunk_lookup_num_entry: u64::from_le_bytes(buf[56..64].try_into().unwrap()),
            chunk_hash_hmac_key: read_hash_from_bytes(&buf[64..96]),
            shard_creation_timestamp: u64::from_le_bytes(buf[96..104].try_into().unwrap()),
            shard_key_expiry: u64::from_le_bytes(buf[104..112].try_into().unwrap()),
            _buffer,
            stored_bytes_on_disk: u64::from_le_bytes(buf[160..168].try_into().unwrap()),
            materialized_bytes: u64::from_le_bytes(buf[168..176].try_into().unwrap()),
            stored_bytes: u64::from_le_bytes(buf[176..184].try_into().unwrap()),
            footer_offset: u64::from_le_bytes(buf[184..192].try_into().unwrap()),
        })
    }

    pub async fn deserialize_async<R: futures::io::AsyncRead + Unpin>(reader: &mut R) -> Result<Self> {
        let mut v = [0u8; size_of::<Self>()];
        reader.read_exact(&mut v[..]).await?;
        let mut reader_curs = std::io::Cursor::new(&v);
        Self::deserialize(&mut reader_curs)
    }
}

/// File info.  This is a list of the file hash content to be downloaded.
///
/// Each file consists of a FileDataSequenceHeader following
/// a sequence of FileDataSequenceEntry.
///
/// [
///     FileDataSequenceHeader, // u32 index in File lookup directs here.
///     [
///         FileDataSequenceEntry,
///     ],
/// ], // Repeats per file.
///
///
/// ----------------------------------------------------------------------------
///
/// XORB info.  This is a list of chunks in order of appearance in the XORB chunks.
///
/// Each XORB consists of a XorbChunkSequenceHeader following
/// a sequence of XorbChunkSequenceEntry.
///
/// [
///     XorbChunkSequenceHeader, // u32 index in XORB lookup directs here.
///     [
///         XorbChunkSequenceEntry, // (u32, u32) index in Chunk lookup directs here.
///     ],
/// ], // Repeats per XORB.
///
/// ----------------------------------------------------------------------------
///  
/// File info lookup.  This is a lookup of a truncated file hash to the
/// location index in the File info section.
///
/// Sorted Vec<(u64, u32)> on the u64.
///
/// The first entry is the u64 truncated file hash, and the next entry is the
/// index in the file info section of the element that starts the file reconstruction section.
///
/// ----------------------------------------------------------------------------
///
/// XORB info lookup.  This is a lookup of a truncated XORB hash to the
/// location index in the XORB info section.
///
/// Sorted Vec<(u64, u32)> on the u64.
///
/// The first entry is the u64 truncated XORB block hash, and the next entry is the
/// index in the xorb info section of the element that starts the xorb entry section.
///
/// ----------------------------------------------------------------------------
///
/// Chunk info lookup. This is a lookup of a truncated XORB chunk hash to the
/// location in the XORB info section.
///
/// Sorted Vec<(u64, (u32, u32))> on the u64.
///
/// The first entry is the u64 truncated XORB chunk in a XORB block, the first u32 is the index
/// in the XORB info section that is the start of the XORB block, and the subsequent u32 gives
/// the offset index of the chunk in that XORB block.

#[derive(Clone, Default, Debug, PartialEq)]
pub struct MDBShardInfo {
    pub header: MDBShardFileHeader,
    pub metadata: MDBShardFileFooter,
}

impl MDBShardInfo {
    pub fn load_from_reader<R: Read + Seek>(reader: &mut R) -> Result<Self> {
        let mut obj = Self::default();

        // Move cursor to beginning of shard file.
        reader.rewind()?;
        obj.header = MDBShardFileHeader::deserialize(reader)?;

        // Move cursor to end of shard file minus footer size.
        reader.seek(SeekFrom::End(-MDB_SHARD_FOOTER_SIZE))?;
        obj.metadata = MDBShardFileFooter::deserialize(reader)?;

        Ok(obj)
    }

    pub fn serialize_from<W: Write>(writer: &mut W, mdb: &MDBInMemoryShard, expiry: Option<Duration>) -> Result<Self> {
        let mut shard = MDBShardInfo::default();

        let mut bytes_pos: usize = 0;

        // Write shard header.
        bytes_pos += shard.header.serialize(writer)?;

        // Write file info.
        shard.metadata.file_info_offset = bytes_pos as u64;
        let ((file_lookup_keys, file_lookup_vals), bytes_written) =
            Self::convert_and_save_file_info(writer, &mdb.file_content)?;
        bytes_pos += bytes_written;

        // Write XORB info.
        shard.metadata.xorb_info_offset = bytes_pos as u64;
        let ((xorb_lookup_keys, xorb_lookup_vals), chunk_lookup, bytes_written) =
            Self::convert_and_save_xorb_info(writer, &mdb.xorb_content)?;
        bytes_pos += bytes_written;

        // Write file info lookup table.
        shard.metadata.file_lookup_offset = bytes_pos as u64;
        shard.metadata.file_lookup_num_entry = file_lookup_keys.len() as u64;
        write_u64_u32_lookup(writer, &file_lookup_keys, &file_lookup_vals)?;
        bytes_pos += size_of::<u64>() * file_lookup_keys.len() + size_of::<u32>() * file_lookup_vals.len();

        // Release memory.
        drop(file_lookup_keys);
        drop(file_lookup_vals);

        // Write xorb info lookup table.
        shard.metadata.xorb_lookup_offset = bytes_pos as u64;
        shard.metadata.xorb_lookup_num_entry = xorb_lookup_keys.len() as u64;
        write_u64_u32_lookup(writer, &xorb_lookup_keys, &xorb_lookup_vals)?;
        bytes_pos += size_of::<u64>() * xorb_lookup_keys.len() + size_of::<u32>() * xorb_lookup_vals.len();

        // Write chunk lookup table.
        shard.metadata.chunk_lookup_offset = bytes_pos as u64;
        shard.metadata.chunk_lookup_num_entry = chunk_lookup.len() as u64;
        write_chunk_lookup(writer, &chunk_lookup)?;
        bytes_pos += size_of::<u64>() * chunk_lookup.len() + size_of::<u64>() * chunk_lookup.len();

        // Update repo size information.
        shard.metadata.stored_bytes_on_disk = mdb.stored_bytes_on_disk();
        shard.metadata.materialized_bytes = mdb.materialized_bytes();
        shard.metadata.stored_bytes = mdb.stored_bytes();

        // Update footer offset.
        shard.metadata.footer_offset = bytes_pos as u64;

        if let Some(shard_valid_for) = expiry {
            // Use this to cause things to not be valid after a certain while.
            shard.metadata.shard_key_expiry = shard_expiry_time(shard_valid_for);
        }

        // Write shard footer.
        shard.metadata.serialize(writer)?;

        Ok(shard)
    }

    #[allow(clippy::type_complexity)]
    fn convert_and_save_file_info<W: Write>(
        writer: &mut W,
        file_content: &BTreeMap<MerkleHash, MDBFileInfo>,
    ) -> Result<(
        (Vec<u64>, Vec<u32>), // File Lookup Info
        usize,                // Bytes used for File Content Info
    )> {
        // File info lookup table.
        let mut file_lookup_keys = Vec::<u64>::with_capacity(file_content.len());
        let mut file_lookup_vals = Vec::<u32>::with_capacity(file_content.len());

        let mut index: u32 = 0;
        let mut bytes_written = 0;

        for (file_hash, content) in file_content {
            file_lookup_keys.push(truncate_hash(file_hash));
            file_lookup_vals.push(index);

            let bytes = content.serialize(writer)?;

            bytes_written += bytes;
            debug_assert!(bytes % MDB_FILE_INFO_ENTRY_SIZE == 0);
            index += (bytes / MDB_FILE_INFO_ENTRY_SIZE) as u32;
        }

        // Serialize a single bookend entry as a guard for sequential reading.
        bytes_written += FileDataSequenceHeader::bookend().serialize(writer)?;

        // No need to sort because BTreeMap is ordered and we truncate by the first 8 bytes.
        Ok(((file_lookup_keys, file_lookup_vals), bytes_written))
    }

    #[allow(clippy::type_complexity)]
    fn convert_and_save_xorb_info<W: Write>(
        writer: &mut W,
        xorb_content: &BTreeMap<MerkleHash, Arc<MDBXorbInfo>>,
    ) -> Result<(
        (Vec<u64>, Vec<u32>),   // XORB Lookup Info
        Vec<(u64, (u32, u32))>, // Chunk Lookup Info
        usize,                  // Bytes used for XORB Content Info
    )> {
        // XORB info lookup table.
        let mut xorb_lookup_keys = Vec::<u64>::with_capacity(xorb_content.len());
        let mut xorb_lookup_vals = Vec::<u32>::with_capacity(xorb_content.len());

        // Pre-count chunks so the lookup table is allocated once with no reallocations.
        let total_chunks: usize = xorb_content.values().map(|x| x.chunks.len()).sum();
        let mut chunk_lookup = Vec::<(u64, (u32, u32))>::with_capacity(total_chunks);

        let mut index: u32 = 0;
        let mut bytes_written = 0;

        for (xorb_hash, content) in xorb_content {
            xorb_lookup_keys.push(truncate_hash(xorb_hash));
            xorb_lookup_vals.push(index);

            bytes_written += content.serialize(writer)?;

            for (i, chunk) in content.chunks.iter().enumerate() {
                chunk_lookup.push((truncate_hash(&chunk.chunk_hash), (index, i as u32)));
            }

            index += 1 + content.chunks.len() as u32;
        }

        // Serialize a single bookend entry as a guard for sequential reading.
        bytes_written += XorbChunkSequenceHeader::bookend().serialize(writer)?;

        // No need to sort xorb_lookup_ because BTreeMap is ordered and we truncate by the first 8 bytes.

        // Sort chunk lookup table by key.
        sort_chunk_lookup(&mut chunk_lookup);

        Ok(((xorb_lookup_keys, xorb_lookup_vals), chunk_lookup, bytes_written))
    }

    pub fn chunk_hashes_protected(&self) -> bool {
        self.metadata.chunk_hash_hmac_key != HMACKey::default()
    }

    pub fn chunk_hmac_key(&self) -> Option<HMACKey> {
        if self.metadata.chunk_hash_hmac_key == HMACKey::default() {
            None
        } else {
            Some(self.metadata.chunk_hash_hmac_key)
        }
    }

    pub fn get_file_info_index_by_hash<R: Read + Seek>(
        &self,
        reader: &mut R,
        file_hash: &MerkleHash,
        dest_indices: &mut [u32; 8],
    ) -> Result<usize> {
        let num_indices = search_on_sorted_u64s(
            reader,
            self.metadata.file_lookup_offset,
            self.metadata.file_lookup_num_entry,
            truncate_hash(file_hash),
            read_u32::<R>,
            dest_indices,
        )?;

        // Assume no more than 8 collisions.
        if num_indices < dest_indices.len() {
            Ok(num_indices)
        } else {
            Err(CoreError::TruncatedHashCollision(truncate_hash(file_hash)))
        }
    }

    pub fn get_xorb_info_index_by_hash<R: Read + Seek>(
        &self,
        reader: &mut R,
        xorb_hash: &MerkleHash,
        dest_indices: &mut [u32; 8],
    ) -> Result<usize> {
        let num_indices = search_on_sorted_u64s(
            reader,
            self.metadata.xorb_lookup_offset,
            self.metadata.xorb_lookup_num_entry,
            truncate_hash(xorb_hash),
            read_u32::<R>,
            dest_indices,
        )?;

        // Assume no more than 8 collisions.
        if num_indices < dest_indices.len() {
            Ok(num_indices)
        } else {
            Err(CoreError::TruncatedHashCollision(truncate_hash(xorb_hash)))
        }
    }

    pub fn get_xorb_info_index_by_chunk<R: Read + Seek>(
        &self,
        reader: &mut R,
        unkeyed_chunk_hash: &MerkleHash,
        dest_indices: &mut [(u32, u32); 8],
    ) -> Result<usize> {
        let num_indices = search_on_sorted_u64s(
            reader,
            self.metadata.chunk_lookup_offset,
            self.metadata.chunk_lookup_num_entry,
            truncate_hash(&self.keyed_chunk_hash(unkeyed_chunk_hash)),
            |reader| Ok((read_u32(reader)?, read_u32(reader)?)),
            dest_indices,
        )?;

        // Chunk lookup hashes are Ok to have (many) collisions,
        // we will use a subset of collisions to do dedup.
        if num_indices == dest_indices.len() {
            debug!(
                "Found {:?} or more collisions when searching for truncated hash {:?}",
                dest_indices.len(),
                truncate_hash(unkeyed_chunk_hash)
            );
        }

        Ok(num_indices)
    }

    /// Reads the file info from a specific index.  Note that this is the position
    pub fn read_file_info<R: Read + Seek>(&self, reader: &mut R, file_entry_index: u32) -> Result<MDBFileInfo> {
        reader.seek(SeekFrom::Start(
            self.metadata.file_info_offset + (MDB_FILE_INFO_ENTRY_SIZE as u64) * (file_entry_index as u64),
        ))?;

        let Some(mdb_file) = MDBFileInfo::deserialize(reader)? else {
            return Err(CoreError::InternalError("invalid file entry index".to_string()));
        };

        Ok(mdb_file)
    }

    pub fn read_all_file_info_sections<R: Read + Seek>(&self, reader: &mut R) -> Result<Vec<MDBFileInfo>> {
        let mut ret = Vec::<MDBFileInfo>::with_capacity(self.num_file_entries());

        reader.seek(SeekFrom::Start(self.metadata.file_info_offset))?;

        while let Some(mdb_file) = MDBFileInfo::deserialize(reader)? {
            ret.push(mdb_file);
        }

        Ok(ret)
    }

    pub fn read_all_xorb_blocks<R: Read + Seek>(&self, reader: &mut R) -> Result<Vec<(XorbChunkSequenceHeader, u64)>> {
        // Reads all the xorb blocks, returning a list of the xorb info and the
        // starting position of that xorb block.

        let mut xorb_blocks =
            Vec::<(XorbChunkSequenceHeader, u64)>::with_capacity(self.metadata.xorb_lookup_num_entry as usize);

        let mut pos = self.metadata.xorb_info_offset;
        reader.seek(SeekFrom::Start(pos))?;

        loop {
            let xorb_block = XorbChunkSequenceHeader::deserialize(reader)?;
            if xorb_block.is_bookend() {
                break;
            }
            let n = xorb_block.num_entries;
            xorb_blocks.push((xorb_block, pos));

            pos += (size_of::<XorbChunkSequenceHeader>() + (n as usize) * size_of::<XorbChunkSequenceEntry>()) as u64;
            reader.seek(SeekFrom::Start(pos))?;
        }
        Ok(xorb_blocks)
    }

    /// Returns the keyed chunk hash for the shard.
    #[inline]
    pub fn keyed_chunk_hash(&self, chunk_hash: impl AsRef<MerkleHash>) -> MerkleHash {
        let chunk_hash = *chunk_hash.as_ref();
        if self.metadata.chunk_hash_hmac_key != HMACKey::default() {
            chunk_hash.hmac(self.metadata.chunk_hash_hmac_key)
        } else {
            chunk_hash
        }
    }

    /// Returns a vector holding all the chunk hashes along with their (xorb idx, entry idx) locations
    pub fn read_all_xorb_blocks_full<R: Read + Seek>(&self, reader: &mut R) -> Result<Vec<MDBXorbInfo>> {
        let mut ret = Vec::with_capacity(self.num_xorb_entries());

        let (xorb_info_start, xorb_info_end) = self.xorb_info_byte_range();
        let mut pos = xorb_info_start;

        reader.seek(SeekFrom::Start(xorb_info_start))?;

        while let Some(xorb_info) = MDBXorbInfo::deserialize(reader)? {
            pos += xorb_info.num_bytes();
            debug_assert!(pos < xorb_info_end);
            ret.push(xorb_info);
        }
        pos += size_of::<XorbChunkSequenceHeader>() as u64;
        debug_assert_eq!(pos, xorb_info_end);

        Ok(ret)
    }

    pub fn read_full_xorb_lookup<R: Read + Seek>(&self, reader: &mut R) -> Result<Vec<(u64, u32)>> {
        reader.seek(SeekFrom::Start(self.metadata.xorb_lookup_offset))?;
        read_u64_u32_lookup(reader, self.metadata.xorb_lookup_num_entry as usize)
    }

    // Given a file pointer, returns the information needed to reconstruct the file.
    // The information is stored in the destination vector dest_results.  The function
    // returns true if the file hash was found, and false otherwise.
    pub fn get_file_reconstruction_info<R: Read + Seek>(
        &self,
        reader: &mut R,
        file_hash: &MerkleHash,
    ) -> Result<Option<MDBFileInfo>> {
        // Search in file info lookup table.
        let mut dest_indices = [0u32; 8];
        let num_indices = self.get_file_info_index_by_hash(reader, file_hash, &mut dest_indices)?;

        // Check each file info if the file hash matches.
        for &file_entry_index in dest_indices.iter().take(num_indices) {
            let mdb_file_info = self.read_file_info(reader, file_entry_index)?;
            if mdb_file_info.metadata.file_hash == *file_hash {
                return Ok(Some(mdb_file_info));
            }
        }

        Ok(None)
    }

    // Performs a query of block hashes against a known block hash, matching
    // as many of the values in query_hashes as possible.  It returns the number
    // of entries matched from the input hashes, the XORB block hash of the match,
    // and the range matched from that block.
    // In this case, a location hint is given to the function.  It will only return a
    // match from that point
    pub fn chunk_hash_dedup_query_direct<R: Read + Seek>(
        &self,
        reader: &mut R,
        unkeyed_query_hashes: &[MerkleHash],
        xorb_entry_index: u32,
        xorb_chunk_offset: u32,
    ) -> Result<Option<(usize, FileDataSequenceEntry)>> {
        if unkeyed_query_hashes.is_empty() {
            return Ok(None);
        }

        reader.seek(SeekFrom::Start(
            self.metadata.xorb_info_offset + (MDB_XORB_INFO_ENTRY_SIZE as u64) * (xorb_entry_index as u64),
        ))?;

        let xorb_header = XorbChunkSequenceHeader::deserialize(reader)?;

        if xorb_chunk_offset != 0 {
            // Jump forward to the chunk at chunk_offset.
            reader.seek(SeekFrom::Current(MDB_XORB_INFO_ENTRY_SIZE as i64 * xorb_chunk_offset as i64))?;
        }

        // Now, read in data while the query hashes match.
        let has_hmac = self.metadata.chunk_hash_hmac_key != HMACKey::default();
        let max_possible = (xorb_header.num_entries - xorb_chunk_offset) as usize;
        let limit = max_possible.min(unkeyed_query_hashes.len());
        if limit == 0 {
            return Ok(None);
        }

        let first_batch = limit.min(DEDUP_SCAN_BATCH);
        let mut buf = [0u8; (DEDUP_SCAN_BATCH + 1) * MDB_XORB_INFO_ENTRY_SIZE];
        reader.read_exact(&mut buf[..first_batch * MDB_XORB_INFO_ENTRY_SIZE])?;

        let first_chunk = XorbChunkSequenceEntry::from_bytes(&buf[0..MDB_XORB_INFO_ENTRY_SIZE]);
        if first_chunk.chunk_hash != self.keyed_chunk_hash(unkeyed_query_hashes[0]) {
            return Ok(None);
        }

        let mut n_bytes = first_chunk.unpacked_segment_bytes;
        let mut end_idx = 1usize;

        if limit > 1 {
            let mut scan_idx = 1usize;
            'outer: while scan_idx < limit {
                let wanted = (limit - scan_idx).min(DEDUP_SCAN_BATCH);
                let slice_start = if scan_idx == 1 {
                    if wanted > first_batch - 1 {
                        let extra = wanted - (first_batch - 1);
                        let start_byte = first_batch * MDB_XORB_INFO_ENTRY_SIZE;
                        let end_byte = (first_batch + extra) * MDB_XORB_INFO_ENTRY_SIZE;
                        reader.read_exact(&mut buf[start_byte..end_byte])?;
                    }
                    1
                } else {
                    reader.read_exact(&mut buf[..wanted * MDB_XORB_INFO_ENTRY_SIZE])?;
                    0
                };

                for j in 0..wanted {
                    let off = (slice_start + j) * MDB_XORB_INFO_ENTRY_SIZE;
                    let entry = XorbChunkSequenceEntry::from_bytes(&buf[off..off + MDB_XORB_INFO_ENTRY_SIZE]);
                    let expected = if has_hmac {
                        unkeyed_query_hashes[scan_idx + j].hmac(self.metadata.chunk_hash_hmac_key)
                    } else {
                        unkeyed_query_hashes[scan_idx + j]
                    };
                    if entry.chunk_hash != expected {
                        break 'outer;
                    }
                    n_bytes += entry.unpacked_segment_bytes;
                    end_idx += 1;
                }
                scan_idx += wanted;
            }
        }

        Ok(Some((
            end_idx,
            FileDataSequenceEntry {
                xorb_hash: xorb_header.xorb_hash,
                xorb_flags: xorb_header.xorb_flags,
                unpacked_segment_bytes: n_bytes,
                chunk_index_start: xorb_chunk_offset,
                chunk_index_end: xorb_chunk_offset + end_idx as u32,
            },
        )))
    }

    // Performs a query of block hashes against a known block hash, matching
    // as many of the values in query_hashes as possible.  It returns the number
    // of entries matched from the input hashes, the XORB block hash of the match,
    // and the range matched from that block.
    pub fn chunk_hash_dedup_query<R: Read + Seek>(
        &self,
        reader: &mut R,
        query_hashes: &[MerkleHash],
    ) -> Result<Option<(usize, FileDataSequenceEntry)>> {
        if query_hashes.is_empty() || self.metadata.chunk_lookup_num_entry == 0 {
            return Ok(None);
        }

        // Lookup XORB block from chunk lookup.
        let mut dest_indices = [(0u32, 0u32); 8];
        let num_indices = self.get_xorb_info_index_by_chunk(reader, &query_hashes[0], &mut dest_indices)?;

        // Sequentially match chunks in that block.
        for &(xorb_index, chunk_offset) in dest_indices.iter().take(num_indices) {
            if let Some(xorb) = self.chunk_hash_dedup_query_direct(reader, query_hashes, xorb_index, chunk_offset)? {
                return Ok(Some(xorb));
            }
        }
        Ok(None)
    }

    pub fn read_all_truncated_hashes<R: Read + Seek>(&self, reader: &mut R) -> Result<Vec<(u64, (u32, u32))>> {
        if self.metadata.chunk_lookup_num_entry != 0 {
            reader.seek(SeekFrom::Start(self.metadata.chunk_lookup_offset))?;
            read_chunk_lookup(reader, self.metadata.chunk_lookup_num_entry as usize)
        } else {
            let (xorb_info_start, xorb_info_end) = self.xorb_info_byte_range();

            // We don't have the lookup table, so estimate from xorb info byte range.
            let n_elements_cap = (xorb_info_end - xorb_info_start) as usize / size_of::<XorbChunkSequenceEntry>();

            let mut ret = Vec::with_capacity(n_elements_cap);
            let mut buf = [0u8; 341 * MDB_XORB_INFO_ENTRY_SIZE];
            let mut pos = xorb_info_start;
            let mut xorb_index = 0u32;

            reader.seek(SeekFrom::Start(xorb_info_start))?;
            while pos < xorb_info_end {
                let xorb_header = XorbChunkSequenceHeader::deserialize(reader)?;
                pos += size_of::<XorbChunkSequenceHeader>() as u64;

                let num_entries = xorb_header.num_entries as usize;
                let mut remaining = num_entries;
                let mut chunk_index = 0u32;
                while remaining > 0 {
                    let batch = remaining.min(341);
                    let batch_bytes = batch * MDB_XORB_INFO_ENTRY_SIZE;
                    reader.read_exact(&mut buf[..batch_bytes])?;
                    for raw in buf[..batch_bytes].as_chunks::<MDB_XORB_INFO_ENTRY_SIZE>().0 {
                        let trunc = u64::from_le_bytes(raw[0..8].try_into().unwrap());
                        ret.push((trunc, (xorb_index, chunk_index)));
                        chunk_index += 1;
                    }
                    remaining -= batch;
                }
                pos += (num_entries * MDB_XORB_INFO_ENTRY_SIZE) as u64;
                xorb_index += 1 + xorb_header.num_entries;
            }

            Ok(ret)
        }
    }

    pub fn num_xorb_entries(&self) -> usize {
        self.metadata.xorb_lookup_num_entry as usize
    }

    pub fn num_file_entries(&self) -> usize {
        self.metadata.file_lookup_num_entry as usize
    }

    pub fn total_num_chunks(&self) -> usize {
        self.metadata.chunk_lookup_num_entry as usize
    }

    pub fn file_info_byte_range(&self) -> (u64, u64) {
        (self.metadata.file_info_offset, self.metadata.xorb_info_offset)
    }

    pub fn xorb_info_byte_range(&self) -> (u64, u64) {
        (self.metadata.xorb_info_offset, self.metadata.file_lookup_offset)
    }

    pub fn file_lookup_byte_range(&self) -> (u64, u64) {
        (self.metadata.file_lookup_offset, self.metadata.xorb_lookup_offset)
    }

    pub fn xorb_lookup_byte_range(&self) -> (u64, u64) {
        (self.metadata.xorb_lookup_offset, self.metadata.chunk_lookup_offset)
    }

    pub fn chuck_lookup_byte_range(&self) -> (u64, u64) {
        (self.metadata.chunk_lookup_offset, self.metadata.footer_offset)
    }

    /// Returns the number of bytes in the shard
    pub fn num_bytes(&self) -> u64 {
        self.metadata.footer_offset + size_of::<MDBShardFileFooter>() as u64
    }

    pub fn stored_bytes_on_disk(&self) -> u64 {
        self.metadata.stored_bytes_on_disk
    }

    pub fn materialized_bytes(&self) -> u64 {
        self.metadata.materialized_bytes
    }

    pub fn stored_bytes(&self) -> u64 {
        self.metadata.stored_bytes
    }

    /// returns the number of bytes that is fixed and not part of any content; i.e. would be part of an empty shard.
    pub fn non_content_byte_size() -> u64 {
        (size_of::<MDBShardFileFooter>() + size_of::<MDBShardFileHeader>()) as u64 // Header and footer
            + size_of::<FileDataSequenceHeader>() as u64 // Guard block for scanning.
            + size_of::<XorbChunkSequenceHeader>() as u64 // Guard block for scanning.
    }

    pub fn print_report(&self) {
        // File info bytes.
        let (file_info_start, file_info_end) = self.file_info_byte_range();
        eprintln!("Byte size of file info: {}, ({file_info_start} - {file_info_end})", file_info_end - file_info_start);

        // XORB info bytes.
        let (xorb_info_start, xorb_info_end) = self.xorb_info_byte_range();
        eprintln!("Byte size of xorb info: {}, ({xorb_info_start} - {xorb_info_end})", xorb_info_end - xorb_info_start);

        // File lookup bytes.
        let (file_lookup_start, file_lookup_end) = self.file_lookup_byte_range();
        eprintln!(
            "Byte size of file lookup: {}, ({file_lookup_start} - {file_lookup_end})",
            file_lookup_end - file_lookup_start
        );

        // XORB lookup bytes.
        let (xorb_lookup_start, xorb_lookup_end) = self.xorb_lookup_byte_range();
        eprintln!(
            "Byte size of xorb lookup: {}, ({xorb_lookup_start} - {xorb_lookup_end})",
            xorb_lookup_end - xorb_lookup_start
        );

        // Chunk lookup bytes.
        let (chunk_lookup_start, chunk_lookup_end) = self.chuck_lookup_byte_range();
        eprintln!(
            "Byte size of chunk lookup: {}, ({chunk_lookup_start} - {chunk_lookup_end})",
            chunk_lookup_end - chunk_lookup_start
        );
    }

    /// Read all file info from shard and return a collection of
    /// (file_hash, (byte_start, byte_end) for file_data_sequence_entry,
    /// Option<(byte_start, byte_end)> for file_verification_entry,
    /// and an Option<MerkleHash> for the SHA if it is present.
    #[allow(clippy::type_complexity)]
    pub fn read_file_info_ranges<R: Read + Seek>(
        reader: &mut R,
    ) -> Result<Vec<(MerkleHash, (u64, u64), Option<(u64, u64)>, Option<MerkleHash>)>> {
        let mut ret = Vec::new();

        let _shard_header = MDBShardFileHeader::deserialize(reader)?;
        let mut pos = size_of::<MDBShardFileHeader>() as u64;

        loop {
            let header = FileDataSequenceHeader::deserialize(reader)?;
            pos += size_of::<FileDataSequenceHeader>() as u64;

            if header.is_bookend() {
                break;
            }

            let byte_start = pos;
            let seq_bytes = (header.num_entries as u64) * (size_of::<FileDataSequenceEntry>() as u64);
            reader.seek(SeekFrom::Current(seq_bytes as i64))?;
            pos += seq_bytes;
            let byte_end = pos;

            let data_sequence_entry_byte_range = (byte_start, byte_end);

            let verification_entry_byte_range = if header.contains_verification() {
                let v_start = byte_end;
                let verif_bytes = (header.num_entries as u64) * (size_of::<FileVerificationEntry>() as u64);
                reader.seek(SeekFrom::Current(verif_bytes as i64))?;
                pos += verif_bytes;
                let v_end = pos;

                Some((v_start, v_end))
            } else {
                None
            };

            let sha256 = if header.contains_metadata_ext() {
                let metadata_ext = FileMetadataExt::deserialize(reader)?;
                pos += size_of::<FileMetadataExt>() as u64;
                Some(metadata_ext.sha256)
            } else {
                None
            };

            ret.push((header.file_hash, data_sequence_entry_byte_range, verification_entry_byte_range, sha256));
        }

        Ok(ret)
    }

    /// Returns a list of chunk hashes for the global dedup service.
    /// The chunk hashes are either multiple of 'hash_filter_modulues',
    /// or the hash of the first chunk of a file present in the shard.
    pub fn filter_cas_chunks_for_global_dedup<R: Read + Seek>(reader: &mut R) -> Result<Vec<MerkleHash>> {
        let shard = MDBMinimalShard::from_reader(reader, true, true)?;

        Ok(shard.global_dedup_eligible_chunks())
    }

    /// Export the current shard as an hmac keyed shard, returning the number of bytes written
    #[allow(clippy::too_many_arguments)]
    pub fn export_as_keyed_shard<R: Read + Seek, W: Write>(
        &self,
        reader: &mut R,
        writer: &mut W,
        hmac_key: HMACKey,
        key_valid_for: Duration,
        include_file_info: bool,
        include_xorb_lookup_table: bool,
        include_chunk_lookup_table: bool,
    ) -> Result<usize> {
        Self::export_as_keyed_shard_impl(
            reader,
            writer,
            hmac_key,
            key_valid_for,
            include_file_info,
            include_xorb_lookup_table,
            include_chunk_lookup_table,
            Some(self),
        )
    }

    /// Export the current shard as an hmac keyed shard,
    #[allow(clippy::too_many_arguments)]
    pub fn export_as_keyed_shard_streaming<R: Read + Seek, W: Write>(
        reader: &mut R,
        writer: &mut W,
        hmac_key: HMACKey,
        key_valid_for: Duration,
        include_file_info: bool,
        include_xorb_lookup_table: bool,
        include_chunk_lookup_table: bool,
    ) -> Result<usize> {
        Self::export_as_keyed_shard_impl(
            reader,
            writer,
            hmac_key,
            key_valid_for,
            include_file_info,
            include_xorb_lookup_table,
            include_chunk_lookup_table,
            None,
        )
    }
    /// Internal implementation of exporting the current shard as an hmac keyed shard,
    #[allow(clippy::too_many_arguments)]
    fn export_as_keyed_shard_impl<R: Read + Seek, W: Write>(
        reader: &mut R,
        writer: &mut W,
        hmac_key: HMACKey,
        key_valid_for: Duration,
        include_file_info: bool,
        include_xorb_lookup_table: bool,
        include_chunk_lookup_table: bool,
        // Pass this in when we have it so we can use debug asserts for verification checking in tests.
        self_verification: Option<&Self>,
    ) -> Result<usize> {
        // The footer at the end that will hold each of these sections.
        let mut out_footer = MDBShardFileFooter::default();

        // Read in the header, verifying all the information.
        let in_header = MDBShardFileHeader::deserialize(reader)?;

        // Dump out the header.
        let mut byte_pos = 0;
        byte_pos += in_header.serialize(writer)?;

        // Read in all the file information.
        out_footer.file_info_offset = byte_pos as u64;

        // Possibly save the lookup info here.
        let mut file_lookup = if include_file_info {
            Vec::with_capacity(self_verification.map_or(0, |s| s.metadata.file_lookup_num_entry.min(1 << 24) as usize))
        } else {
            Vec::new()
        };

        // Index of entry for lookup table
        let mut index: u32 = 0;

        // materialized bytes for later storage
        let mut materialized_bytes = 0;

        // Shared 16 KiB L1-resident staging buffer for bulk I/O across file & xorb sections.
        let mut io_buf = [0u8; 341 * MDB_XORB_INFO_ENTRY_SIZE];

        if !include_file_info && let Some(self_) = self_verification {
            // Terminate the file-info section with a bookend even when omitting file entries
            // so sequential file-section readers stop cleanly before the XORB section.
            byte_pos += FileDataSequenceHeader::bookend().serialize(writer)?;
            reader.seek(SeekFrom::Start(self_.metadata.xorb_info_offset))?;
        } else {
            loop {
                let file_metadata = FileDataSequenceHeader::deserialize(reader)?;

                if file_metadata.is_bookend() {
                    // Serialize the bookend struct and move on.
                    byte_pos += file_metadata.serialize(writer)?;
                    break;
                }

                let num_entries = file_metadata.num_entries as usize;
                let seq_bytes = num_entries * size_of::<FileDataSequenceEntry>();

                let mut n_extended_bytes = 0;

                if file_metadata.contains_verification() {
                    n_extended_bytes += num_entries * size_of::<FileVerificationEntry>();
                }

                if file_metadata.contains_metadata_ext() {
                    n_extended_bytes += size_of::<FileMetadataExt>();
                }

                if include_file_info {
                    byte_pos += file_metadata.serialize(writer)?;

                    // Stream raw FileDataSequenceEntry bytes while summing unpacked_segment_bytes (offset 36..40).
                    let mut remaining = num_entries;
                    while remaining > 0 {
                        let batch = remaining.min(341);
                        let batch_bytes = batch * size_of::<FileDataSequenceEntry>();
                        reader.read_exact(&mut io_buf[..batch_bytes])?;
                        for raw in io_buf[..batch_bytes].as_chunks::<{ size_of::<FileDataSequenceEntry>() }>().0 {
                            materialized_bytes += u32::from_le_bytes(raw[36..40].try_into().unwrap()) as u64;
                        }
                        writer.write_all(&io_buf[..batch_bytes])?;
                        remaining -= batch;
                    }
                    byte_pos += seq_bytes;

                    // Copy any verification / metadata_ext bytes verbatim using the same staging buffer.
                    let mut ext_remaining = n_extended_bytes;
                    while ext_remaining > 0 {
                        let chunk = ext_remaining.min(io_buf.len());
                        reader.read_exact(&mut io_buf[..chunk])?;
                        writer.write_all(&io_buf[..chunk])?;
                        ext_remaining -= chunk;
                    }
                    byte_pos += n_extended_bytes;

                    // Put in the lookup information
                    file_lookup.push((truncate_hash(&file_metadata.file_hash), index));
                    index += (1 + num_entries + n_extended_bytes / MDB_FILE_INFO_ENTRY_SIZE) as u32;
                } else {
                    // Skip sequence entries and extended metadata directly without allocating or reading.
                    let skip_bytes = (seq_bytes + n_extended_bytes) as i64;
                    reader.seek(SeekFrom::Current(skip_bytes))?;
                }
            }
        }

        if let Some(self_) = self_verification {
            debug_assert_eq!(reader.stream_position()?, self_.metadata.xorb_info_offset);
        }

        let mut xorb_lookup = if include_xorb_lookup_table {
            Vec::with_capacity(self_verification.map_or(0, |s| s.metadata.xorb_lookup_num_entry.min(1 << 24) as usize))
        } else {
            Vec::new()
        };
        let mut chunk_lookup = if include_chunk_lookup_table {
            Vec::with_capacity(self_verification.map_or(0, |s| s.metadata.chunk_lookup_num_entry.min(1 << 24) as usize))
        } else {
            Vec::new()
        };

        // Now deal with all the xorb information
        out_footer.xorb_info_offset = byte_pos as u64;

        let mut xorb_index = 0;
        let mut stored_bytes_on_disk = 0;
        let mut stored_bytes = 0;
        let has_hmac = hmac_key != HMACKey::default();

        loop {
            let xorb_metadata = XorbChunkSequenceHeader::deserialize(reader)?;

            // All metadata gets serialized.
            byte_pos += xorb_metadata.serialize(writer)?;

            if xorb_metadata.is_bookend() {
                break;
            }

            if include_xorb_lookup_table {
                xorb_lookup.push((truncate_hash(&xorb_metadata.xorb_hash), xorb_index));
            }

            let mut remaining = xorb_metadata.num_entries as usize;
            let mut base_chunk_index = 0u32;
            while remaining > 0 {
                let batch = remaining.min(341);
                let batch_bytes = batch * MDB_XORB_INFO_ENTRY_SIZE;
                reader.read_exact(&mut io_buf[..batch_bytes])?;

                for (j, raw) in io_buf[..batch_bytes]
                    .as_chunks_mut::<MDB_XORB_INFO_ENTRY_SIZE>()
                    .0
                    .iter_mut()
                    .enumerate()
                {
                    let mut hash = read_hash_from_bytes(&raw[0..32]);
                    if has_hmac {
                        hash = hash.hmac(hmac_key);
                        write_hash_to_bytes(&mut raw[0..32], &hash);
                    }
                    if include_chunk_lookup_table {
                        chunk_lookup.push((truncate_hash(&hash), (xorb_index, base_chunk_index + j as u32)));
                    }
                }

                writer.write_all(&io_buf[..batch_bytes])?;
                remaining -= batch;
                base_chunk_index += batch as u32;
            }
            byte_pos += (xorb_metadata.num_entries as usize) * MDB_XORB_INFO_ENTRY_SIZE;

            xorb_index += 1 + xorb_metadata.num_entries;
            stored_bytes_on_disk += xorb_metadata.num_bytes_on_disk as u64;
            stored_bytes += xorb_metadata.num_bytes_in_xorb as u64;
        }

        if let Some(self_) = self_verification {
            debug_assert_eq!(reader.stream_position()?, self_.metadata.file_lookup_offset);
        }

        // Copy over all the file lookup information if that's appropriate.
        out_footer.file_lookup_offset = byte_pos as u64;

        if include_file_info {
            if let Some(self_) = self_verification {
                debug_assert_eq!(file_lookup.len(), self_.metadata.file_lookup_num_entry as usize);
            }

            write_u64_u32_pairs(writer, &file_lookup)?;
            byte_pos += file_lookup.len() * (size_of::<u64>() + size_of::<u32>());

            out_footer.file_lookup_num_entry = file_lookup.len() as u64;
        } else {
            out_footer.file_lookup_num_entry = 0;
        }

        // XORB lookup section.
        out_footer.xorb_lookup_offset = byte_pos as u64;

        if include_xorb_lookup_table {
            if let Some(self_) = self_verification {
                debug_assert_eq!(xorb_lookup.len(), self_.metadata.xorb_lookup_num_entry as usize);
            }

            write_u64_u32_pairs(writer, &xorb_lookup)?;
            byte_pos += xorb_lookup.len() * (size_of::<u64>() + size_of::<u32>());

            out_footer.xorb_lookup_num_entry = xorb_lookup.len() as u64;
        } else {
            out_footer.xorb_lookup_num_entry = 0;
        }

        out_footer.chunk_lookup_offset = byte_pos as u64;

        // Chunk lookup section.
        if include_chunk_lookup_table {
            // This one is different now that it's hmac keyed, so we need to rebuild it.
            sort_chunk_lookup(&mut chunk_lookup);
            write_chunk_lookup(writer, &chunk_lookup)?;

            byte_pos += chunk_lookup.len() * (size_of::<u64>() + 2 * size_of::<u32>());

            out_footer.chunk_lookup_num_entry = chunk_lookup.len() as u64;
        } else {
            out_footer.chunk_lookup_num_entry = 0;
        }

        out_footer.chunk_hash_hmac_key = hmac_key;

        // Add in the timestamps.
        let creation_time = std::time::SystemTime::now();

        out_footer.shard_creation_timestamp = creation_time.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();

        out_footer.shard_key_expiry = creation_time
            .add(key_valid_for)
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        // Copy over the stored information elsewhere
        out_footer.materialized_bytes = materialized_bytes;
        out_footer.stored_bytes_on_disk = stored_bytes_on_disk;
        out_footer.stored_bytes = stored_bytes;

        // And we're done here!
        out_footer.footer_offset = byte_pos as u64;

        // Write out the footer at the end.
        byte_pos += out_footer.serialize(writer)?;

        // Return the number of bytes written.
        Ok(byte_pos)
    }
}

pub mod test_routines {
    use std::cmp::min;
    use std::io::{Cursor, Read, Seek};
    use std::mem::size_of;

    use rand::rngs::{SmallRng, StdRng};
    use rand::{RngExt, SeedableRng};

    use super::super::file_structs::{FileDataSequenceEntry, FileDataSequenceHeader, FileMetadataExt, MDBFileInfo};
    use super::super::shard_format::MDBShardInfo;
    use super::super::shard_in_memory::MDBInMemoryShard;
    use super::super::streaming_shard::MDBMinimalShard;
    use super::super::xorb_structs::{MDBXorbInfo, XorbChunkSequenceEntry, XorbChunkSequenceHeader};
    use super::FileVerificationEntry;
    use crate::error::Result;
    use crate::merklehash::MerkleHash;

    pub fn simple_hash(n: u64) -> MerkleHash {
        MerkleHash::from([n, 1, 0, 0])
    }
    pub fn rng_hash(seed: u64) -> MerkleHash {
        let mut rng = SmallRng::seed_from_u64(seed);
        MerkleHash::from([rng.random(), rng.random(), rng.random(), rng.random()])
    }

    pub fn convert_to_file(shard: &MDBInMemoryShard) -> Result<Vec<u8>> {
        let mut buffer = Vec::<u8>::new();

        MDBShardInfo::serialize_from(&mut buffer, shard, None)?;

        Ok(buffer)
    }

    #[allow(clippy::type_complexity)]
    pub fn gen_specific_shard(
        xorb_nodes: &[(u64, &[(u64, u32)])],
        file_nodes: &[(u64, &[(u64, (u32, u32))])],
        verifications: Option<&[&[u64]]>,
        metadata_exts: Option<&[u64]>,
    ) -> Result<MDBInMemoryShard> {
        let mut shard = MDBInMemoryShard::default();

        for (hash, chunks) in xorb_nodes {
            let mut xorb_block = Vec::<_>::new();
            let mut pos = 0u32;

            for (h, s) in chunks.iter() {
                xorb_block.push(XorbChunkSequenceEntry::new(simple_hash(*h), pos, *s));
                pos += s
            }

            shard.add_xorb_block(MDBXorbInfo {
                metadata: XorbChunkSequenceHeader::new(simple_hash(*hash), chunks.len(), pos),
                chunks: xorb_block,
            })?;
        }

        if let Some(exts) = metadata_exts {
            assert_eq!(file_nodes.len(), exts.len());
        }

        if let Some(verification) = verifications {
            assert_eq!(file_nodes.len(), verification.len());

            for (i, ((file_hash, segments), verification)) in file_nodes.iter().zip(verification.iter()).enumerate() {
                assert_eq!(segments.len(), verification.len());

                let file_contents: Vec<_> = segments
                    .iter()
                    .map(|(h, (lb, ub))| FileDataSequenceEntry::new(simple_hash(*h), *ub - *lb, *lb, *ub))
                    .collect();

                let verification = verification
                    .iter()
                    .map(|v: &u64| FileVerificationEntry::new(simple_hash(*v)))
                    .collect();

                let metadata_ext = metadata_exts.map(|exts| FileMetadataExt::new(simple_hash(exts[i])));

                shard.add_file_reconstruction_info(MDBFileInfo {
                    metadata: FileDataSequenceHeader::new(
                        simple_hash(*file_hash),
                        segments.len(),
                        true,
                        metadata_ext.is_some(),
                    ),
                    segments: file_contents,
                    verification,
                    metadata_ext,
                })?;
            }
        } else {
            for (i, (file_hash, segments)) in file_nodes.iter().enumerate() {
                let file_contents: Vec<_> = segments
                    .iter()
                    .map(|(h, (lb, ub))| FileDataSequenceEntry::new(simple_hash(*h), *ub - *lb, *lb, *ub))
                    .collect();

                let metadata_ext = metadata_exts.map(|exts| FileMetadataExt::new(simple_hash(exts[i])));

                shard.add_file_reconstruction_info(MDBFileInfo {
                    metadata: FileDataSequenceHeader::new(
                        simple_hash(*file_hash),
                        segments.len(),
                        false,
                        metadata_ext.is_some(),
                    ),
                    segments: file_contents,
                    verification: vec![],
                    metadata_ext,
                })?;
            }
        }

        Ok(shard)
    }

    pub fn gen_random_shard(
        seed: u64,
        xorb_block_sizes: &[usize],
        file_chunk_range_sizes: &[usize],
        contains_verification: bool,
        contains_metadata_ext: bool,
    ) -> Result<MDBInMemoryShard> {
        gen_random_shard_impl(
            seed,
            xorb_block_sizes,
            file_chunk_range_sizes,
            contains_verification,
            contains_metadata_ext,
            false,
        )
    }

    pub fn gen_random_shard_with_xorb_references(
        seed: u64,
        xorb_block_sizes: &[usize],
        file_chunk_range_sizes: &[usize],
        contains_verification: bool,
        contains_metadata_ext: bool,
    ) -> Result<MDBInMemoryShard> {
        gen_random_shard_impl(
            seed,
            xorb_block_sizes,
            file_chunk_range_sizes,
            contains_verification,
            contains_metadata_ext,
            true,
        )
    }

    pub fn gen_random_shard_impl(
        seed: u64,
        xorb_block_sizes: &[usize],
        file_chunk_range_sizes: &[usize],
        contains_verification: bool,
        contains_metadata_ext: bool,
        files_cross_reference_xorb: bool,
    ) -> Result<MDBInMemoryShard> {
        // generate the xorb content stuff.
        let mut shard = MDBInMemoryShard::default();
        let mut rng = StdRng::seed_from_u64(seed);

        let mut xorb_nodes = Vec::new();

        for xorb_block_size in xorb_block_sizes {
            let mut xorb_block = Vec::<_>::new();
            let mut pos = 0u32;

            for _ in 0..*xorb_block_size {
                xorb_block.push(XorbChunkSequenceEntry::new(
                    rng_hash(rng.random()),
                    rng.random_range(10000..20000),
                    pos,
                ));
                pos += rng.random_range(10000..20000);
            }

            let xorb_block = MDBXorbInfo {
                metadata: XorbChunkSequenceHeader::new(rng_hash(rng.random()), *xorb_block_size, pos),
                chunks: xorb_block,
            };

            if files_cross_reference_xorb {
                xorb_nodes.push(xorb_block.clone());
            }

            shard.add_xorb_block(xorb_block)?;
        }

        for file_block_size in file_chunk_range_sizes {
            let file_info = if files_cross_reference_xorb {
                gen_random_file_info_with_xorb_references(
                    &mut rng,
                    &xorb_nodes,
                    file_block_size,
                    contains_verification,
                    contains_metadata_ext,
                )
            } else {
                gen_random_file_info(&mut rng, file_block_size, contains_verification, contains_metadata_ext)
            };

            shard.add_file_reconstruction_info(file_info)?;
        }

        Ok(shard)
    }

    pub fn gen_random_file_info(
        rng: &mut StdRng,
        file_block_size: &usize,
        contains_verification: bool,
        contains_metadata_ext: bool,
    ) -> MDBFileInfo {
        let file_hash = rng_hash(rng.random());

        let file_contents: Vec<_> = (0..*file_block_size)
            .map(|_| {
                let lb = rng.random_range(0..10000);
                let ub = lb + rng.random_range(0..10000);
                FileDataSequenceEntry::new(rng_hash(rng.random()), ub - lb, lb, ub)
            })
            .collect();

        let verification = if contains_verification {
            file_contents
                .iter()
                .map(|_| FileVerificationEntry::new(rng_hash(rng.random())))
                .collect()
        } else {
            vec![]
        };

        let metadata_ext = contains_metadata_ext.then(|| rng_hash(rng.random())).map(FileMetadataExt::new);

        MDBFileInfo {
            metadata: FileDataSequenceHeader::new(
                file_hash,
                *file_block_size,
                contains_verification,
                metadata_ext.is_some(),
            ),
            segments: file_contents,
            verification,
            metadata_ext,
        }
    }

    pub fn gen_random_file_info_with_xorb_references(
        rng: &mut StdRng,
        xorb_nodes: &[MDBXorbInfo],
        file_block_size: &usize,
        contains_verification: bool,
        contains_metadata_ext: bool,
    ) -> MDBFileInfo {
        let file_hash = rng_hash(rng.random()); // Not verified at the moment.

        let file_contents: Vec<_> = (0..*file_block_size)
            .map(|_| {
                let xorb_idx = rng.random_range(0..xorb_nodes.len());
                let xorb_block = &xorb_nodes[xorb_idx];
                let start_idx = rng.random_range(0..xorb_block.chunks.len());
                let end_idx = rng.random_range((start_idx + 1)..=xorb_nodes[xorb_idx].chunks.len());

                FileDataSequenceEntry::new(
                    xorb_block.metadata.xorb_hash,
                    xorb_block.chunks[start_idx..end_idx]
                        .iter()
                        .map(|c| c.unpacked_segment_bytes)
                        .sum(),
                    start_idx as u32,
                    end_idx as u32,
                )
            })
            .collect();

        let verification = if contains_verification {
            file_contents
                .iter()
                .map(|_| FileVerificationEntry::new(rng_hash(rng.random())))
                .collect()
        } else {
            vec![]
        };

        let metadata_ext = contains_metadata_ext.then(|| rng_hash(rng.random())).map(FileMetadataExt::new);

        MDBFileInfo {
            metadata: FileDataSequenceHeader::new(
                file_hash,
                *file_block_size,
                contains_verification,
                metadata_ext.is_some(),
            ),
            segments: file_contents,
            verification,
            metadata_ext,
        }
    }

    pub fn verify_metadata_shard(shard: &MDBInMemoryShard) -> Result<()> {
        let buffer = convert_to_file(shard)?;

        verify_metadata_shards_match(shard, Cursor::new(&buffer))
    }

    pub fn verify_metadata_shards_match<R: Read + Seek>(mem_shard: &MDBInMemoryShard, shard_info: R) -> Result<()> {
        let mut cursor = shard_info;
        // Now, test that the results on queries from the
        let shard_file = MDBShardInfo::load_from_reader(&mut cursor)?;

        // Test on the minimal shard format as well
        cursor.rewind()?;
        let min_shard = MDBMinimalShard::from_reader(&mut cursor, true, true).unwrap();

        let mem_size = mem_shard.shard_file_size();
        let disk_size = shard_file.num_bytes();

        assert_eq!(mem_size, disk_size);
        assert_eq!(mem_shard.materialized_bytes(), shard_file.materialized_bytes());
        assert_eq!(mem_shard.stored_bytes(), shard_file.stored_bytes());

        for (k, xorb_block) in mem_shard.xorb_content.iter() {
            // Go through and test queries on both the in-memory shard and the
            // serialized shard, making sure that they match completely.

            for i in 0..xorb_block.chunks.len() {
                // Test the dedup query over a few hashes in which all the
                // hashes queried are part of the xorb_block.
                let query_hashes_1: Vec<MerkleHash> = xorb_block.chunks[i..(i + 3).min(xorb_block.chunks.len())]
                    .iter()
                    .map(|c| c.chunk_hash)
                    .collect();
                let n_items_to_read = query_hashes_1.len();

                // Also test the dedup query over a few hashes in which some of the
                // hashes are part of the query, and the last is not.
                let mut query_hashes_2 = query_hashes_1.clone();
                query_hashes_2.push(rng_hash(1000000 + i as u64));

                let lb = i as u32;
                let ub = min(i + 3, xorb_block.chunks.len()) as u32;

                for query_hashes in [&query_hashes_1, &query_hashes_2] {
                    let result_m = mem_shard.chunk_hash_dedup_query(query_hashes).unwrap();

                    let result_f = shard_file.chunk_hash_dedup_query(&mut cursor, query_hashes)?.unwrap();

                    // Returns a tuple of (num chunks matched, FileDataSequenceEntry)
                    assert_eq!(result_m.0, n_items_to_read);
                    assert_eq!(result_f.0, n_items_to_read);

                    // Make sure it gives the correct XORB block hash as the second part of the
                    assert_eq!(result_m.1.xorb_hash, *k);
                    assert_eq!(result_f.1.xorb_hash, *k);

                    // Make sure the bounds are correct
                    assert_eq!((result_m.1.chunk_index_start, result_m.1.chunk_index_end), (lb, ub));
                    assert_eq!((result_f.1.chunk_index_start, result_f.1.chunk_index_end), (lb, ub));

                    // Make sure everything else equal.
                    assert_eq!(result_m, result_f);
                }
            }
        }

        // Test get file reconstruction info.
        // Against some valid hashes,
        let mut query_hashes: Vec<MerkleHash> = mem_shard.file_content.iter().map(|file| *file.0).collect();
        // and a few (very likely) invalid somes.
        for i in 0..3 {
            query_hashes.push(rng_hash(1000000 + i as u64));
        }

        for k in query_hashes.iter() {
            let result_m = mem_shard.get_file_reconstruction_info(k);
            let result_f = shard_file.get_file_reconstruction_info(&mut cursor, k)?;

            // Make sure two queries return same results.
            assert_eq!(result_m, result_f);

            // Make sure retrieving the expected file.
            if let Some(rm) = result_m {
                assert_eq!(rm.metadata.file_hash, *k);
                assert_eq!(result_f.unwrap().metadata.file_hash, *k);
            }
        }

        // Make sure the xorb blocks and chunks are correct.
        let xorb_blocks_full = shard_file.read_all_xorb_blocks_full(&mut cursor)?;

        // Make sure the xorb blocks are correct
        let xorb_blocks = shard_file.read_all_xorb_blocks(&mut cursor)?;
        assert_eq!(xorb_blocks.len(), min_shard.num_xorb());

        for (i, (xorb_block, pos)) in xorb_blocks.into_iter().enumerate() {
            let xorb = mem_shard.xorb_content.get(&xorb_block.xorb_hash).unwrap();

            assert_eq!(xorb_block.num_entries, xorb.chunks.len() as u32);

            cursor.seek(std::io::SeekFrom::Start(pos))?;

            let read_xorb = MDBXorbInfo::deserialize(&mut cursor)?.unwrap();
            assert_eq!(read_xorb.metadata, xorb_block);

            assert_eq!(&read_xorb, xorb.as_ref());
            assert_eq!(&xorb_blocks_full[i], xorb.as_ref());

            let m_xorb_chunk = min_shard.xorb(i).unwrap();
            assert_eq!(m_xorb_chunk.header(), &xorb_blocks_full[i].metadata);
            assert_eq!(m_xorb_chunk.num_entries(), xorb_blocks_full[i].chunks.len());
            for j in 0..m_xorb_chunk.num_entries() {
                assert_eq!(xorb_blocks_full[i].chunks[j], m_xorb_chunk.chunk(j));
            }
        }

        // Make sure the file info section is good
        {
            cursor.seek(std::io::SeekFrom::Start(0))?;
            let file_info = MDBShardInfo::read_file_info_ranges(&mut cursor)?;

            assert_eq!(file_info.len(), mem_shard.file_content.len());
            assert_eq!(file_info.len(), min_shard.num_files());

            for (i, (file_hash, data_byte_range, verification_byte_range, _metadata_ext_byte_range)) in
                file_info.into_iter().enumerate()
            {
                let true_fi = mem_shard.file_content.get(&file_hash).unwrap();

                // Check FileDataSequenceEntry
                let (byte_start, byte_end) = data_byte_range;
                cursor.seek(std::io::SeekFrom::Start(byte_start))?;

                let num_entries = (byte_end - byte_start) / (size_of::<FileDataSequenceEntry>() as u64);

                // No leftovers
                assert_eq!(num_entries * (size_of::<FileDataSequenceEntry>() as u64), byte_end - byte_start);

                assert_eq!(num_entries, true_fi.segments.len() as u64);

                // Minimal view is good
                let m_file_info = min_shard.file(i).unwrap();
                assert_eq!(m_file_info.header(), &true_fi.metadata);
                assert_eq!(m_file_info.num_entries(), true_fi.segments.len());

                for j in 0..true_fi.metadata.num_entries as usize {
                    let pos = byte_start + (j * size_of::<FileDataSequenceEntry>()) as u64;

                    cursor.seek(std::io::SeekFrom::Start(pos))?;

                    let fie = FileDataSequenceEntry::deserialize(&mut cursor)?;

                    assert_eq!(true_fi.segments[j], fie);
                    assert_eq!(m_file_info.entry(j), true_fi.segments[j])
                }

                // Check FileVerificationEntry if exists
                if let Some((byte_start, byte_end)) = verification_byte_range {
                    cursor.seek(std::io::SeekFrom::Start(byte_start))?;

                    let num_entries = (byte_end - byte_start) / (size_of::<FileVerificationEntry>() as u64);

                    // No leftovers
                    assert_eq!(num_entries * (size_of::<FileVerificationEntry>() as u64), byte_end - byte_start);

                    assert_eq!(num_entries, true_fi.verification.len() as u64);

                    for j in 0..true_fi.metadata.num_entries as usize {
                        let pos = byte_start + (j * size_of::<FileVerificationEntry>()) as u64;

                        cursor.seek(std::io::SeekFrom::Start(pos))?;

                        let fie = FileVerificationEntry::deserialize(&mut cursor)?;

                        assert_eq!(true_fi.verification[j], fie);
                        assert_eq!(true_fi.verification[j], m_file_info.verification(j));
                    }
                }
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {

    use std::time::Duration;

    use super::test_routines::*;
    use super::*;
    use crate::error::Result;

    #[test]
    fn test_simple() -> Result<()> {
        let shard = gen_random_shard(0, &[1, 1], &[1], false, false)?;
        verify_metadata_shard(&shard)?;

        let shard = gen_random_shard(0, &[1, 1], &[1], true, false)?;
        verify_metadata_shard(&shard)?;

        let shard = gen_random_shard(0, &[1, 1], &[1], false, true)?;
        verify_metadata_shard(&shard)?;

        let shard = gen_random_shard(0, &[1, 1], &[1], true, true)?;
        verify_metadata_shard(&shard)?;

        Ok(())
    }

    #[test]
    fn test_specific() -> Result<()> {
        let mem_shard_1 = gen_specific_shard(&[(0, &[(11, 5)])], &[(100, &[(200, (0, 5))])], None, None)?;
        verify_metadata_shard(&mem_shard_1)?;

        let mem_shard_1 = gen_specific_shard(&[(0, &[(11, 5)])], &[(100, &[(200, (0, 5))])], Some(&[&[25]]), None)?;
        verify_metadata_shard(&mem_shard_1)?;

        let mem_shard_1 = gen_specific_shard(&[(0, &[(11, 5)])], &[(100, &[(200, (0, 5))])], None, Some(&[38]))?;
        verify_metadata_shard(&mem_shard_1)?;

        let mem_shard_1 =
            gen_specific_shard(&[(0, &[(11, 5)])], &[(100, &[(200, (0, 5))])], Some(&[&[25]]), Some(&[38]))?;
        verify_metadata_shard(&mem_shard_1)?;

        Ok(())
    }

    #[test]
    fn test_multiple() -> Result<()> {
        let shard = gen_random_shard(0, &[1], &[1, 1], false, false)?;
        verify_metadata_shard(&shard)?;

        let shard = gen_random_shard(0, &[1, 5, 10, 8], &[4, 3, 5, 9, 4, 6], false, false)?;
        verify_metadata_shard(&shard)?;

        let shard = gen_random_shard(0, &[1, 5, 10, 8], &[4, 3, 5, 9, 4, 6], true, false)?;
        verify_metadata_shard(&shard)?;

        let shard = gen_random_shard(0, &[1, 5, 10, 8], &[4, 3, 5, 9, 4, 6], false, true)?;
        verify_metadata_shard(&shard)?;

        let shard = gen_random_shard(0, &[1, 5, 10, 8], &[4, 3, 5, 9, 4, 6], true, true)?;
        verify_metadata_shard(&shard)?;

        Ok(())
    }

    #[test]
    fn test_corner_cases_empty() -> Result<()> {
        let shard = gen_random_shard(0, &[0], &[0], false, false)?;
        verify_metadata_shard(&shard)?;

        let shard = gen_random_shard(0, &[0], &[0], true, false)?;
        verify_metadata_shard(&shard)?;

        let shard = gen_random_shard(0, &[0], &[0], false, true)?;
        verify_metadata_shard(&shard)?;

        let shard = gen_random_shard(0, &[0], &[0], true, true)?;
        verify_metadata_shard(&shard)?;

        Ok(())
    }

    #[test]
    fn test_corner_cases_empty_entries() -> Result<()> {
        let shard = gen_random_shard(0, &[5, 6, 0, 10, 0], &[3, 4, 5, 0, 4, 0], false, false)?;
        verify_metadata_shard(&shard)?;

        let shard = gen_random_shard(0, &[5, 6, 0, 10, 0], &[3, 4, 5, 0, 4, 0], true, false)?;
        verify_metadata_shard(&shard)?;

        let shard = gen_random_shard(0, &[5, 6, 0, 10, 0], &[3, 4, 5, 0, 4, 0], false, true)?;
        verify_metadata_shard(&shard)?;

        let shard = gen_random_shard(0, &[5, 6, 0, 10, 0], &[3, 4, 5, 0, 4, 0], true, true)?;
        verify_metadata_shard(&shard)?;

        Ok(())
    }

    struct SliceReader<'a> {
        data: &'a [u8],
        pos: usize,
    }

    impl<'a> SliceReader<'a> {
        fn new(data: &'a [u8]) -> Self {
            Self { data, pos: 0 }
        }
    }

    impl Read for SliceReader<'_> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let rem = &self.data[self.pos..];
            let n = rem.len().min(buf.len());
            buf[..n].copy_from_slice(&rem[..n]);
            self.pos += n;
            Ok(n)
        }
    }

    impl Seek for SliceReader<'_> {
        fn seek(&mut self, style: SeekFrom) -> std::io::Result<u64> {
            let next = match style {
                SeekFrom::Start(n) => n as i128,
                SeekFrom::End(delta) => self.data.len() as i128 + delta as i128,
                SeekFrom::Current(delta) => self.pos as i128 + delta as i128,
            };
            if next < 0 {
                return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, "seek before start"));
            }
            self.pos = next as usize;
            Ok(self.pos as u64)
        }
    }

    #[test]
    fn test_header_footer_wire_roundtrip() -> Result<()> {
        let mut footer = MDBShardFileFooter {
            file_info_offset: 11,
            xorb_info_offset: 22,
            file_lookup_offset: 33,
            file_lookup_num_entry: 44,
            xorb_lookup_offset: 55,
            xorb_lookup_num_entry: 66,
            chunk_lookup_offset: 77,
            chunk_lookup_num_entry: 88,
            chunk_hash_hmac_key: HMACKey::from([1, 2, 3, 4]),
            shard_creation_timestamp: 1_700_000_000,
            shard_key_expiry: 1_800_000_000,
            stored_bytes_on_disk: 999,
            materialized_bytes: 1000,
            stored_bytes: 1001,
            footer_offset: 2002,
            ..Default::default()
        };
        footer._buffer = [10, 20, 30, 40, 50, 60];

        let mut buf = Vec::new();
        let n = footer.serialize(&mut buf)?;
        assert_eq!(n, size_of::<MDBShardFileFooter>());
        assert_eq!(buf.len(), size_of::<MDBShardFileFooter>());
        let decoded = MDBShardFileFooter::deserialize(&mut SliceReader::new(&buf))?;
        assert_eq!(decoded, footer);

        let mut hdr_buf = Vec::new();
        let hdr = MDBShardFileHeader {
            footer_size: 200,
            ..Default::default()
        };
        let hn = hdr.serialize(&mut hdr_buf)?;
        assert_eq!(hn, size_of::<MDBShardFileHeader>());
        assert_eq!(MDBShardFileHeader::deserialize(&mut SliceReader::new(&hdr_buf))?, hdr);

        let mut bad = hdr_buf.clone();
        bad[0] ^= 0xff;
        assert!(matches!(
            MDBShardFileHeader::deserialize(&mut SliceReader::new(&bad)),
            Err(CoreError::ShardVersion(_))
        ));
        Ok(())
    }

    #[test]
    fn test_export_as_keyed_shard_exclude_file_info_nonzero_chunk_offset() -> Result<()> {
        let mut shard = MDBInMemoryShard::default();
        let chunks: Vec<XorbChunkSequenceEntry> = (0..700u64)
            .map(|i| XorbChunkSequenceEntry::new(rng_hash(i + 1), 4096u32, (i as u32) * 4096))
            .collect();
        let xorb_hash = rng_hash(9999);
        shard.add_xorb_block(MDBXorbInfo {
            metadata: XorbChunkSequenceHeader::new(xorb_hash, chunks.len(), (chunks.len() * 4096) as u32),
            chunks: chunks.clone(),
        })?;

        // Non-zero chunk_index_start (500..504) with verification and metadata_ext used to fail or corrupt
        // when include_file_info == false because sequence entries were not skipped.
        let segs = vec![FileDataSequenceEntry::new(xorb_hash, 4096u32 * 4, 500u32, 504u32)];
        let verif = vec![FileVerificationEntry::new(rng_hash(8888))];
        let file_hash = rng_hash(7777);
        shard.add_file_reconstruction_info(MDBFileInfo {
            metadata: FileDataSequenceHeader::new(file_hash, segs.len(), true, true),
            segments: segs,
            verification: verif,
            metadata_ext: Some(FileMetadataExt::new(rng_hash(6666))),
        })?;

        let raw = convert_to_file(&shard)?;
        let info = MDBShardInfo::load_from_reader(&mut SliceReader::new(&raw))?;
        let key = rng_hash(42);
        let expiry = Duration::from_secs(3600);

        let mut out_known = Vec::new();
        info.export_as_keyed_shard(&mut SliceReader::new(&raw), &mut out_known, key, expiry, false, true, true)?;

        let mut out_streaming = Vec::new();
        MDBShardInfo::export_as_keyed_shard_streaming(
            &mut SliceReader::new(&raw),
            &mut out_streaming,
            key,
            expiry,
            false,
            true,
            true,
        )?;

        let parsed_known = MDBShardInfo::load_from_reader(&mut SliceReader::new(&out_known))?;
        let parsed_streaming = MDBShardInfo::load_from_reader(&mut SliceReader::new(&out_streaming))?;

        assert_eq!(parsed_known.num_file_entries(), 0);
        assert_eq!(parsed_streaming.num_file_entries(), 0);
        assert_eq!(parsed_known.materialized_bytes(), 0);
        assert_eq!(parsed_streaming.materialized_bytes(), 0);
        assert_eq!(parsed_known.stored_bytes(), parsed_streaming.stored_bytes());
        assert_eq!(parsed_known.total_num_chunks(), 700);
        assert_eq!(parsed_streaming.total_num_chunks(), 700);

        let xorbs_known = parsed_known.read_all_xorb_blocks_full(&mut SliceReader::new(&out_known))?;
        let xorbs_streaming = parsed_streaming.read_all_xorb_blocks_full(&mut SliceReader::new(&out_streaming))?;
        assert_eq!(xorbs_known, xorbs_streaming);
        assert_eq!(xorbs_known.len(), 1);
        assert_eq!(xorbs_known[0].chunks.len(), 700);
        for (orig, keyed) in chunks.iter().zip(xorbs_known[0].chunks.iter()) {
            assert_eq!(keyed.chunk_hash, orig.chunk_hash.hmac(key));
        }

        Ok(())
    }

    #[test]
    fn test_chunk_hash_dedup_query_direct_multi_batch() -> Result<()> {
        let chunk_hashes: Vec<MerkleHash> = (0..200u64).map(|i| rng_hash(10_000 + i)).collect();
        let chunks: Vec<XorbChunkSequenceEntry> = chunk_hashes
            .iter()
            .enumerate()
            .map(|(i, h)| XorbChunkSequenceEntry::new(*h, 1024u32 + i as u32, (i as u32) * 1024))
            .collect();
        let mut shard = MDBInMemoryShard::default();
        shard.add_xorb_block(MDBXorbInfo {
            metadata: XorbChunkSequenceHeader::new(
                rng_hash(999),
                chunks.len(),
                chunks.iter().map(|c| c.unpacked_segment_bytes).sum::<u32>(),
            ),
            chunks,
        })?;

        let raw = convert_to_file(&shard)?;
        let key = rng_hash(314);
        let mut keyed_bytes = Vec::new();
        MDBShardInfo::export_as_keyed_shard_streaming(
            &mut SliceReader::new(&raw),
            &mut keyed_bytes,
            key,
            Duration::from_secs(3600),
            true,
            true,
            true,
        )?;

        let unkeyed_info = MDBShardInfo::load_from_reader(&mut SliceReader::new(&raw))?;
        let keyed_info = MDBShardInfo::load_from_reader(&mut SliceReader::new(&keyed_bytes))?;

        for run_len in [1usize, 2, 63, 64, 65, 127, 128, 129, 150] {
            for start in [0usize, 5, 49] {
                let query = &chunk_hashes[start..start + run_len];
                let expected_bytes: u32 = (start..start + run_len).map(|i| 1024u32 + i as u32).sum();

                let (n, fse) = unkeyed_info
                    .chunk_hash_dedup_query_direct(&mut SliceReader::new(&raw), query, 0, start as u32)?
                    .expect("unkeyed match");
                assert_eq!(n, run_len);
                assert_eq!(fse.chunk_index_start, start as u32);
                assert_eq!(fse.chunk_index_end, (start + run_len) as u32);
                assert_eq!(fse.unpacked_segment_bytes, expected_bytes);

                let (kn, kfse) = keyed_info
                    .chunk_hash_dedup_query_direct(&mut SliceReader::new(&keyed_bytes), query, 0, start as u32)?
                    .expect("keyed match");
                assert_eq!(kn, run_len);
                assert_eq!(kfse, fse);
            }
        }

        Ok(())
    }

    #[test]
    fn test_read_all_truncated_hashes_indexed_and_unindexed_large() -> Result<()> {
        let shard = gen_random_shard(7, &[250, 400, 10], &[3, 5], true, true)?;
        let indexed_bytes = convert_to_file(&shard)?;
        let indexed_info = MDBShardInfo::load_from_reader(&mut SliceReader::new(&indexed_bytes))?;

        let mut unindexed_bytes = Vec::new();
        indexed_info.export_as_keyed_shard(
            &mut SliceReader::new(&indexed_bytes),
            &mut unindexed_bytes,
            HMACKey::default(),
            Duration::from_secs(3600),
            true,
            true,
            false,
        )?;
        let unindexed_info = MDBShardInfo::load_from_reader(&mut SliceReader::new(&unindexed_bytes))?;

        let mut from_indexed = indexed_info.read_all_truncated_hashes(&mut SliceReader::new(&indexed_bytes))?;
        let mut from_unindexed = unindexed_info.read_all_truncated_hashes(&mut SliceReader::new(&unindexed_bytes))?;

        assert_eq!(from_indexed.len(), 660);
        assert_eq!(from_unindexed.len(), 660);
        from_indexed.sort();
        from_unindexed.sort();
        assert_eq!(from_indexed, from_unindexed);
        Ok(())
    }

    #[test]
    fn test_large_shard_radix_sort_uniform_and_skewed() -> Result<()> {
        // 20,000 uniformly distributed random chunk hashes exercises the 16-bit MSB radix sort path.
        let uniform_shard = gen_random_shard(99, &[10_000, 10_000], &[2, 3], false, false)?;
        verify_metadata_shard(&uniform_shard)?;

        // 20,000 low-entropy keys sharing top 16 bits exercises the single-bucket fallback path.
        let skewed_chunks: Vec<XorbChunkSequenceEntry> = (0..20_000u64)
            .map(|i| {
                let h = MerkleHash::from([i, 0, 0, 0]);
                XorbChunkSequenceEntry::new(h, 64u32, (i as u32) * 64)
            })
            .collect();
        let mut skewed_shard = MDBInMemoryShard::default();
        skewed_shard.add_xorb_block(MDBXorbInfo {
            metadata: XorbChunkSequenceHeader::new(rng_hash(123), skewed_chunks.len(), 64 * 20_000),
            chunks: skewed_chunks,
        })?;
        verify_metadata_shard(&skewed_shard)?;
        Ok(())
    }

    #[test]
    fn test_keyed_export_without_file_info_writes_bookend() -> Result<()> {
        struct SliceReader<'a> {
            data: &'a [u8],
            pos: usize,
        }
        impl Read for SliceReader<'_> {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                let n = buf.len().min(self.data.len().saturating_sub(self.pos));
                buf[..n].copy_from_slice(&self.data[self.pos..self.pos + n]);
                self.pos += n;
                Ok(n)
            }
        }
        impl Seek for SliceReader<'_> {
            fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
                let next = match pos {
                    SeekFrom::Start(p) => p as i64,
                    SeekFrom::End(off) => self.data.len() as i64 + off,
                    SeekFrom::Current(off) => self.pos as i64 + off,
                };
                self.pos = next as usize;
                Ok(self.pos as u64)
            }
        }

        let shard = gen_random_shard(77, &[10, 10], &[2], true, false)?;
        let raw = convert_to_file(&shard)?;
        let mut r = SliceReader { data: &raw, pos: 0 };
        let info = MDBShardInfo::load_from_reader(&mut r)?;

        let mut out = Vec::new();
        let mut r_export = SliceReader { data: &raw, pos: 0 };
        info.export_as_keyed_shard(
            &mut r_export,
            &mut out,
            HMACKey::default(),
            std::time::Duration::from_secs(3600),
            false,
            false,
            false,
        )?;

        let mut r_check = SliceReader { data: &out, pos: 0 };
        let file_ranges = MDBShardInfo::read_file_info_ranges(&mut r_check)?;
        assert!(file_ranges.is_empty());
        r_check.rewind()?;
        let out_info = MDBShardInfo::load_from_reader(&mut r_check)?;
        r_check.rewind()?;
        let xorbs = out_info.read_all_xorb_blocks(&mut r_check)?;
        assert_eq!(xorbs.len(), 2);
        Ok(())
    }
}
