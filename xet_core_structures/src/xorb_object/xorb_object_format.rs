use std::cmp::min;
use std::io::{Cursor, Read, Seek, SeekFrom, Write};
use std::mem::{size_of, size_of_val};
use std::num::NonZeroUsize;

use bytes::{Buf, Bytes};
#[cfg(not(target_family = "wasm"))]
use futures::AsyncReadExt;
use more_asserts::*;
use serde::Serialize;
use tracing::warn;

use super::constants::{TARGET_CHUNK_SIZE, XORB_BLOCK_SIZE};
use super::xorb_chunk_format::{deserialize_chunk, deserialize_chunk_header, serialize_chunk, write_chunk_header};
use super::{CompressionScheme, RawXorbData, XorbChunkHeader};
use crate::error::{CoreError, Validate};
use crate::merklehash::{ChunkHashList, DataHash, MerkleHash};
use crate::metadata_shard::chunk_verification::range_hash_from_chunks;
use crate::serialization_utils::*;

pub type XorbObjectIdent = [u8; 7];
pub(crate) const XORB_OBJECT_FORMAT_IDENT: XorbObjectIdent = *b"XETBLOB";
pub(crate) const XORB_OBJECT_FORMAT_VERSION_V0: u8 = 0;
pub(crate) const XORB_OBJECT_FORMAT_IDENT_HASHES: XorbObjectIdent = *b"XBLBHSH";
pub(crate) const XORB_OBJECT_FORMAT_IDENT_BOUNDARIES: XorbObjectIdent = *b"XBLBBND";
pub(crate) const XORB_OBJECT_FORMAT_VERSION: u8 = 1;
pub(crate) const XORB_OBJECT_FORMAT_HASHES_VERSION: u8 = 0;

// This is 1 as we can test on the struct using this version field whether we have the unpacked boundary lengths
pub(crate) const XORB_OBJECT_FORMAT_BOUNDARIES_VERSION_NO_UNPACKED_INFO: u8 = 0;
pub(crate) const XORB_OBJECT_FORMAT_BOUNDARIES_VERSION: u8 = 1;
const _XORB_OBJECT_INFO_DEFAULT_LENGTH_V0: u32 = 60;
const XORB_OBJECT_INFO_DEFAULT_LENGTH: u32 = 92;

/// Length in bytes of the footer's trailing extensibility buffer (`_nonce_buffer` in V1, `_buffer`
/// in the legacy V0). Excluded from the xorb hash.
pub(crate) const XORB_OBJECT_FORMAT_FOOTER_BUFFER_LEN: usize = 16;

/// Number of leading bytes of the footer buffer used for the per-upload uniqueness nonce. The
/// remaining `XORB_OBJECT_FORMAT_FOOTER_BUFFER_LEN - XORB_OBJECT_FORMAT_NONCE_LEN` bytes stay zero,
/// reserved for future use.
///
/// A 32-bit random nonce collides with any one specific previously-seen nonce with probability
/// ~1/2^32. The nonce only matters in the narrow window where a dereferenced xorb is snapshotted and
/// then identical content is re-uploaded before deletion; even at a generous 10^8 such events per
/// year that is ~0.02 expected collisions/year, so 4 bytes is sufficient while leaving 12 of the 16
/// buffer bytes free for future use.
pub(crate) const XORB_OBJECT_FORMAT_NONCE_LEN: usize = 4;

// Decide array preallocation size based on the declared size, to prevent an adversarial
// giant size that leads to OOM on allocation.
#[inline]
fn prealloc_num_chunks(declared_size: usize) -> usize {
    let average_num_chunks_per_xorb: usize = *XORB_BLOCK_SIZE / *TARGET_CHUNK_SIZE;

    // We add a bit buffer to the average size, hoping to reduce reallocation if
    // the actual number of chunks exceeds AVERAGE_NUM_CHUNKS_PER_XORB.
    declared_size.min(average_num_chunks_per_xorb * 9 / 8)
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize)]
/// Info struct for [XorbObject]. This is stored at the end of the XORB.
/// DO NOT USE in any new code
pub struct XorbObjectInfoV0 {
    /// XORB identifier: "XETBLOB"
    pub ident: XorbObjectIdent,

    /// Format version, expected to be 0 right now.
    pub version: u8,

    /// 256-bits, 32-bytes, The XORB Hash of this Xorb.
    #[serde(rename = "cashash")]
    pub xorb_hash: MerkleHash,

    /// Total number of chunks in the Xorb. Length of chunk_boundary_offsets & chunk_hashes vectors.
    pub num_chunks: u32,

    /// Byte offset marking the boundary of each chunk. Length of vector is num_chunks.
    ///
    /// This vector only contains boundaries, so assumes the first chunk starts at offset 0.
    /// The final entry in vector is the total length of the chunks.
    /// See example below.
    /// chunk[n] are bytes in [chunk_boundary_offsets[n-1], chunk_boundary_offsets[n])
    /// ```
    /// // ex.             chunks: [  0,   1,   2,   3 ]
    /// // chunk_boundary_offsets: [ 100, 200, 300, 400]
    /// ```
    pub chunk_boundary_offsets: Vec<u32>,

    /// Merklehash for each chunk stored in the Xorb. Length of vector is num_chunks.
    pub chunk_hashes: Vec<MerkleHash>,

    #[serde(skip)]
    /// Unused 16-byte buffer to allow for future extensibility.
    _buffer: [u8; 16],
}

impl Default for XorbObjectInfoV0 {
    fn default() -> Self {
        XorbObjectInfoV0 {
            ident: XORB_OBJECT_FORMAT_IDENT,
            version: XORB_OBJECT_FORMAT_VERSION_V0,
            xorb_hash: MerkleHash::default(),
            num_chunks: 0,
            chunk_boundary_offsets: Vec::new(),
            chunk_hashes: Vec::new(),
            _buffer: Default::default(),
        }
    }
}

impl XorbObjectInfoV0 {
    /// Serialize XorbObjectInfoV0 to provided Writer.
    ///
    /// Assumes caller has set position of Writer to appropriate location for serialization.
    #[deprecated]
    pub fn serialize<W: Write>(&self, writer: &mut W) -> Result<usize, CoreError> {
        let mut total_bytes_written = 0;

        // Helper function to write data and update the byte count
        let mut write_bytes = |data: &[u8]| -> Result<(), CoreError> {
            writer.write_all(data)?;
            total_bytes_written += data.len();
            Ok(())
        };

        // Write fixed-size fields, in order: ident, version, xorb_hash, num_chunks
        write_bytes(&self.ident)?;
        write_bytes(&[self.version])?;
        write_bytes(self.xorb_hash.as_bytes())?;
        write_bytes(&self.num_chunks.to_le_bytes())?;

        // write variable field: chunk boundaries & hashes
        for offset in &self.chunk_boundary_offsets {
            write_bytes(&offset.to_le_bytes())?;
        }
        for hash in &self.chunk_hashes {
            write_bytes(hash.as_bytes())?;
        }

        // write closing metadata
        write_bytes(&self._buffer)?;

        Ok(total_bytes_written)
    }

    /// Construct XorbObjectInfoV0 object from Read.
    ///
    /// Expects metadata struct is found at end of Reader, written out in struct order.
    #[deprecated]
    pub fn deserialize<R: Read>(reader: &mut R) -> Result<(Self, u32), CoreError> {
        let mut total_bytes_read: u32 = 0;

        // Helper function to read data and update the byte count
        let mut read_bytes = |data: &mut [u8]| -> Result<(), CoreError> {
            reader.read_exact(data)?;
            total_bytes_read += data.len() as u32;
            Ok(())
        };

        let mut ident = [0u8; 7];
        read_bytes(&mut ident)?;

        if ident != XORB_OBJECT_FORMAT_IDENT {
            return Err(CoreError::MalformedData("Xorb Invalid Ident".to_string()));
        }

        let mut version = [0u8; 1];
        read_bytes(&mut version)?;

        if version[0] != XORB_OBJECT_FORMAT_VERSION_V0 {
            return Err(CoreError::MalformedData("Xorb Invalid Format Version".to_string()));
        }

        let (s, bytes_read_v0) = Self::deserialize_v0(reader)?;

        Ok((s, total_bytes_read + bytes_read_v0))
    }

    pub fn deserialize_v0<R: Read>(reader: &mut R) -> Result<(Self, u32), CoreError> {
        let mut total_bytes_read: u32 = 0;

        // Helper function to read data and update the byte count
        let mut read_bytes = |data: &mut [u8]| -> Result<(), CoreError> {
            reader.read_exact(data)?;
            total_bytes_read += data.len() as u32;
            Ok(())
        };

        let mut buf = [0u8; size_of::<MerkleHash>()];
        read_bytes(&mut buf)?;
        let xorb_hash = MerkleHash::from(&buf);

        let mut num_chunks = [0u8; size_of::<u32>()];
        read_bytes(&mut num_chunks)?;
        let num_chunks = u32::from_le_bytes(num_chunks);

        let mut chunk_boundary_offsets = Vec::with_capacity(prealloc_num_chunks(num_chunks as usize));
        for _ in 0..num_chunks {
            let mut offset = [0u8; size_of::<u32>()];
            read_bytes(&mut offset)?;
            chunk_boundary_offsets.push(u32::from_le_bytes(offset));
        }
        let mut chunk_hashes = Vec::with_capacity(prealloc_num_chunks(num_chunks as usize));
        for _ in 0..num_chunks {
            let mut hash = [0u8; size_of::<MerkleHash>()];
            read_bytes(&mut hash)?;
            chunk_hashes.push(MerkleHash::from(&hash));
        }

        let mut _buffer = [0u8; 16];
        read_bytes(&mut _buffer)?;

        Ok((
            XorbObjectInfoV0 {
                ident: XORB_OBJECT_FORMAT_IDENT,
                version: XORB_OBJECT_FORMAT_VERSION_V0,
                xorb_hash,
                num_chunks,
                chunk_boundary_offsets,
                chunk_hashes,
                _buffer,
            },
            total_bytes_read,
        ))
    }

    /// Construct XorbObjectInfo object from AsyncRead.
    /// assumes that the ident and version have already been read and verified.
    ///
    /// verifies that the length of the footer data matches the length field at the very end of the buffer
    #[cfg(not(target_family = "wasm"))]
    pub async fn deserialize_async<R: futures::io::AsyncRead + Unpin>(
        reader: &mut R,
        version: u8,
    ) -> Result<(Self, u32), CoreError> {
        // already read 8 bytes (ident + version)
        let mut total_bytes_read: u32 = (size_of::<XorbObjectIdent>() + size_of::<u8>()) as u32;

        // Helper function to read data and update the byte count
        async fn read_bytes<R: futures::io::AsyncRead + Unpin>(
            reader: &mut R,
            total_bytes_read: &mut u32,
            buf: &mut [u8],
        ) -> Result<(), CoreError> {
            reader.read_exact(buf).await?;
            *total_bytes_read += buf.len() as u32;
            Ok(())
        }

        // notable difference from non-async version, we skip reading the ident and version
        // these fields have been verified before.

        let mut buf = [0u8; size_of::<MerkleHash>()];
        read_bytes(reader, &mut total_bytes_read, &mut buf).await?;
        let xorb_hash = MerkleHash::from(&buf);

        let mut num_chunks = [0u8; size_of::<u32>()];
        read_bytes(reader, &mut total_bytes_read, &mut num_chunks).await?;
        let num_chunks = u32::from_le_bytes(num_chunks);

        let mut chunk_boundary_offsets = Vec::with_capacity(prealloc_num_chunks(num_chunks as usize));
        for _ in 0..num_chunks {
            let mut offset = [0u8; size_of::<u32>()];
            read_bytes(reader, &mut total_bytes_read, &mut offset).await?;
            chunk_boundary_offsets.push(u32::from_le_bytes(offset));
        }
        let mut chunk_hashes = Vec::with_capacity(prealloc_num_chunks(num_chunks as usize));
        for _ in 0..num_chunks {
            let mut hash = [0u8; size_of::<MerkleHash>()];
            read_bytes(reader, &mut total_bytes_read, &mut hash).await?;
            chunk_hashes.push(MerkleHash::from(&hash));
        }

        let mut _buffer = [0u8; 16];
        read_bytes(reader, &mut total_bytes_read, &mut _buffer).await?;

        Ok((
            XorbObjectInfoV0 {
                ident: XORB_OBJECT_FORMAT_IDENT,
                version,
                xorb_hash,
                num_chunks,
                chunk_boundary_offsets,
                chunk_hashes,
                _buffer,
            },
            total_bytes_read,
        ))
    }
}

#[allow(clippy::empty_line_after_doc_comments)]
#[derive(Clone, PartialEq, Eq, Debug, Serialize)]
/// Info struct for [XorbObject]. This is stored at the end of the XORB.
pub struct XorbObjectInfoV1 {
    /// XORB identifier: "XETBLOB"
    pub ident: XorbObjectIdent,

    /// Format version, expected to be 1 right now.
    pub version: u8,

    /// 256-bits, 32-bytes, The XORB Hash of this Xorb.
    #[serde(rename = "cashash")]
    pub xorb_hash: MerkleHash,

    ///////////////////////////////////////////////////////////////////
    /// The hashes section

    /// XORB identifier: "XBLBHSH"
    pub ident_hash_section: XorbObjectIdent,

    /// The version of the chunk hash section.
    pub hashes_version: u8,

    /// Total number of chunks in the Xorb.  Duplicated here.
    /// This only exists in the physical serialized layout.
    // _num_chunks_2: u32,

    /// Merklehash for each chunk stored in the Xorb. Length of vector is num_chunks.
    pub chunk_hashes: Vec<MerkleHash>,

    ///////////////////////////////////////////////////////////////////
    /// The boundaries and index metadata

    /// The identity for the metadata section; should be "XBLBMDT"
    pub ident_boundary_section: XorbObjectIdent,

    /// The version of the boundary section.
    pub boundaries_version: u8,

    /// Total number of chunks in the Xorb.  Duplicated here.
    /// This only exists in the physical serialized layout
    // _num_chunks_3: u32,

    /// Byte offset marking the boundary of each chunk in physical layout including chunk header.
    /// Length of vector is num_chunks.
    ///
    /// This vector only contains boundaries, so assumes the first chunk starts at offset 0.
    /// The final entry in vector is the total length of the chunks.
    /// See example below.
    /// chunk[n] are bytes in [chunk_boundary_offsets[n-1], chunk_boundary_offsets[n])
    /// ```
    /// // ex.             chunks: [  0,   1,   2,   3 ]
    /// // chunk_boundary_offsets: [ 100, 200, 300, 400]
    /// ```
    pub chunk_boundary_offsets: Vec<u32>,

    /// The byte offsets marking the boundary of each chunk in uncompressed layout without header,
    /// assuming that each chunk gets unzipped and concatenated.
    /// Length of vector is num_chunks.
    /// This permits range queries on the contents of the xorb. The uncompressed length of
    /// chunk k can be determined by unpacked_chunk_offsets[k] - unpacked_chunk_offsets[k - 1].
    pub unpacked_chunk_offsets: Vec<u32>,

    /// Below this everything is fixed; these fields are in exactly the same place.
    ///
    /// Total number of chunks in the Xorb.  This is also duplicated in the serialization
    /// at the start of each section.
    pub num_chunks: u32,

    // The number of bytes from the end of this footer to the start of the hashes section
    pub hashes_section_offset_from_end: u32,

    // The number of bytes from the end of this footer to the start of the boundaries section
    pub boundary_section_offset_from_end: u32,

    #[serde(skip)]
    /// Extensibility buffer, optionally carrying a per-upload uniqueness nonce. It is excluded from
    /// the xorb hash (the hash is a merkle tree over the chunk contents only), so writing a nonce
    /// here does not change the xorb's content hash — it only changes the serialized bytes, letting
    /// two otherwise byte-identical xorbs serialize to distinct byte streams. Zero when unused;
    /// readers ignore its contents.
    _nonce_buffer: [u8; XORB_OBJECT_FORMAT_FOOTER_BUFFER_LEN],
}

impl Default for XorbObjectInfoV1 {
    fn default() -> Self {
        let mut s = XorbObjectInfoV1 {
            ident: XORB_OBJECT_FORMAT_IDENT,
            version: XORB_OBJECT_FORMAT_VERSION,
            xorb_hash: MerkleHash::default(),

            ident_hash_section: XORB_OBJECT_FORMAT_IDENT_HASHES,
            hashes_version: XORB_OBJECT_FORMAT_HASHES_VERSION,
            chunk_hashes: Vec::new(),

            ident_boundary_section: XORB_OBJECT_FORMAT_IDENT_BOUNDARIES,
            boundaries_version: XORB_OBJECT_FORMAT_BOUNDARIES_VERSION,
            chunk_boundary_offsets: Vec::new(),
            unpacked_chunk_offsets: Vec::new(),

            num_chunks: 0,
            hashes_section_offset_from_end: 0,
            boundary_section_offset_from_end: 0,
            _nonce_buffer: Default::default(),
        };

        s.fill_in_boundary_offsets();
        s
    }
}

impl XorbObjectInfoV1 {
    /// Set the per-upload uniqueness nonce. It occupies the leading `XORB_OBJECT_FORMAT_NONCE_LEN`
    /// bytes of `_nonce_buffer`; the remaining (reserved) bytes are left unchanged. Does not affect
    /// the xorb hash; see the `_nonce_buffer` field docs.
    pub fn set_uniqueness_nonce(&mut self, nonce: [u8; XORB_OBJECT_FORMAT_NONCE_LEN]) {
        self._nonce_buffer[..XORB_OBJECT_FORMAT_NONCE_LEN].copy_from_slice(&nonce);
    }

    /// The per-upload uniqueness nonce (the leading `XORB_OBJECT_FORMAT_NONCE_LEN` bytes of
    /// `_nonce_buffer`; zero if unset).
    pub fn uniqueness_nonce(&self) -> [u8; XORB_OBJECT_FORMAT_NONCE_LEN] {
        self._nonce_buffer[..XORB_OBJECT_FORMAT_NONCE_LEN]
            .try_into()
            .expect("slice is exactly XORB_OBJECT_FORMAT_NONCE_LEN bytes")
    }

    pub fn serialized_length(&self) -> usize {
        size_of::<XorbObjectIdent>() * 3 // ident, ident_hash_section, ident_boundary_section
            + size_of::<u8>() * 3 // version, hashes_version, boundaries_version
            + size_of::<u32>() * 5 // num_chunks, hashes_section_offset_from_end, boundary_section_offset_from_end,
            // chunk_boundary_offsets, unpacked_chunk_offsets
            + size_of::<MerkleHash>() * self.chunk_hashes.len() // chunk_hashes
            + size_of_val(&self._nonce_buffer) // _nonce_buffer
            + self.chunk_boundary_offsets.len() * size_of::<u32>() // chunk_boundary_offsets
            + self.unpacked_chunk_offsets.len() * size_of::<u32>() // unpacked_chunk_offsets
            + size_of::<MerkleHash>() // xorb_hash
    }

    /// Serialize XorbObjectInfoV1 to provided Writer.
    ///
    /// Assumes caller has set position of Writer to appropriate location for serialization.
    pub fn serialize<W: Write>(&self, writer: &mut W) -> Result<usize, CoreError> {
        let mut counting_writer = countio::Counter::new(writer);
        let w = &mut counting_writer;

        //////////////////////////////////////////////////////////////////////////////////////////////
        // First section (Calf).  (Open to moving to another name.)

        write_bytes(w, &self.ident)?;
        write_u8(w, self.version)?;
        write_hash(w, &self.xorb_hash)?;

        //////////////////////////////////////////////////////////////////////////////////////////////
        // Hash section (Ankle)

        // Write fixed-size fields, in order: ident, version
        write_bytes(w, &self.ident_hash_section)?;
        write_u8(w, self.hashes_version)?;

        // Write number of chunks again.
        write_u32(w, self.num_chunks)?;

        if self.num_chunks as usize != self.chunk_hashes.len() {
            debug_assert_eq!(self.num_chunks as usize, self.chunk_hashes.len());
            return Err(CoreError::MalformedData(format!(
                "Chunk hash vector not correct length on serialization. ({}, expected {})",
                self.chunk_hashes.len(),
                self.num_chunks
            )));
        }

        for hash in &self.chunk_hashes {
            write_hash(w, hash)?;
        }

        //////////////////////////////////////////////////////////////////////////////////////////////
        // Boundary Section (Foot).

        write_bytes(w, &self.ident_boundary_section)?;
        write_u8(w, self.boundaries_version)?;
        write_u32(w, self.num_chunks)?;

        // write variable field: chunk boundaries
        if self.num_chunks as usize != self.chunk_boundary_offsets.len() {
            debug_assert_eq!(self.num_chunks as usize, self.chunk_boundary_offsets.len());
            return Err(CoreError::MalformedData(format!(
                "Chunk boundary offset vector not correct length on serialization. ({}, expected {})",
                self.chunk_boundary_offsets.len(),
                self.num_chunks
            )));
        }
        write_u32s(w, &self.chunk_boundary_offsets)?;

        // write variable field: unpacked chunk data offsets
        if self.num_chunks as usize != self.unpacked_chunk_offsets.len() {
            debug_assert_eq!(self.num_chunks as usize, self.unpacked_chunk_offsets.len());
            return Err(CoreError::MalformedData(format!(
                "Unpacked chunk offset vector not correct length on serialization. ({}, expected {})",
                self.unpacked_chunk_offsets.len(),
                self.num_chunks
            )));
        }
        write_u32s(w, &self.unpacked_chunk_offsets)?;

        //////////////////////////////////////////////////////////////////////////////////////////////
        // Constant length end of footer (Toes).

        // Write num_chunks here, though it's written out multiple places. Here as it applies all over
        // the place.
        write_u32(w, self.num_chunks)?;

        write_u32(w, self.hashes_section_offset_from_end)?;
        write_u32(w, self.boundary_section_offset_from_end)?;

        // write closing metadata
        write_bytes(w, &self._nonce_buffer)?;

        Ok(w.writer_bytes())
    }

    /// Construct XorbObjectInfo object from Reader + Seek.
    ///
    /// Expects metadata struct is found at end of Reader, written out in struct order.
    pub fn deserialize<R: Read>(reader: &mut R) -> Result<(Self, u32), CoreError> {
        let mut counting_reader = countio::Counter::new(reader);
        let r = &mut counting_reader;

        let mut s = Self::default();

        //////////////////////////////////////////////////////////////////////////////////////////////
        // First section.

        read_bytes(r, &mut s.ident)?;

        if s.ident != XORB_OBJECT_FORMAT_IDENT {
            return Err(CoreError::MalformedData("Xorb Invalid Ident".to_string()));
        }

        s.version = read_u8(r)?;

        if s.version == XORB_OBJECT_FORMAT_VERSION_V0 {
            let (sv0, _) = XorbObjectInfoV0::deserialize_v0(r)?;
            // we don't have the missing info (unpacked_chunk_offsets), it's OK
            return Ok((Self::from_v0(sv0), r.reader_bytes() as u32));
        } else if s.version != XORB_OBJECT_FORMAT_VERSION {
            return Err(CoreError::MalformedData("Xorb Invalid Format Version".to_string()));
        }

        s.xorb_hash = read_hash(r)?;

        //////////////////////////////////////////////////////////////////////////////////////////////
        // Hash section

        let hash_section_begin_byte_offset = r.reader_bytes();

        read_bytes(r, &mut s.ident_hash_section)?;

        if s.ident_hash_section != XORB_OBJECT_FORMAT_IDENT_HASHES {
            return Err(CoreError::MalformedData("Xorb Invalid Ident for Hash Metadata Section".to_string()));
        }

        s.hashes_version = read_u8(r)?;

        if s.hashes_version != XORB_OBJECT_FORMAT_HASHES_VERSION {
            return Err(CoreError::MalformedData("Xorb Invalid Format Version for Hash Metadata Section".to_string()));
        }

        let num_chunks_2 = read_u32(r)?;

        // Read in the hashes.
        s.chunk_hashes.reserve(prealloc_num_chunks(num_chunks_2 as usize));
        for _ in 0..num_chunks_2 {
            s.chunk_hashes.push(read_hash(r)?);
        }

        //////////////////////////////////////////////////////////////////////////////////////////////
        // Boundary Section (Foot).

        let boundary_section_begin_byte_offset = r.reader_bytes();

        read_bytes(r, &mut s.ident_boundary_section)?;

        if s.ident_boundary_section != XORB_OBJECT_FORMAT_IDENT_BOUNDARIES {
            return Err(CoreError::MalformedData("Xorb Invalid Ident for Boundary Metadata Section".to_string()));
        }

        s.boundaries_version = read_u8(r)?;

        if s.boundaries_version != XORB_OBJECT_FORMAT_BOUNDARIES_VERSION {
            return Err(CoreError::MalformedData(
                "Xorb Invalid Format Version for Boundaries Metadata Section".to_string(),
            ));
        }

        let num_chunks_3 = read_u32(r)?;

        if num_chunks_2 != num_chunks_3 {
            return Err(CoreError::MalformedData(
                "Xorb Invalid: inconsistent num_chunks between hashes and boundaries section.".to_string(),
            ));
        }

        s.chunk_boundary_offsets.reserve(prealloc_num_chunks(num_chunks_3 as usize));
        for _ in 0..num_chunks_3 {
            s.chunk_boundary_offsets.push(read_u32(r)?);
        }

        s.unpacked_chunk_offsets.reserve(prealloc_num_chunks(num_chunks_3 as usize));
        for _ in 0..num_chunks_3 {
            s.unpacked_chunk_offsets.push(read_u32(r)?);
        }

        // Now the final parts here.
        s.num_chunks = read_u32(r)?;

        if s.num_chunks != num_chunks_2 {
            return Err(CoreError::MalformedData(
                "Xorb Invalid: inconsistent num_chunks between metadata and hashes section.".to_string(),
            ));
        }

        s.hashes_section_offset_from_end = read_u32(r)?;
        s.boundary_section_offset_from_end = read_u32(r)?;

        read_bytes(r, &mut s._nonce_buffer)?;

        let end_byte_offset = r.reader_bytes();

        if end_byte_offset - hash_section_begin_byte_offset != s.hashes_section_offset_from_end as usize {
            return Err(CoreError::MalformedData(
                "Xorb Invalid: incorrect hashes_section_offset_from_end.".to_string(),
            ));
        }

        if end_byte_offset - boundary_section_begin_byte_offset != s.boundary_section_offset_from_end as usize {
            return Err(CoreError::MalformedData(
                "Xorb Invalid: incorrect boundary_section_offset_from_end.".to_string(),
            ));
        }

        Ok((s, r.reader_bytes() as u32))
    }

    /// Construct XorbObjectInfo object from Reader + Seek.
    ///
    /// Expects metadata struct is found at end of Reader, written out in struct order.
    pub fn deserialize_only_boundaries_section<R: Read + Seek>(reader: &mut R) -> Result<(Self, u32), CoreError> {
        let mut s = Self::default();

        // info_length + size of _nonce_buffer + size of u32 for offset field
        let offset_to_boundary_section_offset =
            size_of::<u32>() + size_of_val(&s._nonce_buffer) + size_of_val(&s.boundary_section_offset_from_end);
        reader.seek(SeekFrom::End(-(offset_to_boundary_section_offset as i64)))?;
        let mut boundary_section_offset_from_end = read_u32(reader)?;

        // add 4 bytes to offset from info_length at the end
        boundary_section_offset_from_end += size_of::<u32>() as u32;
        reader.seek(SeekFrom::End(-(boundary_section_offset_from_end as i64)))?;

        let mut counting_reader = countio::Counter::new(reader);
        let r = &mut counting_reader;

        //////////////////////////////////////////////////////////////////////////////////////////////
        // Boundary Section (Foot).

        read_bytes(r, &mut s.ident_boundary_section)?;

        if s.ident_boundary_section != XORB_OBJECT_FORMAT_IDENT_BOUNDARIES {
            return Err(CoreError::MalformedData("Xorb Invalid Ident for Boundary Metadata Section".to_string()));
        }

        s.boundaries_version = read_u8(r)?;

        if s.boundaries_version != XORB_OBJECT_FORMAT_BOUNDARIES_VERSION {
            return Err(CoreError::MalformedData(
                "Xorb Invalid Format Version for Boundaries Metadata Section".to_string(),
            ));
        }

        let num_chunks_boundaries_section = read_u32(r)?;

        s.chunk_boundary_offsets.resize(num_chunks_boundaries_section as usize, 0);
        read_u32s(r, &mut s.chunk_boundary_offsets)?;

        s.unpacked_chunk_offsets.resize(num_chunks_boundaries_section as usize, 0);
        read_u32s(r, &mut s.unpacked_chunk_offsets)?;

        // Now the final parts here.
        s.num_chunks = read_u32(r)?;

        if s.num_chunks != num_chunks_boundaries_section {
            return Err(CoreError::MalformedData(
                "Xorb Invalid: inconsistent num_chunks between metadata and hashes section.".to_string(),
            ));
        }

        s.hashes_section_offset_from_end = read_u32(r)?;
        s.boundary_section_offset_from_end = read_u32(r)?;

        read_bytes(r, &mut s._nonce_buffer)?;

        let end_byte_offset = r.reader_bytes();

        if end_byte_offset != s.boundary_section_offset_from_end as usize {
            return Err(CoreError::MalformedData(
                "Xorb Invalid: incorrect boundary_section_offset_from_end.".to_string(),
            ));
        }

        debug_assert!(s.chunk_hashes.is_empty());

        Ok((s, r.reader_bytes() as u32))
    }

    #[cfg(not(target_family = "wasm"))]
    pub async fn deserialize_async_v1<R: futures::io::AsyncRead + Unpin>(
        reader: &mut R,
    ) -> Result<(Self, u32), CoreError> {
        // already read 8 bytes (ident + version)
        let total_bytes_read: u32 = (size_of::<XorbObjectIdent>() + size_of::<u8>()) as u32;

        let mut counting_reader = countio::Counter::new(reader);
        let r = &mut counting_reader;

        // ident and version have been read already above
        let mut s = Self {
            ident: XORB_OBJECT_FORMAT_IDENT,
            version: XORB_OBJECT_FORMAT_VERSION,
            xorb_hash: read_hash_async(r).await?,
            ..Default::default()
        };

        //////////////////////////////////////////////////////////////////////////////////////////////
        // Hash section

        let hash_section_begin_byte_offset = r.reader_bytes();

        read_bytes_async(r, &mut s.ident_hash_section).await?;

        if s.ident_hash_section != XORB_OBJECT_FORMAT_IDENT_HASHES {
            return Err(CoreError::MalformedData("Xorb Invalid Ident for Hash Metadata Section".to_string()));
        }

        s.hashes_version = read_u8_async(r).await?;

        if s.hashes_version != XORB_OBJECT_FORMAT_HASHES_VERSION {
            return Err(CoreError::MalformedData("Xorb Invalid Format Version for Hash Metadata Section".to_string()));
        }

        let num_chunks_2 = read_u32_async(r).await?;

        // Read in the hashes.
        s.chunk_hashes.reserve(prealloc_num_chunks(num_chunks_2 as usize));
        for _ in 0..num_chunks_2 {
            s.chunk_hashes.push(read_hash_async(r).await?);
        }

        //////////////////////////////////////////////////////////////////////////////////////////////
        // Boundary Section (Foot).

        let boundary_section_begin_byte_offset = r.reader_bytes();

        read_bytes_async(r, &mut s.ident_boundary_section).await?;

        if s.ident_boundary_section != XORB_OBJECT_FORMAT_IDENT_BOUNDARIES {
            return Err(CoreError::MalformedData("Xorb Invalid Ident for Boundary Metadata Section".to_string()));
        }

        s.boundaries_version = read_u8_async(r).await?;

        if s.boundaries_version != XORB_OBJECT_FORMAT_BOUNDARIES_VERSION {
            return Err(CoreError::MalformedData(
                "Xorb Invalid Format Version for Boundaries Metadata Section".to_string(),
            ));
        }

        let num_chunks_3 = read_u32_async(r).await?;

        if num_chunks_2 != num_chunks_3 {
            return Err(CoreError::MalformedData(
                "Xorb Invalid: inconsistent num_chunks between hashes and boundaries section.".to_string(),
            ));
        }

        s.chunk_boundary_offsets.reserve(prealloc_num_chunks(num_chunks_3 as usize));
        for _ in 0..num_chunks_3 {
            s.chunk_boundary_offsets.push(read_u32_async(r).await?);
        }

        s.unpacked_chunk_offsets.reserve(prealloc_num_chunks(num_chunks_3 as usize));
        for _ in 0..num_chunks_3 {
            s.unpacked_chunk_offsets.push(read_u32_async(r).await?);
        }

        s.num_chunks = read_u32_async(r).await?;

        if s.num_chunks != num_chunks_2 {
            return Err(CoreError::MalformedData(
                "Xorb Invalid: inconsistent num_chunks between metadata and hashes section.".to_string(),
            ));
        }

        s.hashes_section_offset_from_end = read_u32_async(r).await?;
        s.boundary_section_offset_from_end = read_u32_async(r).await?;

        read_bytes_async(r, &mut s._nonce_buffer).await?;

        let end_byte_offset = r.reader_bytes();

        if end_byte_offset - hash_section_begin_byte_offset != s.hashes_section_offset_from_end as usize {
            return Err(CoreError::MalformedData(
                "Xorb Invalid: incorrect hashes_section_offset_from_end.".to_string(),
            ));
        }

        if end_byte_offset - boundary_section_begin_byte_offset != s.boundary_section_offset_from_end as usize {
            return Err(CoreError::MalformedData(
                "Xorb Invalid: incorrect boundary_section_offset_from_end.".to_string(),
            ));
        }

        Ok((s, r.reader_bytes() as u32 + total_bytes_read))
    }
    /// Construct XorbObjectInfo object from AsyncRead.
    /// assumes that the ident and version have already been read and verified.
    ///
    /// verifies that the length of the footer data matches the length field at the very end of the buffer
    #[cfg(not(target_family = "wasm"))]
    pub async fn deserialize_async<R: futures::io::AsyncRead + Unpin>(
        reader: &mut R,
        version: u8,
    ) -> Result<(Self, u32), CoreError> {
        if version == 0 {
            let (s, n) = XorbObjectInfoV0::deserialize_async(reader, 0).await?;
            // we don't have the missing info (unpacked_chunk_offsets), it's OK
            Ok((Self::from_v0(s), n))
        } else if version == 1 {
            Self::deserialize_async_v1(reader).await
        } else {
            Err(CoreError::MalformedData(format!(
                "Xorb Format Error: Version {version} not supported by this code version."
            )))
        }
    }

    pub fn from_v0(src: XorbObjectInfoV0) -> Self {
        // Fill in all the appropriate fields from the V0 version.
        let mut s = Self {
            ident: src.ident,
            version: XORB_OBJECT_FORMAT_VERSION,
            xorb_hash: src.xorb_hash,
            ident_hash_section: XORB_OBJECT_FORMAT_IDENT_HASHES,
            hashes_version: XORB_OBJECT_FORMAT_HASHES_VERSION,
            chunk_hashes: src.chunk_hashes,
            ident_boundary_section: XORB_OBJECT_FORMAT_IDENT_BOUNDARIES,
            boundaries_version: XORB_OBJECT_FORMAT_BOUNDARIES_VERSION_NO_UNPACKED_INFO,
            chunk_boundary_offsets: src.chunk_boundary_offsets,
            unpacked_chunk_offsets: Vec::new(),
            num_chunks: src.num_chunks,
            hashes_section_offset_from_end: 0,
            boundary_section_offset_from_end: 0,
            _nonce_buffer: src._buffer,
        };

        s.fill_in_boundary_offsets();
        s
    }

    pub fn from_v0_with_unpacked_chunk_offsets(src: XorbObjectInfoV0, unpacked_chunk_offsets: Vec<u32>) -> Self {
        if unpacked_chunk_offsets.len() != src.chunk_boundary_offsets.len() {
            warn!(
                "unpacked_chunk_offsets len ({}) does not match src chunk_boundary_offsets len ({})",
                unpacked_chunk_offsets.len(),
                src.chunk_boundary_offsets.len()
            );
        }
        // Fill in all the appropriate fields from the V0 version.
        let mut s = Self {
            ident: src.ident,
            version: 1,
            xorb_hash: src.xorb_hash,
            ident_hash_section: XORB_OBJECT_FORMAT_IDENT_HASHES,
            hashes_version: XORB_OBJECT_FORMAT_HASHES_VERSION,
            chunk_hashes: src.chunk_hashes,
            ident_boundary_section: XORB_OBJECT_FORMAT_IDENT_BOUNDARIES,
            boundaries_version: XORB_OBJECT_FORMAT_BOUNDARIES_VERSION,
            chunk_boundary_offsets: src.chunk_boundary_offsets,
            unpacked_chunk_offsets,
            num_chunks: src.num_chunks,
            hashes_section_offset_from_end: 0,
            boundary_section_offset_from_end: 0,
            _nonce_buffer: Default::default(),
        };

        s.fill_in_boundary_offsets();
        s
    }

    pub fn fill_in_boundary_offsets(&mut self) {
        self.boundary_section_offset_from_end = (size_of_val(&self.ident_boundary_section)
            + size_of_val(&self.boundaries_version)
            + size_of::<u32>() // num_chunks_3
            + self.chunk_boundary_offsets.len() * size_of::<u32>()
            + self.unpacked_chunk_offsets.len() * size_of::<u32>()
            + size_of_val(&self.num_chunks)
            + size_of_val(&self.hashes_section_offset_from_end)
            + size_of_val(&self.boundary_section_offset_from_end)
            + size_of_val(&self._nonce_buffer)) as u32;

        self.hashes_section_offset_from_end = (size_of_val(&self.ident_hash_section)
            + size_of_val(&self.hashes_version)
            + size_of::<u32>() // num_chunks_2
            + self.chunk_hashes.len() * size_of::<MerkleHash>()) as u32
            + self.boundary_section_offset_from_end;
    }

    pub fn has_chunk_hashes(&self) -> bool {
        !self.chunk_hashes.is_empty()
    }
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize)]
/// XORB: 16MB data block for storing chunks.
///
/// Has Info footer, and a set of functions that interact directly with XORB.
///
/// Physical layout of this object is as follows:
/// [START OF XORB]
/// <CHUNK 0>
/// <CHUNK 1>
/// <..>
/// <CHUNK N>
/// <XorbObjectInfo>
/// XorbObjectInfo length: u32
/// [END OF XORB]
pub struct XorbObject {
    /// XorbObjectInfo block see [XorbObjectInfo] for details.
    pub info: XorbObjectInfoV1,

    /// Length of entire info block.
    ///
    /// This is required to be at the end of the XorbObject, so readers can read the
    /// final 4 bytes and know the full length of the info block.
    pub info_length: u32,
}

impl Default for XorbObject {
    fn default() -> Self {
        Self {
            info: Default::default(),
            info_length: XORB_OBJECT_INFO_DEFAULT_LENGTH,
        }
    }
}

impl XorbObject {
    /// Deserializes only the info length field of the footer to tell the user how many bytes
    /// make up the info portion of the xorb.
    ///
    /// Assumes reader has at least size_of::<u32>() bytes, otherwise returns an error.
    pub fn get_info_length<R: Read + Seek>(reader: &mut R) -> Result<u32, CoreError> {
        // Go to end of Reader and get length, then jump back to it, and read sequentially
        // read last 4 bytes to get length
        reader.seek(SeekFrom::End(-(size_of::<u32>() as i64)))?;

        let mut info_length = [0u8; 4];
        reader.read_exact(&mut info_length)?;
        let info_length = u32::from_le_bytes(info_length);
        Ok(info_length)
    }

    /// Deserialize the XorbObjectInfo struct, the metadata for this Xorb.
    ///
    /// This allows the XorbObject to be partially constructed, allowing for range reads inside the XorbObject.
    pub fn deserialize<R: Read + Seek>(reader: &mut R) -> Result<Self, CoreError> {
        let info_length = Self::get_info_length(reader)?;

        // now seek back that many bytes + size of length (u32) and read sequentially.
        reader.seek(SeekFrom::End(-(size_of::<u32>() as i64 + info_length as i64)))?;

        let (info, total_bytes_read) = XorbObjectInfoV1::deserialize(reader)?;

        // validate that info_length matches what we read off of header
        if total_bytes_read != info_length {
            return Err(CoreError::MalformedData("Xorb Info Format Error".to_string()));
        }

        Ok(Self { info, info_length })
    }

    /// Construct XorbObject object from AsyncRead.
    /// assumes that the ident and version have already been read and verified.
    #[cfg(not(target_family = "wasm"))]
    pub async fn deserialize_async<R: futures::io::AsyncRead + Unpin>(
        reader: &mut R,
        version: u8,
    ) -> Result<Self, CoreError> {
        let (info, total_bytes_read) = XorbObjectInfoV1::deserialize_async(reader, version).await?;

        let mut info_length_buf = [0u8; size_of::<u32>()];
        // not using read_bytes since we do not want to count these bytes in total_bytes_read
        // the info_length u32 is not counted in its value
        reader.read_exact(&mut info_length_buf).await?;
        let info_length = u32::from_le_bytes(info_length_buf);

        if info_length != total_bytes_read {
            return Err(CoreError::MalformedData("Xorb Info Format Error".to_string()));
        }

        // verify we've read to the end
        if reader.read(&mut [0u8; 8]).await? != 0 {
            return Err(CoreError::MalformedData(
                "Xorb Reader has content past the end of serialized xorb".to_string(),
            ));
        }

        Ok(Self { info, info_length })
    }

    pub fn serialize_given_info<W: Write>(w: &mut W, info: XorbObjectInfoV1) -> Result<(Self, usize), CoreError> {
        let mut total_written_bytes: usize = 0;
        let info_length = info.serialize(w)? as u32;
        total_written_bytes += info_length as usize;
        write_u32(w, info_length)?;
        total_written_bytes += size_of::<u32>();

        let xorb_obj = Self { info, info_length };

        debug_assert_eq!(xorb_obj.info_length, info_length);
        debug_assert_eq!(xorb_obj.info_length as usize, xorb_obj.info.serialized_length());

        Ok((xorb_obj, total_written_bytes))
    }

    pub fn from_info(info: XorbObjectInfoV1) -> Self {
        let info_length = info.serialized_length() as u32;
        Self { info, info_length }
    }

    /// Overwrite the uniqueness nonce inside an already-serialized `XorbObject`, leaving every other
    /// byte — chunk data, footer fields, and the trailing `info_length` — untouched. The nonce is
    /// excluded from the xorb hash, so this does not change the object's content hash; it only
    /// changes the serialized bytes, so two otherwise byte-identical xorbs can be made to serialize
    /// to distinct byte streams.
    ///
    /// Both `XorbObjectInfoV0` and `XorbObjectInfoV1` footers end with the
    /// `XORB_OBJECT_FORMAT_FOOTER_BUFFER_LEN`-byte buffer followed by the 4-byte `info_length`. The
    /// nonce occupies the leading `XORB_OBJECT_FORMAT_NONCE_LEN` bytes of that buffer; the remaining
    /// reserved bytes (and the `info_length`) are left untouched. The `info_length` is validated
    /// first; an implausible value or an undersized buffer yields an error rather than corrupting
    /// non-xorb bytes.
    pub fn overwrite_uniqueness_nonce(
        serialized: &mut [u8],
        nonce: [u8; XORB_OBJECT_FORMAT_NONCE_LEN],
    ) -> Result<(), CoreError> {
        let len = serialized.len();
        let trailer = size_of::<u32>(); // trailing info_length

        if len < XORB_OBJECT_FORMAT_FOOTER_BUFFER_LEN + trailer {
            return Err(CoreError::MalformedData(
                "serialized xorb too short to contain a uniqueness nonce".to_string(),
            ));
        }

        let info_length =
            u32::from_le_bytes(serialized[len - trailer..].try_into().expect("slice is exactly 4 bytes")) as usize;
        // The footer occupies [len - trailer - info_length, len - trailer) and ends with the
        // nonce buffer. Reject lengths that can't hold it or that overrun the object.
        if info_length < XORB_OBJECT_FORMAT_FOOTER_BUFFER_LEN || info_length + trailer > len {
            return Err(CoreError::MalformedData(
                "serialized xorb has an implausible info_length; refusing to write uniqueness nonce".to_string(),
            ));
        }

        // The nonce occupies the leading bytes of the footer buffer; reserved bytes after it are
        // left as-is so they survive a refresh.
        let nonce_start = len - trailer - XORB_OBJECT_FORMAT_FOOTER_BUFFER_LEN;
        serialized[nonce_start..nonce_start + XORB_OBJECT_FORMAT_NONCE_LEN].copy_from_slice(&nonce);
        Ok(())
    }

    /// Validate XorbObject.
    /// Verifies each chunk is valid and correctly represented in XorbObjectInfo, along with
    /// recomputing the hash and validating it matches XorbObjectInfo.
    ///
    /// Returns Ok(Some(xorb object)) if recomputed hash matches what is passed in.
    pub fn validate_xorb_object<R: Read + Seek>(
        reader: &mut R,
        hash: &MerkleHash,
    ) -> Result<Option<XorbObject>, CoreError> {
        // 1. deserialize to get Info
        // Errors can occur if either
        // - the object doesn't have at least 4 bytes for the "info_length";
        // - the object doesn't have enough bytes as claimed by "info_length";
        // - the object info format is incorrect (e.g. ident mismatch);
        // and we should reject instead of propagating the error.

        let Some(xorb) = XorbObject::deserialize(reader).ok_for_format_error()? else {
            return Ok(None);
        };

        // 2. walk chunks from Info
        let mut hash_chunks = Vec::new();
        let mut cumulative_compressed_length: u32 = 0;
        let mut unpacked_chunk_offset = 0;

        let mut start_offset = 0;
        // Validate each chunk: iterate chunks, deserialize chunk, compare stored hash with
        // computed hash, store chunk hashes for xorb_hash validation
        for idx in 0..xorb.info.num_chunks {
            // deserialize each chunk
            reader.seek(SeekFrom::Start(start_offset as u64))?;
            // Reject if chunk is corrupted
            let Some((data, compressed_chunk_length, chunk_uncompressed_length)) =
                deserialize_chunk(reader).ok_for_format_error()?
            else {
                return Ok(None);
            };

            let chunk_hash = crate::merklehash::compute_data_hash(&data);
            hash_chunks.push((chunk_hash, chunk_uncompressed_length as u64));

            cumulative_compressed_length += compressed_chunk_length as u32;
            unpacked_chunk_offset += chunk_uncompressed_length;

            // verify chunk hash
            if *xorb.info.chunk_hashes.get(idx as usize).unwrap() != chunk_hash {
                warn!("XORB Validation: Chunk hash does not match Info object.");
                return Ok(None);
            }

            let boundary = *xorb.info.chunk_boundary_offsets.get(idx as usize).unwrap();

            // verify that xorb.chunk[n].len + 1 == xorb.chunk_boundary_offsets[n]
            if (start_offset + compressed_chunk_length as u32) != boundary {
                warn!("XORB Validation: Chunk boundary byte index does not match Info object.");
                return Ok(None);
            }

            // set start offset of next chunk as the boundary of the current chunk
            start_offset = boundary;

            // verify unpacked chunk offsets
            if xorb.info.boundaries_version == XORB_OBJECT_FORMAT_BOUNDARIES_VERSION
                && unpacked_chunk_offset != *xorb.info.unpacked_chunk_offsets.get(idx as usize).unwrap()
            {
                warn!("XORB Validation: Chunk unpacked byte offset does not match Info object.");
                return Ok(None);
            }
        }

        // validate that Info/footer begins immediately after final content xorb.
        // end of for loop completes the content chunks, now should be able to deserialize an Info directly
        let cur_position = reader.stream_position()? as u32;
        let expected_position = cumulative_compressed_length;
        let expected_from_end_position =
            reader.seek(SeekFrom::End(0))? as u32 - xorb.info_length - size_of::<u32>() as u32;
        if cur_position != expected_position || cur_position != expected_from_end_position {
            warn!("XORB Validation: Content bytes after known chunks in Info object.");
            return Ok(None);
        }

        // 4. combine hashes to get full xorb hash, compare to provided
        let xorb_hash = crate::merklehash::xorb_hash(&hash_chunks);

        if xorb_hash != *hash || xorb_hash != xorb.info.xorb_hash {
            warn!("XORB Validation: Computed hash does not match provided hash or Info hash.");
            return Ok(None);
        }

        Ok(Some(xorb))
    }

    /// Generate a hash for securing a chunk range.
    ///
    /// chunk_start_index, chunk_end_index: indices for chunks in XorbObject.
    /// The indices should be [start, end) - meaning start is inclusive and end is exclusive.
    /// Ex. For specifying the 1st chunk: chunk_start_index: 0, chunk_end_index: 1
    ///
    /// key: additional key incorporated into generating hash.
    ///
    /// This hash ensures validity of the knowledge of chunks, since ranges are public,
    /// this ensures that only users that actually have access to chunks can claim them
    /// in a file reconstruction entry.
    pub fn generate_chunk_range_hash(
        &self,
        chunk_start_index: u32,
        chunk_end_index: u32,
    ) -> Result<DataHash, CoreError> {
        self.validate_xorb_object_info()?;

        if chunk_end_index <= chunk_start_index || chunk_end_index > self.info.num_chunks {
            return Err(CoreError::InvalidArguments);
        }

        // Collect relevant hashes
        let range_hashes = self.info.chunk_hashes[chunk_start_index as usize..chunk_end_index as usize].as_ref();

        Ok(range_hash_from_chunks(range_hashes))
    }

    /// Return end offset of all physical chunk contents (byte index at the beginning of footer)
    pub fn get_contents_length(&self) -> Result<u32, CoreError> {
        self.validate_xorb_object_info()?;
        match self.info.chunk_boundary_offsets.last() {
            Some(c) => Ok(*c),
            None => Err(CoreError::MalformedData("Cannot retrieve content length".to_string())),
        }
    }

    /// Get range of content bytes uncompressed from Xorb.
    ///
    /// start and end are byte indices into the physical layout of a xorb.
    ///
    /// The start and end parameters are required to align with chunk boundaries.
    fn get_range<R: Read + Seek>(&self, reader: &mut R, byte_start: u32, byte_end: u32) -> Result<Vec<u8>, CoreError> {
        if byte_end < byte_start {
            return Err(CoreError::InvalidRange);
        }

        self.validate_xorb_object_info()?;

        // make sure the end of the range is within the bounds of the xorb
        let end = min(byte_end, self.get_contents_length()?);

        // read chunk bytes
        let mut chunk_data = vec![0u8; (end - byte_start) as usize];
        reader.seek(SeekFrom::Start(byte_start as u64))?;
        reader.read_exact(&mut chunk_data)?;

        // build up result vector by processing these chunks
        let chunk_contents = self.get_chunk_contents(&chunk_data)?;
        Ok(chunk_contents)
    }

    /// Get all the content bytes from a Xorb
    pub fn get_all_bytes<R: Read + Seek>(&self, reader: &mut R) -> Result<Vec<u8>, CoreError> {
        self.validate_xorb_object_info()?;
        self.get_range(reader, 0, self.get_contents_length()?)
    }

    /// Convenient function to get content bytes by chunk range, mainly for internal testing
    pub fn get_bytes_by_chunk_range<R: Read + Seek>(
        &self,
        reader: &mut R,
        chunk_index_start: u32,
        chunk_index_end: u32,
    ) -> Result<Vec<u8>, CoreError> {
        let (byte_start, byte_end) = self.get_byte_offset(chunk_index_start, chunk_index_end)?;

        self.get_range(reader, byte_start, byte_end)
    }

    /// Assumes chunk_data is 1+ complete chunks. Processes them sequentially and returns them as Vec<u8>.
    fn get_chunk_contents(&self, chunk_data: &[u8]) -> Result<Vec<u8>, CoreError> {
        // walk chunk_data, deserialize into Chunks, and then get_bytes() from each of them.
        let mut reader = Cursor::new(chunk_data);
        let mut res = Vec::<u8>::new();

        while reader.has_remaining() {
            let (data, _, _) = deserialize_chunk(&mut reader)?;
            res.extend_from_slice(&data);
        }
        Ok(res)
    }

    /// Helper function to translate a range of chunk indices to physical byte offset range.
    pub fn get_byte_offset(&self, chunk_index_start: u32, chunk_index_end: u32) -> Result<(u32, u32), CoreError> {
        self.validate_xorb_object_info()?;
        if chunk_index_end <= chunk_index_start || chunk_index_end > self.info.num_chunks {
            return Err(CoreError::InvalidArguments);
        }

        let byte_offset_start = match chunk_index_start {
            0 => 0,
            _ => self.info.chunk_boundary_offsets[chunk_index_start as usize - 1],
        };
        let byte_offset_end = self.info.chunk_boundary_offsets[chunk_index_end as usize - 1];

        Ok((byte_offset_start, byte_offset_end))
    }

    /// given a valid chunk_index, returns the uncompressed chunk length for the chunk
    /// at the given index, chunk_index must be less than the number of chunks in the xorb
    pub fn uncompressed_chunk_length(&self, chunk_index: u32) -> Result<u32, CoreError> {
        self.validate_xorb_object_info()?;
        let chunk_index = chunk_index as usize;
        if chunk_index >= self.info.unpacked_chunk_offsets.len() {
            return Err(CoreError::InvalidArguments);
        }
        let cumulative_sum = self.info.unpacked_chunk_offsets[chunk_index];
        let before = match chunk_index {
            0 => 0,
            _ => self.info.unpacked_chunk_offsets[chunk_index - 1],
        };
        Ok(cumulative_sum - before)
    }

    /// given a valid start and end, returns the uncompressed end-exclusive range length
    /// meaning the length of the chunk range [chunk_index_start, chunk_index_end)
    /// the following conditions must be valid:
    ///     chunk_index_start <= chunk_index_end &&
    ///     chunk_index_end <= num_chunks &&
    ///     chunk_index_start < num_chunks
    pub fn uncompressed_range_length(&self, chunk_index_start: u32, chunk_index_end: u32) -> Result<u32, CoreError> {
        self.validate_xorb_object_info()?;
        if chunk_index_start > chunk_index_end
            || chunk_index_end > self.info.num_chunks
            || chunk_index_start >= self.info.num_chunks
        {
            return Err(CoreError::InvalidArguments);
        }

        // this check is important if chunk_index_end is 0
        if chunk_index_start == chunk_index_end {
            return Ok(0);
        }

        let before_start = match chunk_index_start {
            0 => 0,
            _ => self.info.unpacked_chunk_offsets[chunk_index_start as usize - 1],
        };
        let incl_end = self.info.unpacked_chunk_offsets[chunk_index_end as usize - 1];
        Ok(incl_end - before_start)
    }

    /// Returns (chunk_hash, uncompressed_size) pairs for chunks in [start, end).
    pub fn chunk_hash_sizes(&self, start: u32, end: u32) -> Result<ChunkHashList, CoreError> {
        self.validate_xorb_object_info()?;
        if end > self.info.num_chunks || start > end {
            return Err(CoreError::InvalidArguments);
        }
        (start..end)
            .map(|i| {
                let hash = self.info.chunk_hashes[i as usize];
                let size = self.uncompressed_chunk_length(i)? as u64;
                Ok((hash, size))
            })
            .collect()
    }

    /// Helper method to verify that info object is complete
    fn validate_xorb_object_info(&self) -> Result<(), CoreError> {
        if self.info.num_chunks == 0 {
            return Err(CoreError::MalformedData("Invalid XorbObjectInfo, no chunks in XorbObject.".to_string()));
        }

        if self.info.num_chunks != self.info.chunk_boundary_offsets.len() as u32
            || self.info.num_chunks != self.info.chunk_hashes.len() as u32
            || (self.info.boundaries_version == XORB_OBJECT_FORMAT_BOUNDARIES_VERSION
                && self.info.num_chunks != self.info.unpacked_chunk_offsets.len() as u32)
        {
            return Err(CoreError::MalformedData(
                "Invalid XorbObjectInfo, num chunks not matching boundaries or hashes.".to_string(),
            ));
        }

        if self.info.xorb_hash == MerkleHash::default() {
            return Err(CoreError::MalformedData("Invalid XorbObjectInfo, Missing xorb_hash.".to_string()));
        }

        Ok(())
    }
}

/// The most threads used to compress the chunks of one xorb.  Several files can be compressing xorbs at once, so this
/// stays small.
const MAX_COMPRESSION_THREADS: usize = 4;

/// The least amount of chunk data worth handing to another thread.
const MIN_BYTES_PER_COMPRESSION_THREAD: usize = 1024 * 1024;

/// Serializes the chunks back to back, compressing on several threads if there is enough data.  Returns the
/// serialized chunks, with capacity for `extra_capacity` more bytes, and the offset at which each one ends.
fn serialize_chunks(
    chunks: &[Bytes],
    schemes: &[CompressionScheme],
    extra_capacity: usize,
) -> Result<(Vec<u8>, Vec<u32>), CoreError> {
    debug_assert_eq!(chunks.len(), schemes.len());

    // A chunk that doesn't compress is stored as is, so this is the most space a run of chunks can take.
    let max_serialized_len =
        |chunks: &[Bytes]| -> usize { chunks.iter().map(|c| size_of::<XorbChunkHeader>() + c.len()).sum() };

    let serialize_run = |chunks: &[Bytes], schemes: &[CompressionScheme], mut out: &mut [u8]| {
        std::iter::zip(chunks, schemes)
            .map(|(chunk, &scheme)| serialize_chunk(chunk, &mut out, scheme))
            .collect::<Result<Vec<usize>, CoreError>>()
    };

    let max_len = max_serialized_len(chunks);

    // On wasm the available parallelism is unknown, so everything runs on the current thread.
    let num_threads = std::thread::available_parallelism()
        .map_or(1, NonZeroUsize::get)
        .min(MAX_COMPRESSION_THREADS)
        .min(max_len / MIN_BYTES_PER_COMPRESSION_THREAD)
        .max(1);
    let run_len = chunks.len().div_ceil(num_threads).max(1);

    // Each run is written to its own region, large enough for the worst case.
    let mut serialized = vec![0u8; max_len + extra_capacity];

    let runs = std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(num_threads);
        let mut remaining = &mut serialized[..];

        for (chunks, schemes) in std::iter::zip(chunks.chunks(run_len), schemes.chunks(run_len)) {
            let region_len = max_serialized_len(chunks);
            let (region, rest) = remaining.split_at_mut(region_len);
            remaining = rest;

            if num_threads == 1 {
                return Ok(vec![(region_len, serialize_run(chunks, schemes, region)?)]);
            }
            handles.push((region_len, scope.spawn(move || serialize_run(chunks, schemes, region))));
        }

        handles
            .into_iter()
            .map(|(region_len, handle)| Ok((region_len, handle.join().expect("chunk compression panicked")?)))
            .collect::<Result<Vec<_>, CoreError>>()
    })?;

    // Close the gaps between the regions.
    let mut chunk_boundary_offsets = Vec::with_capacity(chunks.len());
    let mut region_start = 0;
    let mut serialized_len = 0;
    for (region_len, chunk_lens) in runs {
        let run_start = serialized_len;
        for chunk_len in chunk_lens {
            serialized_len += chunk_len;
            chunk_boundary_offsets.push(serialized_len as u32);
        }
        serialized.copy_within(region_start..region_start + (serialized_len - run_start), run_start);
        region_start += region_len;
    }
    serialized.truncate(serialized_len);

    Ok((serialized, chunk_boundary_offsets))
}

/// A convenience struct that holds the raw information for the upload path.
pub struct SerializedXorbObject {
    /// The serialized data and header; can be uploaded as a blob.
    pub serialized_data: Vec<u8>,

    /// The xorb hash
    pub hash: MerkleHash,

    /// Number of bytes before compression; to be used for progress reporting.  
    pub raw_num_bytes: u64,

    /// For logging
    pub num_chunks: usize,

    pub footer_start: Option<u64>,
}

impl SerializedXorbObject {
    /// Builds the xorb from raw xorb data.
    ///
    /// The compression scheme is determined by `compression_policy`:
    /// auto-detect (default) or an explicit scheme (none, lz4, bg4-lz4).
    pub fn from_xorb(
        xorb: RawXorbData,
        serialize_footer: bool,
        compression_policy: &str,
        compression_scheme_retest_interval: usize,
    ) -> Result<Self, CoreError> {
        let compression_scheme: CompressionScheme = compression_policy.parse()?;
        Self::from_xorb_with_compression(xorb, compression_scheme, serialize_footer, compression_scheme_retest_interval)
    }

    /// Builds the xorb from raw xorb data with an explicit compression scheme override.
    pub fn from_xorb_with_compression(
        xorb: RawXorbData,
        compression_scheme: CompressionScheme,
        serialize_footer: bool,
        compression_scheme_retest_interval: usize,
    ) -> Result<Self, CoreError> {
        let mut xorb_object_info = XorbObjectInfoV1::default();

        let hash = xorb.hash();
        xorb_object_info.xorb_hash = hash;
        let raw_num_bytes = xorb.num_bytes() as u64;
        let num_chunks = xorb.data.len();

        let chunks_and_boundaries = xorb.xorb_info.chunks_and_boundaries();

        xorb_object_info.num_chunks = chunks_and_boundaries.len() as u32;
        xorb_object_info.chunk_hashes = chunks_and_boundaries.iter().map(|(hash, _)| *hash).collect();
        xorb_object_info.unpacked_chunk_offsets = chunks_and_boundaries
            .iter()
            .map(|(_, unpacked_chunk_boundary)| *unpacked_chunk_boundary)
            .collect();

        // Set the periodic retesting interval
        let retest_interval = if compression_scheme_retest_interval > 0 {
            compression_scheme_retest_interval
        } else {
            num_chunks
        };

        let mut chunk_schemes = vec![compression_scheme; num_chunks];

        if compression_scheme == CompressionScheme::Auto && num_chunks != 0 {
            debug_assert!(xorb.file_boundaries.is_sorted());
            debug_assert_ge!(xorb.file_boundaries.len(), 0);
            debug_assert_lt!(*xorb.file_boundaries.last().unwrap(), xorb.data.len());

            for (f_idx, &start_idx) in xorb.file_boundaries.iter().enumerate() {
                let end_idx = *xorb.file_boundaries.get(f_idx + 1).unwrap_or(&num_chunks);

                let mut s_idx = start_idx;
                while s_idx < end_idx {
                    let n_idx = (s_idx + retest_interval).min(end_idx);

                    // Choose the compression scheme for this block.
                    let compression_scheme = CompressionScheme::choose_from_data(&xorb.data[s_idx]);
                    debug_assert_ne!(compression_scheme, CompressionScheme::Auto);

                    chunk_schemes[s_idx..n_idx].fill(compression_scheme);
                    s_idx = n_idx;
                }
            }
        }

        // Leave room for the footer after the chunks, so that adding it doesn't reallocate.
        let footer_size_estimate =
            size_of::<XorbObjectInfoV1>() + (32 + 2 * size_of::<u32>() + size_of::<MerkleHash>()) * num_chunks;

        let (mut serialized_data, chunk_boundary_offsets) =
            serialize_chunks(&xorb.data, &chunk_schemes, footer_size_estimate)?;
        xorb_object_info.chunk_boundary_offsets = chunk_boundary_offsets;

        // Fill in the boundary offsets
        xorb_object_info.fill_in_boundary_offsets();

        let mut footer_start = None;
        if serialize_footer {
            // Serialize the XorbObject footer
            footer_start = Some(serialized_data.len() as u64);
            XorbObject::serialize_given_info(&mut serialized_data, xorb_object_info)?;
        }

        Ok(Self {
            serialized_data,
            hash,
            raw_num_bytes,
            num_chunks,
            footer_start,
        })
    }
}

pub mod test_utils {
    use rand::RngExt;
    use xet_runtime::config::XetConfig;

    use super::super::raw_xorb_data::test_utils::raw_xorb_to_vec;
    use super::super::xorb_chunk_format::serialize_chunk;
    use super::*;
    use crate::merklehash::xorb_hash;

    /// The reference version of the code serializing components of a raw xorb object to
    /// a stream.  Replaced by SerializedXorbObject::from_xorb; used here for correctness testing.
    /// returns the serialized XorbObject, the number of bytes written, and the footer start offset.
    pub fn serialize_xorb_to_stream_reference<W: Write + Seek>(
        writer: &mut W,
        hash: &MerkleHash,
        data: &[u8],
        chunk_and_boundaries: &[(MerkleHash, u32)],
        compression_scheme: CompressionScheme,
    ) -> Result<(XorbObject, usize, u64), CoreError> {
        let mut xorb = XorbObject::default();
        xorb.info.xorb_hash = *hash;
        xorb.info.num_chunks = chunk_and_boundaries.len() as u32;
        xorb.info.chunk_boundary_offsets = Vec::with_capacity(xorb.info.num_chunks as usize);
        xorb.info.chunk_hashes = chunk_and_boundaries.iter().map(|(hash, _)| *hash).collect();
        xorb.info.unpacked_chunk_offsets = chunk_and_boundaries
            .iter()
            .map(|(_, unpacked_chunk_boundary)| *unpacked_chunk_boundary)
            .collect();

        let mut total_written_bytes: usize = 0;

        let mut raw_start_idx = 0;
        for boundary in chunk_and_boundaries {
            let chunk_boundary: u32 = boundary.1;

            let chunk_raw_bytes = &data[raw_start_idx as usize..chunk_boundary as usize];

            // now serialize chunk directly to writer (since chunks come first!)
            let chunk_written_bytes = serialize_chunk(chunk_raw_bytes, writer, compression_scheme)?;
            total_written_bytes += chunk_written_bytes;
            xorb.info.chunk_boundary_offsets.push(total_written_bytes as u32);

            // update indexes and onto next chunk
            raw_start_idx = chunk_boundary;
        }

        xorb.info.fill_in_boundary_offsets();

        let footer_start = writer.stream_position()?;

        // now that footer is ready, write out to writer.
        let info_length = xorb.info.serialize(writer)?;
        xorb.info_length = info_length as u32;
        total_written_bytes += info_length;

        writer.write_all(&xorb.info_length.to_le_bytes())?;
        total_written_bytes += size_of::<u32>();

        Ok((xorb, total_written_bytes, footer_start))
    }

    /// Serialize into XORB object from uncompressed data and chunk boundaries.
    /// Assumes correctness from caller: it's the receiver's responsibility to validate a xorb object.
    pub fn serialized_xorb_object_from_components(
        hash: &MerkleHash,
        data: Vec<u8>,
        chunk_and_boundaries: Vec<(MerkleHash, u32)>,
        compression: CompressionScheme,
    ) -> Result<SerializedXorbObject, CoreError> {
        let mut writer = Cursor::new(Vec::new());

        let (_, _, footer_start) =
            serialize_xorb_to_stream_reference(&mut writer, hash, &data, &chunk_and_boundaries, compression)?;

        Ok(SerializedXorbObject {
            serialized_data: writer.into_inner(),
            hash: *hash,
            raw_num_bytes: data.len() as u64,
            num_chunks: chunk_and_boundaries.len(),
            footer_start: Some(footer_start),
        })
    }

    pub fn verify_serialized_xorb_object(
        xorb: &RawXorbData,
        compression_scheme: CompressionScheme,
        xorb_obj: &SerializedXorbObject,
    ) {
        let xorb_hash = xorb.hash();
        let num_chunks = xorb.data.len();

        let chunks_and_boundaries = xorb.xorb_info.chunks_and_boundaries();

        // For testing, check the current serialization method against the older version, byte for byte.
        let mut verification_data = Vec::new();

        // This is the older path;
        let xorb_data = raw_xorb_to_vec(xorb);

        let mut writer = Cursor::new(&mut verification_data);

        let (c, nbytes_trans, footer_start) = serialize_xorb_to_stream_reference(
            &mut writer,
            &xorb_hash,
            &xorb_data,
            &chunks_and_boundaries,
            compression_scheme,
        )
        .unwrap();

        assert_eq!(
            footer_start,
            xorb_obj.serialized_data.len() as u64 - size_of::<u32>() as u64 - c.info_length as u64
        );

        assert_eq!(verification_data.len(), nbytes_trans);

        assert_eq!(xorb_obj.serialized_data, verification_data);

        assert_eq!(xorb_obj.raw_num_bytes, xorb.num_bytes() as u64);

        assert_eq!(xorb_obj.num_chunks, num_chunks);
    }

    pub fn gen_random_bytes(size: u32) -> Vec<u8> {
        let mut rng = rand::rng();
        let mut data = vec![0u8; size as usize];
        rng.fill(&mut data[..]);
        data
    }

    #[derive(Debug, Clone, Copy)]
    pub enum ChunkSize {
        Random(u32, u32),
        Fixed(u32),
    }

    impl std::fmt::Display for ChunkSize {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            match self {
                ChunkSize::Random(a, b) => write!(f, "[{a}, {b}]"),
                ChunkSize::Fixed(a) => write!(f, "{a}"),
            }
        }
    }

    pub fn build_raw_xorb(num_chunks: u32, chunk_size: ChunkSize) -> RawXorbData {
        let mut chunks: Vec<super::super::Chunk> = Vec::with_capacity(num_chunks as usize);

        for _idx in 0..num_chunks {
            let chunk_size: u32 = match chunk_size {
                ChunkSize::Random(a, b) => {
                    let mut rng = rand::rng();
                    rng.random_range(a..=b)
                },
                ChunkSize::Fixed(size) => size,
            };
            let bytes = gen_random_bytes(chunk_size);

            let chunk_hash = crate::merklehash::compute_data_hash(&bytes);

            chunks.push(super::super::Chunk {
                hash: chunk_hash,
                data: bytes.into(),
            });
        }

        RawXorbData::from_chunks(&chunks, vec![0])

        // Now, validate that this is actually the same
    }

    pub fn build_and_verify_xorb_object(
        xorb: RawXorbData,
        compression_scheme: CompressionScheme,
    ) -> SerializedXorbObject {
        let retest = XetConfig::new().xorb.compression_scheme_retest_interval;
        let xorb_obj =
            SerializedXorbObject::from_xorb_with_compression(xorb.clone(), compression_scheme, true, retest).unwrap();

        verify_serialized_xorb_object(&xorb, compression_scheme, &xorb_obj);

        xorb_obj
    }

    /// Utility test method for creating a xorb object
    /// Returns (XorbObject, chunks serialized, raw data, raw data chunk hash and boundaries)
    #[allow(clippy::type_complexity)]
    pub fn build_xorb_object(
        num_chunks: u32,
        chunk_size: ChunkSize,
        compression_scheme: CompressionScheme,
    ) -> (XorbObject, Vec<u8>, Vec<u8>, Vec<(MerkleHash, u32)>) {
        let mut c = XorbObject::default();

        let mut chunk_hashes = vec![];
        let mut chunk_boundary_offsets = vec![];
        let mut writer = Cursor::new(vec![]);

        let mut total_bytes = 0;
        let mut chunks = vec![];
        let mut data_contents_raw = vec![];
        let mut raw_chunk_boundaries = vec![];

        for _idx in 0..num_chunks {
            let chunk_size: u32 = match chunk_size {
                ChunkSize::Random(a, b) => {
                    let mut rng = rand::rng();
                    rng.random_range(a..=b)
                },
                ChunkSize::Fixed(size) => size,
            };

            let bytes = gen_random_bytes(chunk_size);

            let chunk_hash = crate::merklehash::compute_data_hash(&bytes);
            chunks.push((chunk_hash, bytes.len() as u64));

            data_contents_raw.extend_from_slice(&bytes);

            // build chunk, create ChunkInfo and keep going

            let bytes_written = serialize_chunk(&bytes, &mut writer, compression_scheme).unwrap();

            total_bytes += bytes_written as u32;

            raw_chunk_boundaries.push((chunk_hash, data_contents_raw.len() as u32));
            chunk_hashes.push(chunk_hash);
            chunk_boundary_offsets.push(total_bytes);
        }

        c.info.num_chunks = chunk_boundary_offsets.len() as u32;
        c.info.chunk_boundary_offsets = chunk_boundary_offsets;
        c.info.unpacked_chunk_offsets = raw_chunk_boundaries
            .iter()
            .map(|(_chunk_hash, unpacked_chunk_boundary)| *unpacked_chunk_boundary)
            .collect();
        c.info.chunk_hashes = chunk_hashes;

        c.info.xorb_hash = xorb_hash(&chunks);

        c.info.fill_in_boundary_offsets();

        c.info_length = c.info.serialized_length() as u32;

        (c, writer.get_ref().to_vec(), data_contents_raw, raw_chunk_boundaries)
    }
}

/// Reconstructs a XorbObject from raw chunk data (potentially without footer).
///
/// This function parses the raw XORB data (chunk headers + compressed data),
/// validates the chunk structure, and appends a proper footer.
///
/// # Arguments
/// * `writer` - The writer to output the reconstructed data with footer
/// * `raw_data` - The raw XORB data (chunk headers + compressed data, optionally with footer)
///
/// # Returns
/// - `XorbObject`: The reconstructed XorbObject with metadata
/// - `MerkleHash`: The computed XORB hash (caller should verify this matches expected)
///
/// # Errors
/// Returns an error if:
/// - Chunk headers cannot be parsed
/// - Compressed data cannot be read or decompressed
/// - Footer serialization fails
pub fn reconstruct_xorb_with_footer(
    writer: &mut impl Write,
    raw_data: &[u8],
) -> Result<(XorbObject, MerkleHash), CoreError> {
    let mut reader = Cursor::new(raw_data);
    let mut chunk_hash_and_size: Vec<(MerkleHash, u64)> = Vec::new();
    let mut info = XorbObjectInfoV1::default();

    while (reader.position() as usize) < raw_data.len() {
        let chunk_header = match deserialize_chunk_header(&mut reader) {
            Ok(header) => header,
            Err(CoreError::ChunkHeaderParse) => {
                // Hit footer identifier, stop processing chunks
                break;
            },
            Err(e) => return Err(e),
        };

        let compressed_len = chunk_header.get_compressed_length() as usize;
        let mut compressed_buf = vec![0u8; compressed_len];
        reader
            .read_exact(&mut compressed_buf)
            .map_err(|e| CoreError::MalformedData(format!("Failed to read chunk data: {e}")))?;

        let uncompressed_data = chunk_header
            .get_compression_scheme()?
            .decompress_from_slice(&compressed_buf)
            .map_err(|e| CoreError::MalformedData(format!("Failed to decompress chunk: {e}")))?;

        let chunk_hash = crate::merklehash::compute_data_hash(&uncompressed_data);
        chunk_hash_and_size.push((chunk_hash, uncompressed_data.len() as u64));

        info.chunk_hashes.push(chunk_hash);
        info.chunk_boundary_offsets.push(
            info.chunk_boundary_offsets.last().unwrap_or(&0) + (size_of::<XorbChunkHeader>() + compressed_len) as u32,
        );
        info.unpacked_chunk_offsets
            .push(info.unpacked_chunk_offsets.last().unwrap_or(&0) + uncompressed_data.len() as u32);

        write_chunk_header(writer, &chunk_header)?;
        writer.write_all(&compressed_buf)?;
    }

    let computed_hash = crate::merklehash::xorb_hash(&chunk_hash_and_size);
    info.xorb_hash = computed_hash;
    info.num_chunks = chunk_hash_and_size.len() as u32;
    info.fill_in_boundary_offsets();

    let (xorb_obj, _) = XorbObject::serialize_given_info(writer, info)?;

    Ok((xorb_obj, computed_hash))
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use futures::TryStreamExt;

    use super::test_utils::*;
    use super::*;
    use crate::metadata_shard::chunk_verification::VERIFICATION_KEY;

    #[test]
    fn test_default_xorb_object() {
        let xorb = XorbObject::default();

        let mut writer: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let len = xorb.info.serialize(&mut writer).unwrap();

        assert_eq!(xorb.info_length, len as u32);
        assert_eq!(xorb.info_length, XORB_OBJECT_INFO_DEFAULT_LENGTH);
    }

    #[test]
    fn test_uncompressed_xorb_object() {
        // Arrange
        let (c, _cas_data, _raw_data, _raw_chunk_boundaries) =
            build_xorb_object(3, ChunkSize::Fixed(100), CompressionScheme::None);
        // Act & Assert
        assert_eq!(c.info.num_chunks, 3);
        assert_eq!(c.info.chunk_boundary_offsets.len(), c.info.num_chunks as usize);

        let second_chunk_boundary = *c.info.chunk_boundary_offsets.get(1).unwrap();
        assert_eq!(second_chunk_boundary, 216); // 8-byte header, 3 chunks, so 2nd chunk boundary is at byte 216

        let third_chunk_boundary = *c.info.chunk_boundary_offsets.get(2).unwrap();
        assert_eq!(third_chunk_boundary, 324); // 8-byte header, 3 chunks, so 3rd chunk boundary is at byte 324

        let byte_offset_range = c.get_byte_offset(0, 1).unwrap();
        assert_eq!(byte_offset_range, (0, 108));

        let byte_offset_range = c.get_byte_offset(1, 3).unwrap();
        assert_eq!(byte_offset_range, (108, 324));
    }

    #[test]
    fn test_generate_range_hash_full_range() {
        // Arrange
        let (c, _cas_data, _raw_data, _raw_chunk_boundaries) =
            build_xorb_object(3, ChunkSize::Fixed(100), CompressionScheme::None);

        let hashes: Vec<u8> = c.info.chunk_hashes.iter().flat_map(|hash| hash.as_bytes().to_vec()).collect();

        let expected_hash = blake3::keyed_hash(&VERIFICATION_KEY, hashes.as_slice());

        // Act & Assert
        let range_hash = c.generate_chunk_range_hash(0, 3).unwrap();
        assert_eq!(range_hash, DataHash::from(expected_hash.as_bytes()));
    }

    #[test]
    fn test_generate_range_hash_partial() {
        // Arrange
        let (c, _cas_data, _raw_data, _raw_chunk_boundaries) =
            build_xorb_object(5, ChunkSize::Fixed(100), CompressionScheme::None);

        let hashes: Vec<u8> = c.info.chunk_hashes.as_slice()[1..=3]
            .to_vec()
            .iter()
            .flat_map(|hash| hash.as_bytes().to_vec())
            .collect();
        let expected_hash = blake3::keyed_hash(&VERIFICATION_KEY, hashes.as_slice());

        // Act & Assert
        let range_hash = c.generate_chunk_range_hash(1, 4).unwrap();
        assert_eq!(range_hash, DataHash::from(expected_hash.as_bytes()));

        let hashes: Vec<u8> = c.info.chunk_hashes.as_slice()[0..1]
            .to_vec()
            .iter()
            .flat_map(|hash| hash.as_bytes().to_vec())
            .collect();
        let expected_hash = blake3::keyed_hash(&VERIFICATION_KEY, hashes.as_slice());

        let range_hash = c.generate_chunk_range_hash(0, 1).unwrap();
        assert_eq!(range_hash, DataHash::from(expected_hash.as_bytes()));
    }

    #[test]
    fn test_generate_range_hash_invalid_range() {
        // Arrange
        let (c, _cas_data, _raw_data, _raw_chunk_boundaries) =
            build_xorb_object(5, ChunkSize::Fixed(100), CompressionScheme::None);

        // Act & Assert
        assert_eq!(c.generate_chunk_range_hash(1, 6), Err(CoreError::InvalidArguments));
        assert_eq!(c.generate_chunk_range_hash(100, 10), Err(CoreError::InvalidArguments));
        assert_eq!(c.generate_chunk_range_hash(0, 0), Err(CoreError::InvalidArguments));
    }

    #[test]
    fn test_validate_xorb_object_info() {
        // Arrange & Act & Assert
        let (c, _cas_data, _raw_data, _raw_chunk_boundaries) =
            build_xorb_object(5, ChunkSize::Fixed(100), CompressionScheme::None);
        let result = c.validate_xorb_object_info();
        assert!(result.is_ok());

        // no chunks
        let c = XorbObject::default();
        let result = c.validate_xorb_object_info();
        assert_eq!(
            result,
            Err(CoreError::MalformedData("Invalid XorbObjectInfo, no chunks in XorbObject.".to_string()))
        );

        // num_chunks doesn't match chunk_boundaries.len()
        let mut c = XorbObject::default();
        c.info.num_chunks = 1;
        let result = c.validate_xorb_object_info();
        assert_eq!(
            result,
            Err(CoreError::MalformedData(
                "Invalid XorbObjectInfo, num chunks not matching boundaries or hashes.".to_string(),
            ))
        );

        // no hash
        let (mut c, _cas_data, _raw_data, _raw_chunk_boundaries) =
            build_xorb_object(1, ChunkSize::Fixed(100), CompressionScheme::None);
        c.info.xorb_hash = MerkleHash::default();
        let result = c.validate_xorb_object_info();
        assert_eq!(result, Err(CoreError::MalformedData("Invalid XorbObjectInfo, Missing xorb_hash.".to_string())));
    }

    #[test]
    fn test_compress_decompress() {
        // Arrange
        let (c, _cas_data, raw_data, raw_chunk_boundaries) =
            build_xorb_object(55, ChunkSize::Fixed(53212), CompressionScheme::LZ4);

        // Act & Assert
        let mut writer: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        assert!(
            serialize_xorb_to_stream_reference(
                &mut writer,
                &c.info.xorb_hash,
                &raw_data,
                &raw_chunk_boundaries,
                CompressionScheme::LZ4
            )
            .is_ok()
        );

        let mut reader = writer.clone();
        reader.set_position(0);
        let res = XorbObject::deserialize(&mut reader);
        assert!(res.is_ok());
        let c = res.unwrap();

        let c_bytes = c.get_all_bytes(&mut reader).unwrap();

        let mut writer: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        assert!(
            serialize_xorb_to_stream_reference(
                &mut writer,
                &c.info.xorb_hash,
                &c_bytes,
                &raw_chunk_boundaries,
                CompressionScheme::None
            )
            .is_ok()
        );

        let mut reader = writer.clone();
        reader.set_position(0);
        let res = XorbObject::deserialize(&mut reader);
        assert!(res.is_ok());
        let c2 = res.unwrap();

        assert_eq!(c2.info.xorb_hash, c.info.xorb_hash);
        assert_eq!(c.get_all_bytes(&mut writer), c.get_all_bytes(&mut reader));
        assert!(
            XorbObject::validate_xorb_object(&mut reader, &c2.info.xorb_hash)
                .unwrap()
                .is_some()
        );
        assert!(
            XorbObject::validate_xorb_object(&mut writer, &c.info.xorb_hash)
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn test_hash_generation_compression() {
        // Arrange
        let (c, xorb_data, raw_data, raw_chunk_boundaries) =
            build_xorb_object(55, ChunkSize::Fixed(53212), CompressionScheme::LZ4);
        // Act & Assert
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        assert!(
            serialize_xorb_to_stream_reference(
                &mut buf,
                &c.info.xorb_hash,
                &raw_data,
                &raw_chunk_boundaries,
                CompressionScheme::LZ4
            )
            .is_ok()
        );

        let serialized_all_bytes = c.get_all_bytes(&mut buf).unwrap();

        assert_eq!(raw_data, serialized_all_bytes);
        assert_eq!(xorb_data.len() as u32, c.get_contents_length().unwrap());
    }

    #[test]
    fn test_basic_serialization_mem() {
        // Arrange
        let (c, _cas_data, raw_data, raw_chunk_boundaries) =
            build_xorb_object(3, ChunkSize::Fixed(100), CompressionScheme::None);
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        // Act & Assert
        assert!(
            serialize_xorb_to_stream_reference(
                &mut buf,
                &c.info.xorb_hash,
                &raw_data,
                &raw_chunk_boundaries,
                CompressionScheme::None
            )
            .is_ok()
        );

        assert!(XorbObject::validate_xorb_object(&mut buf, &c.info.xorb_hash).unwrap().is_some());
    }

    #[test]
    fn test_serialization_deserialization_mem_medium() {
        // Arrange
        let (c, _cas_data, raw_data, raw_chunk_boundaries) =
            build_xorb_object(32, ChunkSize::Fixed(16384), CompressionScheme::None);
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        // Act & Assert
        assert!(
            serialize_xorb_to_stream_reference(
                &mut buf,
                &c.info.xorb_hash,
                &raw_data,
                &raw_chunk_boundaries,
                CompressionScheme::None
            )
            .is_ok()
        );

        assert!(XorbObject::validate_xorb_object(&mut buf, &c.info.xorb_hash).unwrap().is_some());

        let mut reader = buf.clone();
        reader.set_position(0);
        let res = XorbObject::deserialize(&mut reader);
        assert!(res.is_ok());

        let c2 = res.unwrap();
        assert_eq!(c, c2);

        let bytes_read = c2.get_all_bytes(&mut reader).unwrap();
        assert_eq!(c.info.num_chunks, c2.info.num_chunks);
        assert_eq!(raw_data, bytes_read);
    }

    #[test]
    fn test_serialization_deserialization_mem_large_random() {
        // Arrange
        let (c, _cas_data, raw_data, raw_chunk_boundaries) =
            build_xorb_object(32, ChunkSize::Random(512, 65536), CompressionScheme::None);
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        // Act & Assert
        assert!(
            serialize_xorb_to_stream_reference(
                &mut buf,
                &c.info.xorb_hash,
                &raw_data,
                &raw_chunk_boundaries,
                CompressionScheme::None
            )
            .is_ok()
        );

        assert!(XorbObject::validate_xorb_object(&mut buf, &c.info.xorb_hash).unwrap().is_some());

        let mut reader = buf.clone();
        reader.set_position(0);
        let res = XorbObject::deserialize(&mut reader);
        assert!(res.is_ok());

        let c2 = res.unwrap();
        assert_eq!(c, c2);

        assert_eq!(c.info.num_chunks, c2.info.num_chunks);
        assert_eq!(raw_data, c2.get_all_bytes(&mut reader).unwrap());
    }

    #[test]
    fn test_serialization_deserialization_file_large_random() {
        // Arrange
        let (c, _cas_data, raw_data, raw_chunk_boundaries) =
            build_xorb_object(256, ChunkSize::Random(512, 65536), CompressionScheme::None);
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        // Act & Assert
        assert!(
            serialize_xorb_to_stream_reference(
                &mut buf,
                &c.info.xorb_hash,
                &raw_data,
                &raw_chunk_boundaries,
                CompressionScheme::None
            )
            .is_ok()
        );

        assert!(XorbObject::validate_xorb_object(&mut buf, &c.info.xorb_hash).unwrap().is_some());

        let mut reader = buf.clone();
        reader.set_position(0);
        let res = XorbObject::deserialize(&mut reader);
        assert!(res.is_ok());

        let c2 = res.unwrap();
        assert_eq!(c, c2);

        assert_eq!(c.info.num_chunks, c2.info.num_chunks);
        assert_eq!(raw_data, c2.get_all_bytes(&mut reader).unwrap());
    }

    #[test]
    fn test_basic_mem_lz4() {
        // Arrange
        let (c, _cas_data, raw_data, raw_chunk_boundaries) =
            build_xorb_object(1, ChunkSize::Fixed(8), CompressionScheme::LZ4);
        let mut writer: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        // Act & Assert
        assert!(
            serialize_xorb_to_stream_reference(
                &mut writer,
                &c.info.xorb_hash,
                &raw_data,
                &raw_chunk_boundaries,
                CompressionScheme::LZ4
            )
            .is_ok()
        );

        let mut reader = writer.clone();
        reader.set_position(0);
        let res = XorbObject::deserialize(&mut reader);
        assert!(res.is_ok());

        let c2 = res.unwrap();
        assert_eq!(c, c2);

        let bytes_read = c2.get_all_bytes(&mut reader).unwrap();
        assert_eq!(c.info.num_chunks, c2.info.num_chunks);
        assert_eq!(raw_data, bytes_read);
    }

    #[test]
    fn test_serialization_deserialization_mem_medium_lz4() {
        // Arrange
        let (c, _cas_data, raw_data, raw_chunk_boundaries) =
            build_xorb_object(32, ChunkSize::Fixed(16384), CompressionScheme::LZ4);
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        // Act & Assert
        assert!(
            serialize_xorb_to_stream_reference(
                &mut buf,
                &c.info.xorb_hash,
                &raw_data,
                &raw_chunk_boundaries,
                CompressionScheme::LZ4
            )
            .is_ok()
        );

        assert!(XorbObject::validate_xorb_object(&mut buf, &c.info.xorb_hash).unwrap().is_some());

        let mut reader = buf.clone();
        reader.set_position(0);
        let res = XorbObject::deserialize(&mut reader);
        assert!(res.is_ok());

        let c2 = res.unwrap();
        assert_eq!(c, c2);

        let bytes_read = c2.get_all_bytes(&mut reader).unwrap();
        assert_eq!(c.info.num_chunks, c2.info.num_chunks);
        assert_eq!(raw_data, bytes_read);
    }

    #[test]
    fn test_serialization_deserialization_mem_large_random_lz4() {
        // Arrange
        let (c, _cas_data, raw_data, raw_chunk_boundaries) =
            build_xorb_object(32, ChunkSize::Random(512, 65536), CompressionScheme::LZ4);
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        // Act & Assert
        assert!(
            serialize_xorb_to_stream_reference(
                &mut buf,
                &c.info.xorb_hash,
                &raw_data,
                &raw_chunk_boundaries,
                CompressionScheme::LZ4
            )
            .is_ok()
        );

        assert!(XorbObject::validate_xorb_object(&mut buf, &c.info.xorb_hash).unwrap().is_some());

        let mut reader = buf.clone();
        reader.set_position(0);
        let res = XorbObject::deserialize(&mut reader);
        assert!(res.is_ok());

        let c2 = res.unwrap();
        assert_eq!(c, c2);

        assert_eq!(c.info.num_chunks, c2.info.num_chunks);
        assert_eq!(raw_data, c2.get_all_bytes(&mut reader).unwrap());
    }

    #[test]
    fn test_serialization_deserialization_file_large_random_lz4() {
        // Arrange
        let (c, _cas_data, raw_data, raw_chunk_boundaries) =
            build_xorb_object(256, ChunkSize::Random(512, 65536), CompressionScheme::LZ4);
        let mut writer: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        // Act & Assert
        assert!(
            serialize_xorb_to_stream_reference(
                &mut writer,
                &c.info.xorb_hash,
                &raw_data,
                &raw_chunk_boundaries,
                CompressionScheme::LZ4
            )
            .is_ok()
        );

        let mut reader = writer.clone();
        reader.set_position(0);
        let res = XorbObject::deserialize(&mut reader);
        assert!(res.is_ok());

        let c2 = res.unwrap();
        assert_eq!(c, c2);

        assert_eq!(c.info.num_chunks, c2.info.num_chunks);
        assert_eq!(raw_data, c2.get_all_bytes(&mut reader).unwrap());
    }

    #[tokio::test]
    async fn test_serialization_async_deserialization() {
        // Arrange
        let (c, _cas_data, raw_data, raw_chunk_boundaries) =
            build_xorb_object(64, ChunkSize::Random(512, 2048), CompressionScheme::LZ4);
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        // Act & Assert
        assert!(
            serialize_xorb_to_stream_reference(
                &mut buf,
                &c.info.xorb_hash,
                &raw_data,
                &raw_chunk_boundaries,
                CompressionScheme::LZ4
            )
            .is_ok()
        );

        let xorb_bytes = buf.into_inner();
        // length - 4 byte for the info_length - info_length + ident + version (already read ident + version)
        let start_pos = xorb_bytes.len() - size_of::<u32>() - c.info_length as usize
            + size_of::<XorbObjectIdent>()
            + size_of::<u8>();

        let chunks = xorb_bytes[start_pos..].chunks(10).map(Ok).collect::<Vec<_>>();
        let mut xorb_footer_async_reader = futures::stream::iter(chunks).into_async_read();
        let xorb_object_result =
            XorbObject::deserialize_async(&mut xorb_footer_async_reader, XORB_OBJECT_FORMAT_VERSION).await;
        assert!(xorb_object_result.is_ok(), "{xorb_object_result:?}");
        let xorb_obj = xorb_object_result.unwrap();
        assert_eq!(c, xorb_obj);
    }

    #[test]
    fn test_jump_pointer_in_metadata() {
        let (c, _cas_data, raw_data, raw_chunk_boundaries) =
            build_xorb_object(4, ChunkSize::Random(512, 2048), CompressionScheme::LZ4);
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        // Act & Assert
        assert!(
            serialize_xorb_to_stream_reference(
                &mut buf,
                &c.info.xorb_hash,
                &raw_data,
                &raw_chunk_boundaries,
                CompressionScheme::LZ4
            )
            .is_ok()
        );

        let xorb_bytes = buf.into_inner();

        // Retrieve the jump pointers.
        const JUMP_POINTER_BUFFER_AND_INFO_LENGTH_SIZE: usize =
            size_of::<u32>() + size_of::<u32>() + XORB_OBJECT_FORMAT_FOOTER_BUFFER_LEN + size_of::<u32>();

        let jump_pointer_buffer_and_info_length_bytes =
            &xorb_bytes[xorb_bytes.len() - JUMP_POINTER_BUFFER_AND_INFO_LENGTH_SIZE..];
        let mut reader = Cursor::new(jump_pointer_buffer_and_info_length_bytes);
        let hash_section_offset_from_info_end = read_u32(&mut reader).unwrap();
        let boundary_section_offset_from_info_end = read_u32(&mut reader).unwrap();

        // Now verify the hashes section
        let hash_section =
            &xorb_bytes[xorb_bytes.len() - size_of::<u32>() - hash_section_offset_from_info_end as usize..];
        let mut reader = Cursor::new(hash_section);

        let mut ident_hash_section = [0u8; 7];
        read_bytes(&mut reader, &mut ident_hash_section).unwrap();
        assert_eq!(ident_hash_section, c.info.ident_hash_section);
        let hashes_version = read_u8(&mut reader).unwrap();
        assert_eq!(hashes_version, c.info.hashes_version);
        let num_chunks = read_u32(&mut reader).unwrap();
        let mut chunk_hashes = vec![];
        for _ in 0..num_chunks {
            chunk_hashes.push(read_hash(&mut reader).unwrap());
        }
        assert_eq!(chunk_hashes, c.info.chunk_hashes);

        // Now verify the boundaries section
        let boundary_section =
            &xorb_bytes[xorb_bytes.len() - size_of::<u32>() - boundary_section_offset_from_info_end as usize..];
        let mut reader = Cursor::new(boundary_section);

        let mut ident_boundary_section = [0u8; 7];
        read_bytes(&mut reader, &mut ident_boundary_section).unwrap();
        assert_eq!(ident_boundary_section, c.info.ident_boundary_section);
        let boundaries_version = read_u8(&mut reader).unwrap();
        assert_eq!(boundaries_version, c.info.boundaries_version);
        let num_chunks = read_u32(&mut reader).unwrap();
        let mut chunk_boundary_offsets = vec![0u32; num_chunks as usize];
        read_u32s(&mut reader, &mut chunk_boundary_offsets).unwrap();
        assert_eq!(chunk_boundary_offsets, c.info.chunk_boundary_offsets);
        let mut unpacked_chunk_offsets = vec![0u32; num_chunks as usize];
        read_u32s(&mut reader, &mut unpacked_chunk_offsets).unwrap();
        assert_eq!(unpacked_chunk_offsets, c.info.unpacked_chunk_offsets);
    }

    #[test]
    fn test_deserialize_from_v0_xorb() {
        // build a v1 xorb
        let (c, _cas_data, raw_data, raw_chunk_boundaries) =
            build_xorb_object(4, ChunkSize::Random(512, 2048), CompressionScheme::LZ4);
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());

        assert!(
            serialize_xorb_to_stream_reference(
                &mut buf,
                &c.info.xorb_hash,
                &raw_data,
                &raw_chunk_boundaries,
                CompressionScheme::LZ4,
            )
            .is_ok()
        );

        // Switch V1 footer to V0
        let xorb_info_v0 = XorbObjectInfoV0 {
            xorb_hash: c.info.xorb_hash,
            num_chunks: c.info.num_chunks,
            chunk_boundary_offsets: c.info.chunk_boundary_offsets.clone(),
            chunk_hashes: c.info.chunk_hashes.clone(),
            ..Default::default()
        };

        let mut buf = buf.into_inner();
        let serialized_chunks_length = c.get_contents_length().unwrap();
        buf.resize(serialized_chunks_length as usize, 0);

        let mut buf = Cursor::new(buf);
        buf.seek(SeekFrom::End(0)).unwrap();
        #[allow(deprecated)]
        let info_length = xorb_info_v0.serialize(&mut buf).unwrap() as u32;
        write_u32(&mut buf, info_length).unwrap();

        let xorb_bytes = buf.into_inner();
        let mut reader = Cursor::new(xorb_bytes);
        let ret = XorbObject::deserialize(&mut reader).unwrap();
        assert_eq!(ret.info.xorb_hash, xorb_info_v0.xorb_hash);
        assert_eq!(ret.info.num_chunks, xorb_info_v0.num_chunks);
        assert_eq!(ret.info.chunk_boundary_offsets, xorb_info_v0.chunk_boundary_offsets);
        assert_eq!(ret.info.chunk_hashes, xorb_info_v0.chunk_hashes);
        assert_eq!(ret.info._nonce_buffer, xorb_info_v0._buffer);
    }

    #[test]
    fn test_uniqueness_nonce_roundtrip() {
        let (c, _cas_data, _raw_data, _raw_chunk_boundaries) =
            build_xorb_object(3, ChunkSize::Fixed(100), CompressionScheme::None);

        // Footer serialized with the default (zero) nonce.
        let mut zero_buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        XorbObject::serialize_given_info(&mut zero_buf, c.info.clone()).unwrap();
        let zero_bytes = zero_buf.into_inner();

        // Footer serialized with an explicit nonce.
        let nonce = [0xAB; XORB_OBJECT_FORMAT_NONCE_LEN];
        let mut info = c.info.clone();
        info.set_uniqueness_nonce(nonce);
        assert_eq!(info.uniqueness_nonce(), nonce);
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        XorbObject::serialize_given_info(&mut buf, info).unwrap();
        let bytes = buf.into_inner();

        // The footer buffer holds the nonce in its leading bytes, with reserved (zero) bytes after;
        // the body and trailing info_length are unchanged.
        assert_eq!(zero_bytes.len(), bytes.len());
        let len = bytes.len();
        let buf_start = len - size_of::<u32>() - XORB_OBJECT_FORMAT_FOOTER_BUFFER_LEN;
        let nonce_end = buf_start + XORB_OBJECT_FORMAT_NONCE_LEN;
        let trailer_start = len - size_of::<u32>();
        assert_eq!(zero_bytes[..buf_start], bytes[..buf_start]); // body + footer prefix
        assert_eq!(zero_bytes[trailer_start..], bytes[trailer_start..]); // info_length
        assert_eq!(bytes[buf_start..nonce_end], nonce); // nonce
        assert_eq!(bytes[nonce_end..trailer_start], zero_bytes[nonce_end..trailer_start]); // reserved untouched

        // Round-trips, and the xorb hash is unaffected by the nonce.
        let ret = XorbObject::deserialize(&mut Cursor::new(bytes)).unwrap();
        assert_eq!(ret.info.uniqueness_nonce(), nonce);
        assert_eq!(ret.info.xorb_hash, c.info.xorb_hash);
    }

    #[test]
    fn test_overwrite_uniqueness_nonce_v1() {
        let (c, _cas_data, raw_data, raw_chunk_boundaries) =
            build_xorb_object(4, ChunkSize::Random(512, 2048), CompressionScheme::LZ4);
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        serialize_xorb_to_stream_reference(
            &mut buf,
            &c.info.xorb_hash,
            &raw_data,
            &raw_chunk_boundaries,
            CompressionScheme::LZ4,
        )
        .unwrap();
        let original = buf.into_inner();
        let len = original.len();

        let nonce = [0xCD; XORB_OBJECT_FORMAT_NONCE_LEN];
        let mut bytes = original.clone();
        XorbObject::overwrite_uniqueness_nonce(&mut bytes, nonce).unwrap();

        // Only the nonce changed; body, footer prefix, reserved bytes, and trailing info_length
        // are intact.
        assert_eq!(bytes.len(), len);
        let buf_start = len - size_of::<u32>() - XORB_OBJECT_FORMAT_FOOTER_BUFFER_LEN;
        let nonce_end = buf_start + XORB_OBJECT_FORMAT_NONCE_LEN;
        let trailer_start = len - size_of::<u32>();
        assert_eq!(bytes[..buf_start], original[..buf_start]); // body + footer prefix
        assert_eq!(bytes[trailer_start..], original[trailer_start..]); // info_length
        assert_eq!(bytes[buf_start..nonce_end], nonce); // nonce
        assert_eq!(bytes[nonce_end..trailer_start], original[nonce_end..trailer_start]); // reserved preserved

        // Still a valid xorb with the same content hash and the new nonce.
        let ret = XorbObject::deserialize(&mut Cursor::new(bytes.clone())).unwrap();
        assert_eq!(ret.info.xorb_hash, c.info.xorb_hash);
        assert_eq!(ret.info.uniqueness_nonce(), nonce);

        // A different nonce yields different bytes.
        let mut other = original.clone();
        XorbObject::overwrite_uniqueness_nonce(&mut other, [0x11; XORB_OBJECT_FORMAT_NONCE_LEN]).unwrap();
        assert_ne!(other, bytes);

        // Malformed / too-short inputs are rejected rather than corrupting bytes.
        assert!(XorbObject::overwrite_uniqueness_nonce(&mut [0u8; 8], nonce).is_err());
        let mut bogus = vec![0u8; 64]; // trailing info_length == 0 → implausible
        assert!(XorbObject::overwrite_uniqueness_nonce(&mut bogus, nonce).is_err());
    }

    #[test]
    fn test_overwrite_uniqueness_nonce_v0() {
        // Build a V0-footer'd xorb, mirroring `test_deserialize_from_v0_xorb`.
        let (c, _cas_data, raw_data, raw_chunk_boundaries) =
            build_xorb_object(4, ChunkSize::Random(512, 2048), CompressionScheme::LZ4);
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        serialize_xorb_to_stream_reference(
            &mut buf,
            &c.info.xorb_hash,
            &raw_data,
            &raw_chunk_boundaries,
            CompressionScheme::LZ4,
        )
        .unwrap();
        let xorb_info_v0 = XorbObjectInfoV0 {
            xorb_hash: c.info.xorb_hash,
            num_chunks: c.info.num_chunks,
            chunk_boundary_offsets: c.info.chunk_boundary_offsets.clone(),
            chunk_hashes: c.info.chunk_hashes.clone(),
            ..Default::default()
        };
        let mut buf = buf.into_inner();
        let serialized_chunks_length = c.get_contents_length().unwrap();
        buf.resize(serialized_chunks_length as usize, 0);
        let mut buf = Cursor::new(buf);
        buf.seek(SeekFrom::End(0)).unwrap();
        #[allow(deprecated)]
        let info_length = xorb_info_v0.serialize(&mut buf).unwrap() as u32;
        write_u32(&mut buf, info_length).unwrap();
        let original = buf.into_inner();
        let len = original.len();

        let nonce = [0xCD; XORB_OBJECT_FORMAT_NONCE_LEN];
        let mut bytes = original.clone();
        XorbObject::overwrite_uniqueness_nonce(&mut bytes, nonce).unwrap();

        let buf_start = len - size_of::<u32>() - XORB_OBJECT_FORMAT_FOOTER_BUFFER_LEN;
        let nonce_end = buf_start + XORB_OBJECT_FORMAT_NONCE_LEN;
        let trailer_start = len - size_of::<u32>();
        assert_eq!(bytes[..buf_start], original[..buf_start]); // body + footer prefix
        assert_eq!(bytes[trailer_start..], original[trailer_start..]); // info_length
        assert_eq!(bytes[buf_start..nonce_end], nonce); // nonce
        assert_eq!(bytes[nonce_end..trailer_start], original[nonce_end..trailer_start]); // reserved preserved

        // Still deserializes (via the V0 path) to the same hash, with the nonce in `_nonce_buffer`.
        let ret = XorbObject::deserialize(&mut Cursor::new(bytes)).unwrap();
        assert_eq!(ret.info.xorb_hash, xorb_info_v0.xorb_hash);
        assert_eq!(ret.info.uniqueness_nonce(), nonce);
    }

    #[test]
    fn test_uncompressed_chunk_length() {
        const NUM_CHUNKS: u32 = 8;
        let (c, _, _, _) = build_xorb_object(NUM_CHUNKS, ChunkSize::Random(512, 2048), CompressionScheme::LZ4);

        let mut cumulative_sum = 0;
        for i in 0..NUM_CHUNKS {
            let chunk_length_result = c.uncompressed_chunk_length(i);
            assert!(chunk_length_result.is_ok());
            let chunk_length = chunk_length_result.unwrap();
            assert_eq!(chunk_length, c.info.unpacked_chunk_offsets[i as usize] - cumulative_sum);
            cumulative_sum += chunk_length;
        }
    }

    #[test]
    fn test_uncompressed_chunk_length_invalid() {
        const NUM_CHUNKS: u32 = 8;
        let (c, _, _, _) = build_xorb_object(NUM_CHUNKS, ChunkSize::Random(512, 2048), CompressionScheme::LZ4);

        assert!(c.uncompressed_chunk_length(NUM_CHUNKS).is_err());
        assert!(c.uncompressed_chunk_length(NUM_CHUNKS + 1).is_err());
    }

    #[test]
    fn test_uncompressed_range_length() {
        const NUM_CHUNKS: u32 = 4;
        const CHUNK_SIZE: u32 = 512;
        let (c, _, _, _) = build_xorb_object(NUM_CHUNKS, ChunkSize::Fixed(CHUNK_SIZE), CompressionScheme::LZ4);

        for start in 0..(NUM_CHUNKS - 1) {
            for end in start..NUM_CHUNKS {
                let uncompressed_range_length_result = c.uncompressed_range_length(start, end);
                assert!(uncompressed_range_length_result.is_ok());
                let length = uncompressed_range_length_result.unwrap();
                assert_eq!(length, CHUNK_SIZE * (end - start));
            }
        }
    }

    #[test]
    fn test_uncompressed_range_length_invalid() {
        const NUM_CHUNKS: u32 = 4;
        const CHUNK_SIZE: u32 = 512;
        let (c, _, _, _) = build_xorb_object(NUM_CHUNKS, ChunkSize::Fixed(CHUNK_SIZE), CompressionScheme::LZ4);

        assert!(c.uncompressed_range_length(1, 0).is_err());
        assert!(c.uncompressed_range_length(0, NUM_CHUNKS + 1).is_err());
        assert!(c.uncompressed_range_length(NUM_CHUNKS, NUM_CHUNKS + 1).is_err());
        assert!(c.uncompressed_range_length(NUM_CHUNKS + 2, NUM_CHUNKS + 1).is_err());
    }

    #[test]
    fn test_deserialize_only_boundaries_section() {
        const CHUNK_SIZE: u32 = 100;
        const COMPRESSION_SCHEME: CompressionScheme = CompressionScheme::None;

        for num_chunks in [1, 10, 100, 1000] {
            let (c, _, raw_data, raw_chunk_boundaries) =
                build_xorb_object(num_chunks, ChunkSize::Fixed(CHUNK_SIZE), COMPRESSION_SCHEME);

            // Act & Assert
            let mut writer: Cursor<Vec<u8>> = Cursor::new(Vec::new());
            assert!(
                serialize_xorb_to_stream_reference(
                    &mut writer,
                    &c.info.xorb_hash,
                    &raw_data,
                    &raw_chunk_boundaries,
                    COMPRESSION_SCHEME
                )
                .is_ok()
            );
            let original = c.info;

            writer.seek(SeekFrom::Start(0)).unwrap();

            let result = XorbObjectInfoV1::deserialize_only_boundaries_section(&mut writer);
            assert!(result.is_ok());
            let (boundaries_footer, _num_read) = result.unwrap();

            assert_eq!(boundaries_footer.version, original.version);
            assert_eq!(boundaries_footer.ident_boundary_section, original.ident_boundary_section);
            assert_eq!(boundaries_footer.boundaries_version, original.boundaries_version);
            assert_eq!(boundaries_footer.num_chunks, num_chunks);
            assert_eq!(boundaries_footer.num_chunks, original.num_chunks);
            assert_eq!(boundaries_footer.boundary_section_offset_from_end, original.boundary_section_offset_from_end);
            assert_eq!(boundaries_footer.hashes_section_offset_from_end, original.hashes_section_offset_from_end);
            assert_eq!(boundaries_footer.chunk_boundary_offsets, original.chunk_boundary_offsets);
            assert_eq!(boundaries_footer.unpacked_chunk_offsets, original.unpacked_chunk_offsets);

            // check that the hashes are not filled in
            assert!(!boundaries_footer.has_chunk_hashes());
            assert!(original.has_chunk_hashes());
        }
    }

    #[test]
    fn test_serialized_length() {
        const CHUNK_SIZE: u32 = 4096;
        const COMPRESSION_SCHEME: CompressionScheme = CompressionScheme::LZ4;

        for num_chunks in [1, 10, 100, 1000] {
            let (c, _, _, _) = build_xorb_object(num_chunks, ChunkSize::Fixed(CHUNK_SIZE), COMPRESSION_SCHEME);

            // serialize the info, match that returned length matches the serialized_length() function
            // output and the actual result length of the serialized data

            let mut buf = Vec::new();
            let len = c.info.serialize(&mut buf).unwrap();
            assert_eq!(len, c.info.serialized_length());
            // c.info_length should have been set to c.info.serialized_length() as u32, this is tautology
            assert_eq!(len, c.info_length as usize);
            assert_eq!(len, buf.len())
        }
    }

    #[test]
    fn test_reconstruct_xorb_with_footer_no_footer() {
        // Build raw chunk data without footer
        let chunk_sizes = [1024u32, 2048, 512];
        let compression = CompressionScheme::LZ4;

        let mut raw_data = Vec::new();
        let mut chunk_hashes_and_sizes = Vec::new();

        for size in &chunk_sizes {
            let bytes = gen_random_bytes(*size);
            let chunk_hash = crate::merklehash::compute_data_hash(&bytes);
            chunk_hashes_and_sizes.push((chunk_hash, bytes.len() as u64));
            serialize_chunk(&bytes, &mut raw_data, compression).unwrap();
        }

        let expected_hash = crate::merklehash::xorb_hash(&chunk_hashes_and_sizes);

        // Reconstruct with footer
        let mut data_with_footer = Vec::new();
        let (xorb_obj, computed_hash) = super::reconstruct_xorb_with_footer(&mut data_with_footer, &raw_data).unwrap();

        assert_eq!(computed_hash, expected_hash);
        assert_eq!(xorb_obj.info.xorb_hash, expected_hash);
        assert_eq!(xorb_obj.info.num_chunks, 3);
        assert_eq!(xorb_obj.info.chunk_hashes.len(), 3);

        // Verify the reconstructed data can be deserialized
        let mut reader = Cursor::new(&data_with_footer);
        let deserialized = XorbObject::deserialize(&mut reader).unwrap();
        assert_eq!(deserialized.info.xorb_hash, expected_hash);
        assert_eq!(deserialized.info.num_chunks, 3);
    }

    #[test]
    fn test_reconstruct_xorb_with_footer_already_has_footer() {
        // Build a XorbObject with footer using the test utilities
        let (original, xorb_data, _, _) = build_xorb_object(5, ChunkSize::Fixed(1024), CompressionScheme::LZ4);

        // Reconstruct from the data that already has footer
        let mut data_with_footer = Vec::new();
        let (xorb_obj, computed_hash) = super::reconstruct_xorb_with_footer(&mut data_with_footer, &xorb_data).unwrap();

        assert_eq!(computed_hash, original.info.xorb_hash);
        assert_eq!(xorb_obj.info.xorb_hash, original.info.xorb_hash);
        assert_eq!(xorb_obj.info.num_chunks, original.info.num_chunks);
        assert_eq!(xorb_obj.info.chunk_hashes, original.info.chunk_hashes);

        // Verify the reconstructed data can be deserialized
        let mut reader = Cursor::new(&data_with_footer);
        let deserialized = XorbObject::deserialize(&mut reader).unwrap();
        assert_eq!(deserialized.info.xorb_hash, original.info.xorb_hash);
    }

    #[test]
    fn test_reconstruct_xorb_with_footer_various_compression() {
        for compression in [CompressionScheme::None, CompressionScheme::LZ4] {
            let chunk_sizes = [512u32, 1024, 2048];
            let mut raw_data = Vec::new();
            let mut chunk_hashes_and_sizes = Vec::new();

            for size in &chunk_sizes {
                let bytes = gen_random_bytes(*size);
                let chunk_hash = crate::merklehash::compute_data_hash(&bytes);
                chunk_hashes_and_sizes.push((chunk_hash, bytes.len() as u64));
                serialize_chunk(&bytes, &mut raw_data, compression).unwrap();
            }

            let expected_hash = crate::merklehash::xorb_hash(&chunk_hashes_and_sizes);

            let mut output = Vec::new();
            let (xorb_obj, computed_hash) = super::reconstruct_xorb_with_footer(&mut output, &raw_data).unwrap();

            assert_eq!(computed_hash, expected_hash);
            assert_eq!(xorb_obj.info.num_chunks, 3);
        }
    }

    #[test]
    fn test_reconstruct_xorb_with_footer_boundary_offsets() {
        let chunk_sizes = [100u32, 200, 300];
        let compression = CompressionScheme::None;

        let mut raw_data = Vec::new();
        let mut chunk_hashes_and_sizes = Vec::new();

        for size in &chunk_sizes {
            let bytes = gen_random_bytes(*size);
            let chunk_hash = crate::merklehash::compute_data_hash(&bytes);
            chunk_hashes_and_sizes.push((chunk_hash, bytes.len() as u64));
            serialize_chunk(&bytes, &mut raw_data, compression).unwrap();
        }

        let mut output = Vec::new();
        let (xorb_obj, _) = super::reconstruct_xorb_with_footer(&mut output, &raw_data).unwrap();

        // Verify unpacked chunk offsets are cumulative
        assert_eq!(xorb_obj.info.unpacked_chunk_offsets.len(), 3);
        assert_eq!(xorb_obj.info.unpacked_chunk_offsets[0], 100);
        assert_eq!(xorb_obj.info.unpacked_chunk_offsets[1], 300);
        assert_eq!(xorb_obj.info.unpacked_chunk_offsets[2], 600);

        // Verify chunk boundary offsets are cumulative (8-byte header per chunk + data)
        assert_eq!(xorb_obj.info.chunk_boundary_offsets.len(), 3);
    }

    #[test]
    fn test_reconstruct_xorb_with_footer_single_chunk() {
        let mut raw_data = Vec::new();
        let bytes = gen_random_bytes(1024);
        let chunk_hash = crate::merklehash::compute_data_hash(&bytes);
        serialize_chunk(&bytes, &mut raw_data, CompressionScheme::LZ4).unwrap();

        let expected_hash = crate::merklehash::xorb_hash(&[(chunk_hash, 1024)]);

        let mut data_with_footer = Vec::new();
        let (xorb_obj, computed_hash) = super::reconstruct_xorb_with_footer(&mut data_with_footer, &raw_data).unwrap();

        assert_eq!(computed_hash, expected_hash);
        assert_eq!(xorb_obj.info.num_chunks, 1);
        assert_eq!(xorb_obj.info.chunk_hashes.len(), 1);
        assert_eq!(xorb_obj.info.chunk_hashes[0], chunk_hash);

        // Verify the reconstructed data can be deserialized
        let mut reader = Cursor::new(&data_with_footer);
        let deserialized = XorbObject::deserialize(&mut reader).unwrap();
        assert_eq!(deserialized.info.num_chunks, 1);
    }

    #[test]
    fn test_from_xorb_uses_default_config() {
        let raw = build_raw_xorb(4, ChunkSize::Fixed(1024));
        let cfg = xet_runtime::config::XetConfig::new();
        let serialized = SerializedXorbObject::from_xorb(
            raw,
            false,
            cfg.xorb.compression_policy.as_str(),
            cfg.xorb.compression_scheme_retest_interval,
        )
        .unwrap();
        assert_eq!(serialized.num_chunks, 4);
        assert!(!serialized.serialized_data.is_empty());
    }

    #[test]
    fn test_from_xorb_matches_sequential_serialization() {
        // Compressible, incompressible and small chunks, enough of them to be split across threads, and in two files
        // that get different compression schemes.
        let text: Vec<u8> = (0..60_000u32).flat_map(|i| (i % 5000).to_string().into_bytes()).collect();
        let floats: Vec<u8> = (0..30_000).flat_map(|i| (1.0 + i as f32 * 1e-6).to_le_bytes()).collect();
        let chunks: Vec<_> = (0..90u32)
            .map(|i| {
                let data = match i {
                    45.. => floats[(i - 45) as usize * 4..].to_vec(),
                    _ if i % 3 == 0 => gen_random_bytes(100_000),
                    _ if i % 3 == 1 => gen_random_bytes(10 + i),
                    _ => text[i as usize..].to_vec(),
                };
                super::super::Chunk {
                    hash: crate::merklehash::compute_data_hash(&data),
                    data: data.into(),
                }
            })
            .collect();
        let raw = RawXorbData::from_chunks(&chunks, vec![0, 45]);
        assert!(raw.num_bytes() > MAX_COMPRESSION_THREADS * MIN_BYTES_PER_COMPRESSION_THREAD);

        for retest_interval in [0, 7, 32] {
            for policy in ["auto", "none", "lz4", "bg4-lz4"] {
                let mut expected = Vec::new();
                let mut expected_offsets = Vec::new();
                for (f_start, f_end) in [(0, 45), (45, 90)] {
                    let interval = if retest_interval == 0 { 45 } else { retest_interval };
                    for block in raw.data[f_start..f_end].chunks(interval) {
                        let scheme = policy.parse::<CompressionScheme>().unwrap().resolve_for_data(&block[0]);
                        for chunk in block {
                            serialize_chunk(chunk, &mut expected, scheme).unwrap();
                            expected_offsets.push(expected.len() as u32);
                        }
                    }
                }

                let without_footer =
                    SerializedXorbObject::from_xorb(raw.clone(), false, policy, retest_interval).unwrap();
                assert!(without_footer.serialized_data == expected);

                let with_footer = SerializedXorbObject::from_xorb(raw.clone(), true, policy, retest_interval).unwrap();
                assert_eq!(with_footer.footer_start, Some(expected.len() as u64));
                assert!(with_footer.serialized_data[..expected.len()] == expected);
                let xorb = XorbObject::deserialize(&mut Cursor::new(&with_footer.serialized_data)).unwrap();
                assert_eq!(xorb.info.chunk_boundary_offsets, expected_offsets);
            }
        }
    }
}
