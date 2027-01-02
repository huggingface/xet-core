use std::io::{Read, Write};
use std::mem::{size_of, size_of_val};

use futures::AsyncReadExt;
use futures::io::AsyncRead;

use crate::merklehash::DataHash;

#[inline]
pub(crate) fn read_hash_from_bytes(buf: &[u8]) -> DataHash {
    debug_assert!(buf.len() >= 32);
    DataHash::from([
        u64::from_le_bytes(buf[0..8].try_into().unwrap()),
        u64::from_le_bytes(buf[8..16].try_into().unwrap()),
        u64::from_le_bytes(buf[16..24].try_into().unwrap()),
        u64::from_le_bytes(buf[24..32].try_into().unwrap()),
    ])
}

#[inline]
pub(crate) fn write_hash_to_bytes(buf: &mut [u8], m: &DataHash) {
    debug_assert!(buf.len() >= 32);
    buf[0..8].copy_from_slice(&m[0].to_le_bytes());
    buf[8..16].copy_from_slice(&m[1].to_le_bytes());
    buf[16..24].copy_from_slice(&m[2].to_le_bytes());
    buf[24..32].copy_from_slice(&m[3].to_le_bytes());
}

#[inline]
pub fn write_hash<W: Write>(writer: &mut W, m: &DataHash) -> Result<(), std::io::Error> {
    writer.write_all(m.as_bytes())
}

#[inline]
pub fn write_u8<W: Write>(writer: &mut W, v: u8) -> Result<(), std::io::Error> {
    writer.write_all(&v.to_le_bytes())
}

#[inline]
pub fn write_u32<W: Write>(writer: &mut W, v: u32) -> Result<(), std::io::Error> {
    writer.write_all(&v.to_le_bytes())
}

#[inline]
pub fn write_u64<W: Write>(writer: &mut W, v: u64) -> Result<(), std::io::Error> {
    writer.write_all(&v.to_le_bytes())
}

#[inline]
pub fn write_bytes<W: Write>(writer: &mut W, vs: &[u8]) -> Result<(), std::io::Error> {
    writer.write_all(vs)
}

#[inline]
pub fn write_u32s<W: Write>(writer: &mut W, vs: &[u32]) -> Result<(), std::io::Error> {
    const CHUNK_ELEMS: usize = 1024;
    let mut buf = [0u8; CHUNK_ELEMS * size_of::<u32>()];
    for chunk in vs.chunks(CHUNK_ELEMS) {
        let out = &mut buf[..size_of_val(chunk)];
        for (dst, &v) in out.as_chunks_mut::<{ size_of::<u32>() }>().0.iter_mut().zip(chunk.iter()) {
            *dst = v.to_le_bytes();
        }
        writer.write_all(out)?;
    }

    Ok(())
}

#[inline]
pub fn write_u64s<W: Write>(writer: &mut W, vs: &[u64]) -> Result<(), std::io::Error> {
    const CHUNK_ELEMS: usize = 1024;
    let mut buf = [0u8; CHUNK_ELEMS * size_of::<u64>()];
    for chunk in vs.chunks(CHUNK_ELEMS) {
        let out = &mut buf[..size_of_val(chunk)];
        for (dst, &v) in out.as_chunks_mut::<{ size_of::<u64>() }>().0.iter_mut().zip(chunk.iter()) {
            *dst = v.to_le_bytes();
        }
        writer.write_all(out)?;
    }

    Ok(())
}

#[inline]
pub fn read_hash<R: Read>(reader: &mut R) -> Result<DataHash, std::io::Error> {
    let mut m = [0u8; 32];
    reader.read_exact(&mut m)?;

    Ok(read_hash_from_bytes(&m))
}

#[inline]
pub fn read_u8<R: Read>(reader: &mut R) -> Result<u8, std::io::Error> {
    let mut buf = [0u8; size_of::<u8>()];
    reader.read_exact(&mut buf[..])?;
    Ok(u8::from_le_bytes(buf))
}

#[inline]
pub fn read_u32<R: Read>(reader: &mut R) -> Result<u32, std::io::Error> {
    let mut buf = [0u8; size_of::<u32>()];
    reader.read_exact(&mut buf[..])?;
    Ok(u32::from_le_bytes(buf))
}

#[inline]
pub fn read_u64<R: Read>(reader: &mut R) -> Result<u64, std::io::Error> {
    let mut buf = [0u8; size_of::<u64>()];
    reader.read_exact(&mut buf[..])?;
    Ok(u64::from_le_bytes(buf))
}

#[inline]
pub fn read_bytes<R: Read>(reader: &mut R, val: &mut [u8]) -> Result<(), std::io::Error> {
    reader.read_exact(val)
}

#[inline]
pub fn read_u32s<R: Read>(reader: &mut R, vs: &mut [u32]) -> Result<(), std::io::Error> {
    const CHUNK_ELEMS: usize = 1024;
    let mut buf = [0u8; CHUNK_ELEMS * size_of::<u32>()];
    for chunk in vs.chunks_mut(CHUNK_ELEMS) {
        let inp = &mut buf[..size_of_val(chunk)];
        reader.read_exact(inp)?;
        for (dst, &src) in chunk.iter_mut().zip(inp.as_chunks::<{ size_of::<u32>() }>().0) {
            *dst = u32::from_le_bytes(src);
        }
    }

    Ok(())
}

#[inline]
pub fn read_u64s<R: Read>(reader: &mut R, vs: &mut [u64]) -> Result<(), std::io::Error> {
    const CHUNK_ELEMS: usize = 1024;
    let mut buf = [0u8; CHUNK_ELEMS * size_of::<u64>()];
    for chunk in vs.chunks_mut(CHUNK_ELEMS) {
        let inp = &mut buf[..size_of_val(chunk)];
        reader.read_exact(inp)?;
        for (dst, &src) in chunk.iter_mut().zip(inp.as_chunks::<{ size_of::<u64>() }>().0) {
            *dst = u64::from_le_bytes(src);
        }
    }

    Ok(())
}

// Async version of the above.
#[inline]
pub async fn read_hash_async<R: AsyncRead + Unpin>(reader: &mut R) -> Result<DataHash, std::io::Error> {
    let mut m = [0u8; 32];
    reader.read_exact(&mut m).await?;

    Ok(read_hash_from_bytes(&m))
}

#[inline]
pub async fn read_u8_async<R: AsyncRead + Unpin>(reader: &mut R) -> Result<u8, std::io::Error> {
    let mut buf = [0u8; size_of::<u8>()];
    reader.read_exact(&mut buf[..]).await?;
    Ok(u8::from_le_bytes(buf))
}

#[inline]
pub async fn read_u32_async<R: AsyncRead + Unpin>(reader: &mut R) -> Result<u32, std::io::Error> {
    let mut buf = [0u8; size_of::<u32>()];
    reader.read_exact(&mut buf[..]).await?;
    Ok(u32::from_le_bytes(buf))
}

#[inline]
pub async fn read_u32s_async<R: AsyncRead + Unpin>(reader: &mut R, vs: &mut [u32]) -> Result<(), std::io::Error> {
    for v in vs.iter_mut() {
        *v = read_u32_async(reader).await?;
    }
    Ok(())
}

#[inline]
pub async fn read_u64_async<R: AsyncRead + Unpin>(reader: &mut R) -> Result<u64, std::io::Error> {
    let mut buf = [0u8; size_of::<u64>()];
    reader.read_exact(&mut buf[..]).await?;
    Ok(u64::from_le_bytes(buf))
}

#[inline]
pub async fn read_u64s_async<R: AsyncRead + Unpin>(reader: &mut R, vs: &mut [u64]) -> Result<(), std::io::Error> {
    for v in vs.iter_mut() {
        *v = read_u64_async(reader).await?;
    }
    Ok(())
}

#[inline]
pub async fn read_bytes_async<R: AsyncRead + Unpin>(reader: &mut R, val: &mut [u8]) -> Result<(), std::io::Error> {
    reader.read_exact(val).await
}
