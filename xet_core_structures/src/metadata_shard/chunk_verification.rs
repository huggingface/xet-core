use crate::merklehash::MerkleHash;

/// The hash key used for generating chunk range hash for shard verification
pub const VERIFICATION_KEY: [u8; 32] = [
    127, 24, 87, 214, 206, 86, 237, 102, 18, 127, 249, 19, 231, 165, 195, 243, 164, 205, 38, 213, 181, 219, 73, 230,
    65, 36, 152, 127, 40, 251, 148, 195,
];

/// Number of 32-byte hashes batched on the stack per BLAKE3 update when
/// hashing `(MerkleHash, u64)` pairs (64 * 32 = 2 KiB).
const STACK_HASH_BATCH: usize = 64;

pub fn range_hash_from_chunks(chunks: &[MerkleHash]) -> MerkleHash {
    #[cfg(not(target_family = "wasm"))]
    {
        let bytes: &[u8] = bytemuck::cast_slice(chunks);
        let range_hash = blake3::keyed_hash(&VERIFICATION_KEY, bytes);
        MerkleHash::from(range_hash.as_bytes())
    }

    #[cfg(target_family = "wasm")]
    {
        let mut hasher = blake3::Hasher::new_keyed(&VERIFICATION_KEY);
        for hash in chunks {
            hasher.update(hash.as_bytes());
        }
        MerkleHash::from(hasher.finalize().as_bytes())
    }
}

/// Computes the verification range hash directly over a slice of `(hash, size)` chunk entries
/// without allocating a temporary `Vec<MerkleHash>` or per-hash `Vec<u8>`.
pub fn range_hash_from_entries(chunks: &[(MerkleHash, u64)]) -> MerkleHash {
    let mut hasher = blake3::Hasher::new_keyed(&VERIFICATION_KEY);
    let mut buf = [0u8; STACK_HASH_BATCH * 32];

    let (batches, rem) = chunks.as_chunks::<STACK_HASH_BATCH>();
    for batch in batches {
        for (slot, &(hash, _)) in buf.as_chunks_mut::<32>().0.iter_mut().zip(batch.iter()) {
            slot.copy_from_slice(hash.as_bytes());
        }
        hasher.update(&buf);
    }

    if !rem.is_empty() {
        let mut pos = 0;
        for &(hash, _) in rem {
            buf[pos..pos + 32].copy_from_slice(hash.as_bytes());
            pos += 32;
        }
        hasher.update(&buf[..pos]);
    }

    MerkleHash::from(hasher.finalize().as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reference_range_hash(chunks: &[MerkleHash]) -> MerkleHash {
        let combined: Vec<u8> = chunks.iter().flat_map(|hash| hash.as_bytes().to_vec()).collect();
        let range_hash = blake3::keyed_hash(&VERIFICATION_KEY, combined.as_slice());
        MerkleHash::from(range_hash.as_bytes())
    }

    #[test]
    fn test_range_hash_matches_reference() {
        for len in [0, 1, 2, 63, 64, 65, 129, 256] {
            let chunks: Vec<MerkleHash> = (0..len as u64).map(MerkleHash::random_from_seed).collect();
            let expected = reference_range_hash(&chunks);
            assert_eq!(range_hash_from_chunks(&chunks), expected, "len={len}");

            let entries: Vec<(MerkleHash, u64)> =
                chunks.iter().enumerate().map(|(i, &h)| (h, i as u64 * 100)).collect();
            assert_eq!(range_hash_from_entries(&entries), expected, "entries len={len}");
        }
    }
}
