use std::ffi::OsStr;
use std::ops::Deref;
use std::path::Path;
use std::time::Duration;

use uuid::Uuid;

use crate::merklehash::MerkleHash;

const SHARD_FILENAME_LEN: usize = 64 + ".mdb".len();

/// Parses a shard filename.  If the filename matches the shard filename pattern,
/// then Some(hash) is returned, where hash is the XORB hash of the merkledb file.
/// If the filename does not match, None is returned.
#[inline]
pub fn parse_shard_filename<P: AsRef<Path>>(path: P) -> Option<MerkleHash> {
    let path: &Path = path.as_ref();
    let filename = path.file_name()?.to_str()?;

    if filename.len() != SHARD_FILENAME_LEN || !filename.ends_with(".mdb") {
        return None;
    }

    MerkleHash::from_hex(&filename[..64]).ok()
}

#[inline]
pub fn truncate_hash(hash: &MerkleHash) -> u64 {
    hash.deref()[0]
}

pub fn shard_file_name(hash: &MerkleHash) -> String {
    format!("{}.mdb", hash.hex())
}

pub fn temp_shard_file_name() -> String {
    let uuid = Uuid::new_v4();
    format!(".{uuid}.mdb_temp")
}

pub fn is_temp_shard_file(p: &Path) -> bool {
    p.file_name()
        .unwrap_or_else(|| OsStr::new(""))
        .to_str()
        .unwrap_or("")
        .ends_with("mdb_temp")
}

pub fn shard_expiry_time(shard_valid_for: Duration) -> u64 {
    use std::ops::Add;

    std::time::SystemTime::now()
        .add(shard_valid_for)
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
mod tests {
    use super::super::shard_format::test_routines::rng_hash;
    use super::*;

    #[test]
    fn test_regex() {
        let mh = rng_hash(0);
        let hex_lower = mh.hex();
        let hex_upper = hex_lower.to_uppercase();
        let hex_mixed: String = hex_lower
            .chars()
            .enumerate()
            .map(|(i, c)| if i % 2 == 0 { c.to_ascii_uppercase() } else { c })
            .collect();

        assert_eq!(parse_shard_filename(format!("/Users/me/temp/{hex_lower}.mdb")), Some(mh));
        assert_eq!(parse_shard_filename(format!("{hex_lower}.mdb")), Some(mh));
        assert_eq!(parse_shard_filename(format!("{hex_upper}.mdb")), Some(mh));
        assert_eq!(parse_shard_filename(format!("{hex_mixed}.mdb")), Some(mh));

        assert_eq!(parse_shard_filename(format!("other_{hex_lower}.mdb")), None);
        assert_eq!(parse_shard_filename(format!("{}.mdb", &hex_lower[..63])), None);
        assert_eq!(parse_shard_filename(format!("{hex_lower}0.mdb")), None);
        assert_eq!(parse_shard_filename(format!("{}g.mdb", &hex_lower[..63])), None);
        assert_eq!(parse_shard_filename(format!("{hex_lower}.mdb_temp")), None);
        assert_eq!(parse_shard_filename(""), None);
    }
}
