use std::collections::HashMap;
use std::fs::{DirEntry, File};
use std::io::{self, Cursor, ErrorKind, Read, Seek, SeekFrom, Write};
use std::mem::size_of;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use base64::Engine;
use base64::engine::GeneralPurpose;
use base64::engine::general_purpose::URL_SAFE;
use tokio::sync::RwLock;
use tracing::{debug, error, warn};
use xet_core_structures::merklehash::MerkleHash;
use xet_runtime::config::XetConfig;
use xet_runtime::error_printer::ErrorPrinter;
use xet_runtime::file_utils::SafeFileCreator;
use xet_runtime::utils::output_bytes;

use self::cache_file_header::CacheFileHeader;
use self::cache_item::{CacheItem, VerificationCell};
use super::error::ChunkCacheError;
use super::{CacheConfig, CacheRange, ChunkCache};
use crate::cas_types::{ChunkRange, Key};

mod cache_file_header;
mod cache_item;
pub mod test_utils;

// consistently use URL_SAFE (also file path safe) base64 codec
pub(crate) const BASE64_ENGINE: GeneralPurpose = URL_SAFE;
const PREFIX_DIR_NAME_LEN: usize = 2;

type OptionResult<T, E> = Result<Option<T>, E>;

#[derive(Debug, Clone)]
struct CacheState {
    inner: HashMap<Key, Vec<VerificationCell<CacheItem>>>,
    num_items: usize,
    total_bytes: u64,
}

impl CacheState {
    fn new(state: HashMap<Key, Vec<VerificationCell<CacheItem>>>, num_items: usize, total_bytes: u64) -> Self {
        Self {
            inner: state,
            num_items,
            total_bytes,
        }
    }

    fn find_match(&self, key: &Key, range: &ChunkRange) -> Option<VerificationCell<CacheItem>> {
        let items = self.inner.get(key)?;

        // attempt to find a matching range in the given key's items using
        for item in items.iter() {
            if item.range.start <= range.start && range.end <= item.range.end {
                return Some(item.clone());
            }
        }
        None
    }

    /// adds an item to the in-memory state
    fn insert(&mut self, key: Key, cache_item: VerificationCell<CacheItem>) {
        self.num_items += 1;
        self.total_bytes += cache_item.len;
        self.inner.entry(key).or_default().push(cache_item);
    }

    /// removes the item at index idx of the given key's items from the in-memory state
    fn remove_at(&mut self, key: &Key, idx: usize) -> Option<VerificationCell<CacheItem>> {
        let items = self.inner.get_mut(key)?;
        if idx >= items.len() {
            return None;
        }
        let cache_item = items.swap_remove(idx);
        if items.is_empty() {
            self.inner.remove(key);
        }
        self.total_bytes -= cache_item.len;
        self.num_items -= 1;
        Some(cache_item)
    }

    /// removes a random item from the in-memory state, returns None if the state is empty
    fn remove_random(&mut self) -> Option<(Key, VerificationCell<CacheItem>)> {
        if self.num_items == 0 {
            return None;
        }
        let (key, idx) = self.random_item()?;
        let cache_item = self.remove_at(&key, idx)?;
        Some((key, cache_item))
    }

    /// returns the key and index within that key for a random item
    fn random_item(&self) -> Option<(Key, usize)> {
        debug_assert_eq!(
            self.inner.values().map(|v| v.len()).sum::<usize>(),
            self.num_items,
            "real num items != stored num items"
        );

        if self.num_items == 0 {
            error!("cache random_item for eviction: no items in cache");
            return None;
        }
        let random_item = rand::random::<u32>() as usize % self.num_items;
        let mut count = 0;
        for (key, items) in self.inner.iter() {
            if random_item < count + items.len() {
                return Some((key.clone(), random_item - count));
            }
            count += items.len();
        }
        // should never occur
        error!("cache random_item for eviction: tried to return random item error not enough items");
        None
    }
}

/// DiskCache is a ChunkCache implementor that saves data on the file system
#[derive(Debug, Clone)]
pub struct DiskCache {
    cache_root: PathBuf,
    capacity: u64,
    state: Arc<RwLock<CacheState>>,
    /// set once a failed delete of an evicted item has been logged as a warning; later ones are logged at debug
    /// level, as a file that cannot be deleted is tried again by later evictions
    delete_failure_warned: Arc<AtomicBool>,
    /// set once a put that was not cached for lack of room has been logged as a warning; later ones are logged at
    /// debug level
    put_skipped_warned: Arc<AtomicBool>,
}

// helper for analysis binary to print inner state
#[cfg(feature = "analysis")]
impl DiskCache {
    pub async fn print(&self) {
        let state = self.state.read().await;
        let total_num_items = state.num_items;
        let total_total_bytes = state.total_bytes;

        println!(
            "total items: {}, total bytes {} for the whole cache",
            total_num_items,
            output_bytes(total_total_bytes)
        );

        for (key, items) in state.inner.iter() {
            println!();
            let num_items = items.len();
            let total_bytes: usize = items.iter().map(|item| item.len).fold(0usize, |acc, len| acc + len as usize);
            println!("key: {key}");
            println!("\ttotal items: {}, total bytes {} for key {key}", num_items, output_bytes(total_bytes as u64));
            println!();
            for item in items.iter() {
                println!(
                    "\titem: chunk range [{}-{}) ; len({}); checksum({})",
                    item.range.start,
                    item.range.end,
                    output_bytes(item.len),
                    item.checksum,
                );
            }
        }
    }
}

impl DiskCache {
    pub async fn num_items(&self) -> usize {
        self.state.read().await.num_items
    }

    pub async fn total_bytes(&self) -> u64 {
        self.state.read().await.total_bytes
    }

    /// initialize will create a new DiskCache with the capacity and cache root based on the config
    /// the cache file system layout is rooted at the provided config.cache_directory and initialize
    /// will attempt to load any pre-existing cache state into memory.
    ///
    /// an configured size of 0 caused initialization to fail
    ///
    /// The cache layout is as follows:
    ///
    /// each key (cas hash) in the cache is a directory, containing "cache items" that each provide
    /// some range of data.
    ///
    /// keys are grouped into subdirectories under the cache rootbased on the first 2 chacters of their
    /// file name, which is base64 encoded, leading to at most 64 * 64 directories under the cache root.
    ///
    /// cache_root/
    /// ├── [ab]/
    /// │   ├── [key 1 (ab123...)]/
    /// │   │   ├── [range 0-100, file_len, file_hash]
    /// │   │   ├── [range 102-300, file_len, file_hash]
    /// │   │   └── [range 900-1024, file_len, file_hash]
    /// │   ├── [key 2 (ab456...)]/
    /// │       └── [range 0-1020, file_len, file_hash]
    /// ├── [cd]/
    /// │   └── [key 3 (cd123...)]/
    /// │       ├── [range 30-31, file_len, file_hash]
    /// │       ├── [range 400-402, file_len, file_hash]
    /// │       ├── [range 404-405, file_len, file_hash]
    /// │       └── [range 679-700, file_len, file_hash]
    pub fn initialize(xet_config: &XetConfig, config: &CacheConfig) -> Result<Self, ChunkCacheError> {
        if config.cache_size == 0 {
            return Err(ChunkCacheError::InvalidArguments);
        }
        let capacity = config.cache_size;
        let cache_root = config.cache_directory.clone();

        // May take a while; don't block the runtime for this.
        let state = Self::initialize_state(&cache_root, capacity, xet_config)?;

        Ok(Self {
            state: Arc::new(RwLock::new(state)),
            cache_root: config.cache_directory.clone(),
            capacity,
            delete_failure_warned: Arc::new(AtomicBool::new(false)),
            put_skipped_warned: Arc::new(AtomicBool::new(false)),
        })
    }

    fn initialize_state(
        cache_root: &PathBuf,
        capacity: u64,
        xet_config: &XetConfig,
    ) -> Result<CacheState, ChunkCacheError> {
        let mut state = HashMap::new();
        let mut total_bytes = 0;
        let mut num_items = 0;
        let max_num_bytes = 2 * capacity;

        let Some(cache_root_readdir) = read_dir(cache_root)? else {
            return Ok(CacheState::new(state, 0, 0));
        };

        // loop through cache root directory, first level containing "prefix" directories
        // each of which may contain key directories with cache items
        for key_prefix_dir in cache_root_readdir {
            let Some(key_prefix_dir) = is_ok_dir(key_prefix_dir)? else {
                continue;
            };

            let key_prefix_dir_name = key_prefix_dir.file_name();
            if key_prefix_dir_name.as_encoded_bytes().len() != PREFIX_DIR_NAME_LEN {
                debug!("prefix dir name len != {PREFIX_DIR_NAME_LEN}");
                continue;
            }

            let Some(key_prefix_readdir) = read_dir(key_prefix_dir.path())? else {
                continue;
            };

            // loop through key directories inside prefix directory
            for key_dir in key_prefix_readdir {
                let key_dir = match is_ok_dir(key_dir) {
                    Ok(Some(dirent)) => dirent,
                    Ok(None) => continue,
                    Err(e) => return Err(e),
                };

                let key_dir_name = key_dir.file_name();

                // asserts that the prefix dir name is actually the prefix of this key dir
                debug_assert_eq!(
                    key_dir_name.as_encoded_bytes()[..PREFIX_DIR_NAME_LEN].to_ascii_uppercase(),
                    key_prefix_dir_name.as_encoded_bytes().to_ascii_uppercase(),
                    "{key_dir_name:?}",
                );

                let key = match try_parse_key(key_dir_name.as_encoded_bytes()) {
                    Ok(key) => key,
                    Err(e) => {
                        debug!("failed to decoded a directory name as a key: {e}");
                        continue;
                    },
                };

                let mut items = Vec::new();

                let key_readdir = match read_dir(key_dir.path()) {
                    Ok(Some(krd)) => krd,
                    Ok(None) => continue,
                    Err(e) => return Err(e),
                };

                // loop through cache items inside key directory
                for item in key_readdir {
                    let cache_item = match try_parse_cache_file(item, capacity, xet_config) {
                        Ok(Some(ci)) => ci,
                        Ok(None) => continue,
                        Err(e) => return Err(e),
                    };

                    total_bytes += cache_item.len;
                    num_items += 1;
                    items.push(VerificationCell::new_unverified(cache_item));

                    // if already filled capacity, stop iterating over cache items
                    if total_bytes >= max_num_bytes {
                        state.insert(key, items);
                        return Ok(CacheState::new(state, num_items, total_bytes));
                    }
                }

                if !items.is_empty() {
                    state.insert(key, items);
                }
            }
        }

        Ok(CacheState::new(state, num_items, total_bytes))
    }

    async fn get_impl(&self, key: &Key, range: &ChunkRange) -> OptionResult<CacheRange, ChunkCacheError> {
        if range.start >= range.end {
            return Err(ChunkCacheError::InvalidArguments);
        }

        loop {
            let Some(cache_item) = self.state.read().await.find_match(key, range) else {
                return Ok(None);
            };

            let path = self.item_path(key, &cache_item)?;

            let mut file = match File::open(&path) {
                Ok(file) => file,
                Err(e) => match e.kind() {
                    ErrorKind::NotFound => {
                        self.remove_item(key, &cache_item).await?;
                        continue;
                    },
                    _ => return Err(e.into()),
                },
            };

            if !cache_item.is_verified() {
                let checksum = crc32_from_reader(&mut file)?;
                if checksum == cache_item.checksum {
                    cache_item.verify();
                    file.rewind()?;
                } else {
                    debug!("computed checksum {checksum} mismatch on cache item {key}/{cache_item}");
                    self.remove_item(key, &cache_item).await?;
                    continue;
                }
            }

            let mut file_reader = std::io::BufReader::new(file);

            let Ok(header) = CacheFileHeader::deserialize(&mut file_reader)
                .debug_error(format!("failed to deserialize cache file header on path: {path:?}"))
            else {
                self.remove_item(key, &cache_item).await?;
                continue;
            };

            let start = cache_item.range.start;
            let result_buf = get_range_from_cache_file(&header, &mut file_reader, range, start)?;
            return Ok(Some(result_buf));
        }
    }

    async fn put_impl(
        &self,
        key: &Key,
        range: &ChunkRange,
        chunk_byte_indices: &[u32],
        data: &[u8],
    ) -> Result<(), ChunkCacheError> {
        if range.start >= range.end
            || chunk_byte_indices.len() != (range.end - range.start + 1) as usize
            // chunk_byte_indices is guaranteed to be more than 1 element at this point
            || chunk_byte_indices[0] != 0
            || *chunk_byte_indices.last().unwrap() as usize != data.len()
            || !strictly_increasing(chunk_byte_indices)
        {
            return Err(ChunkCacheError::InvalidArguments);
        }

        // check if we already contain the range
        loop {
            // the read guard must be dropped before validate_match, which takes the write lock to remove a stale item
            let Some(cache_item) = self.state.read().await.find_match(key, range) else {
                break;
            };
            if self.validate_match(key, range, chunk_byte_indices, data, &cache_item).await? {
                return Ok(());
            }
        }

        let header = CacheFileHeader::new(chunk_byte_indices);
        let mut header_buf = Vec::with_capacity(header.header_len());
        header.serialize(&mut header_buf)?;
        let len = (header_buf.len() + data.len()) as u64;
        if len > self.capacity {
            // refusing to add this item as it is too large for the cache with configured capacity
            return Ok(());
        }

        let checksum = {
            let mut hasher = crc32fast::Hasher::new();
            hasher.update(&header_buf);
            hasher.update(data);
            hasher.finalize()
        };

        let cache_item = CacheItem {
            range: *range,
            len,
            checksum,
        };

        // write cache item file
        let path = self.item_path(key, &cache_item)?;
        // Emptied key directories are only removed under the state write lock. Creating the temporary file under
        // the read lock keeps the key directory from being removed between its creation and the file's; once the
        // temporary file exists the directory is not empty and stays.
        let mut fw = {
            let _state_read = self.state.read().await;
            SafeFileCreator::new(&path)?
        };
        fw.write_all(&header_buf)?;
        fw.write_all(data)?;

        // evict items after ensuring the file write but before committing to cache state
        // to avoid removing new item.
        let mut state_write = self.state.write().await;

        // acquiring lock to state before closing the file
        // this will ensure that this thread is the only one writing to the final
        // cache file but allowing other threads to modify the state while we write the file
        // before committing it.
        if state_write.find_match(key, range).is_some() {
            // another thread already added this item or overlapping item while this thread
            // was writing the file
            fw.abort()?;
            return Ok(());
        }

        // Evict entries to make sure we have enough room.
        if !self.evict_to_fit(&mut state_write, cache_item.len) {
            // not enough evicted files could be deleted; skip caching this item to stay within capacity
            if self.put_skipped_warned.swap(true, Ordering::Relaxed) {
                debug!("not caching {key}/{cache_item}: no room could be made");
            } else {
                warn!(
                    "not caching {key}/{cache_item}: no room could be made as cached files could not be deleted; \
                     further skipped items are logged at debug level"
                );
            }
            fw.abort()?;
            // the temporary file may have been the only entry in a key directory created for this item
            remove_untracked_key_dir(&state_write, key, &path);
            return Ok(());
        }
        fw.close()?;

        // add the item info in-memory state after evictions are done
        state_write.insert(key.clone(), VerificationCell::new_verified(cache_item));

        Ok(())
    }

    /// Evicts random items and deletes their files until a new item of `new_item_len` bytes fits within capacity.
    /// Returns false if not enough room could be made.
    ///
    /// Takes the locked state so that an evicted file is gone before a concurrent put can re-add the same item:
    /// both use the same path, and a delete after the lock is released could remove the new file.
    ///
    /// A failed delete (e.g. the file is open elsewhere on Windows) does not fail the eviction: the item is set
    /// aside and tracked again before returning, so the in-memory accounting keeps matching the directory, and
    /// other items are evicted instead. Eviction stops as soon as the items that could not be deleted leave no room
    /// for the new item, rather than deleting the rest of the cache for nothing.
    fn evict_to_fit(&self, state: &mut CacheState, new_item_len: u64) -> bool {
        let original_num_items = state.num_items;
        let original_total_bytes = state.total_bytes;
        let mut undeletable = Vec::new();
        let mut undeletable_bytes = 0;

        let has_room = loop {
            if state.total_bytes + undeletable_bytes + new_item_len <= self.capacity {
                break true;
            }
            if undeletable_bytes + new_item_len > self.capacity {
                break false;
            }
            let Some((key, cache_item)) = state.remove_random() else {
                break false;
            };
            let deleted = self.item_path(&key, &cache_item).and_then(|path| {
                remove_file(&path)?;
                remove_untracked_key_dir(state, &key, &path);
                Ok(())
            });
            if let Err(e) = deleted {
                if self.delete_failure_warned.swap(true, Ordering::Relaxed) {
                    debug!("failed to delete evicted cache item {key}/{cache_item}, keeping it: {e}");
                } else {
                    warn!(
                        "failed to delete evicted cache item {key}/{cache_item}, keeping it: {e}; \
                         further failed deletes are logged at debug level"
                    );
                }
                undeletable_bytes += cache_item.len;
                undeletable.push((key, cache_item));
            }
        };

        for (key, cache_item) in undeletable {
            state.insert(key, cache_item);
        }
        debug!(
            "cache evicted {} items totaling {}",
            original_num_items - state.num_items,
            output_bytes(original_total_bytes - state.total_bytes)
        );
        has_room
    }

    // on a non-error case, returns true if the item is a good match and a new item should not be inserted
    // returns false if not a good match and should be removed.
    async fn validate_match(
        &self,
        key: &Key,
        range: &ChunkRange,
        chunk_byte_indices: &[u32],
        data: &[u8],
        cache_item: &VerificationCell<CacheItem>,
    ) -> Result<bool, ChunkCacheError> {
        // this is a redundant check
        if range.start < cache_item.range.start || range.end > cache_item.range.end {
            return Err(ChunkCacheError::BadRange);
        }

        // validate stored data
        let path = self.item_path(key, cache_item)?;

        let Ok(mut file) = File::open(path) else {
            self.remove_item(key, cache_item).await?;
            return Ok(false);
        };
        let md = file.metadata()?;
        if md.len() != cache_item.len {
            self.remove_item(key, cache_item).await?;
            return Ok(false);
        }
        let mut buf = Vec::with_capacity(md.len() as usize);
        file.read_to_end(&mut buf)?;
        let checksum = crc32fast::hash(&buf);
        if checksum != cache_item.checksum {
            self.remove_item(key, cache_item).await?;
            return Ok(false);
        }
        let mut reader = Cursor::new(buf);
        let Ok(header) = CacheFileHeader::deserialize(&mut reader) else {
            self.remove_item(key, cache_item).await?;
            return Ok(false);
        };

        // validate the chunk_byte_indices and data input against stored data
        // the chunk_byte_indices should match the chunk lengths, if the ranges
        // don't start at the same chunk, values will be different, what's important
        // to match is the chunk lengths, i.e. difference in the offsets.
        let idx_start = (range.start - cache_item.range.start) as usize;
        let idx_end = (range.end - cache_item.range.start + 1) as usize;
        for i in idx_start..idx_end - 1 {
            let stored_diff = header.chunk_byte_indices[i + 1] - header.chunk_byte_indices[i];
            let given_diff = chunk_byte_indices[i + 1 - idx_start] - chunk_byte_indices[i - idx_start];
            if stored_diff != given_diff {
                debug!(
                    "failed to match chunk lens for these chunk offsets {} {:?}\n{} {:?}",
                    cache_item.range,
                    &header.chunk_byte_indices[idx_start..idx_end],
                    range,
                    chunk_byte_indices
                );
                return Err(ChunkCacheError::InvalidArguments);
            }
        }

        let stored = get_range_from_cache_file(&header, &mut reader, range, cache_item.range.start)?;
        if data != stored.data {
            return Err(ChunkCacheError::InvalidArguments);
        }
        Ok(true)
    }

    /// removes an item from both the in-memory state of the cache and the file system
    ///
    /// does nothing if this exact item is no longer in the state: its file was already deleted by whoever removed
    /// it, and an equal item now in the state, with a file at the same path, comes from a newer put
    async fn remove_item(&self, key: &Key, cache_item: &VerificationCell<CacheItem>) -> Result<(), ChunkCacheError> {
        // the lock is held until the file is deleted, see `evict_to_fit`
        let mut state = self.state.write().await;
        let Some(idx) = state
            .inner
            .get(key)
            .and_then(|items| items.iter().position(|item| item.is_same_cell(cache_item)))
        else {
            return Ok(());
        };

        // delete before untracking: if the delete fails the item stays tracked and the error is returned, so the
        // in-memory accounting keeps matching the directory
        let path = self.item_path(key, cache_item)?;
        remove_file(&path)?;
        state.remove_at(key, idx);
        remove_untracked_key_dir(&state, key, &path);
        Ok(())
    }

    fn item_path(&self, key: &Key, cache_item: &CacheItem) -> Result<PathBuf, ChunkCacheError> {
        Ok(self.cache_root.join(key_dir(key)).join(cache_item.file_name()?))
    }
}

fn crc32_from_reader(reader: &mut impl Read) -> Result<u32, ChunkCacheError> {
    const CRC_BUFFER_SIZE: usize = 4096;
    let mut buf = [0u8; CRC_BUFFER_SIZE];
    let mut hasher = crc32fast::Hasher::new();
    loop {
        let num_read = reader.read(&mut buf)?;
        if num_read == 0 {
            break;
        }
        hasher.update(&buf[..num_read])
    }
    Ok(hasher.finalize())
}

fn strictly_increasing(chunk_byte_indices: &[u32]) -> bool {
    for i in 1..chunk_byte_indices.len() {
        if chunk_byte_indices[i - 1] >= chunk_byte_indices[i] {
            return false;
        }
    }
    true
}

fn get_range_from_cache_file<R: Read + Seek>(
    header: &CacheFileHeader,
    file_contents: &mut R,
    range: &ChunkRange,
    start: u32,
) -> Result<CacheRange, ChunkCacheError> {
    let start_idx = (range.start - start) as usize;
    let end_idx = (range.end - start) as usize;
    let start_byte = header.chunk_byte_indices.get(start_idx).ok_or(ChunkCacheError::BadRange)?;
    let end_byte = header.chunk_byte_indices.get(end_idx).ok_or(ChunkCacheError::BadRange)?;
    file_contents.seek(SeekFrom::Start((*start_byte as usize + header.header_len()) as u64))?;
    let mut data = vec![0; (end_byte - start_byte) as usize];
    file_contents.read_exact(&mut data)?;
    let offsets: Vec<u32> = header.chunk_byte_indices[start_idx..=end_idx]
        .iter()
        .map(|v| *v - header.chunk_byte_indices[start_idx])
        .collect();

    debug_assert_eq!(range.end - range.start, offsets.len() as u32 - 1);

    Ok(CacheRange {
        offsets,
        data,
        range: *range,
    })
}

// wrapper over std::fs::read_dir
// returns Ok(None) on a not found error
fn read_dir(path: impl AsRef<Path>) -> OptionResult<std::fs::ReadDir, ChunkCacheError> {
    match std::fs::read_dir(path) {
        Ok(rd) => Ok(Some(rd)),
        Err(e) => {
            if e.kind() == ErrorKind::NotFound {
                Ok(None)
            } else {
                Err(e.into())
            }
        },
    }
}

// returns Ok(Some(_)) if result dirent is a directory, Ok(None) if was removed
// also returns an Ok(None) if the dirent is not a directory, in which case we should
//   not remove it in case the user put something inadvertently or intentionally,
//   but not attempt to parse it as a valid cache directory.
// Err(_) if an unrecoverable error occurred
fn is_ok_dir(dir_result: Result<DirEntry, io::Error>) -> OptionResult<DirEntry, ChunkCacheError> {
    let dirent = match dir_result {
        Ok(kd) => kd,
        Err(e) => {
            if e.kind() == ErrorKind::NotFound {
                return Ok(None);
            }
            return Err(e.into());
        },
    };
    let md = match dirent.metadata() {
        Ok(md) => md,
        Err(e) => {
            if e.kind() == ErrorKind::NotFound {
                return Ok(None);
            }
            return Err(e.into());
        },
    };
    if !md.is_dir() {
        debug!("CACHE: expected directory at {:?}, is not directory", dirent.path());
        return Ok(None);
    }
    Ok(Some(dirent))
}

// given a result from readdir attempts to parse it as a cache file handle
// i.e. validate its file name against the contents (excluding file-hash-validation)
// validate that it is a file, correct len, and is not too large.
fn try_parse_cache_file(
    file_result: io::Result<DirEntry>,
    capacity: u64,
    config: &XetConfig,
) -> OptionResult<CacheItem, ChunkCacheError> {
    let item = match file_result {
        Ok(item) => item,
        Err(e) => {
            if e.kind() == ErrorKind::NotFound {
                return Ok(None);
            }
            return Err(e.into());
        },
    };
    let md = match item.metadata() {
        Ok(md) => md,
        Err(e) => {
            if e.kind() == ErrorKind::NotFound {
                return Ok(None);
            }
            return Err(e.into());
        },
    };

    if !md.is_file() {
        return Ok(None);
    }
    if md.len() > config.chunk_cache.size_bytes {
        return Err(ChunkCacheError::general(format!(
            "Cache directory contains a file larger than {} GB, cache directory state is invalid",
            (config.chunk_cache.size_bytes as f64 / (1 << 30) as f64)
        )));
    }

    // don't track an item that takes up the whole capacity
    if md.len() > capacity {
        return Ok(None);
    }

    let cache_item = match CacheItem::parse(item.file_name().as_encoded_bytes())
        .debug_error("failed to decode a file name as a cache item")
    {
        Ok(i) => i,
        Err(e) => {
            debug!("not a valid cache file, removing: {:?} {e:?}", item.file_name());
            remove_file(item.path())?;
            return Ok(None);
        },
    };
    if md.len() != cache_item.len {
        // file is invalid, remove it
        debug!(
            "cache file len {} does not match expected length {}, removing path: {:?}",
            md.len(),
            cache_item.len,
            item.path()
        );
        remove_file(item.path())?;
        return Ok(None);
    }
    Ok(Some(cache_item))
}

/// removes a file but disregards a "NotFound" error if the file is already gone
fn remove_file(path: impl AsRef<Path>) -> Result<(), ChunkCacheError> {
    if let Err(e) = std::fs::remove_file(path)
        && e.kind() != ErrorKind::NotFound
    {
        return Err(e.into());
    }
    Ok(())
}

/// removes a directory but disregards a "NotFound" error if the directory is already gone
fn remove_dir(path: impl AsRef<Path>) -> Result<(), ChunkCacheError> {
    if let Err(e) = std::fs::remove_dir(path)
        && e.kind() != ErrorKind::NotFound
    {
        return Err(e.into());
    }
    Ok(())
}

// assumes dir_path is a path to a key directory i.e. cache_root/<prefix_dir>/<key_dir>
// assumes a misformatted path is an error
// checks if the directory is empty and removes it if so, then checks if the prefix dir is empty and removes it if so
fn check_remove_dir(dir_path: impl AsRef<Path>) -> Result<(), ChunkCacheError> {
    let readdir = match read_dir(&dir_path)? {
        Some(rd) => rd,
        None => return Ok(()),
    };
    if readdir.peekable().peek().is_some() {
        return Ok(());
    }
    // directory empty, remove it
    remove_dir(&dir_path)?;

    // try to check and remove the prefix dir
    let prefix_dir = dir_path.as_ref().parent().ok_or(ChunkCacheError::Infallible)?;

    let prefix_readdir = match read_dir(prefix_dir)? {
        Some(prd) => prd,
        None => return Ok(()),
    };
    if prefix_readdir.peekable().peek().is_some() {
        return Ok(());
    }
    // directory empty, remove it
    remove_dir(prefix_dir)
}

/// Removes the key directory holding `item_path` if it is empty, once `key` has no tracked items left.
/// Best-effort: an empty directory left behind is harmless.
///
/// Must be called with the state write lock held, see `DiskCache::put_impl`.
fn remove_untracked_key_dir(state: &CacheState, key: &Key, item_path: &Path) {
    if state.inner.contains_key(key) {
        return;
    }
    if let Some(dir_path) = item_path.parent() {
        let _ = check_remove_dir(dir_path).debug_error("failed to remove empty cache key directory");
    }
}

/// tries to parse just a Key from a file name encoded by fn `key_dir`
/// expects only the key portion of the file path, with the prefix not present.
fn try_parse_key(file_name: &[u8]) -> Result<Key, ChunkCacheError> {
    let buf = BASE64_ENGINE.decode(file_name)?;
    let hash = MerkleHash::from_slice(&buf[..size_of::<MerkleHash>()])?;
    let prefix = String::from(std::str::from_utf8(&buf[size_of::<MerkleHash>()..])?);
    Ok(Key { prefix, hash })
}

/// key_dir returns a directory name string formed from the key
/// the format is BASE64_encode([ key.hash[..], key.prefix.as_bytes()[..] ])
fn key_dir(key: &Key) -> PathBuf {
    let prefix_bytes = key.prefix.as_bytes();
    let mut buf = vec![0u8; size_of::<MerkleHash>() + prefix_bytes.len()];
    buf[..size_of::<MerkleHash>()].copy_from_slice(key.hash.as_bytes());
    buf[size_of::<MerkleHash>()..].copy_from_slice(prefix_bytes);
    let encoded = BASE64_ENGINE.encode(&buf);
    let prefix_dir = &encoded[..PREFIX_DIR_NAME_LEN];
    let dir_str = format!("{prefix_dir}/{encoded}");
    PathBuf::from(dir_str)
}

#[async_trait]
impl ChunkCache for DiskCache {
    async fn get(&self, key: &Key, range: &ChunkRange) -> Result<Option<CacheRange>, ChunkCacheError> {
        self.get_impl(key, range).await
    }

    async fn put(
        &self,
        key: &Key,
        range: &ChunkRange,
        chunk_byte_indices: &[u32],
        data: &[u8],
    ) -> Result<(), ChunkCacheError> {
        self.put_impl(key, range, chunk_byte_indices, data).await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::time::Duration;

    use rand::SeedableRng;
    use rand::rngs::StdRng;
    use tempfile::TempDir;
    use xet_runtime::config::XetConfig;
    use xet_runtime::utils::output_bytes;

    use super::super::{CacheConfig, ChunkCache};
    use super::test_utils::*;
    use super::{DiskCache, try_parse_key};
    use crate::cas_types::{ChunkRange, Key};

    const RANDOM_SEED: u64 = 9089 << 20 | 120043;

    const DEFAULT_CHUNK_CACHE_CAPACITY: u64 = 10_000_000_000;

    #[tokio::test]
    async fn test_get_cache_empty() {
        let mut rng = StdRng::seed_from_u64(RANDOM_SEED);
        let cache_root = TempDir::new().unwrap();
        let config = CacheConfig {
            cache_directory: cache_root.path().to_path_buf(),
            cache_size: DEFAULT_CHUNK_CACHE_CAPACITY,
        };
        let xet_config = XetConfig::new();
        let cache = DiskCache::initialize(&xet_config, &config).unwrap();
        assert!(
            cache
                .get(&random_key(&mut rng), &random_range(&mut rng))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn test_put_get_simple() {
        let mut rng = StdRng::seed_from_u64(RANDOM_SEED);
        let cache_root = TempDir::new().unwrap();
        let config = CacheConfig {
            cache_directory: cache_root.path().to_path_buf(),
            cache_size: DEFAULT_CHUNK_CACHE_CAPACITY,
        };
        let xet_config = XetConfig::new();
        let cache = DiskCache::initialize(&xet_config, &config).unwrap();

        let key = random_key(&mut rng);
        let range = ChunkRange::new(0, 4);
        let (chunk_byte_indices, data) = random_bytes(&mut rng, &range, RANGE_LEN);
        let put_result = cache.put(&key, &range, &chunk_byte_indices, data.as_slice()).await;
        assert!(put_result.is_ok(), "{put_result:?}");

        print_directory_contents(cache_root.as_ref());

        // hit
        let cache_result = cache.get(&key, &range).await.unwrap();
        assert!(cache_result.is_some());
        let cache_range = cache_result.unwrap();
        assert_eq!(cache_range.data, data);
        assert_eq!(cache_range.range, range);
        assert_eq!(cache_range.offsets, chunk_byte_indices);

        let miss_range = ChunkRange::new(100, 101);
        // miss
        assert!(cache.get(&key, &miss_range).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn test_put_get_subrange() {
        let mut rng = StdRng::seed_from_u64(RANDOM_SEED);
        let cache_root = TempDir::new().unwrap();
        let config = CacheConfig {
            cache_directory: cache_root.path().to_path_buf(),
            cache_size: DEFAULT_CHUNK_CACHE_CAPACITY,
        };
        let xet_config = XetConfig::new();
        let cache = DiskCache::initialize(&xet_config, &config).unwrap();

        let key = random_key(&mut rng);
        // following parts of test assume overall inserted range includes chunk 0
        let range = ChunkRange::new(0, 4);
        let (chunk_byte_indices, data) = random_bytes(&mut rng, &range, RANGE_LEN);
        let put_result = cache.put(&key, &range, &chunk_byte_indices, data.as_slice()).await;
        assert!(put_result.is_ok(), "{put_result:?}");

        print_directory_contents(cache_root.as_ref());

        for start in range.start..range.end {
            for end in (start + 1)..=range.end {
                let sub_range = ChunkRange::new(start, end);
                let get_result = cache.get(&key, &sub_range).await.unwrap();
                assert!(get_result.is_some(), "range: [{start} {end})");
                let cache_range = get_result.unwrap();
                assert_eq!(cache_range.range, sub_range);
                // assert that offsets has 1 more item than the range len difference
                assert_eq!(cache_range.offsets.len() as u32, sub_range.end - sub_range.start + 1);

                for (expected, actual) in chunk_byte_indices[(start as usize)..=(end as usize)]
                    .iter()
                    .map(|v| *v - chunk_byte_indices[start as usize])
                    .zip(cache_range.offsets.iter())
                {
                    assert_eq!(*actual, expected);
                }

                let start_byte = chunk_byte_indices[sub_range.start as usize] as usize;
                let end_byte = chunk_byte_indices[sub_range.end as usize] as usize;
                let data_portion = &data[start_byte..end_byte];
                assert_eq!(data_portion, &cache_range.data);
            }
        }
    }

    #[tokio::test]
    async fn test_puts_eviction() {
        const MIN_NUM_KEYS: u32 = 12;
        const CAP: u64 = (RANGE_LEN * (MIN_NUM_KEYS - 1)) as u64;
        let cache_root = TempDir::new().unwrap();
        let config = CacheConfig {
            cache_directory: cache_root.path().to_path_buf(),
            cache_size: CAP,
        };
        let xet_config = XetConfig::new();
        let cache = DiskCache::initialize(&xet_config, &config).unwrap();
        let mut it = RandomEntryIterator::std_from_seed(RANDOM_SEED);

        // fill the cache to almost capacity
        for _ in 0..MIN_NUM_KEYS {
            let (key, range, offsets, data) = it.next().unwrap();
            assert!(cache.put(&key, &range, &offsets, &data).await.is_ok());
        }
        let total_bytes = cache.total_bytes().await;
        assert!(total_bytes <= CAP, "cache size: {} <= {}", output_bytes(total_bytes), output_bytes(CAP));

        let (key, range, offsets, data) = it.next().unwrap();
        let result = cache.put(&key, &range, &offsets, &data).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_same_puts_noop() {
        let cache_root = TempDir::new().unwrap();
        let config = CacheConfig {
            cache_directory: cache_root.path().to_path_buf(),
            cache_size: DEFAULT_CHUNK_CACHE_CAPACITY,
        };
        let xet_config = XetConfig::new();
        let cache = DiskCache::initialize(&xet_config, &config).unwrap();
        let mut it = RandomEntryIterator::std_from_seed(RANDOM_SEED).with_range_len(1000);
        let (key, range, offsets, data) = it.next().unwrap();
        assert!(cache.put(&key, &range, &offsets, &data).await.is_ok());
        assert!(cache.put(&key, &range, &offsets, &data).await.is_ok());
    }

    #[tokio::test]
    async fn test_put_over_stale_item_does_not_deadlock() {
        let cache_root = TempDir::new().unwrap();
        let config = CacheConfig {
            cache_directory: cache_root.path().to_path_buf(),
            cache_size: DEFAULT_CHUNK_CACHE_CAPACITY,
        };
        let xet_config = XetConfig::new();
        let cache = DiskCache::initialize(&xet_config, &config).unwrap();
        let mut it = RandomEntryIterator::std_from_seed(RANDOM_SEED);
        let (key, range, offsets, data) = it.next().unwrap();
        let (other_key, other_range, other_offsets, other_data) = it.next().unwrap();
        cache.put(&key, &range, &offsets, &data).await.unwrap();
        cache.put(&other_key, &other_range, &other_offsets, &other_data).await.unwrap();

        let cache_item = cache.state.read().await.find_match(&key, &range).unwrap();
        std::fs::remove_file(cache.item_path(&key, &cache_item).unwrap()).unwrap();

        let timeout = Duration::from_secs(5);
        tokio::time::timeout(timeout, cache.put(&key, &range, &offsets, &data))
            .await
            .expect("put over a stale item deadlocked")
            .unwrap();

        let get_result = tokio::time::timeout(timeout, cache.get(&other_key, &other_range))
            .await
            .expect("get after a put over a stale item deadlocked");
        assert_eq!(get_result.unwrap().unwrap().data, other_data);
        assert_eq!(cache.get(&key, &range).await.unwrap().unwrap().data, data);
    }

    #[tokio::test]
    async fn test_overlap_range_data_mismatch_fail() {
        let setup = || async move {
            let mut it = RandomEntryIterator::std_from_seed(RANDOM_SEED);
            let cache_root = TempDir::new().unwrap();
            let config = CacheConfig {
                cache_directory: cache_root.path().to_path_buf(),
                cache_size: DEFAULT_CHUNK_CACHE_CAPACITY,
            };
            let xet_config = XetConfig::new();
            let cache = DiskCache::initialize(&xet_config, &config).unwrap();
            let (key, range, offsets, data) = it.next().unwrap();
            assert!(cache.put(&key, &range, &offsets, &data).await.is_ok());
            (cache_root, cache, key, range, offsets, data)
        };

        // bad offsets
        // totally random, mismatch len from range
        let (_cache_root, cache, key, range, mut offsets, data) = setup().await;
        offsets.remove(1);
        assert!(cache.put(&key, &range, &offsets, &data).await.is_err());

        // start isn't 0
        let (_cache_root, cache, key, range, mut offsets, data) = setup().await;
        offsets[0] = 100;
        assert!(cache.put(&key, &range, &offsets, &data).await.is_err());

        // end isn't data.len()
        let (_cache_root, cache, key, range, mut offsets, data) = setup().await;
        *offsets.last_mut().unwrap() = data.len() as u32 + 1;
        assert!(cache.put(&key, &range, &offsets, &data).await.is_err());

        // not strictly increasing
        let (_cache_root, cache, key, range, mut offsets, data) = setup().await;
        offsets[2] = offsets[1];
        assert!(cache.put(&key, &range, &offsets, &data).await.is_err());

        // not matching
        let (_cache_root, cache, key, range, mut offsets, data) = setup().await;
        offsets[1] += 1;
        assert!(cache.put(&key, &range, &offsets, &data).await.is_err());

        // bad data
        // size mismatch given offsets
        let (_cache_root, cache, key, range, offsets, data) = setup().await;
        assert!(cache.put(&key, &range, &offsets, &data[1..]).await.is_err());

        // data changed
        let (_cache_root, cache, key, range, offsets, mut data) = setup().await;
        data[0] += 1;
        assert!(cache.put(&key, &range, &offsets, &data).await.is_err());
    }

    #[tokio::test]
    async fn test_initialize_non_empty() {
        let cache_root = TempDir::new().unwrap();
        let config = CacheConfig {
            cache_directory: cache_root.path().to_path_buf(),
            cache_size: DEFAULT_CHUNK_CACHE_CAPACITY,
        };
        let xet_config = XetConfig::new();
        let cache = DiskCache::initialize(&xet_config, &config).unwrap();

        let mut it = RandomEntryIterator::std_from_seed(RANDOM_SEED);

        let mut keys_and_ranges = Vec::new();

        for _ in 0..20 {
            let (key, range, offsets, data) = it.next().unwrap();
            assert!(cache.put(&key, &range, &offsets, &data).await.is_ok());
            keys_and_ranges.push((key, range));
        }

        let cache2 = DiskCache::initialize(&xet_config, &config).unwrap();
        for (i, (key, range)) in keys_and_ranges.iter().enumerate() {
            let get_result = cache2.get(&key, &range).await;
            assert!(get_result.is_ok(), "{i} {get_result:?}");
            assert!(get_result.unwrap().is_some(), "{i}");
        }

        let cache_keys = cache.state.read().await.inner.keys().cloned().collect::<BTreeSet<_>>();
        let cache2_keys = cache2.state.read().await.inner.keys().cloned().collect::<BTreeSet<_>>();
        assert_eq!(cache_keys, cache2_keys);
    }

    #[tokio::test]
    async fn test_initialize_too_large_file() {
        const LARGE_FILE: u64 = 1000;
        let cache_root = TempDir::new().unwrap();
        let config = CacheConfig {
            cache_directory: cache_root.path().to_path_buf(),
            cache_size: DEFAULT_CHUNK_CACHE_CAPACITY,
        };
        let xet_config = XetConfig::new();
        let cache = DiskCache::initialize(&xet_config, &config).unwrap();
        let mut it = RandomEntryIterator::std_from_seed(RANDOM_SEED).with_range_len(LARGE_FILE as u32);

        let (key, range, offsets, data) = it.next().unwrap();
        cache.put(&key, &range, &offsets, &data).await.unwrap();
        let config = CacheConfig {
            cache_directory: cache_root.path().to_path_buf(),
            cache_size: LARGE_FILE - 1,
        };
        let cache2 = DiskCache::initialize(&xet_config, &config).unwrap();

        assert_eq!(cache2.total_bytes().await, 0);
    }

    #[tokio::test]
    async fn test_initialize_stops_loading_early_with_too_many_files() {
        const LARGE_FILE: u64 = 1000;
        let cache_root = TempDir::new().unwrap();
        let xet_config = XetConfig::new();
        let config = CacheConfig {
            cache_directory: cache_root.path().to_path_buf(),
            cache_size: LARGE_FILE * 10,
        };
        let cache = DiskCache::initialize(&xet_config, &config).unwrap();
        let mut it = RandomEntryIterator::std_from_seed(RANDOM_SEED).with_range_len(LARGE_FILE as u32);
        for _ in 0..10 {
            let (key, range, offsets, data) = it.next().unwrap();
            cache.put(&key, &range, &offsets, &data).await.unwrap();
        }

        let cap2 = LARGE_FILE * 2;
        let config = CacheConfig {
            cache_directory: cache_root.path().to_path_buf(),
            cache_size: cap2,
        };
        let cache2 = DiskCache::initialize(&xet_config, &config).unwrap();

        assert!(cache2.total_bytes().await < cap2 * 3, "{} < {}", cache2.total_bytes().await, cap2 * 3);
    }

    #[test]
    fn test_dir_name_to_key() {
        let s = "oL-Xqk1J00kVe1U4kCko-Kw4zaVv3-4U73i27w5DViBkZWZhdWx0";
        let key = try_parse_key(s.as_bytes());
        assert!(key.is_ok(), "{key:?}")
    }

    #[tokio::test]
    async fn test_unknown_eviction() {
        let cache_root = TempDir::new().unwrap();
        let capacity = 12 * RANGE_LEN as u64;
        let xet_config = XetConfig::new();
        let config = CacheConfig {
            cache_directory: cache_root.path().to_path_buf(),
            cache_size: capacity,
        };
        let cache = DiskCache::initialize(&xet_config, &config).unwrap();
        let mut it = RandomEntryIterator::std_from_seed(RANDOM_SEED);
        let (key, range, chunk_byte_indices, data) = it.next().unwrap();
        cache.put(&key, &range, &chunk_byte_indices, &data).await.unwrap();

        let cache2 = DiskCache::initialize(&xet_config, &config).unwrap();
        let get_result = cache2.get(&key, &range).await;
        assert!(get_result.is_ok());
        assert!(get_result.unwrap().is_some());

        let (key2, range2, chunk_byte_indices2, data2) = it.next().unwrap();
        assert!(cache2.put(&key2, &range2, &chunk_byte_indices2, &data2).await.is_ok());

        let mut get_result_1 = cache2.get(&key, &range).await.unwrap();
        let mut i = 0;
        while get_result_1.is_some() && i < 50 {
            i += 1;
            let (key2, range2, chunk_byte_indices2, data2) = it.next().unwrap();
            cache2.put(&key2, &range2, &chunk_byte_indices2, &data2).await.unwrap();
            get_result_1 = cache2.get(&key, &range).await.unwrap();
        }
        if get_result_1.is_some() {
            // randomness didn't evict the record after 50 tries, don't test this case now
            return;
        }
        // we've evicted the original record from the cache
        // note using the original cache handle without updates!
        let get_result_post_eviction = cache.get(&key, &range).await;
        assert!(get_result_post_eviction.is_ok());
        assert!(get_result_post_eviction.unwrap().is_none());
    }

    #[tokio::test]
    async fn put_subrange() {
        let cache_root = TempDir::new().unwrap();
        let config = CacheConfig {
            cache_directory: cache_root.path().to_path_buf(),
            cache_size: DEFAULT_CHUNK_CACHE_CAPACITY,
        };
        let xet_config = XetConfig::new();
        let cache = DiskCache::initialize(&xet_config, &config).unwrap();

        let (key, range, chunk_byte_indices, data) = RandomEntryIterator::std_from_seed(RANDOM_SEED).next().unwrap();
        cache.put(&key, &range, &chunk_byte_indices, &data).await.unwrap();
        let total_bytes = cache.total_bytes().await;

        // left range
        let left_range = ChunkRange::new(range.start, range.end - 1);
        let left_chunk_byte_indices = &chunk_byte_indices[..chunk_byte_indices.len() - 1];
        let left_data = &data[..*left_chunk_byte_indices.last().unwrap() as usize];
        assert!(cache.put(&key, &left_range, left_chunk_byte_indices, left_data).await.is_ok());
        assert_eq!(total_bytes, cache.total_bytes().await);

        // right range
        let right_range = ChunkRange::new(range.start + 1, range.end);
        let right_chunk_byte_indices: Vec<u32> =
            (&chunk_byte_indices[1..]).iter().map(|v| v - chunk_byte_indices[1]).collect();
        let right_data = &data[chunk_byte_indices[1] as usize..];
        assert!(
            cache
                .put(&key, &right_range, &right_chunk_byte_indices, right_data)
                .await
                .is_ok()
        );
        assert_eq!(total_bytes, cache.total_bytes().await);

        // middle range
        let middle_range = ChunkRange::new(range.start + 1, range.end - 1);
        let middle_chunk_byte_indices: Vec<u32> = (&chunk_byte_indices[1..(chunk_byte_indices.len() - 1)])
            .iter()
            .map(|v| v - chunk_byte_indices[1])
            .collect();
        let middle_data =
            &data[chunk_byte_indices[1] as usize..chunk_byte_indices[chunk_byte_indices.len() - 2] as usize];

        assert!(
            cache
                .put(&key, &middle_range, &middle_chunk_byte_indices, middle_data)
                .await
                .is_ok()
        );
        assert_eq!(total_bytes, cache.total_bytes().await);
    }

    #[tokio::test]
    async fn test_evictions_with_multiple_range_per_key() {
        const NUM: u32 = 12;
        let cache_root = TempDir::new().unwrap();
        let capacity = (NUM * RANGE_LEN) as u64;
        let xet_config = XetConfig::new();
        let config = CacheConfig {
            cache_directory: cache_root.path().to_path_buf(),
            cache_size: capacity,
        };
        let cache = DiskCache::initialize(&xet_config, &config).unwrap();
        let mut it = RandomEntryIterator::std_from_seed(RANDOM_SEED).with_one_chunk_ranges(true);
        let (key, _, _, _) = it.next().unwrap();
        let mut previously_put: Vec<(Key, ChunkRange)> = Vec::new();

        for _ in 0..(NUM / 2) {
            let (key2, mut range, chunk_byte_indices, data) = it.next().unwrap();
            while previously_put.iter().any(|(_, r)| r.start == range.start) {
                range.start += 1 % 1000;
            }
            cache.put(&key, &range, &chunk_byte_indices, &data).await.unwrap();
            previously_put.push((key.clone(), range.clone()));
            cache.put(&key2, &range, &chunk_byte_indices, &data).await.unwrap();
            previously_put.push((key2, range));
        }

        let mut num_hits = 0;
        for (key, range) in &previously_put {
            let result = cache.get(key, range).await;
            assert!(result.is_ok());
            let result = result.unwrap();
            if result.is_some() {
                num_hits += 1;
            }
        }
        // assert got some hits, exact number depends on item size
        assert_ne!(num_hits, 0);

        // assert that we haven't evicted all keys for key with multiple items
        assert!(cache.state.read().await.inner.contains_key(&key), "evicted key that should have remained in cache");
    }

    #[test]
    fn test_initialize_with_cache_size_0() {
        let xet_config = XetConfig::new();
        assert!(
            DiskCache::initialize(
                &xet_config,
                &CacheConfig {
                    cache_directory: "/tmp".into(),
                    cache_size: 0,
                },
            )
            .is_err()
        );
    }
}

#[cfg(test)]
mod concurrency_tests {
    use std::path::Path;
    use std::sync::Arc;

    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};
    use tempfile::TempDir;
    use xet_runtime::config::XetConfig;

    use super::super::{CacheConfig, ChunkCache};
    use super::cache_file_header::CacheFileHeader;
    use super::test_utils::{RANGE_LEN, RandomEntryIterator, random_bytes, random_key};
    use super::{CacheState, DiskCache, key_dir};
    use crate::cas_types::{ChunkRange, Key};

    const NUM_ITEMS_PER_TASK: usize = 20;
    const RANDOM_SEED: u64 = 878987298749287;

    const DEFAULT_CHUNK_CACHE_CAPACITY: u64 = 10_000_000_000;

    #[tokio::test]
    async fn test_run_concurrently() {
        let cache_root = TempDir::new().unwrap();

        let config = CacheConfig {
            cache_directory: cache_root.path().to_path_buf(),
            cache_size: DEFAULT_CHUNK_CACHE_CAPACITY,
        };
        let xet_config = XetConfig::new();
        let cache = DiskCache::initialize(&xet_config, &config).unwrap();

        let num_tasks = 2 + rand::random::<u8>() % 14;

        let mut handles = Vec::with_capacity(num_tasks as usize);
        for _ in 0..num_tasks {
            let cache_clone = cache.clone();
            handles.push(tokio::spawn(async move {
                let mut it = RandomEntryIterator::std_from_seed(RANDOM_SEED);
                let mut kr = Vec::with_capacity(NUM_ITEMS_PER_TASK);
                for _ in 0..NUM_ITEMS_PER_TASK {
                    let (key, range, chunk_byte_indices, data) = it.next().unwrap();
                    assert!(cache_clone.put(&key, &range, &chunk_byte_indices, &data).await.is_ok());
                    kr.push((key, range));
                }
                for (key, range) in kr {
                    assert!(cache_clone.get(&key, &range).await.is_ok());
                }
            }))
        }

        for handle in handles {
            handle.await.expect("join should not error");
        }
    }

    #[tokio::test]
    #[cfg_attr(feature = "smoke-test", ignore)]
    async fn test_run_concurrently_with_evictions() {
        let cache_root = TempDir::new().unwrap();
        let xet_config = XetConfig::new();
        let config = CacheConfig {
            cache_directory: cache_root.path().to_path_buf(),
            cache_size: RANGE_LEN as u64 * NUM_ITEMS_PER_TASK as u64,
        };
        let cache = DiskCache::initialize(&xet_config, &config).unwrap();

        let num_tasks = 2 + rand::random::<u8>() % 14;

        let mut handles = Vec::with_capacity(num_tasks as usize);
        for _ in 0..num_tasks {
            let cache_clone = cache.clone();
            handles.push(tokio::spawn(async move {
                let mut it = RandomEntryIterator::std_from_seed(RANDOM_SEED);
                let mut kr = Vec::with_capacity(NUM_ITEMS_PER_TASK);
                for _ in 0..NUM_ITEMS_PER_TASK {
                    let (key, range, chunk_byte_indices, data) = it.next().unwrap();
                    assert!(cache_clone.put(&key, &range, &chunk_byte_indices, &data).await.is_ok());
                    kr.push((key, range));
                }
                for (key, range) in kr {
                    assert!(cache_clone.get(&key, &range).await.is_ok());
                }
            }))
        }

        for handle in handles {
            handle.await.expect("join should not error");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_run_concurrently_thundering_herd() {
        let cache_root = TempDir::new().unwrap();
        let xet_config = XetConfig::new();
        let config = CacheConfig {
            cache_directory: cache_root.path().to_path_buf(),
            cache_size: RANGE_LEN as u64 * NUM_ITEMS_PER_TASK as u64,
        };
        let cache = DiskCache::initialize(&xet_config, &config).unwrap();

        // data inserted is the same
        let mut it = RandomEntryIterator::std_from_seed(RANDOM_SEED);
        let (key, range, chunk_byte_indices, data) = it.next().unwrap();

        // Spawn tasks to simultaneously insert into cache
        let num_tasks = 64;
        let mut handles = Vec::with_capacity(num_tasks as usize);
        for _ in 0..num_tasks {
            let cache_clone = cache.clone();
            let key = key.clone();
            let range = range.clone();
            let chunk_byte_indices = chunk_byte_indices.clone();
            let data_clone = data.clone();
            handles.push(tokio::spawn(async move {
                let res = cache_clone.put(&key, &range, &chunk_byte_indices, &data_clone).await;
                assert!(res.is_ok(), "err: {res:?}");
            }))
        }

        for handle in handles {
            handle.await.expect("join should not error");
        }

        // check that there is only 1 term in the cache for this data
        let state = cache.state.read().await;
        let items = state.inner.get(&key).unwrap();

        let num = items.iter().filter(|item| item.range == range).count();
        assert_eq!(num, 1);
    }

    /// Returns the number of files under `dir` and their total size, recursively.
    fn count_files(dir: &Path) -> (usize, u64) {
        let mut num_files = 0;
        let mut total_bytes = 0;
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let metadata = entry.metadata().unwrap();
            if metadata.is_dir() {
                let (sub_num_files, sub_total_bytes) = count_files(&entry.path());
                num_files += sub_num_files;
                total_bytes += sub_total_bytes;
            } else {
                num_files += 1;
                total_bytes += metadata.len();
            }
        }
        (num_files, total_bytes)
    }

    /// Replaces the cache file of every tracked item with a non-empty directory, so that deleting it fails on
    /// every platform. Stands in for a delete refused by the OS, e.g. a Windows sharing violation.
    async fn make_items_undeletable(cache: &DiskCache, keys: &[Key]) {
        let state = cache.state.read().await;
        for key in keys {
            for item in state.inner.get(key).unwrap() {
                let path = cache.item_path(key, item).unwrap();
                std::fs::remove_file(&path).unwrap();
                std::fs::create_dir(&path).unwrap();
                std::fs::write(path.join("blocker"), b"x").unwrap();
            }
        }
    }

    // Many threads put (and re-put) ranges of a few shared keys into a cache that only fits a fraction of them, so
    // evictions, key directory removal and puts of just-evicted items all overlap.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn test_parallel_evictions_keep_state_and_directory_consistent() {
        const NUM_KEYS: usize = 4;
        const NUM_RANGES_PER_KEY: u32 = 8;
        const NUM_TASKS: u64 = 16;
        const NUM_PUTS_PER_TASK: usize = 200;
        const CAPACITY: u64 = 6 * RANGE_LEN as u64;

        let cache_root = TempDir::new().unwrap();
        let config = CacheConfig {
            cache_directory: cache_root.path().to_path_buf(),
            cache_size: CAPACITY,
        };
        let cache = DiskCache::initialize(&XetConfig::new(), &config).unwrap();

        // disjoint ranges per key, so no two entries overlap
        let mut rng = StdRng::seed_from_u64(RANDOM_SEED);
        let mut entries = Vec::new();
        for _ in 0..NUM_KEYS {
            let key = random_key(&mut rng);
            for i in 0..NUM_RANGES_PER_KEY {
                let range = ChunkRange::new(i * 10, i * 10 + 4);
                let (chunk_byte_indices, data) = random_bytes(&mut rng, &range, RANGE_LEN);
                entries.push((key.clone(), range, chunk_byte_indices, data));
            }
        }
        let entries = Arc::new(entries);

        let mut handles = Vec::new();
        for task in 0..NUM_TASKS {
            let cache = cache.clone();
            let entries = entries.clone();
            handles.push(tokio::spawn(async move {
                let mut rng = StdRng::seed_from_u64(RANDOM_SEED + task);
                for _ in 0..NUM_PUTS_PER_TASK {
                    let (key, range, chunk_byte_indices, data) = &entries[rng.random_range(0..entries.len())];
                    cache.put(key, range, chunk_byte_indices, data).await.unwrap();

                    let (key, range, _, data) = &entries[rng.random_range(0..entries.len())];
                    if let Some(cache_range) = cache.get(key, range).await.unwrap() {
                        assert_eq!(&cache_range.data, data);
                    }
                }
            }));
        }
        for handle in handles {
            handle.await.expect("join should not error");
        }

        let state = cache.state.read().await;
        assert!(state.total_bytes <= CAPACITY, "{} > {CAPACITY}", state.total_bytes);
        let tracked_num_items: usize = state.inner.values().map(|items| items.len()).sum();
        let tracked_total_bytes: u64 = state.inner.values().flatten().map(|item| item.len).sum();
        assert_eq!(state.num_items, tracked_num_items);
        assert_eq!(state.total_bytes, tracked_total_bytes);

        // the directory holds exactly the tracked items: no leftover evicted or temporary files, none missing
        assert_eq!(count_files(cache_root.path()), (state.num_items, state.total_bytes));
        for (key, items) in state.inner.iter() {
            for item in items {
                assert!(cache.item_path(key, item).unwrap().is_file());
            }
        }
    }

    /// A cache filled to capacity with the same entry put under each of `keys`.
    struct FullCache {
        cache: DiskCache,
        keys: Vec<Key>,
        /// a key that is not in the cache
        spare_key: Key,
        range: ChunkRange,
        offsets: Vec<u32>,
        data: Vec<u8>,
    }

    /// Creates a cache whose capacity is exactly `num_items` items, and fills it.
    async fn full_cache(cache_root: &TempDir, num_items: usize) -> FullCache {
        let mut it = RandomEntryIterator::std_from_seed(RANDOM_SEED);
        let (spare_key, range, offsets, data) = it.next().unwrap();
        let item_len = (CacheFileHeader::new(offsets.clone()).header_len() + data.len()) as u64;
        let config = CacheConfig {
            cache_directory: cache_root.path().to_path_buf(),
            cache_size: item_len * num_items as u64,
        };
        let cache = DiskCache::initialize(&XetConfig::new(), &config).unwrap();

        let mut keys = Vec::new();
        for _ in 0..num_items {
            let key = it.next_key_range().0;
            cache.put(&key, &range, &offsets, &data).await.unwrap();
            keys.push(key);
        }
        assert_eq!(cache.total_bytes().await, cache.capacity);
        FullCache {
            cache,
            keys,
            spare_key,
            range,
            offsets,
            data,
        }
    }

    /// Asserts that the state is at capacity and tracks exactly one item for each of `keys`, each present on disk.
    fn assert_full_with<'a>(cache: &DiskCache, state: &CacheState, keys: impl IntoIterator<Item = &'a Key>) {
        let mut num_keys = 0;
        for key in keys {
            let items = state.inner.get(key).unwrap();
            assert_eq!(items.len(), 1);
            assert!(cache.item_path(key, &items[0]).unwrap().exists());
            num_keys += 1;
        }
        assert_eq!(state.num_items, num_keys);
        assert_eq!(state.inner.len(), num_keys);
        assert_eq!(state.total_bytes, cache.capacity);
    }

    // Many threads put new items into a full cache where half of the files cannot be deleted, so evictions keep
    // running into failed deletes while other puts and gets are in flight.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn test_parallel_evictions_with_failed_deletes() {
        const NUM_ITEMS: usize = 6;
        const NUM_UNDELETABLE: usize = 3;
        const NUM_TASKS: u64 = 16;
        const NUM_PUTS_PER_TASK: usize = 50;

        let cache_root = TempDir::new().unwrap();
        let full = Arc::new(full_cache(&cache_root, NUM_ITEMS).await);
        let undeletable_keys = &full.keys[..NUM_UNDELETABLE];
        make_items_undeletable(&full.cache, undeletable_keys).await;

        let mut handles = Vec::new();
        for task in 0..NUM_TASKS {
            let full = full.clone();
            handles.push(tokio::spawn(async move {
                let mut rng = StdRng::seed_from_u64(RANDOM_SEED + task);
                for _ in 0..NUM_PUTS_PER_TASK {
                    let key = random_key(&mut rng);
                    full.cache.put(&key, &full.range, &full.offsets, &full.data).await.unwrap();
                    // the item may already have been evicted again
                    if let Some(cache_range) = full.cache.get(&key, &full.range).await.unwrap() {
                        assert_eq!(cache_range.data, full.data);
                    }
                }
            }));
        }
        for handle in handles {
            handle.await.expect("join should not error");
        }

        // every put evicted one deletable item to make room, so the cache is still exactly full, and the items
        // that cannot be deleted are all still tracked
        let cache = &full.cache;
        let state = cache.state.read().await;
        let tracked_keys: Vec<Key> = state.inner.keys().cloned().collect();
        assert_full_with(cache, &state, &tracked_keys);
        assert_eq!(state.num_items, NUM_ITEMS);
        for key in undeletable_keys {
            assert!(state.inner.contains_key(key));
        }
        // the blocker files plus the deletable items: no leftover evicted or temporary files
        assert_eq!(count_files(cache_root.path()).0, NUM_ITEMS);
    }

    #[tokio::test]
    async fn test_put_succeeds_when_no_evicted_file_can_be_deleted() {
        const NUM_ITEMS: usize = 3;
        let cache_root = TempDir::new().unwrap();
        let full = full_cache(&cache_root, NUM_ITEMS).await;
        let cache = &full.cache;
        make_items_undeletable(cache, &full.keys).await;

        // no room can be made: the put succeeds without caching the new item
        cache
            .put(&full.spare_key, &full.range, &full.offsets, &full.data)
            .await
            .unwrap();

        assert_full_with(cache, &*cache.state.read().await, &full.keys);
        // only the blocker files remain: the new item left no cache file, temporary file or directory behind
        assert_eq!(count_files(cache_root.path()).0, NUM_ITEMS);
        assert!(!cache_root.path().join(key_dir(&full.spare_key)).exists());
    }

    #[tokio::test]
    async fn test_failed_delete_keeps_item_tracked_and_evicts_another() {
        const NUM_ITEMS: usize = 4;
        let cache_root = TempDir::new().unwrap();
        let full = full_cache(&cache_root, NUM_ITEMS).await;
        let cache = &full.cache;

        // all but the last item cannot be deleted, so the random eviction can only ever remove the last one
        let (undeletable_keys, deletable_key) = full.keys.split_at(NUM_ITEMS - 1);
        make_items_undeletable(cache, undeletable_keys).await;

        cache
            .put(&full.spare_key, &full.range, &full.offsets, &full.data)
            .await
            .unwrap();

        assert_full_with(cache, &*cache.state.read().await, undeletable_keys.iter().chain([&full.spare_key]));
        assert!(!cache_root.path().join(key_dir(&deletable_key[0])).exists());
        assert_eq!(cache.get(&full.spare_key, &full.range).await.unwrap().unwrap().data, full.data);
        // the blocker files plus the new item
        assert_eq!(count_files(cache_root.path()).0, NUM_ITEMS);
    }

    // The undeletable item and the new item together fill the cache exactly, so there is room once the deletable
    // item is evicted, whichever of the two the random eviction picks first. Repeated to cover both orders.
    #[tokio::test]
    async fn test_put_is_cached_when_undeletable_items_leave_exactly_enough_room() {
        const NUM_REPEATS: usize = 20;
        for _ in 0..NUM_REPEATS {
            let cache_root = TempDir::new().unwrap();
            let full = full_cache(&cache_root, 2).await;
            let cache = &full.cache;
            make_items_undeletable(cache, &full.keys[..1]).await;

            cache
                .put(&full.spare_key, &full.range, &full.offsets, &full.data)
                .await
                .unwrap();

            assert_full_with(cache, &*cache.state.read().await, [&full.keys[0], &full.spare_key]);
            assert_eq!(cache.get(&full.spare_key, &full.range).await.unwrap().unwrap().data, full.data);
        }
    }

    // A reader can still hold an item that was evicted after it looked it up. If the same item has been put again
    // by the time the reader finds the file missing and removes the item, the new item must survive.
    #[tokio::test]
    async fn test_remove_item_with_stale_handle_keeps_newer_put() {
        let cache_root = TempDir::new().unwrap();
        let full = full_cache(&cache_root, 2).await;
        let cache = &full.cache;
        let key = &full.keys[0];

        let stale_item = cache.state.read().await.find_match(key, &full.range).unwrap();
        cache.remove_item(key, &stale_item).await.unwrap();
        assert!(cache.get(key, &full.range).await.unwrap().is_none());
        cache.put(key, &full.range, &full.offsets, &full.data).await.unwrap();

        cache.remove_item(key, &stale_item).await.unwrap();

        assert_full_with(cache, &*cache.state.read().await, &full.keys);
        assert_eq!(cache.get(key, &full.range).await.unwrap().unwrap().data, full.data);
    }

    #[tokio::test]
    async fn test_remove_item_keeps_item_tracked_when_delete_fails() {
        let cache_root = TempDir::new().unwrap();
        let full = full_cache(&cache_root, 2).await;
        let cache = &full.cache;
        let key = &full.keys[0];
        make_items_undeletable(cache, &full.keys[..1]).await;

        let item = cache.state.read().await.find_match(key, &full.range).unwrap();
        assert!(cache.remove_item(key, &item).await.is_err());

        assert_full_with(cache, &*cache.state.read().await, &full.keys);
    }
}
