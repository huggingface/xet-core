pub mod configurations;
pub mod data_client;
mod deduplication_interface;
mod file_cleaner;
mod file_download_session;
mod file_upload_session;
#[cfg(not(target_family = "wasm"))]
pub mod migration_tool;
pub mod range_upload;
mod remote_client_interface;
#[cfg(not(target_family = "wasm"))]
mod seed_chunk_source;
mod sha256;
mod shard_interface;
mod xet_file;

// Reexport this one for now
pub use file_cleaner::{Sha256Policy, SingleFileCleaner};
pub use file_download_session::FileDownloadSession;
pub use file_upload_session::{DeduplicationSource, FileUploadSession, UploadShardCachePolicy};
pub use range_upload::{DirtyInput, upload_ranges};
pub use remote_client_interface::create_remote_client;
#[cfg(not(target_family = "wasm"))]
pub use seed_chunk_source::SeedChunkSource;
pub use xet_client::cas_client::Client as CasClient;
#[cfg(not(target_family = "wasm"))]
pub use xet_client::chunk_cache::get_cache;
pub use xet_client::chunk_cache::{CacheConfig, ChunkCache};
pub use xet_core_structures::merklehash::ChunkHashList;
pub use xet_file::XetFileInfo;

pub use crate::deduplication::RawXorbData;
pub use crate::file_reconstruction::{DownloadStream, UnorderedDownloadStream};

#[cfg(all(debug_assertions, not(target_family = "wasm")))]
pub mod test_utils;
