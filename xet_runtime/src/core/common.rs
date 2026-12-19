use std::any::Any;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use reqwest::Client;
use tokio::sync::Semaphore;

use crate::config::XetConfig;
use crate::utils::adjustable_semaphore::AdjustableSemaphore;

/// Maximum number of reqwest clients a context keeps alive for reuse.
///
/// A session normally needs only a handful (CAS, token refresh, Hub, shard upload), but the key
/// includes the request headers, so a long-lived context that sees many distinct credentials would
/// otherwise accumulate clients, and their connection pools, without bound.
const MAX_CACHED_REQWEST_CLIENTS: usize = 16;

/// Holds shared state that is common across the entire context.
///
/// Accessible via `ctx.common` on a [`super::XetContext`].
pub struct XetCommon {
    /// Limits the number of files being ingested (cleaned/uploaded) concurrently.
    pub file_ingestion_semaphore: Arc<Semaphore>,

    /// Limits the number of files being downloaded concurrently.
    pub file_download_semaphore: Arc<Semaphore>,

    /// Limits total memory used for buffering data during reconstruction downloads.
    pub reconstruction_download_buffer: Arc<AdjustableSemaphore>,

    /// Tracks the number of currently active file downloads for dynamic buffer scaling.
    pub active_downloads: Arc<AtomicU64>,

    /// Type-erased cache for runtime-scoped resources. Subsystems store their own
    /// caches here (keyed by a unique string) instead of using process-global statics,
    /// so everything is cleaned up when the runtime drops.
    runtime_cache: Mutex<HashMap<String, Box<dyn Any + Send + Sync>>>,

    /// Reqwest clients keyed by tag, least recently used first. Holds at most
    /// [`MAX_CACHED_REQWEST_CLIENTS`] entries.
    reqwest_clients: Mutex<Vec<(String, Client)>>,

    /// Number of reqwest clients built by [`Self::get_or_create_reqwest_client`].
    reqwest_clients_built: AtomicU64,
}

impl XetCommon {
    /// Creates a new `XetCommon` instance with the given configuration.
    pub fn new(config: &XetConfig) -> Self {
        Self {
            file_ingestion_semaphore: Arc::new(Semaphore::new(config.data.max_concurrent_file_ingestion)),
            file_download_semaphore: Arc::new(Semaphore::new(config.data.max_concurrent_file_downloads)),
            reconstruction_download_buffer: {
                let base = config.reconstruction.download_buffer_size.as_u64();
                let limit = config.reconstruction.download_buffer_limit.as_u64();
                // The semaphore requires floor <= ceiling. XetContext::new normalizes the
                // config, but this constructor is public and must not panic when handed an
                // incoherent config directly.
                let limit = if limit < base {
                    tracing::warn!(
                        "download_buffer_limit ({limit}) is below download_buffer_size ({base}); using {base}"
                    );
                    base
                } else {
                    limit
                };
                AdjustableSemaphore::new(base, (base, limit))
            },
            active_downloads: Arc::new(AtomicU64::new(0)),
            runtime_cache: Mutex::new(HashMap::new()),
            reqwest_clients: Mutex::new(Vec::new()),
            reqwest_clients_built: AtomicU64::new(0),
        }
    }

    /// Retrieves a cached value by key, or creates and stores it using `create`.
    ///
    /// Values are stored as type-erased `Box<dyn Any>` and recovered via `downcast_ref`.
    /// Typical stored types are `Arc<Mutex<...>>` or `Arc<RwLock<...>>`, making
    /// the clone cheap (just an Arc bump).
    pub fn cache_get_or_create<T, F>(&self, key: &str, create: F) -> T
    where
        T: Clone + Send + Sync + 'static,
        F: FnOnce() -> T,
    {
        let mut guard = self.runtime_cache.lock().unwrap();
        if let Some(existing) = guard.get(key)
            && let Some(val) = existing.downcast_ref::<T>()
        {
            return val.clone();
        }
        let value = create();
        guard.insert(key.to_string(), Box::new(value.clone()));
        value
    }

    /// Returns the cached reqwest client for `tag`, building and caching it with `create_client_fn`
    /// on a miss.
    ///
    /// The tag must capture everything that distinguishes one client from another (socket path,
    /// default headers, timeout class): clients with equal tags are shared, along with their
    /// connection pools. Clients with different tags are cached side by side; once
    /// [`MAX_CACHED_REQWEST_CLIENTS`] are cached, the least recently used one is dropped.
    pub fn get_or_create_reqwest_client<F>(&self, tag: String, create_client_fn: F) -> crate::error::Result<Client>
    where
        F: FnOnce() -> std::result::Result<Client, reqwest::Error>,
    {
        let mut clients = self.reqwest_clients.lock()?;

        if let Some(position) = clients.iter().position(|(cached_tag, _)| cached_tag == &tag) {
            let entry = clients.remove(position);
            let client = entry.1.clone();
            clients.push(entry);
            return Ok(client);
        }

        let client = create_client_fn()?;
        self.reqwest_clients_built.fetch_add(1, Ordering::Relaxed);
        if clients.len() >= MAX_CACHED_REQWEST_CLIENTS {
            clients.remove(0);
        }
        clients.push((tag, client.clone()));
        Ok(client)
    }

    /// Number of reqwest clients this context has built so far. Tests use it to check that
    /// clients are reused rather than rebuilt.
    pub fn reqwest_clients_built(&self) -> u64 {
        self.reqwest_clients_built.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use super::*;

    fn build_client(common: &XetCommon, tag: &str) {
        common
            .get_or_create_reqwest_client(tag.to_string(), || reqwest::Client::builder().build())
            .unwrap();
    }

    #[test]
    fn test_alternating_tags_do_not_evict_each_other() {
        let common = XetCommon::new(&XetConfig::new());

        for _ in 0..8 {
            build_client(&common, "tcp");
            build_client(&common, "/tmp/socket.sock");
        }

        assert_eq!(common.reqwest_clients_built(), 2);
    }

    #[test]
    fn test_concurrent_requests_for_one_tag_build_one_client() {
        let common = XetCommon::new(&XetConfig::new());

        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| build_client(&common, "tcp"));
            }
        });

        assert_eq!(common.reqwest_clients_built(), 1);
    }

    #[test]
    fn test_least_recently_used_client_is_dropped_at_capacity() {
        let common = XetCommon::new(&XetConfig::new());
        let capacity = MAX_CACHED_REQWEST_CLIENTS as u64;

        for i in 0..MAX_CACHED_REQWEST_CLIENTS {
            build_client(&common, &format!("tag{i}"));
        }
        // Touch the oldest entry so that "tag1" becomes the least recently used.
        build_client(&common, "tag0");
        assert_eq!(common.reqwest_clients_built(), capacity);

        build_client(&common, "one-too-many");
        assert_eq!(common.reqwest_clients_built(), capacity + 1);
        assert_eq!(common.reqwest_clients.lock().unwrap().len(), MAX_CACHED_REQWEST_CLIENTS);

        // "tag0" survived, "tag1" was dropped and has to be rebuilt.
        build_client(&common, "tag0");
        assert_eq!(common.reqwest_clients_built(), capacity + 1);
        build_client(&common, "tag1");
        assert_eq!(common.reqwest_clients_built(), capacity + 2);
    }

    #[test]
    fn test_semaphores_initialized_from_config() {
        let config = XetConfig::new();
        let common = XetCommon::new(&config);

        assert_eq!(common.file_ingestion_semaphore.available_permits(), config.data.max_concurrent_file_ingestion);
        assert_eq!(common.file_download_semaphore.available_permits(), config.data.max_concurrent_file_downloads);

        // Total permits is at least the configured download_buffer_base (may be slightly
        // larger due to rounding up to a whole number of internal permits).
        assert!(
            common.reconstruction_download_buffer.total_permits()
                >= config.reconstruction.download_buffer_size.as_u64()
        );

        assert_eq!(common.active_downloads.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn test_cache_get_or_create_returns_cached_value() {
        let common = XetCommon::new(&XetConfig::new());
        let call_count = AtomicUsize::new(0);

        let v1: Arc<Mutex<Vec<i32>>> = common.cache_get_or_create("my_cache", || {
            call_count.fetch_add(1, Ordering::SeqCst);
            Arc::new(Mutex::new(vec![1, 2, 3]))
        });

        let v2: Arc<Mutex<Vec<i32>>> = common.cache_get_or_create("my_cache", || {
            call_count.fetch_add(1, Ordering::SeqCst);
            Arc::new(Mutex::new(vec![4, 5, 6]))
        });

        assert_eq!(call_count.load(Ordering::SeqCst), 1);
        assert!(Arc::ptr_eq(&v1, &v2));
    }

    #[test]
    fn test_cache_different_keys_are_independent() {
        let common = XetCommon::new(&XetConfig::new());

        let v1: Arc<String> = common.cache_get_or_create("key_a", || Arc::new("alpha".to_string()));
        let v2: Arc<String> = common.cache_get_or_create("key_b", || Arc::new("beta".to_string()));

        assert_eq!(v1.as_str(), "alpha");
        assert_eq!(v2.as_str(), "beta");
    }

    #[test]
    fn test_cache_type_mismatch_creates_new_entry() {
        let common = XetCommon::new(&XetConfig::new());

        let _v1: Arc<String> = common.cache_get_or_create("shared_key", || Arc::new("original".to_string()));

        // Same key but different type -- downcast fails, so create is called and the
        // entry is replaced with the new type.
        let v2: Arc<i32> = common.cache_get_or_create("shared_key", || Arc::new(42));
        assert_eq!(*v2, 42);
    }
}
