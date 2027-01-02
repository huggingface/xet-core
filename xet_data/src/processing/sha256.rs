use bytes::Bytes;
use sha2::{Digest, Sha256 as sha2Sha256};
#[cfg(not(target_family = "wasm"))]
use tokio::sync::mpsc;
use tokio::task::JoinError;
#[cfg(not(target_family = "wasm"))]
use tokio::task::JoinHandle;
use xet_core_structures::metadata_shard::Sha256;
use xet_runtime::core::XetContext;

/// Bounded queue depth for pipelining SHA-256 hashing off the async scheduler
/// while keeping in-flight ingestion block memory bounded.
#[cfg(not(target_family = "wasm"))]
const SHA256_PIPELINE_DEPTH: usize = 2;

/// Helper struct to generate a sha256 hash.
#[derive(Debug)]
pub(crate) struct Sha256Generator {
    #[cfg(not(target_family = "wasm"))]
    ctx: XetContext,
    #[cfg(not(target_family = "wasm"))]
    tx: Option<mpsc::Sender<Bytes>>,
    #[cfg(not(target_family = "wasm"))]
    worker: Option<JoinHandle<Result<sha2Sha256, JoinError>>>,

    #[cfg(target_family = "wasm")]
    hasher: sha2Sha256,
}

impl Sha256Generator {
    pub(crate) fn new(#[allow(unused_variables)] ctx: XetContext) -> Self {
        Self {
            #[cfg(not(target_family = "wasm"))]
            ctx,
            #[cfg(not(target_family = "wasm"))]
            tx: None,
            #[cfg(not(target_family = "wasm"))]
            worker: None,
            #[cfg(target_family = "wasm")]
            hasher: sha2Sha256::default(),
        }
    }

    /// Enqueues a `Bytes` block for background SHA-256 hashing without copying or cloning.
    pub async fn update_owned(&mut self, data: Bytes) -> Result<(), JoinError> {
        #[cfg(not(target_family = "wasm"))]
        {
            if self.tx.is_none() {
                let (tx, mut rx) = mpsc::channel::<Bytes>(SHA256_PIPELINE_DEPTH);
                let worker = self.ctx.runtime.spawn_blocking(move || {
                    let mut hasher = sha2Sha256::default();
                    while let Some(block) = rx.blocking_recv() {
                        hasher.update(&block);
                    }
                    Ok(hasher)
                });
                self.tx = Some(tx);
                self.worker = Some(worker);
            }

            if data.is_empty() {
                return Ok(());
            }

            let tx = self.tx.as_ref().expect("channel initialized above");
            if tx.send(data).await.is_err()
                && let Some(jh) = self.worker.take()
            {
                jh.await??;
            }
            Ok(())
        }

        #[cfg(target_family = "wasm")]
        {
            self.hasher.update(&data);
            Ok(())
        }
    }

    /// Complete the last block, then hand off the new chunks to the new hasher.
    #[cfg(test)]
    pub async fn update(&mut self, new_data: impl AsRef<[u8]> + Send + Sync + 'static) -> Result<(), JoinError> {
        let owned: Bytes = new_data.as_ref().to_vec().into();
        self.update_owned(owned).await
    }

    /// Generates a sha256 from the current state of the variant.
    pub async fn finalize(mut self) -> Result<Sha256, JoinError> {
        #[cfg(not(target_family = "wasm"))]
        {
            drop(self.tx.take());
            let Some(jh) = self.worker.take() else {
                return Ok(Sha256::default());
            };
            let hasher = jh.await??;
            let sha256_bytes: [u8; 32] = hasher.finalize().into();
            Ok(Sha256::from_be_bytes(sha256_bytes))
        }

        #[cfg(target_family = "wasm")]
        {
            let sha256_bytes: [u8; 32] = self.hasher.finalize().into();
            Ok(Sha256::from_be_bytes(sha256_bytes))
        }
    }
}

#[cfg(test)]
mod sha_tests {
    use rand::{RngExt, rng};

    use super::*;

    const TEST_DATA: &str = "some data";

    // use `echo -n "..." | sha256sum` with the `TEST_DATA` contents to get the sha to compare against
    const TEST_SHA: &str = "1307990e6ba5ca145eb35e99182a9bec46531bc54ddf656a602c780fa0240dee";

    #[tokio::test]
    async fn test_sha_generation_builder() {
        let mut sha_generator = Sha256Generator::new(xet_runtime::core::XetContext::default().unwrap());
        sha_generator.update(TEST_DATA.as_bytes()).await.unwrap();
        let hash = sha_generator.finalize().await.unwrap();

        assert_eq!(TEST_SHA.to_string(), hash.hex());
    }

    #[tokio::test]
    async fn test_sha_generation_build_multiple_chunks() {
        let mut sha_generator = Sha256Generator::new(xet_runtime::core::XetContext::default().unwrap());
        let td = TEST_DATA.as_bytes();
        sha_generator.update(&td[0..4]).await.unwrap();
        sha_generator.update(&td[4..td.len()]).await.unwrap();
        let hash = sha_generator.finalize().await.unwrap();

        assert_eq!(TEST_SHA.to_string(), hash.hex());
    }

    #[tokio::test]
    async fn test_sha_multiple_updates() {
        // Test multiple versions.

        // Generate 4096 bytes of random data
        let mut rand_data = [0u8; 4096];
        rng().fill(&mut rand_data[..]);

        let mut sha_generator = Sha256Generator::new(xet_runtime::core::XetContext::default().unwrap());

        // Add in random chunks.
        let mut pos = 0;
        while pos < rand_data.len() {
            let l = rng().random_range(0..32);
            let next_pos = (pos + l).min(rand_data.len());
            sha_generator.update(rand_data[pos..next_pos].to_vec()).await.unwrap();
            pos = next_pos;
        }

        let out_hash = sha_generator.finalize().await.unwrap();

        let ref_hash_bytes: [u8; 32] = sha2Sha256::digest(rand_data).into();
        let ref_hash = Sha256::from_be_bytes(ref_hash_bytes).hex();

        assert_eq!(out_hash.hex(), ref_hash);
    }

    #[tokio::test]
    async fn test_sha_generation_empty_update() {
        let ctx = xet_runtime::core::XetContext::default().unwrap();
        let untouched = Sha256Generator::new(ctx.clone());
        assert_eq!(untouched.finalize().await.unwrap(), Sha256::default());

        let mut empty_updated = Sha256Generator::new(ctx);
        empty_updated.update_owned(Bytes::new()).await.unwrap();
        let expected = Sha256::from_hex("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855").unwrap();
        assert_eq!(empty_updated.finalize().await.unwrap(), expected);
    }
}
