//! Downloads a new revision of a file using the previous revision on disk as a seed.

#[cfg(test)]
mod tests {
    use std::fs;
    use std::sync::Arc;

    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};
    use xet_core_structures::merklehash::MerkleHash;
    use xet_data::processing::configurations::TranslatorConfig;
    use xet_data::processing::data_client::clean_bytes;
    use xet_data::processing::test_utils::TestEnvironment;
    use xet_data::processing::{
        ChunkCache, FileDownloadSession, FileUploadSession, SeedChunkSource, Sha256Policy, XetFileInfo,
        create_remote_client,
    };

    /// Uploads `data` in its own session, so that each revision lands in its own xorbs.
    async fn upload_bytes(config: &Arc<TranslatorConfig>, data: &[u8]) -> XetFileInfo {
        let upload_session = FileUploadSession::new(config.clone()).await.unwrap();
        let (xfi, _metrics) = clean_bytes(upload_session.clone(), data.to_vec(), Sha256Policy::Compute)
            .await
            .unwrap();
        upload_session.finalize().await.unwrap();
        xfi
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_seed_serves_unchanged_chunks() {
        let env = TestEnvironment::new().await;
        let mut old = vec![0u8; 8 * 1024 * 1024];
        StdRng::seed_from_u64(7).fill_bytes(&mut old);
        let mut new = b"a slightly longer header".to_vec();
        new.extend_from_slice(&old[16..]);

        let old_info = upload_bytes(&env.config, &old).await;
        let new_info = upload_bytes(&env.config, &new).await;

        let seed_path = env.base_dir.join("seed");
        fs::write(&seed_path, &old).unwrap();

        let client = create_remote_client(&env.config, "seed-test", false).await.unwrap();
        let old_hash = MerkleHash::from_hex(old_info.hash()).unwrap();
        let seed = SeedChunkSource::new(&env.ctx, client.clone(), &seed_path, &old_hash)
            .await
            .unwrap();

        let session = FileDownloadSession::from_client(&env.ctx, client, Some(seed.clone() as Arc<dyn ChunkCache>));
        let out_path = env.base_dir.join("out");
        session.download_file(&new_info, &out_path, false).await.unwrap();

        assert_eq!(fs::read(&out_path).unwrap(), new);
        assert!(seed.hit_bytes() > (new.len() as u64) * 9 / 10, "seed hit bytes {}", seed.hit_bytes());
        assert!(seed.hit_bytes() < new.len() as u64);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_seed_rejects_modified_file() {
        let env = TestEnvironment::new().await;
        let mut old = vec![0u8; 1024 * 1024];
        StdRng::seed_from_u64(9).fill_bytes(&mut old);

        let old_info = upload_bytes(&env.config, &old).await;

        old[1000] ^= 0xFF;
        let seed_path = env.base_dir.join("seed");
        fs::write(&seed_path, &old).unwrap();

        let client = create_remote_client(&env.config, "seed-test", false).await.unwrap();
        let old_hash = MerkleHash::from_hex(old_info.hash()).unwrap();
        assert!(SeedChunkSource::new(&env.ctx, client, &seed_path, &old_hash).await.is_err());
    }
}
