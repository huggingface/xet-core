//! Downloads a new revision of a file using the previous revision on disk as a seed.

#[cfg(test)]
mod tests {
    use std::fs;
    use std::sync::Arc;

    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};
    use xet_core_structures::merklehash::MerkleHash;
    use xet_data::file_reconstruction::SegmentSource;
    use xet_data::processing::configurations::TranslatorConfig;
    use xet_data::processing::data_client::clean_bytes;
    use xet_data::processing::test_utils::TestEnvironment;
    use xet_data::processing::{FileDownloadSession, FileUploadSession, Sha256Policy, XetFileInfo};

    /// Uploads `data` in its own session, so that each revision lands in its own xorbs.
    async fn upload_bytes(config: &Arc<TranslatorConfig>, data: &[u8]) -> XetFileInfo {
        let upload_session = FileUploadSession::new(config.clone()).await.unwrap();
        let (xfi, _metrics) = clean_bytes(upload_session.clone(), data.to_vec(), Sha256Policy::Compute)
            .await
            .unwrap();
        upload_session.finalize().await.unwrap();
        xfi
    }

    fn random_bytes(seed: u64, len: usize) -> Vec<u8> {
        let mut data = vec![0u8; len];
        StdRng::seed_from_u64(seed).fill_bytes(&mut data);
        data
    }

    /// Old revision, and a new one with a longer header (shifts every later byte).
    fn revisions() -> (Vec<u8>, Vec<u8>) {
        let old = random_bytes(7, 8 * 1024 * 1024);
        let mut new = b"a slightly longer header".to_vec();
        new.extend_from_slice(&old[16..]);
        (old, new)
    }

    struct Setup {
        env: TestEnvironment,
        new: Vec<u8>,
        new_info: XetFileInfo,
        seed_path: std::path::PathBuf,
        seed_hash: MerkleHash,
    }

    async fn setup() -> Setup {
        let env = TestEnvironment::new().await;
        let (old, new) = revisions();
        let old_info = upload_bytes(&env.config, &old).await;
        let new_info = upload_bytes(&env.config, &new).await;
        let seed_path = env.base_dir.join("seed");
        fs::write(&seed_path, &old).unwrap();
        let seed_hash = MerkleHash::from_hex(old_info.hash()).unwrap();
        Setup {
            env,
            new,
            new_info,
            seed_path,
            seed_hash,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_seed_serves_unchanged_terms() {
        let s = setup().await;
        let session = FileDownloadSession::new(s.env.config.clone(), None).await.unwrap();
        let out_path = s.env.base_dir.join("out");

        let (_id, n, from_seed) = session
            .download_file_with_seed(&s.new_info, &out_path, &s.seed_path, Some(s.seed_hash))
            .await
            .unwrap();

        assert_eq!(n, s.new.len() as u64);
        assert_eq!(fs::read(&out_path).unwrap(), s.new);
        assert!(from_seed > n * 9 / 10, "only {from_seed} of {n} bytes came from the seed");
        assert!(from_seed < n);
        // Transfer progress must only count what was actually downloaded.
        let report = session.report();
        assert_eq!(report.total_transfer_bytes, report.total_transfer_bytes_completed);
        assert!(report.total_transfer_bytes < n / 10);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_seed_without_known_hash() {
        let s = setup().await;
        let session = FileDownloadSession::new(s.env.config.clone(), None).await.unwrap();
        let out_path = s.env.base_dir.join("out");

        let (_id, n, from_seed) = session
            .download_file_with_seed(&s.new_info, &out_path, &s.seed_path, None)
            .await
            .unwrap();

        assert_eq!(fs::read(&out_path).unwrap(), s.new);
        assert!(from_seed > n * 9 / 10);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_unknown_seed_is_ignored() {
        let s = setup().await;
        // Content CAS has never seen: no reconstruction, so the seed is skipped.
        fs::write(&s.seed_path, random_bytes(2, 1024 * 1024)).unwrap();
        let session = FileDownloadSession::new(s.env.config.clone(), None).await.unwrap();
        let out_path = s.env.base_dir.join("out");

        let (_id, _n, from_seed) = session
            .download_file_with_seed(&s.new_info, &out_path, &s.seed_path, None)
            .await
            .unwrap();

        assert_eq!(fs::read(&out_path).unwrap(), s.new);
        assert_eq!(from_seed, 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_seed_with_wrong_hash_is_ignored() {
        let s = setup().await;
        fs::write(&s.seed_path, random_bytes(1, 1024 * 1024)).unwrap();
        let session = FileDownloadSession::new(s.env.config.clone(), None).await.unwrap();
        let out_path = s.env.base_dir.join("out");

        let (_id, _n, from_seed) = session
            .download_file_with_seed(&s.new_info, &out_path, &s.seed_path, Some(s.seed_hash))
            .await
            .unwrap();

        assert_eq!(fs::read(&out_path).unwrap(), s.new);
        assert_eq!(from_seed, 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_seed_changed_after_indexing_falls_back_to_cas() {
        let s = setup().await;
        let ctx = s.env.ctx.clone();
        let client = xet_data::processing::create_remote_client(&s.env.config, "seed-test", false)
            .await
            .unwrap();
        let seed = xet_data::file_reconstruction::SeedFile::open(&ctx, client.clone(), &s.seed_path, Some(s.seed_hash))
            .await
            .unwrap()
            .expect("seed matches");
        let reconstruction = client
            .get_reconstruction(&s.new_info.merkle_hash().unwrap(), None)
            .await
            .unwrap()
            .unwrap();
        let segments = seed.plan(&reconstruction.terms);
        let Some(SegmentSource::Seed {
            xorb_hash,
            chunk_start,
            chunk_end,
        }) = segments
            .iter()
            .map(|s| s.source.clone())
            .find(|s| matches!(s, SegmentSource::Seed { .. }))
        else {
            panic!("no seed segment");
        };
        assert!(seed.read(xorb_hash, chunk_start, chunk_end).await.unwrap().is_some());

        // Change every byte in place after indexing: every seed read must fail its hash check.
        let mut corrupted = fs::read(&s.seed_path).unwrap();
        corrupted.iter_mut().for_each(|b| *b ^= 0xFF);
        fs::write(&s.seed_path, &corrupted).unwrap();
        assert!(seed.read(xorb_hash, chunk_start, chunk_end).await.unwrap().is_none());
    }
}
