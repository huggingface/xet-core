//! Seed download with `enable_multirange_fetching = true` and small xorbs, so that one
//! xorb block holds several chunk ranges and terms from both revisions.

use xet_data::deduplication::constants::{MAX_XORB_BYTES, MAX_XORB_CHUNKS, TARGET_CHUNK_SIZE};
use xet_runtime::{test_set_config, test_set_constants};

test_set_constants! {
    TARGET_CHUNK_SIZE = 1024;
    MAX_XORB_BYTES = 64 * (*TARGET_CHUNK_SIZE);
    MAX_XORB_CHUNKS = 64;
}

test_set_config! {
    client {
        enable_multirange_fetching = true;
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};
    use xet_core_structures::merklehash::MerkleHash;
    use xet_data::processing::data_client::clean_bytes;
    use xet_data::processing::test_utils::TestEnvironment;
    use xet_data::processing::{FileDownloadSession, FileUploadSession, Sha256Policy};

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_seed_with_multirange_blocks() {
        let env = TestEnvironment::new().await;
        let mut old = vec![0u8; 512 * 1024];
        StdRng::seed_from_u64(3).fill_bytes(&mut old);
        // Several edits spread over the file, so new and old chunks interleave in xorbs.
        let mut new = old.clone();
        for pos in [1000usize, 100_000, 250_000, 400_000] {
            new.splice(pos..pos + 10, b"edited-in-place-and-longer".iter().copied());
        }

        // Upload both revisions in one session so their chunks share xorbs.
        let upload_session = FileUploadSession::new(env.config.clone()).await.unwrap();
        let (old_info, _) = clean_bytes(upload_session.clone(), old.clone(), Sha256Policy::Compute)
            .await
            .unwrap();
        let (new_info, _) = clean_bytes(upload_session.clone(), new.clone(), Sha256Policy::Compute)
            .await
            .unwrap();
        upload_session.finalize().await.unwrap();

        let seed_path = env.base_dir.join("seed");
        fs::write(&seed_path, &old).unwrap();
        let out_path = env.base_dir.join("out");
        let session = FileDownloadSession::new(env.config.clone(), None).await.unwrap();
        let (_id, n, from_seed) = session
            .download_file_with_seed(
                &new_info,
                &out_path,
                &seed_path,
                Some(MerkleHash::from_hex(old_info.hash()).unwrap()),
            )
            .await
            .unwrap();

        assert_eq!(fs::read(&out_path).unwrap(), new);
        assert!(from_seed > n / 2, "only {from_seed} of {n} bytes came from the seed");
    }
}
