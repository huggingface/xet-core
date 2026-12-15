//! Downloads a new revision of a file using the previous revision on disk as a seed.

#[cfg(test)]
mod tests {
    use std::fs;
    use std::sync::Arc;

    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};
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
    }

    async fn setup() -> Setup {
        let env = TestEnvironment::new().await;
        let (old, new) = revisions();
        upload_bytes(&env.config, &old).await;
        let new_info = upload_bytes(&env.config, &new).await;
        let seed_path = env.base_dir.join("seed");
        fs::write(&seed_path, &old).unwrap();
        Setup {
            env,
            new,
            new_info,
            seed_path,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_seed_serves_unchanged_terms() {
        let s = setup().await;
        let session = FileDownloadSession::new(s.env.config.clone(), None).await.unwrap();
        let out_path = s.env.base_dir.join("out");

        let (id, n, from_seed) = session
            .download_file_with_seed(&s.new_info, &out_path, &s.seed_path)
            .await
            .unwrap();

        assert_eq!(n, s.new.len() as u64);
        // Seed and downloaded ranges report under the file's own id, as one item.
        let item = session.item_report(id).unwrap();
        assert_eq!((item.total_bytes, item.bytes_completed), (n, n));
        assert_eq!(session.n_items(), 1);
        assert_eq!(fs::read(&out_path).unwrap(), s.new);
        assert!(from_seed > n * 9 / 10, "only {from_seed} of {n} bytes came from the seed");
        assert!(from_seed < n);
        // Transfer progress must only count what was actually downloaded.
        let report = session.report();
        assert_eq!(report.total_transfer_bytes, report.total_transfer_bytes_completed);
        assert!(report.total_transfer_bytes < n / 10);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_unknown_seed_is_ignored() {
        let s = setup().await;
        // Content CAS has never seen: no reconstruction, so the seed is skipped.
        fs::write(&s.seed_path, random_bytes(2, 1024 * 1024)).unwrap();
        let session = FileDownloadSession::new(s.env.config.clone(), None).await.unwrap();
        let out_path = s.env.base_dir.join("out");

        let (_id, _n, from_seed) = session
            .download_file_with_seed(&s.new_info, &out_path, &s.seed_path)
            .await
            .unwrap();

        assert_eq!(fs::read(&out_path).unwrap(), s.new);
        assert_eq!(from_seed, 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_missing_seed_is_ignored() {
        let s = setup().await;
        fs::remove_file(&s.seed_path).unwrap();
        let session = FileDownloadSession::new(s.env.config.clone(), None).await.unwrap();
        let out_path = s.env.base_dir.join("out");

        let (_id, _n, from_seed) = session
            .download_file_with_seed(&s.new_info, &out_path, &s.seed_path)
            .await
            .unwrap();

        assert_eq!(fs::read(&out_path).unwrap(), s.new);
        assert_eq!(from_seed, 0);
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_destination_must_not_be_the_seed() {
        let s = setup().await;
        let session = FileDownloadSession::new(s.env.config.clone(), None).await.unwrap();
        let link = s.env.base_dir.join("link");
        std::os::unix::fs::symlink(&s.seed_path, &link).unwrap();

        // A destination that is the seed is rejected and the seed is left as is, also when the
        // seed cannot be read.
        assert!(session.download_file_with_seed(&s.new_info, &link, &s.seed_path).await.is_err());
        assert_eq!(fs::read(&s.seed_path).unwrap(), revisions().0);

        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&s.seed_path, fs::Permissions::from_mode(0o200)).unwrap();
        assert!(session.download_file_with_seed(&s.new_info, &link, &s.seed_path).await.is_err());
        fs::set_permissions(&s.seed_path, fs::Permissions::from_mode(0o644)).unwrap();
        assert_eq!(fs::read(&s.seed_path).unwrap(), revisions().0);
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_unreadable_seed_is_ignored() {
        use std::os::unix::fs::PermissionsExt;

        let s = setup().await;
        let session = FileDownloadSession::new(s.env.config.clone(), None).await.unwrap();
        fs::set_permissions(&s.seed_path, fs::Permissions::from_mode(0o200)).unwrap();
        let out_path = s.env.base_dir.join("out");

        let (_id, _n, from_seed) = session
            .download_file_with_seed(&s.new_info, &out_path, &s.seed_path)
            .await
            .unwrap();
        assert_eq!(fs::read(&out_path).unwrap(), s.new);
        if fs::File::open(&s.seed_path).is_err() {
            assert_eq!(from_seed, 0);
        }
        fs::set_permissions(&s.seed_path, fs::Permissions::from_mode(0o644)).unwrap();
        assert_eq!(fs::read(&s.seed_path).unwrap(), revisions().0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_shorter_download_truncates_the_destination() {
        let s = setup().await;
        let session = FileDownloadSession::new(s.env.config.clone(), None).await.unwrap();
        let out_path = s.env.base_dir.join("out");
        fs::write(&out_path, vec![7u8; s.new.len() * 2]).unwrap();

        session
            .download_file_with_seed(&s.new_info, &out_path, &s.seed_path)
            .await
            .unwrap();
        assert_eq!(fs::read(&out_path).unwrap(), s.new);
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_named_pipe_seed_is_ignored() {
        let s = setup().await;
        let session = FileDownloadSession::new(s.env.config.clone(), None).await.unwrap();
        let pipe = s.env.base_dir.join("pipe");
        let status = std::process::Command::new("mkfifo").arg(&pipe).status().unwrap();
        assert!(status.success());
        let out_path = s.env.base_dir.join("out");

        // A pipe with no writer would block a plain open; the download must not wait on it.
        let download = session.download_file_with_seed(&s.new_info, &out_path, &pipe);
        let (_id, _n, from_seed) = tokio::time::timeout(std::time::Duration::from_secs(30), download)
            .await
            .expect("download blocked on the pipe")
            .unwrap();
        assert_eq!(from_seed, 0);
        assert_eq!(fs::read(&out_path).unwrap(), s.new);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_seed_path_under_a_file_is_ignored() {
        let s = setup().await;
        let session = FileDownloadSession::new(s.env.config.clone(), None).await.unwrap();
        let out_path = s.env.base_dir.join("out");

        // The seed path goes through a regular file, so it names no file and cannot be the output.
        let (_id, _n, from_seed) = session
            .download_file_with_seed(&s.new_info, &out_path, &s.seed_path.join("child"))
            .await
            .unwrap();
        assert_eq!(from_seed, 0);
        assert_eq!(fs::read(&out_path).unwrap(), s.new);
    }
}
