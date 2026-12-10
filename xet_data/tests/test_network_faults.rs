//! End-to-end client behavior under network faults injected by the simulation proxy in front of the local CAS
//! server: resets and truncation mid-response, stalls, resets on pooled connections, and resets mid-upload.

use std::sync::Arc;
use std::time::Duration;

use xet_client::cas_client::simulation::{FaultAction, FaultInjector, FaultRule};
use xet_client::cas_client::{LocalTestServer, LocalTestServerBuilder};
use xet_data::processing::configurations::TranslatorConfig;
use xet_data::processing::{FileDownloadSession, FileUploadSession, Sha256Policy, XetFileInfo};
use xet_runtime::config::XetConfig;
use xet_runtime::core::XetContext;

const FILE_SIZE: usize = 4 * 1024 * 1024;
const FETCH_TERM: &str = "GET /v1/fetch_term";
const FAULT_AT_BYTES: u64 = 16 * 1024;

/// Deterministic, non-repeating bytes so files neither compress nor dedupe against each other.
fn test_data(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 24) as u8
        })
        .collect()
}

struct FaultTestEnv {
    server: LocalTestServer,
    translator: Arc<TranslatorConfig>,
    temp: tempfile::TempDir,
}

impl FaultTestEnv {
    async fn new(configure: impl FnOnce(&mut XetConfig)) -> Self {
        let mut config = XetConfig::default();
        config.client.retry_base_delay = Duration::from_millis(10);
        configure(&mut config);
        let temp = tempfile::TempDir::new().unwrap();
        let ctx = XetContext::with_config(config).unwrap();
        let server = LocalTestServerBuilder::new().with_fault_injection().start().await;
        let translator =
            Arc::new(TranslatorConfig::test_server_config(&ctx, server.http_endpoint(), temp.path()).unwrap());
        Self {
            server,
            translator,
            temp,
        }
    }

    fn faults(&self) -> &FaultInjector {
        self.server.fault_injector().unwrap()
    }

    async fn upload(&self, files: &[&[u8]]) -> Vec<XetFileInfo> {
        let session = FileUploadSession::new(self.translator.clone()).await.unwrap();
        let mut xfis = Vec::new();
        for (i, data) in files.iter().enumerate() {
            let (_id, mut cleaner) = session
                .start_clean(Some(format!("file_{i}").into()), Some(data.len() as u64), Sha256Policy::Compute)
                .unwrap();
            cleaner.add_data(data).await.unwrap();
            xfis.push(cleaner.finish().await.unwrap().0);
        }
        session.finalize().await.unwrap();
        xfis
    }

    async fn download(
        &self,
        session: &FileDownloadSession,
        xfi: &XetFileInfo,
        name: &str,
    ) -> xet_data::Result<Vec<u8>> {
        let out = self.temp.path().join(name);
        session.download_file(xfi, &out).await?;
        Ok(std::fs::read(&out).unwrap())
    }

    async fn download_session(&self) -> Arc<FileDownloadSession> {
        FileDownloadSession::new(self.translator.clone(), None).await.unwrap()
    }
}

async fn assert_download_recovers(env: &FaultTestEnv, action: FaultAction) {
    let data = test_data(1, FILE_SIZE);
    let xfis = env.upload(&[&data]).await;
    let rule = env.faults().add_rule(FaultRule::new(FETCH_TERM, action));

    let session = env.download_session().await;
    assert_eq!(env.download(&session, &xfis[0], "out").await.unwrap(), data);
    assert_eq!(env.faults().fired_count(rule), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_download_retries_after_mid_body_reset() {
    let env = FaultTestEnv::new(|_| {}).await;
    assert_download_recovers(&env, FaultAction::ResetAfterResponseBytes(FAULT_AT_BYTES)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_download_retries_after_truncated_body() {
    let env = FaultTestEnv::new(|_| {}).await;
    assert_download_recovers(&env, FaultAction::CloseAfterResponseBytes(FAULT_AT_BYTES)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_download_retries_after_stalled_body() {
    let env = FaultTestEnv::new(|c| c.client.read_timeout = Duration::from_secs(1)).await;
    assert_download_recovers(&env, FaultAction::StallAfterResponseBytes(FAULT_AT_BYTES)).await;
}

/// The second download's request goes out on a connection pooled by the first, so the reset hits a reused connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_download_retries_after_reset_on_pooled_connection() {
    let env = FaultTestEnv::new(|_| {}).await;
    let first = test_data(1, FILE_SIZE);
    let second = test_data(2, FILE_SIZE);
    let xfis = env.upload(&[&first, &second]).await;

    let session = env.download_session().await;
    assert_eq!(env.download(&session, &xfis[0], "first").await.unwrap(), first);

    let rule = env.faults().add_rule(FaultRule::new(FETCH_TERM, FaultAction::ResetOnRequest));
    assert_eq!(env.download(&session, &xfis[1], "second").await.unwrap(), second);
    assert_eq!(env.faults().fired_count(rule), 1);
}

async fn assert_upload_recovers(env: &FaultTestEnv, request_line: &str) {
    let data = test_data(3, FILE_SIZE);
    let rule = env
        .faults()
        .add_rule(FaultRule::new(request_line, FaultAction::ResetAfterRequestBytes(64 * 1024)));
    let xfis = env.upload(&[&data]).await;
    assert_eq!(env.faults().fired_count(rule), 1);

    let session = env.download_session().await;
    assert_eq!(env.download(&session, &xfis[0], "out").await.unwrap(), data);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_grant_xorb_upload_recovers_after_mid_body_reset() {
    let env = FaultTestEnv::new(|_| {}).await;
    assert_upload_recovers(&env, "PUT /simulation/xorb-uploads/").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_direct_xorb_upload_retries_after_mid_body_reset() {
    let env = FaultTestEnv::new(|c| c.client.legacy_direct_xorb_upload = true).await;
    assert_upload_recovers(&env, "POST /v1/xorbs/").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_download_fails_when_faults_outlast_retries() {
    let env = FaultTestEnv::new(|c| c.client.retry_max_attempts = 2).await;
    let data = test_data(1, FILE_SIZE);
    let xfis = env.upload(&[&data]).await;
    env.faults().add_rule(
        FaultRule::new(FETCH_TERM, FaultAction::ResetAfterResponseBytes(FAULT_AT_BYTES)).with_times(usize::MAX),
    );

    let session = env.download_session().await;
    let result = tokio::time::timeout(Duration::from_secs(60), env.download(&session, &xfis[0], "out"))
        .await
        .expect("download hung instead of failing");
    assert!(result.is_err());
}
